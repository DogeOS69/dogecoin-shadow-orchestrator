//! Runtime status of prepared-volume pods (kubectl), recovery heights and resumed forward imports.

use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use tokio::process::Command as TokioCommand;
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::config::{Config, InstanceBackend};
use crate::dogecoind::ForkFeatures;
use crate::instance::state::AppState;
use crate::instance::{persist_instance_metadata, InstanceStatus, ShadowInstance};
use crate::prepared_volume::forward::{
    advance_prepared_instance_to_requested_height, verify_prepared_blockchaininfo_height,
    verify_prepared_shadow_hash_matches_source, verify_prepared_shadow_hash_matches_source_detail,
    PreparedHashVerificationErrorKind,
};
use crate::rpc::call_rpc_with_timeout;
use crate::source::normalized_requested_fork_height;

async fn kubectl_get_json(
    namespace: &str,
    kind: &str,
    name: &str,
) -> anyhow::Result<Option<serde_json::Value>> {
    let output = tokio::time::timeout(Duration::from_secs(10), async {
        let mut cmd = TokioCommand::new("kubectl");
        cmd.args(["-n", namespace, "get", kind, name, "-o", "json"]);
        cmd.stdout(Stdio::piped());
        cmd.stderr(Stdio::piped());
        cmd.kill_on_drop(true);
        cmd.output().await
    })
    .await
    .map_err(|_| anyhow::anyhow!("kubectl get {} {} timed out", kind, name))??;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        if kubectl_stderr_is_not_found(&stderr, name) {
            return Ok(None);
        }
        anyhow::bail!(
            "kubectl get {} {} failed with status {}: {}",
            kind,
            name,
            output.status,
            stderr.trim()
        );
    }

    serde_json::from_slice(&output.stdout)
        .map(Some)
        .map_err(anyhow::Error::from)
}

async fn kubectl_get_cluster_json(
    kind: &str,
    name: &str,
) -> anyhow::Result<Option<serde_json::Value>> {
    let output = tokio::time::timeout(Duration::from_secs(10), async {
        let mut cmd = TokioCommand::new("kubectl");
        cmd.args(["get", kind, name, "-o", "json"]);
        cmd.stdout(Stdio::piped());
        cmd.stderr(Stdio::piped());
        cmd.kill_on_drop(true);
        cmd.output().await
    })
    .await
    .map_err(|_| anyhow::anyhow!("kubectl get {} {} timed out", kind, name))??;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        if kubectl_stderr_is_not_found(&stderr, name) {
            return Ok(None);
        }
        anyhow::bail!(
            "kubectl get {} {} failed with status {}: {}",
            kind,
            name,
            output.status,
            stderr.trim()
        );
    }

    serde_json::from_slice(&output.stdout)
        .map(Some)
        .map_err(anyhow::Error::from)
}

fn kubectl_stderr_is_not_found(stderr: &str, name: &str) -> bool {
    stderr.contains("Error from server (NotFound):")
        && stderr.contains(&format!("\"{}\" not found", name))
}

fn resource_is_deleting(resource: &serde_json::Value) -> bool {
    resource
        .pointer("/metadata/deletionTimestamp")
        .is_some_and(|value| !value.is_null())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PreparedVolumeHeightCheck {
    Skip,
    RunningOnly,
    RunningAndStarting,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct PreparedVolumeRuntimeStatus {
    pub(crate) status: InstanceStatus,
    #[allow(dead_code)]
    actual_height: Option<u64>,
    selected_fork_height: Option<u64>,
    pub(crate) forward_import_target: Option<u64>,
    pub(crate) health_failure: bool,
}

impl PreparedVolumeRuntimeStatus {
    pub(crate) fn new(status: InstanceStatus) -> Self {
        Self {
            status,
            actual_height: None,
            selected_fork_height: None,
            forward_import_target: None,
            health_failure: false,
        }
    }

    fn with_height(status: InstanceStatus, actual_height: u64) -> Self {
        Self {
            status,
            actual_height: Some(actual_height),
            selected_fork_height: None,
            forward_import_target: None,
            health_failure: false,
        }
    }

    pub(crate) fn with_selected_height(
        status: InstanceStatus,
        actual_height: u64,
        selected_fork_height: u64,
    ) -> Self {
        Self {
            status,
            actual_height: Some(actual_height),
            selected_fork_height: Some(selected_fork_height),
            forward_import_target: None,
            health_failure: false,
        }
    }

    pub(crate) fn with_forward_import(actual_height: u64, requested_height: u64) -> Self {
        Self {
            status: InstanceStatus::Starting,
            actual_height: Some(actual_height),
            selected_fork_height: None,
            forward_import_target: Some(requested_height),
            health_failure: false,
        }
    }

    fn running_health_failure(actual_height: Option<u64>) -> Self {
        Self {
            status: InstanceStatus::Running,
            actual_height,
            selected_fork_height: None,
            forward_import_target: None,
            health_failure: true,
        }
    }
}

pub(crate) fn apply_prepared_volume_runtime_status(
    instance: &mut ShadowInstance,
    runtime_status: PreparedVolumeRuntimeStatus,
) -> Option<u64> {
    if runtime_status.health_failure {
        if let Some(actual_height) = runtime_status.actual_height {
            instance.health_degraded = true;
            instance.runtime_actual_height = Some(actual_height);
        }
    } else {
        let status_only_running_observation = runtime_status.status == InstanceStatus::Running
            && runtime_status.actual_height.is_none()
            && runtime_status.selected_fork_height.is_none();
        if !status_only_running_observation {
            instance.health_degraded = false;
            instance.runtime_actual_height = None;
        }
    }
    if let Some(selected_height) = runtime_status.selected_fork_height {
        instance.fork_height = selected_height;
    }
    instance.status = runtime_status.status;
    runtime_status.forward_import_target
}

fn prepared_expected_recovery_height(instance: &ShadowInstance) -> Option<u64> {
    let prepared_base = instance
        .prepared_volume
        .as_ref()
        .and_then(|prepared| prepared.base_height)
        .filter(|height| *height > 0);
    let requested = instance
        .requested_fork_height
        .or_else(|| normalized_requested_fork_height(Some(instance.fork_height)));

    match (requested, prepared_base) {
        (Some(requested), Some(base)) if requested < base => Some(base),
        (Some(requested), _) => Some(requested),
        (None, Some(base)) => Some(base),
        (None, None) => normalized_requested_fork_height(Some(instance.fork_height)),
    }
}

fn prepared_recovery_forward_target(
    instance: &ShadowInstance,
    actual_height: u64,
    expected_height: u64,
) -> Option<u64> {
    if instance.backend != InstanceBackend::PreparedVolume
        || instance.status != InstanceStatus::Starting
        || actual_height == 0
    {
        return None;
    }

    let requested = instance.requested_fork_height?;
    if requested == 0 || requested != expected_height || actual_height >= requested {
        return None;
    }

    if let Some(base) = instance
        .prepared_volume
        .as_ref()
        .and_then(|prepared| prepared.base_height)
        .filter(|height| *height > 0)
    {
        if requested <= base || actual_height < base {
            return None;
        }
    }

    Some(requested)
}

fn prepared_height_requires_source_hash(instance: &ShadowInstance, selected_height: u64) -> bool {
    instance
        .prepared_volume
        .as_ref()
        .and_then(|prepared| prepared.base_height)
        .filter(|height| *height > 0)
        .map(|base_height| selected_height > base_height)
        .unwrap_or(true)
}

pub(crate) fn prepared_runtime_status_for_height(
    instance: &ShadowInstance,
    actual_height: u64,
) -> Option<PreparedVolumeRuntimeStatus> {
    let expected_height = prepared_expected_recovery_height(instance)?;
    if actual_height >= expected_height {
        return Some(PreparedVolumeRuntimeStatus::with_selected_height(
            InstanceStatus::Running,
            actual_height,
            expected_height,
        ));
    }

    if let Some(requested_height) =
        prepared_recovery_forward_target(instance, actual_height, expected_height)
    {
        info!(
            "Prepared-volume instance {} pod is running at height {}, below requested height {}; keeping Starting so forward import can resume",
            instance.id, actual_height, requested_height
        );
        return Some(PreparedVolumeRuntimeStatus::with_forward_import(
            actual_height,
            requested_height,
        ));
    }

    if instance.status == InstanceStatus::Running {
        warn!(
            "Prepared-volume instance {} pod reported height {}, below expected height {}; keeping Running and treating this as a transient height check",
            instance.id, actual_height, expected_height
        );
        return Some(PreparedVolumeRuntimeStatus::running_health_failure(Some(
            actual_height,
        )));
    }

    if instance.status == InstanceStatus::Starting {
        warn!(
            "Prepared-volume instance {} pod is running at height {}, below expected creation height {}; keeping Starting until startup timeout budget is exhausted",
            instance.id, actual_height, expected_height
        );
        return Some(PreparedVolumeRuntimeStatus::with_height(
            InstanceStatus::Starting,
            actual_height,
        ));
    }

    warn!(
        "Prepared-volume instance {} pod is running at height {}, below expected creation height {}; marking Failed",
        instance.id, actual_height, expected_height
    );
    Some(PreparedVolumeRuntimeStatus::with_height(
        InstanceStatus::Failed,
        actual_height,
    ))
}

async fn prepared_runtime_status_from_height(
    config: &Config,
    instance: &ShadowInstance,
) -> anyhow::Result<Option<PreparedVolumeRuntimeStatus>> {
    if prepared_expected_recovery_height(instance).is_none() {
        return Ok(None);
    };

    let height = call_rpc_with_timeout(
        config,
        instance,
        "getblockcount",
        &[],
        Duration::from_secs(10),
    )
    .await?;
    let actual_height = height
        .trim()
        .parse::<u64>()
        .map_err(|e| anyhow::anyhow!("invalid block count {:?}: {}", height, e))?;

    Ok(prepared_runtime_status_for_height(instance, actual_height))
}

async fn verify_prepared_runtime_running_hash(
    config: &Config,
    instance: &ShadowInstance,
    runtime_status: PreparedVolumeRuntimeStatus,
) -> PreparedVolumeRuntimeStatus {
    if runtime_status.status != InstanceStatus::Running {
        return runtime_status;
    }
    let Some(selected_height) = runtime_status
        .selected_fork_height
        .or_else(|| prepared_expected_recovery_height(instance))
    else {
        return runtime_status;
    };

    if let Err(error) = verify_prepared_shadow_hash_matches_source_detail(
        config,
        instance,
        selected_height,
        "prepared-volume runtime health",
    )
    .await
    {
        warn!(
            "Prepared-volume runtime tip hash verification failed for instance {} at height {} (code={}): {}",
            instance.id, selected_height, error.code, error.message
        );
        let source_rpc_failure_is_inconclusive = error.kind
            == PreparedHashVerificationErrorKind::SourceRpc
            && (instance.status == InstanceStatus::Running
                || !prepared_height_requires_source_hash(instance, selected_height));
        if source_rpc_failure_is_inconclusive {
            if instance.health_degraded {
                return PreparedVolumeRuntimeStatus::running_health_failure(
                    instance
                        .runtime_actual_height
                        .or(runtime_status.actual_height)
                        .or(Some(selected_height)),
                );
            }
            return runtime_status;
        }
        if instance.status == InstanceStatus::Running {
            return PreparedVolumeRuntimeStatus::running_health_failure(Some(selected_height));
        }
        return PreparedVolumeRuntimeStatus::with_height(InstanceStatus::Failed, selected_height);
    }

    runtime_status
}

pub(crate) async fn recoverable_prepared_volume_status(
    config: &Config,
    instance: &ShadowInstance,
    height_check: PreparedVolumeHeightCheck,
) -> anyhow::Result<Option<PreparedVolumeRuntimeStatus>> {
    let Some(prepared) = &instance.prepared_volume else {
        return Ok(None);
    };

    let service = kubectl_get_json(&prepared.namespace, "service", &prepared.service_name).await?;

    let pod = kubectl_get_json(&prepared.namespace, "pod", &prepared.pod_name).await?;
    let service_live = service
        .as_ref()
        .is_some_and(|svc| !resource_is_deleting(svc));
    let pod_live = pod.as_ref().is_some_and(|pod| !resource_is_deleting(pod));

    if service_live && pod_live {
        let phase = pod
            .as_ref()
            .and_then(|pod| pod.pointer("/status/phase"))
            .and_then(|value| value.as_str())
            .unwrap_or_default();
        match phase {
            "Running" => {
                let validate_height = match instance.status {
                    InstanceStatus::Starting => {
                        height_check == PreparedVolumeHeightCheck::RunningAndStarting
                    }
                    _ => height_check != PreparedVolumeHeightCheck::Skip,
                };
                if validate_height {
                    match prepared_runtime_status_from_height(config, instance).await {
                        Ok(Some(runtime_status)) => {
                            let runtime_status = verify_prepared_runtime_running_hash(
                                config,
                                instance,
                                runtime_status,
                            )
                            .await;
                            return Ok(Some(runtime_status));
                        }
                        Ok(None) => {}
                        Err(e) => {
                            warn!(
                                "Prepared-volume runtime height check failed for instance {}; keeping Kubernetes-derived status: {}",
                                instance.id, e
                            );
                            if instance.status == InstanceStatus::Running {
                                return Ok(Some(
                                    PreparedVolumeRuntimeStatus::running_health_failure(None),
                                ));
                            }
                        }
                    }
                }
                if instance.status == InstanceStatus::Starting {
                    return Ok(Some(PreparedVolumeRuntimeStatus::new(
                        InstanceStatus::Starting,
                    )));
                }
                return Ok(Some(PreparedVolumeRuntimeStatus::new(
                    InstanceStatus::Running,
                )));
            }
            "Pending" => {
                return Ok(Some(PreparedVolumeRuntimeStatus::new(
                    InstanceStatus::Starting,
                )));
            }
            _ => {}
        }
    }

    let pvc = kubectl_get_json(&prepared.namespace, "pvc", &prepared.pvc_name).await?;
    let pvc_live = pvc.as_ref().is_some_and(|pvc| !resource_is_deleting(pvc));
    let pv_live = if let Some(pv_name) = &prepared.pv_name {
        kubectl_get_cluster_json("pv", pv_name)
            .await?
            .as_ref()
            .is_some_and(|pv| !resource_is_deleting(pv))
    } else {
        false
    };

    if service_live || pod_live || pvc_live || pv_live || prepared.volume_id.is_some() {
        return Ok(Some(PreparedVolumeRuntimeStatus::new(
            InstanceStatus::Failed,
        )));
    }

    Ok(None)
}

async fn update_prepared_forward_resume_status(
    state: &Arc<AppState>,
    instance_id: Uuid,
    status: InstanceStatus,
    height: Option<u64>,
) {
    let to_persist = {
        let mut instances = state.instances.write().await;
        let Some(inst) = instances.get_mut(&instance_id) else {
            return;
        };
        let verified_resume_can_promote_failed = inst.status == InstanceStatus::Failed
            && status == InstanceStatus::Running
            && height.is_some();
        if inst.status != InstanceStatus::Starting && !verified_resume_can_promote_failed {
            info!(
                "Prepared-volume forward resume for instance {} skipped status update because status is now {:?}",
                instance_id, inst.status
            );
            return;
        }
        if let Some(height) = height {
            inst.fork_height = height;
        }
        inst.health_degraded = false;
        inst.runtime_actual_height = None;
        inst.status = status;
        Some(inst.clone())
    };

    if let Some(instance) = to_persist {
        if let Err(e) = persist_instance_metadata(&instance) {
            warn!(
                "Failed to persist prepared-volume forward resume metadata for instance {}: {}",
                instance_id, e
            );
        }
    }
}

async fn resume_prepared_forward_import(
    state: Arc<AppState>,
    instance_id: Uuid,
    requested_height: u64,
) {
    let instance = {
        let instances = state.instances.read().await;
        let Some(instance) = instances.get(&instance_id).cloned() else {
            return;
        };
        if instance.backend != InstanceBackend::PreparedVolume
            || instance.status != InstanceStatus::Starting
            || instance.requested_fork_height != Some(requested_height)
            || instance.prepared_volume.is_none()
        {
            info!(
                "Prepared-volume forward resume for instance {} skipped because instance no longer needs requested height {}",
                instance_id, requested_height
            );
            return;
        }
        instance
    };

    info!(
        "Prepared-volume forward resume started: instance={} requested_height={}",
        instance_id, requested_height
    );

    let current_height_str = match call_rpc_with_timeout(
        &state.config,
        &instance,
        "getblockcount",
        &[],
        Duration::from_secs(30),
    )
    .await
    {
        Ok(height) => height,
        Err(e) => {
            warn!(
                "Prepared-volume forward resume failed to query height for instance {}: {}",
                instance_id, e
            );
            update_prepared_forward_resume_status(
                &state,
                instance_id,
                InstanceStatus::Failed,
                None,
            )
            .await;
            return;
        }
    };
    let current_height = match current_height_str.trim().parse::<u64>() {
        Ok(height) => height,
        Err(e) => {
            warn!(
                "Prepared-volume forward resume failed to parse height {:?} for instance {}: {}",
                current_height_str.trim(),
                instance_id,
                e
            );
            update_prepared_forward_resume_status(
                &state,
                instance_id,
                InstanceStatus::Failed,
                None,
            )
            .await;
            return;
        }
    };

    if current_height >= requested_height {
        if let Err((message, code)) = verify_prepared_shadow_hash_matches_source(
            &state.config,
            &instance,
            requested_height,
            "forward resume fast-path",
        )
        .await
        {
            warn!(
                "Prepared-volume forward resume fast-path verification failed: instance={} code={} error={}",
                instance_id, code, message
            );
            update_prepared_forward_resume_status(
                &state,
                instance_id,
                InstanceStatus::Failed,
                None,
            )
            .await;
            return;
        }
        if let Err((message, code)) = verify_prepared_blockchaininfo_height(
            &state.config,
            &instance,
            requested_height,
            "forward resume fast-path",
            Duration::from_secs(state.config.instance_startup_timeout_secs),
        )
        .await
        {
            warn!(
                "Prepared-volume forward resume fast-path blockchaininfo verification failed: instance={} code={} error={}",
                instance_id, code, message
            );
            update_prepared_forward_resume_status(
                &state,
                instance_id,
                InstanceStatus::Failed,
                None,
            )
            .await;
            return;
        }
        info!(
            "Prepared-volume forward resume complete without import: instance={} height={} requested_height={}",
            instance_id, current_height, requested_height
        );
        update_prepared_forward_resume_status(
            &state,
            instance_id,
            InstanceStatus::Running,
            Some(current_height),
        )
        .await;
        return;
    }

    match advance_prepared_instance_to_requested_height(
        &state.config,
        &instance,
        current_height,
        requested_height,
        Duration::from_secs(state.config.instance_startup_timeout_secs),
        ForkFeatures::default(),
    )
    .await
    {
        Ok(height) => {
            if let Err((message, code)) = verify_prepared_blockchaininfo_height(
                &state.config,
                &instance,
                height,
                "forward resume",
                Duration::from_secs(state.config.instance_startup_timeout_secs),
            )
            .await
            {
                warn!(
                    "Prepared-volume forward resume blockchaininfo verification failed: instance={} code={} error={}",
                    instance_id, code, message
                );
                update_prepared_forward_resume_status(
                    &state,
                    instance_id,
                    InstanceStatus::Failed,
                    Some(current_height),
                )
                .await;
                return;
            }
            info!(
                "Prepared-volume forward resume complete: instance={} height={} requested_height={}",
                instance_id, height, requested_height
            );
            update_prepared_forward_resume_status(
                &state,
                instance_id,
                InstanceStatus::Running,
                Some(height),
            )
            .await;
        }
        Err((message, code)) => {
            warn!(
                "Prepared-volume forward resume failed: instance={} code={} error={}",
                instance_id, code, message
            );
            update_prepared_forward_resume_status(
                &state,
                instance_id,
                InstanceStatus::Failed,
                Some(current_height),
            )
            .await;
        }
    }
}

pub(crate) async fn try_spawn_prepared_forward_resume(
    state: Arc<AppState>,
    instance_id: Uuid,
    requested_height: u64,
) {
    let permit = match state.create_semaphore.clone().try_acquire_owned() {
        Ok(permit) => permit,
        Err(_) => {
            warn!(
                "Prepared-volume forward resume deferred for instance {} because another create/resume is in progress",
                instance_id
            );
            return;
        }
    };

    {
        let mut resumes = state.prepared_forward_resumes.write().await;
        if !resumes.insert(instance_id) {
            warn!(
                "Prepared-volume forward resume already in progress for instance {}",
                instance_id
            );
            return;
        }
    }

    tokio::spawn(async move {
        let supervise_state = state.clone();
        let handle = tokio::spawn(async move {
            let _permit = permit;
            resume_prepared_forward_import(state, instance_id, requested_height).await;
        });
        if let Err(e) = handle.await {
            error!(
                "Prepared-volume forward resume task panicked or was cancelled: instance={} error={}",
                instance_id, e
            );
            update_prepared_forward_resume_status(
                &supervise_state,
                instance_id,
                InstanceStatus::Failed,
                None,
            )
            .await;
        }
        supervise_state
            .prepared_forward_resumes
            .write()
            .await
            .remove(&instance_id);
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::time::SystemTime;

    use uuid::Uuid;

    use crate::config::InstanceBackend;
    use crate::instance::state::AppState;
    use crate::instance::{InstanceMetadata, InstanceStatus, PreparedVolumeInstanceState};
    use crate::test_support::{
        configure_loadblock_forward_test_io, configure_loadblock_forward_test_io_with_divergence,
        recovered_prepared_instance, test_config, test_instance, write_fake_loadblock_cli,
        write_fake_source_unavailable_cli,
    };

    #[test]
    fn prepared_expected_recovery_height_matches_requested_or_clamped_base() {
        let mut instance = test_instance(
            Uuid::new_v4(),
            "prepared",
            PathBuf::from("/tmp/p"),
            SystemTime::now(),
        );
        instance.backend = InstanceBackend::PreparedVolume;
        instance.prepared_volume = Some(PreparedVolumeInstanceState {
            namespace: "default".to_string(),
            service_name: "svc".to_string(),
            pod_name: "pod".to_string(),
            pvc_name: "pvc".to_string(),
            pv_name: Some("pv".to_string()),
            volume_id: Some("vol-123".to_string()),
            availability_zone: Some("us-east-1f".to_string()),
            resource_scope: Some("scope-a".to_string()),
            base_height: Some(200),
        });

        instance.requested_fork_height = None;
        instance.fork_height = 0;
        assert_eq!(prepared_expected_recovery_height(&instance), Some(200));

        instance.requested_fork_height = Some(199);
        instance.fork_height = 199;
        assert_eq!(prepared_expected_recovery_height(&instance), Some(200));

        instance.requested_fork_height = Some(200);
        instance.fork_height = 200;
        assert_eq!(prepared_expected_recovery_height(&instance), Some(200));

        instance.requested_fork_height = Some(203);
        instance.fork_height = 200;
        assert_eq!(prepared_expected_recovery_height(&instance), Some(203));
    }

    #[test]
    fn prepared_runtime_status_requires_at_least_expected_height() {
        let mut instance = test_instance(
            Uuid::new_v4(),
            "prepared",
            PathBuf::from("/tmp/p"),
            SystemTime::now(),
        );
        instance.backend = InstanceBackend::PreparedVolume;
        instance.requested_fork_height = Some(203);
        instance.fork_height = 200;
        instance.status = InstanceStatus::Starting;
        instance.prepared_volume = Some(PreparedVolumeInstanceState {
            namespace: "default".to_string(),
            service_name: "svc".to_string(),
            pod_name: "pod".to_string(),
            pvc_name: "pvc".to_string(),
            pv_name: Some("pv".to_string()),
            volume_id: Some("vol-123".to_string()),
            availability_zone: Some("us-east-1f".to_string()),
            resource_scope: Some("scope-a".to_string()),
            base_height: Some(200),
        });

        let below_base = prepared_runtime_status_for_height(&instance, 199).expect("status");
        assert_eq!(below_base.status, InstanceStatus::Starting);
        assert_eq!(below_base.actual_height, Some(199));
        assert_eq!(below_base.forward_import_target, None);

        let below = prepared_runtime_status_for_height(&instance, 200).expect("status");
        assert_eq!(below.status, InstanceStatus::Starting);
        assert_eq!(below.actual_height, Some(200));
        assert_eq!(below.forward_import_target, Some(203));

        let exact = prepared_runtime_status_for_height(&instance, 203).expect("status");
        assert_eq!(exact.status, InstanceStatus::Running);
        assert_eq!(exact.actual_height, Some(203));
        assert_eq!(exact.selected_fork_height, Some(203));
        assert_eq!(exact.forward_import_target, None);

        let advanced = prepared_runtime_status_for_height(&instance, 205).expect("status");
        assert_eq!(advanced.status, InstanceStatus::Running);
        assert_eq!(advanced.actual_height, Some(205));
        assert_eq!(advanced.selected_fork_height, Some(203));
        assert_eq!(advanced.forward_import_target, None);

        instance.status = InstanceStatus::Running;
        let running_below = prepared_runtime_status_for_height(&instance, 200).expect("status");
        assert_eq!(running_below.status, InstanceStatus::Running);
        assert_eq!(running_below.actual_height, Some(200));
        assert_eq!(running_below.forward_import_target, None);
        assert!(running_below.health_failure);
    }

    #[test]
    fn prepared_runtime_status_application_preserves_reorg_floor() {
        let mut instance = test_instance(
            Uuid::new_v4(),
            "prepared",
            PathBuf::from("/tmp/p"),
            SystemTime::now(),
        );
        instance.backend = InstanceBackend::PreparedVolume;
        instance.requested_fork_height = Some(200);
        instance.fork_height = 200;
        instance.status = InstanceStatus::Running;

        let forward_target = apply_prepared_volume_runtime_status(
            &mut instance,
            PreparedVolumeRuntimeStatus::with_height(InstanceStatus::Running, 205),
        );

        assert_eq!(forward_target, None);
        assert_eq!(instance.status, InstanceStatus::Running);
        assert_eq!(instance.fork_height, 200);
    }

    #[test]
    fn prepared_runtime_status_application_updates_recovered_forward_height() {
        let mut instance = test_instance(
            Uuid::new_v4(),
            "prepared",
            PathBuf::from("/tmp/p"),
            SystemTime::now(),
        );
        instance.backend = InstanceBackend::PreparedVolume;
        instance.requested_fork_height = Some(203);
        instance.fork_height = 200;
        instance.status = InstanceStatus::Starting;

        let status = prepared_runtime_status_for_height(&instance, 203).expect("status");
        let forward_target = apply_prepared_volume_runtime_status(&mut instance, status);

        assert_eq!(forward_target, None);
        assert_eq!(instance.status, InstanceStatus::Running);
        assert_eq!(instance.fork_height, 203);
        assert!(!instance.health_degraded);
        assert_eq!(instance.runtime_actual_height, None);
    }

    #[test]
    fn prepared_runtime_status_application_degrades_only_known_wrong_height() {
        let mut instance = test_instance(
            Uuid::new_v4(),
            "prepared",
            PathBuf::from("/tmp/p"),
            SystemTime::now(),
        );
        instance.backend = InstanceBackend::PreparedVolume;
        instance.status = InstanceStatus::Running;

        apply_prepared_volume_runtime_status(
            &mut instance,
            PreparedVolumeRuntimeStatus::running_health_failure(None),
        );
        assert!(!instance.health_degraded);
        assert_eq!(instance.runtime_actual_height, None);

        apply_prepared_volume_runtime_status(
            &mut instance,
            PreparedVolumeRuntimeStatus::running_health_failure(Some(199)),
        );
        assert!(instance.health_degraded);
        assert_eq!(instance.runtime_actual_height, Some(199));
    }

    #[test]
    fn prepared_runtime_status_application_preserves_degraded_on_unvalidated_running() {
        let mut instance = test_instance(
            Uuid::new_v4(),
            "prepared",
            PathBuf::from("/tmp/p"),
            SystemTime::now(),
        );
        instance.backend = InstanceBackend::PreparedVolume;
        instance.status = InstanceStatus::Running;
        instance.health_degraded = true;
        instance.runtime_actual_height = Some(199);

        apply_prepared_volume_runtime_status(
            &mut instance,
            PreparedVolumeRuntimeStatus::new(InstanceStatus::Running),
        );

        assert_eq!(instance.status, InstanceStatus::Running);
        assert!(instance.health_degraded);
        assert_eq!(instance.runtime_actual_height, Some(199));

        apply_prepared_volume_runtime_status(
            &mut instance,
            PreparedVolumeRuntimeStatus::with_selected_height(InstanceStatus::Running, 200, 200),
        );

        assert_eq!(instance.status, InstanceStatus::Running);
        assert!(!instance.health_degraded);
        assert_eq!(instance.runtime_actual_height, None);
    }

    #[tokio::test]
    async fn verified_forward_resume_can_promote_failed_instance() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state = Arc::new(AppState::new(test_config(tempdir.path().join("instances"))));
        let id = Uuid::new_v4();
        let datadir = state.config.data_root.join(id.to_string());
        fs::create_dir_all(&datadir).expect("instance dir");
        let instance = recovered_prepared_instance(
            id,
            "failed-resume",
            datadir,
            200,
            203,
            InstanceStatus::Failed,
        );
        state.instances.write().await.insert(id, instance);

        update_prepared_forward_resume_status(&state, id, InstanceStatus::Running, Some(203)).await;

        let instance = state
            .instances
            .read()
            .await
            .get(&id)
            .cloned()
            .expect("instance");
        assert_eq!(instance.status, InstanceStatus::Running);
        assert_eq!(instance.fork_height, 203);

        let metadata =
            fs::read_to_string(instance.datadir.join("instance.json")).expect("persisted metadata");
        let metadata: InstanceMetadata = serde_json::from_str(&metadata).expect("metadata json");
        assert_eq!(metadata.status, InstanceStatus::Running);
        assert_eq!(metadata.fork_height, 203);
    }

    #[tokio::test]
    async fn runtime_running_hash_guard_fails_closed_on_recovery_and_degrades_running() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");
        let remote_dir = tempdir.path().join("remote");
        fs::create_dir_all(&remote_dir).expect("remote dir");

        let fake_cli = tempdir.path().join("dogecoin-cli");
        write_fake_loadblock_cli(&fake_cli, &state_dir, 205, &remote_dir, 200, Some(200));
        let mut config = test_config(tempdir.path().join("instances"));
        config.dogecoin_cli_path = fake_cli;

        let id = Uuid::new_v4();
        let mut instance = recovered_prepared_instance(
            id,
            "runtime-hash",
            tempdir.path().join("runtime-hash"),
            200,
            200,
            InstanceStatus::Starting,
        );

        let status = verify_prepared_runtime_running_hash(
            &config,
            &instance,
            PreparedVolumeRuntimeStatus::with_selected_height(InstanceStatus::Running, 200, 200),
        )
        .await;
        assert_eq!(status.status, InstanceStatus::Failed);
        assert_eq!(status.actual_height, Some(200));
        assert!(!status.health_failure);

        instance.status = InstanceStatus::Running;
        let status = verify_prepared_runtime_running_hash(
            &config,
            &instance,
            PreparedVolumeRuntimeStatus::with_selected_height(InstanceStatus::Running, 200, 200),
        )
        .await;
        assert_eq!(status.status, InstanceStatus::Running);
        assert_eq!(status.actual_height, Some(200));
        assert!(status.health_failure);
    }

    #[tokio::test]
    async fn runtime_running_hash_guard_treats_source_rpc_failure_as_inconclusive_for_running() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");

        let fake_cli = tempdir.path().join("dogecoin-cli");
        write_fake_source_unavailable_cli(&fake_cli, &state_dir);
        let mut config = test_config(tempdir.path().join("instances"));
        config.dogecoin_cli_path = fake_cli;

        let id = Uuid::new_v4();
        let mut instance = recovered_prepared_instance(
            id,
            "runtime-source-unavailable",
            tempdir.path().join("runtime-source-unavailable"),
            200,
            200,
            InstanceStatus::Starting,
        );

        let status = verify_prepared_runtime_running_hash(
            &config,
            &instance,
            PreparedVolumeRuntimeStatus::with_selected_height(InstanceStatus::Running, 200, 200),
        )
        .await;
        assert_eq!(status.status, InstanceStatus::Running);
        assert_eq!(status.actual_height, Some(200));
        assert!(!status.health_failure);

        instance.status = InstanceStatus::Running;
        let status = verify_prepared_runtime_running_hash(
            &config,
            &instance,
            PreparedVolumeRuntimeStatus::with_selected_height(InstanceStatus::Running, 200, 200),
        )
        .await;
        assert_eq!(status.status, InstanceStatus::Running);
        assert_eq!(status.actual_height, Some(200));
        assert!(!status.health_failure);

        instance.health_degraded = true;
        instance.runtime_actual_height = Some(199);
        let status = verify_prepared_runtime_running_hash(
            &config,
            &instance,
            PreparedVolumeRuntimeStatus::with_selected_height(InstanceStatus::Running, 200, 200),
        )
        .await;
        assert_eq!(status.status, InstanceStatus::Running);
        assert_eq!(status.actual_height, Some(199));
        assert!(status.health_failure);
    }

    #[tokio::test]
    async fn runtime_running_hash_guard_requires_source_hash_for_recovered_forward_import() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "203").expect("height");

        let fake_cli = tempdir.path().join("dogecoin-cli");
        write_fake_source_unavailable_cli(&fake_cli, &state_dir);
        let mut config = test_config(tempdir.path().join("instances"));
        config.dogecoin_cli_path = fake_cli;

        let id = Uuid::new_v4();
        let instance = recovered_prepared_instance(
            id,
            "runtime-forward-source-unavailable",
            tempdir.path().join("runtime-forward-source-unavailable"),
            200,
            203,
            InstanceStatus::Starting,
        );

        let status = verify_prepared_runtime_running_hash(
            &config,
            &instance,
            PreparedVolumeRuntimeStatus::with_selected_height(InstanceStatus::Running, 203, 203),
        )
        .await;
        assert_eq!(status.status, InstanceStatus::Failed);
        assert_eq!(status.actual_height, Some(203));
        assert!(!status.health_failure);
    }

    #[tokio::test]
    async fn recovered_higher_prepared_request_resumes_forward_import_from_base() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.prepared_volume.base_height = Some(200);
        config.prepared_volume.max_forward_blocks = 10;
        let _source_server = configure_loadblock_forward_test_io(
            &mut config,
            tempdir.path(),
            &state_dir,
            205,
            203,
            201,
            203,
        )
        .await;
        let state = Arc::new(AppState::new(config));

        let id = Uuid::new_v4();
        let mut instance = test_instance(
            id,
            "recovered-forward",
            state.config.data_root.join(id.to_string()),
            SystemTime::now(),
        );
        instance.backend = InstanceBackend::PreparedVolume;
        instance.requested_fork_height = Some(203);
        instance.fork_height = 200;
        instance.status = InstanceStatus::Starting;
        instance.rpc_host = Some("svc.shadowfork.svc.cluster.local".to_string());
        instance.prepared_volume = Some(PreparedVolumeInstanceState {
            namespace: "shadowfork".to_string(),
            service_name: "svc".to_string(),
            pod_name: "pod".to_string(),
            pvc_name: "pvc".to_string(),
            pv_name: Some("pv".to_string()),
            volume_id: Some("vol-test".to_string()),
            availability_zone: Some("us-east-1f".to_string()),
            resource_scope: Some("scope-a".to_string()),
            base_height: Some(200),
        });
        state.instances.write().await.insert(id, instance);

        resume_prepared_forward_import(state.clone(), id, 203).await;

        let instance = state
            .instances
            .read()
            .await
            .get(&id)
            .cloned()
            .expect("instance");
        assert_eq!(instance.status, InstanceStatus::Running);
        assert_eq!(instance.fork_height, 203);
        assert_eq!(
            fs::read_to_string(state_dir.join("shadow-height"))
                .expect("read height")
                .trim(),
            "203"
        );

        let metadata =
            fs::read_to_string(instance.datadir.join("instance.json")).expect("persisted metadata");
        let metadata: InstanceMetadata = serde_json::from_str(&metadata).expect("metadata json");
        assert_eq!(metadata.status, InstanceStatus::Running);
        assert_eq!(metadata.fork_height, 203);
    }

    #[tokio::test]
    async fn recovered_higher_prepared_request_rejects_post_import_tip_mismatch() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.prepared_volume.base_height = Some(200);
        config.prepared_volume.max_forward_blocks = 10;
        let _source_server = configure_loadblock_forward_test_io_with_divergence(
            &mut config,
            tempdir.path(),
            &state_dir,
            205,
            203,
            201..=203,
            Some(203),
        )
        .await;
        let state = Arc::new(AppState::new(config));

        let id = Uuid::new_v4();
        let instance = recovered_prepared_instance(
            id,
            "recovered-tip-mismatch",
            state.config.data_root.join(id.to_string()),
            200,
            203,
            InstanceStatus::Starting,
        );
        state.instances.write().await.insert(id, instance);

        resume_prepared_forward_import(state.clone(), id, 203).await;

        let instance = state
            .instances
            .read()
            .await
            .get(&id)
            .cloned()
            .expect("instance");
        assert_eq!(instance.status, InstanceStatus::Failed);
        assert_eq!(instance.fork_height, 200);
        assert_eq!(
            fs::read_to_string(state_dir.join("shadow-height"))
                .expect("read height")
                .trim(),
            "203"
        );

        let metadata =
            fs::read_to_string(instance.datadir.join("instance.json")).expect("persisted metadata");
        let metadata: InstanceMetadata = serde_json::from_str(&metadata).expect("metadata json");
        assert_eq!(metadata.status, InstanceStatus::Failed);
        assert_eq!(metadata.fork_height, 200);
    }

    #[tokio::test]
    async fn recovered_forward_import_fails_closed_when_source_is_behind() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.prepared_volume.base_height = Some(200);
        config.prepared_volume.max_forward_blocks = 10;
        let _source_server = configure_loadblock_forward_test_io(
            &mut config,
            tempdir.path(),
            &state_dir,
            199,
            203,
            201,
            203,
        )
        .await;
        let state = Arc::new(AppState::new(config));

        let id = Uuid::new_v4();
        let instance = recovered_prepared_instance(
            id,
            "source-behind-forward",
            state.config.data_root.join(id.to_string()),
            200,
            203,
            InstanceStatus::Starting,
        );
        state.instances.write().await.insert(id, instance);

        resume_prepared_forward_import(state.clone(), id, 203).await;

        let instance = state
            .instances
            .read()
            .await
            .get(&id)
            .cloned()
            .expect("instance");
        assert_eq!(instance.status, InstanceStatus::Failed);
        assert_eq!(instance.fork_height, 200);
        assert_eq!(
            fs::read_to_string(state_dir.join("shadow-height"))
                .expect("read height")
                .trim(),
            "200"
        );

        let metadata =
            fs::read_to_string(instance.datadir.join("instance.json")).expect("persisted metadata");
        let metadata: InstanceMetadata = serde_json::from_str(&metadata).expect("metadata json");
        assert_eq!(metadata.status, InstanceStatus::Failed);
        assert_eq!(metadata.fork_height, 200);
    }

    #[tokio::test]
    async fn recovered_forward_import_marks_running_when_already_at_requested_height() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        let remote_dir = tempdir.path().join("remote");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::create_dir_all(&remote_dir).expect("remote dir");
        fs::write(state_dir.join("shadow-height"), "203").expect("height");

        let fake_cli = tempdir.path().join("dogecoin-cli");
        write_fake_loadblock_cli(&fake_cli, &state_dir, 205, &remote_dir, 203, None);

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.dogecoin_cli_path = fake_cli;
        config.prepared_volume.base_height = Some(200);
        config.prepared_volume.max_forward_blocks = 10;
        let state = Arc::new(AppState::new(config));

        let id = Uuid::new_v4();
        let instance = recovered_prepared_instance(
            id,
            "already-forwarded",
            state.config.data_root.join(id.to_string()),
            200,
            203,
            InstanceStatus::Starting,
        );
        state.instances.write().await.insert(id, instance);

        resume_prepared_forward_import(state.clone(), id, 203).await;

        let instance = state
            .instances
            .read()
            .await
            .get(&id)
            .cloned()
            .expect("instance");
        assert_eq!(instance.status, InstanceStatus::Running);
        assert_eq!(instance.fork_height, 203);
        assert!(!remote_dir.join("shadowfork-forward.dat").exists());

        let metadata =
            fs::read_to_string(instance.datadir.join("instance.json")).expect("persisted metadata");
        let metadata: InstanceMetadata = serde_json::from_str(&metadata).expect("metadata json");
        assert_eq!(metadata.status, InstanceStatus::Running);
        assert_eq!(metadata.fork_height, 203);
    }

    #[tokio::test]
    async fn recovered_forward_import_fast_path_rejects_tip_mismatch() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        let remote_dir = tempdir.path().join("remote");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::create_dir_all(&remote_dir).expect("remote dir");
        fs::write(state_dir.join("shadow-height"), "203").expect("height");

        let fake_cli = tempdir.path().join("dogecoin-cli");
        write_fake_loadblock_cli(&fake_cli, &state_dir, 205, &remote_dir, 203, Some(203));

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.dogecoin_cli_path = fake_cli;
        config.prepared_volume.base_height = Some(200);
        config.prepared_volume.max_forward_blocks = 10;
        let state = Arc::new(AppState::new(config));

        let id = Uuid::new_v4();
        let instance = recovered_prepared_instance(
            id,
            "already-forwarded-mismatch",
            state.config.data_root.join(id.to_string()),
            200,
            203,
            InstanceStatus::Starting,
        );
        state.instances.write().await.insert(id, instance);

        resume_prepared_forward_import(state.clone(), id, 203).await;

        let instance = state
            .instances
            .read()
            .await
            .get(&id)
            .cloned()
            .expect("instance");
        assert_eq!(instance.status, InstanceStatus::Failed);
        assert_eq!(instance.fork_height, 200);
        assert!(!remote_dir.join("shadowfork-forward.dat").exists());

        let metadata =
            fs::read_to_string(instance.datadir.join("instance.json")).expect("persisted metadata");
        let metadata: InstanceMetadata = serde_json::from_str(&metadata).expect("metadata json");
        assert_eq!(metadata.status, InstanceStatus::Failed);
        assert_eq!(metadata.fork_height, 200);
    }

    #[tokio::test]
    async fn recovered_forward_import_fast_path_rejects_stale_blockchaininfo_height() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        let remote_dir = tempdir.path().join("remote");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::create_dir_all(&remote_dir).expect("remote dir");
        fs::write(state_dir.join("shadow-height"), "203").expect("height");
        fs::write(state_dir.join("blockchaininfo-height"), "200").expect("chaininfo height");

        let fake_cli = tempdir.path().join("dogecoin-cli");
        write_fake_loadblock_cli(&fake_cli, &state_dir, 205, &remote_dir, 203, None);

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.dogecoin_cli_path = fake_cli;
        config.prepared_volume.base_height = Some(200);
        config.prepared_volume.max_forward_blocks = 10;
        let state = Arc::new(AppState::new(config));

        let id = Uuid::new_v4();
        let instance = recovered_prepared_instance(
            id,
            "already-forwarded-stale-chaininfo",
            state.config.data_root.join(id.to_string()),
            200,
            203,
            InstanceStatus::Starting,
        );
        state.instances.write().await.insert(id, instance);

        resume_prepared_forward_import(state.clone(), id, 203).await;

        let instance = state
            .instances
            .read()
            .await
            .get(&id)
            .cloned()
            .expect("instance");
        assert_eq!(instance.status, InstanceStatus::Failed);
        assert_eq!(instance.fork_height, 200);
        assert!(!remote_dir.join("shadowfork-forward.dat").exists());

        let metadata =
            fs::read_to_string(instance.datadir.join("instance.json")).expect("persisted metadata");
        let metadata: InstanceMetadata = serde_json::from_str(&metadata).expect("metadata json");
        assert_eq!(metadata.status, InstanceStatus::Failed);
        assert_eq!(metadata.fork_height, 200);
    }

    #[tokio::test]
    async fn recovered_forward_import_fails_closed_when_import_stalls_below_request() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.prepared_volume.base_height = Some(200);
        config.prepared_volume.max_forward_blocks = 10;
        let _source_server = configure_loadblock_forward_test_io(
            &mut config,
            tempdir.path(),
            &state_dir,
            203,
            201,
            201,
            203,
        )
        .await;
        let state = Arc::new(AppState::new(config));

        let id = Uuid::new_v4();
        let mut instance = test_instance(
            id,
            "stalled-forward",
            state.config.data_root.join(id.to_string()),
            SystemTime::now(),
        );
        instance.backend = InstanceBackend::PreparedVolume;
        instance.requested_fork_height = Some(203);
        instance.fork_height = 200;
        instance.status = InstanceStatus::Starting;
        instance.rpc_host = Some("svc.shadowfork.svc.cluster.local".to_string());
        instance.prepared_volume = Some(PreparedVolumeInstanceState {
            namespace: "shadowfork".to_string(),
            service_name: "svc".to_string(),
            pod_name: "pod".to_string(),
            pvc_name: "pvc".to_string(),
            pv_name: Some("pv".to_string()),
            volume_id: Some("vol-test".to_string()),
            availability_zone: Some("us-east-1f".to_string()),
            resource_scope: Some("scope-a".to_string()),
            base_height: Some(200),
        });
        state.instances.write().await.insert(id, instance.clone());

        resume_prepared_forward_import(state.clone(), id, 203).await;

        let instance = state
            .instances
            .read()
            .await
            .get(&id)
            .cloned()
            .expect("instance");
        assert_eq!(instance.status, InstanceStatus::Failed);
        assert_eq!(instance.fork_height, 200);
        assert_eq!(
            fs::read_to_string(state_dir.join("shadow-height"))
                .expect("read height")
                .trim(),
            "201"
        );

        let metadata =
            fs::read_to_string(instance.datadir.join("instance.json")).expect("persisted metadata");
        let metadata: InstanceMetadata = serde_json::from_str(&metadata).expect("metadata json");
        assert_eq!(metadata.status, InstanceStatus::Failed);
        assert_eq!(metadata.fork_height, 200);
    }
}
