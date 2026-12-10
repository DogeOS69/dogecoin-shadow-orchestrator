//! The background health monitor and prepared-volume health thresholds.

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use tracing::warn;
use uuid::Uuid;

use crate::config::InstanceBackend;
use crate::instance::state::AppState;
use crate::instance::{
    instance_age_secs, persist_instance_metadata, InstanceStatus, ShadowInstance,
};
use crate::prepared_volume::runtime::{
    apply_prepared_volume_runtime_status, recoverable_prepared_volume_status,
    try_spawn_prepared_forward_resume, PreparedVolumeHeightCheck, PreparedVolumeRuntimeStatus,
};
use crate::process::{reap_child, ChildState};

fn should_skip_prepared_volume_health_check(
    status: InstanceStatus,
    has_prepared_volume: bool,
    create_idle: bool,
) -> bool {
    // Cleanup intent can exist before the provisioner creates any resources.
    status == InstanceStatus::Starting && (!has_prepared_volume || !create_idle)
}

fn prepared_starting_age_exceeded(
    instance: &ShadowInstance,
    now: SystemTime,
    startup_timeout_secs: u64,
) -> bool {
    if instance.backend != InstanceBackend::PreparedVolume
        || instance.status != InstanceStatus::Starting
        || instance.prepared_volume.is_none()
    {
        return false;
    }
    let timeout_secs = startup_timeout_secs.saturating_mul(2).max(60);
    instance_age_secs(instance, now) > timeout_secs
}

fn prepared_runtime_status_defers_starting_timeout(status: &PreparedVolumeRuntimeStatus) -> bool {
    status.forward_import_target.is_some() || status.status == InstanceStatus::Running
}

fn prepared_volume_height_check_for_status(
    status: InstanceStatus,
    create_idle: bool,
) -> PreparedVolumeHeightCheck {
    match status {
        InstanceStatus::Running => PreparedVolumeHeightCheck::RunningOnly,
        InstanceStatus::Starting if create_idle => PreparedVolumeHeightCheck::RunningAndStarting,
        _ => PreparedVolumeHeightCheck::Skip,
    }
}

fn prepared_starting_timeout_should_fail(
    starting_age_exceeded: bool,
    runtime_status_can_continue: bool,
    resume_in_flight: bool,
) -> bool {
    starting_age_exceeded && !runtime_status_can_continue && !resume_in_flight
}

const PREPARED_VOLUME_HEALTH_FAILURE_THRESHOLD: u8 = 3;

fn apply_prepared_volume_health_failure(instance: &mut ShadowInstance, failures: u8) -> bool {
    if instance.status != InstanceStatus::Running
        || failures < PREPARED_VOLUME_HEALTH_FAILURE_THRESHOLD
    {
        return false;
    }
    instance.health_degraded = true;
    true
}

async fn record_prepared_volume_health_result(
    state: &AppState,
    instance_id: Uuid,
    health_failure: bool,
) -> u8 {
    let mut failures = state.prepared_health_failures.write().await;
    if !health_failure {
        failures.remove(&instance_id);
        return 0;
    }
    let count = failures
        .entry(instance_id)
        .and_modify(|count| {
            *count = count
                .saturating_add(1)
                .min(PREPARED_VOLUME_HEALTH_FAILURE_THRESHOLD);
        })
        .or_insert(1);
    *count
}

pub(crate) async fn health_monitor(state: Arc<AppState>) {
    let mut interval = tokio::time::interval(Duration::from_secs(30));
    loop {
        interval.tick().await;
        let instances: Vec<ShadowInstance> = {
            let lock = state.instances.read().await;
            lock.values()
                .filter(|inst| {
                    matches!(
                        inst.status,
                        InstanceStatus::Starting | InstanceStatus::Running | InstanceStatus::Warm
                    )
                })
                .cloned()
                .collect()
        };

        for instance in instances {
            match instance.backend {
                InstanceBackend::LocalCopy => {
                    let Some(pid) = instance.pid else {
                        continue;
                    };
                    if reap_child(pid) == ChildState::Exited {
                        warn!("Instance {} (pid {}) has died", instance.id, pid);
                        let mut lock = state.instances.write().await;
                        // Only if the instance still refers to this child: it may
                        // have been restarted (new child) since the snapshot.
                        if let Some(inst) =
                            lock.get_mut(&instance.id).filter(|i| i.pid == Some(pid))
                        {
                            inst.status = InstanceStatus::Failed;
                            inst.pid = None;
                        }
                    }
                }
                InstanceBackend::PreparedVolume => {
                    let create_idle = state.create_semaphore.available_permits()
                        >= state.config.max_concurrent_creates;
                    if should_skip_prepared_volume_health_check(
                        instance.status,
                        instance.prepared_volume.is_some(),
                        create_idle,
                    ) {
                        continue;
                    }

                    let height_check =
                        prepared_volume_height_check_for_status(instance.status, create_idle);

                    let status =
                        recoverable_prepared_volume_status(&state.config, &instance, height_check)
                            .await;
                    let resume_in_flight = state
                        .prepared_forward_resumes
                        .read()
                        .await
                        .contains(&instance.id);
                    let starting_age_exceeded = prepared_starting_age_exceeded(
                        &instance,
                        SystemTime::now(),
                        state.config.instance_startup_timeout_secs,
                    );
                    let runtime_status_can_continue = matches!(
                        &status,
                        Ok(Some(runtime_status))
                            if prepared_runtime_status_defers_starting_timeout(runtime_status)
                    );
                    if prepared_starting_timeout_should_fail(
                        starting_age_exceeded,
                        runtime_status_can_continue,
                        resume_in_flight || !create_idle,
                    ) {
                        warn!(
                            "Prepared-volume instance {} stayed Starting longer than the startup timeout budget; marking Failed",
                            instance.id
                        );
                        let to_persist = {
                            let mut lock = state.instances.write().await;
                            if let Some(inst) = lock.get_mut(&instance.id) {
                                inst.health_degraded = false;
                                inst.runtime_actual_height = None;
                                inst.status = InstanceStatus::Failed;
                                Some(inst.clone())
                            } else {
                                None
                            }
                        };
                        state
                            .prepared_health_failures
                            .write()
                            .await
                            .remove(&instance.id);
                        if let Some(inst) = to_persist {
                            if let Err(e) = persist_instance_metadata(&inst) {
                                warn!(
                                    "Failed to persist prepared-volume Starting timeout status for instance {}: {}",
                                    instance.id, e
                                );
                            }
                        }
                        continue;
                    }

                    let health_failure = status.is_err()
                        || matches!(&status, Ok(Some(runtime_status)) if runtime_status.health_failure);
                    let health_failure_count =
                        record_prepared_volume_health_result(&state, instance.id, health_failure)
                            .await;
                    let mut forward_import_target = None;
                    let mut to_persist = None;
                    {
                        let mut lock = state.instances.write().await;
                        let Some(inst) = lock.get_mut(&instance.id) else {
                            continue;
                        };
                        let before = (
                            inst.status,
                            inst.health_degraded,
                            inst.runtime_actual_height,
                        );
                        match status {
                            Ok(Some(runtime_status)) => {
                                forward_import_target =
                                    apply_prepared_volume_runtime_status(inst, runtime_status);
                                if apply_prepared_volume_health_failure(inst, health_failure_count)
                                {
                                    warn!(
                                        "Prepared-volume instance {} failed {} consecutive runtime height checks; keeping degraded and monitored",
                                        instance.id, health_failure_count
                                    );
                                    forward_import_target = None;
                                }
                            }
                            Ok(None) => {
                                warn!(
                                    "Prepared-volume instance {} no longer has a live pod/service",
                                    instance.id
                                );
                                inst.health_degraded = false;
                                inst.runtime_actual_height = None;
                                inst.status = InstanceStatus::Failed;
                            }
                            Err(e) => {
                                warn!(
                                    "Prepared-volume health check failed for instance {}: {}",
                                    instance.id, e
                                );
                                if apply_prepared_volume_health_failure(inst, health_failure_count)
                                {
                                    warn!(
                                        "Prepared-volume instance {} failed {} consecutive health checks; keeping degraded and monitored",
                                        instance.id, health_failure_count
                                    );
                                }
                            }
                        }
                        let after = (
                            inst.status,
                            inst.health_degraded,
                            inst.runtime_actual_height,
                        );
                        if before != after {
                            to_persist = Some(inst.clone());
                        }
                    }
                    if let Some(inst) = to_persist {
                        if let Err(e) = persist_instance_metadata(&inst) {
                            warn!(
                                "Failed to persist prepared-volume health status for instance {}: {}",
                                instance.id, e
                            );
                        }
                    }
                    if let Some(requested_height) = forward_import_target {
                        try_spawn_prepared_forward_resume(
                            state.clone(),
                            instance.id,
                            requested_height,
                        )
                        .await;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::time::{Duration, SystemTime};

    use uuid::Uuid;

    use crate::api::rpc_proxy::rpc_method_allowed_while_degraded;
    use crate::instance::lifecycle::instance_write_unavailable;
    use crate::instance::state::AppState;
    use crate::instance::{InstanceStatus, PreparedVolumeInstanceState};
    use crate::prepared_volume::runtime::{
        apply_prepared_volume_runtime_status, PreparedVolumeHeightCheck,
        PreparedVolumeRuntimeStatus,
    };
    use crate::test_support::{recovered_prepared_instance, test_config};

    #[test]
    fn prepared_runtime_status_defers_stale_starting_timeout_for_recovery_paths() {
        assert!(prepared_runtime_status_defers_starting_timeout(
            &PreparedVolumeRuntimeStatus::with_forward_import(200, 203)
        ));
        assert!(prepared_runtime_status_defers_starting_timeout(
            &PreparedVolumeRuntimeStatus::with_selected_height(InstanceStatus::Running, 203, 203)
        ));
        assert!(!prepared_runtime_status_defers_starting_timeout(
            &PreparedVolumeRuntimeStatus::new(InstanceStatus::Starting)
        ));
        assert!(!prepared_runtime_status_defers_starting_timeout(
            &PreparedVolumeRuntimeStatus::new(InstanceStatus::Failed)
        ));
    }

    #[test]
    fn prepared_volume_height_check_respects_create_semaphore_state() {
        assert_eq!(
            prepared_volume_height_check_for_status(InstanceStatus::Starting, false),
            PreparedVolumeHeightCheck::Skip
        );
        assert_eq!(
            prepared_volume_height_check_for_status(InstanceStatus::Starting, true),
            PreparedVolumeHeightCheck::RunningAndStarting
        );
        assert_eq!(
            prepared_volume_height_check_for_status(InstanceStatus::Running, false),
            PreparedVolumeHeightCheck::RunningOnly
        );
        assert_eq!(
            prepared_volume_height_check_for_status(InstanceStatus::Failed, true),
            PreparedVolumeHeightCheck::Skip
        );
    }

    #[test]
    fn prepared_starting_timeout_waits_for_active_forward_resume() {
        assert!(prepared_starting_timeout_should_fail(true, false, false));
        assert!(!prepared_starting_timeout_should_fail(true, true, false));
        assert!(!prepared_starting_timeout_should_fail(true, false, true));
        assert!(!prepared_starting_timeout_should_fail(false, false, false));
    }

    #[test]
    fn prepared_volume_health_monitor_defers_active_creates_even_with_cleanup_intent() {
        assert!(should_skip_prepared_volume_health_check(
            InstanceStatus::Starting,
            false,
            true
        ));
        assert!(!should_skip_prepared_volume_health_check(
            InstanceStatus::Starting,
            true,
            true
        ));
        assert!(!should_skip_prepared_volume_health_check(
            InstanceStatus::Running,
            false,
            false
        ));
        assert!(!should_skip_prepared_volume_health_check(
            InstanceStatus::Failed,
            false,
            false
        ));
        assert!(should_skip_prepared_volume_health_check(
            InstanceStatus::Starting,
            true,
            false
        ));
    }

    #[test]
    fn prepared_starting_age_exceeded_requires_prepared_state_and_age_budget() {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000);
        let mut instance = recovered_prepared_instance(
            Uuid::new_v4(),
            "old-starting",
            PathBuf::from("/tmp/old-starting"),
            200,
            203,
            InstanceStatus::Starting,
        );
        instance.created_at = now - Duration::from_secs(121);

        assert!(prepared_starting_age_exceeded(&instance, now, 60));

        instance.created_at = now - Duration::from_secs(120);
        assert!(!prepared_starting_age_exceeded(&instance, now, 60));

        instance.created_at = now - Duration::from_secs(121);
        instance.prepared_volume = None;
        assert!(!prepared_starting_age_exceeded(&instance, now, 60));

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
        instance.status = InstanceStatus::Running;
        assert!(!prepared_starting_age_exceeded(&instance, now, 60));
    }

    #[tokio::test]
    async fn repeated_runtime_rpc_failures_remain_monitored_and_recover() {
        let dir = tempfile::tempdir().unwrap();
        let state = AppState::new(test_config(dir.path().join("instances")));
        let mut instance = recovered_prepared_instance(
            Uuid::new_v4(),
            "transient-rpc",
            dir.path().join("fork"),
            200,
            200,
            InstanceStatus::Running,
        );
        // More failures than the threshold must not exclude this fork from the monitor.
        for attempt in 1..=10 {
            let count = record_prepared_volume_health_result(&state, instance.id, true).await;
            apply_prepared_volume_health_failure(&mut instance, count);
            assert_eq!(instance.status, InstanceStatus::Running);
            assert_eq!(instance.health_degraded, attempt >= 3);
        }
        assert_eq!(
            instance_write_unavailable(&instance).unwrap().1,
            "INSTANCE_DEGRADED"
        );
        assert!(rpc_method_allowed_while_degraded("getblockhash"));
        // The existing height/hash verifier supplies this successful observation.
        apply_prepared_volume_runtime_status(
            &mut instance,
            PreparedVolumeRuntimeStatus::with_selected_height(InstanceStatus::Running, 205, 200),
        );
        assert_eq!(
            record_prepared_volume_health_result(&state, instance.id, false).await,
            0
        );
        assert!(!instance.health_degraded);
        assert!(instance_write_unavailable(&instance).is_none());
    }

    #[tokio::test]
    async fn prepared_volume_health_failure_counter_escalates_and_resets() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state = AppState::new(test_config(tempdir.path().join("instances")));
        let id = Uuid::new_v4();

        assert_eq!(
            record_prepared_volume_health_result(&state, id, true).await,
            1
        );
        assert_eq!(
            record_prepared_volume_health_result(&state, id, true).await,
            2
        );
        assert_eq!(
            record_prepared_volume_health_result(&state, id, false).await,
            0
        );
        assert_eq!(
            record_prepared_volume_health_result(&state, id, true).await,
            1
        );
        assert_eq!(
            record_prepared_volume_health_result(&state, id, true).await,
            2
        );
        assert_eq!(
            record_prepared_volume_health_result(&state, id, true).await,
            PREPARED_VOLUME_HEALTH_FAILURE_THRESHOLD
        );
        assert_eq!(
            record_prepared_volume_health_result(&state, id, true).await,
            PREPARED_VOLUME_HEALTH_FAILURE_THRESHOLD
        );
    }
}
