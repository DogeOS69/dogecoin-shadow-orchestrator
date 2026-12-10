//! Creating a prepared-volume instance.

use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::json;
use tracing::{info, warn};

use crate::audit::{append_audit_event, instance_audit_json};
use crate::config::Config;
use crate::dogecoind::{generate_config, ForkFeatures, ForkHeightMode};
use crate::forward_import::build_forward_loadblock_file;
use crate::instance::state::AppState;
use crate::instance::{
    persist_instance_metadata, InstanceStatus, PreparedVolumeInstanceState, ShadowInstance,
};
use crate::prepared_volume::forward::{
    activate_prepared_startup_loadblock_import, advance_prepared_instance_to_requested_height,
    verify_prepared_blockchaininfo_height, verify_prepared_shadow_hash_matches_source,
};
use crate::prepared_volume::provisioner::{
    assign_prepared_volume_state, chain_subdir_for_network,
    cleanup_prepared_volume_instance_after_create_failure, parse_partial_prepared_volume_state,
    prepared_forward_delta_error, prepared_volume_create_args, prepared_volume_fallback_state,
    prepared_volume_runtime_start_height, prepared_volume_state_file_path,
    read_prepared_volume_state_file, redacted_provisioner_args, run_provisioner_command,
    PreparedVolumeCreateOptions, PreparedVolumeCreateResponse, PREPARED_CREATE_UNCERTAIN,
};
use crate::rpc::{call_rpc, query_testnet_rpc, wait_for_rpc};
use crate::source::{flush_source_before_copy_if_enabled, normalized_requested_fork_height};

pub(crate) async fn setup_instance_prepared_volume(
    state: Option<&Arc<AppState>>,
    config: &Config,
    instance: &mut ShadowInstance,
    datadir: &PathBuf,
    fork_height_mode: ForkHeightMode,
    startup_timeout: Duration,
    features: ForkFeatures,
) -> Result<u64, (String, &'static str)> {
    let setup_start = Instant::now();
    let requested_height = match fork_height_mode {
        ForkHeightMode::Requested => instance
            .requested_fork_height
            .or_else(|| normalized_requested_fork_height(Some(instance.fork_height))),
        ForkHeightMode::AutoDetect => None,
    };
    let snapshot_id = config.prepared_volume.snapshot_id.clone().ok_or_else(|| {
        (
            "PREPARED_VOLUME_SNAPSHOT_ID is required for prepared_volume backend".to_string(),
            "INTERNAL_ERROR",
        )
    })?;
    let availability_zone = config
        .prepared_volume
        .availability_zone
        .clone()
        .ok_or_else(|| {
            (
                "PREPARED_VOLUME_AVAILABILITY_ZONE is required for prepared_volume backend"
                    .to_string(),
                "INTERNAL_ERROR",
            )
        })?;
    let chain_subdir = chain_subdir_for_network(&config.network)?;

    std::fs::create_dir_all(datadir)
        .map_err(|e| (format!("Failed to create datadir: {}", e), "INTERNAL_ERROR"))?;
    generate_config(instance, config, features).map_err(|e| {
        (
            format!("Failed to generate local debug config: {}", e),
            "INTERNAL_ERROR",
        )
    })?;
    let fallback_state = prepared_volume_fallback_state(config, instance, &availability_zone);
    assign_prepared_volume_state(instance, fallback_state);
    if let Some(state) = state {
        {
            let mut instances = state.instances.write().await;
            if let Some(tracked) = instances.get_mut(&instance.id) {
                tracked.rpc_host = instance.rpc_host.clone();
                tracked.rpc_user = instance.rpc_user.clone();
                tracked.rpc_password = instance.rpc_password.clone();
                tracked.prepared_volume = instance.prepared_volume.clone();
                tracked.status = instance.status;
            } else {
                return Err((
                    "Instance was deleted before prepared-volume provisioning".to_string(),
                    "CREATION_ABORTED",
                ));
            }
        }
        if let Err(e) = persist_instance_metadata(instance) {
            return Err((
                format!(
                    "Failed to persist prepared-volume intent metadata for instance {} before provisioning resources: {}",
                    instance.id, e
                ),
                "INTERNAL_ERROR",
            ));
        }
        append_audit_event(
            config,
            json!({
                "event": "prepared_create_intent_persisted",
                "instance": instance_audit_json(instance),
                "state_file": prepared_volume_state_file_path(instance),
            }),
        );
    }

    let startup_forward_base_height = match (requested_height, config.prepared_volume.base_height) {
        (Some(requested), Some(base)) if base > 0 && requested > base => Some(base),
        _ => None,
    };
    let startup_forward_loadblock_path = if let (Some(requested), Some(base)) =
        (requested_height, startup_forward_base_height)
    {
        let source_height_str = query_testnet_rpc(config, "getblockcount", &[])
            .await
            .map_err(|e| {
                (
                    format!(
                        "Source node unreachable while preparing forward loadblock file: {}",
                        e
                    ),
                    "BOOTSTRAP_FAILED",
                )
            })?;
        let source_height = source_height_str.trim().parse::<u64>().map_err(|e| {
            (
                format!(
                    "Failed to parse source RPC height '{}': {}",
                    source_height_str.trim(),
                    e
                ),
                "BOOTSTRAP_FAILED",
            )
        })?;
        if source_height < requested {
            return Err((
                    format!(
                        "Requested fork_height {} is ahead of source RPC height {}. Retry with a height <= {}.",
                        requested, source_height, source_height
                    ),
                    "FORK_HEIGHT_AHEAD_OF_SOURCE",
                ));
        }
        if let Some((code, error)) = prepared_forward_delta_error(
            requested,
            base,
            config.prepared_volume.max_forward_blocks,
            Some(source_height),
        ) {
            return Err((error, code));
        }

        flush_source_before_copy_if_enabled(config, features, instance.id, setup_start).await;

        let local_forward_path =
            datadir.join(format!("startup-forward-{}-{}.dat", base + 1, requested));
        let build_start = Instant::now();
        let bytes = build_forward_loadblock_file(
            config,
            base + 1,
            requested,
            local_forward_path.clone(),
            startup_timeout,
        )
        .await?;
        info!(
            "Prepared-volume startup forward loadblock file built: instance={} path={} bytes={} elapsed_s={:.1}",
            instance.id,
            local_forward_path.display(),
            bytes,
            build_start.elapsed().as_secs_f64()
        );
        Some(local_forward_path)
    } else {
        None
    };

    let args = prepared_volume_create_args(
        config,
        instance,
        features,
        PreparedVolumeCreateOptions {
            snapshot_id: &snapshot_id,
            availability_zone: &availability_zone,
            chain_subdir,
            forward_loadblock_path: startup_forward_loadblock_path.as_deref(),
            state_file_path: &prepared_volume_state_file_path(instance),
            expected_base_height: startup_forward_base_height,
        },
    );

    info!(
        "Prepared-volume create started: instance={} fork_height={} image={}",
        instance.id, instance.fork_height, config.prepared_volume.image
    );
    append_audit_event(
        config,
        json!({
            "event": "prepared_provisioner_create_started",
            "instance": instance_audit_json(instance),
            "provisioner": config.prepared_volume.provisioner,
            "args": redacted_provisioner_args(&args),
        }),
    );
    let provisioner_result = run_provisioner_command(
        &config.prepared_volume.provisioner,
        &args,
        Some(&instance.rpc_password),
        Duration::from_secs(1800),
    )
    .await;
    if let Some(path) = &startup_forward_loadblock_path {
        match tokio::fs::remove_file(path).await {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => warn!(
                "Failed to remove local startup forward loadblock file {}: {}",
                path.display(),
                e
            ),
        }
    }
    let stdout = match provisioner_result {
        Ok(stdout) => stdout,
        Err(e) => {
            let partial_state = parse_partial_prepared_volume_state(&e)
                .or_else(|| read_prepared_volume_state_file(instance))
                .unwrap_or_else(|| {
                    prepared_volume_fallback_state(config, instance, &availability_zone)
                });
            let code = if partial_state.volume_id.is_some() {
                "BOOTSTRAP_FAILED"
            } else {
                PREPARED_CREATE_UNCERTAIN
            };
            assign_prepared_volume_state(instance, partial_state);
            append_audit_event(
                config,
                json!({
                    "event": "prepared_provisioner_create_failed",
                    "instance": instance_audit_json(instance),
                    "code": code,
                    "error": e.to_string(),
                }),
            );
            return Err((format!("Prepared-volume provision failed: {}", e), code));
        }
    };

    let created: PreparedVolumeCreateResponse = match serde_json::from_str(&stdout) {
        Ok(created) => created,
        Err(e) => {
            let fallback = read_prepared_volume_state_file(instance).unwrap_or_else(|| {
                prepared_volume_fallback_state(config, instance, &availability_zone)
            });
            assign_prepared_volume_state(instance, fallback);
            append_audit_event(
                config,
                json!({
                    "event": "prepared_provisioner_create_parse_failed",
                    "instance": instance_audit_json(instance),
                    "error": e.to_string(),
                }),
            );
            return Err((
                format!("failed to parse provisioner JSON output: {}", e),
                "BOOTSTRAP_FAILED",
            ));
        }
    };
    if let Some(expected_base_height) = startup_forward_base_height {
        if created.base_height != Some(expected_base_height) {
            let fallback = PreparedVolumeInstanceState {
                namespace: created.namespace,
                service_name: created.service_name,
                pod_name: created.pod_name,
                pvc_name: created.pvc_name,
                pv_name: created.pv_name,
                volume_id: created.volume_id,
                availability_zone: created.availability_zone,
                resource_scope: created.resource_scope,
                base_height: created.base_height,
            };
            assign_prepared_volume_state(instance, fallback);
            cleanup_prepared_volume_instance_after_create_failure(
                config,
                instance,
                "prepared-base-height-mismatch",
            )
            .await;
            return Err((
                format!(
                    "Prepared-volume snapshot base height {:?} did not match configured PREPARED_VOLUME_BASE_HEIGHT={}; refusing to import prebuilt forward range",
                    instance
                        .prepared_volume
                        .as_ref()
                        .and_then(|prepared| prepared.base_height),
                    expected_base_height
                ),
                "PREPARED_BASE_HEIGHT_MISMATCH",
            ));
        }
    }

    let prepared_state = PreparedVolumeInstanceState {
        namespace: created.namespace,
        service_name: created.service_name,
        pod_name: created.pod_name,
        pvc_name: created.pvc_name,
        pv_name: created.pv_name,
        volume_id: created.volume_id,
        availability_zone: created.availability_zone,
        resource_scope: created.resource_scope,
        base_height: created.base_height,
    };
    let base_height = prepared_state.base_height;
    let runtime_start_height =
        prepared_volume_runtime_start_height(instance.fork_height, requested_height, base_height);

    instance.rpc_host = Some(created.rpc_host.clone());
    instance.prepared_volume = Some(prepared_state);
    append_audit_event(
        config,
        json!({
            "event": "prepared_provisioner_create_succeeded",
            "instance": instance_audit_json(instance),
        }),
    );

    if let Some(state) = state {
        let mut instances = state.instances.write().await;
        if let Some(tracked) = instances.get_mut(&instance.id) {
            tracked.requested_fork_height = instance.requested_fork_height;
            tracked.fork_height = runtime_start_height;
            tracked.rpc_host = instance.rpc_host.clone();
            tracked.rpc_user = instance.rpc_user.clone();
            tracked.rpc_password = instance.rpc_password.clone();
            tracked.prepared_volume = instance.prepared_volume.clone();
            tracked.status = instance.status;
        } else {
            return Err((
                "Instance was deleted during prepared-volume provisioning".to_string(),
                "CREATION_ABORTED",
            ));
        }
        drop(instances);

        let mut metadata_instance = instance.clone();
        metadata_instance.fork_height = runtime_start_height;
        metadata_instance.status = InstanceStatus::Starting;
        if let Err(e) = persist_instance_metadata(&metadata_instance) {
            return Err((
                format!(
                    "Failed to persist prepared-volume metadata for instance {} after provisioning resources: {}",
                    instance.id, e
                ),
                "BOOTSTRAP_FAILED",
            ));
        }
    }

    if fork_height_mode == ForkHeightMode::AutoDetect
        && instance.fork_height == 0
        && base_height.unwrap_or(0) == 0
    {
        cleanup_prepared_volume_instance_after_create_failure(
            config,
            instance,
            "prepared-base-height-missing",
        )
        .await;
        return Err((
            "Prepared-volume auto-height requires shadowfork-base.json to contain a nonzero height; pass fork_height explicitly or rebuild the prepared snapshot with height metadata.".to_string(),
            "PREPARED_BASE_HEIGHT_MISSING",
        ));
    }

    if let Err(e) = wait_for_rpc(config, instance, startup_timeout).await {
        cleanup_prepared_volume_instance_after_create_failure(config, instance, "rpc-timeout")
            .await;
        return Err((
            format!("dogecoind RPC did not become responsive: {}", e),
            "RPC_TIMEOUT",
        ));
    }

    let mut height = None;
    if let Some(requested) = requested_height {
        if startup_forward_loadblock_path.is_some() {
            let startup_import_timeout = startup_timeout;
            info!(
                "Waiting for prepared-volume startup loadblock import activation: instance={} requested_height={} timeout_s={}",
                instance.id,
                requested,
                startup_import_timeout.as_secs()
            );
            match activate_prepared_startup_loadblock_import(
                config,
                instance,
                requested,
                startup_import_timeout,
            )
            .await
            {
                Ok(()) => {
                    height = Some(requested);
                    info!(
                        "Prepared-volume startup loadblock import activated requested height: instance={} height={}",
                        instance.id, requested
                    );
                }
                Err(err) => {
                    cleanup_prepared_volume_instance_after_create_failure(
                        config,
                        instance,
                        "startup-forward-loadblock-activation-failed",
                    )
                    .await;
                    return Err(err);
                }
            }
        }
    }

    let mut height = match height {
        Some(height) => height,
        None => {
            let height_str = call_rpc(config, instance, "getblockcount", &[])
                .await
                .map_err(|e| {
                    (
                        format!("Failed to query block count: {}", e),
                        "BOOTSTRAP_FAILED",
                    )
                })?;
            height_str.trim().parse::<u64>().map_err(|e| {
                (
                    format!(
                        "Failed to parse prepared block count '{}': {}",
                        height_str.trim(),
                        e
                    ),
                    "BOOTSTRAP_FAILED",
                )
            })?
        }
    };
    if height == 0 {
        cleanup_prepared_volume_instance_after_create_failure(config, instance, "height-zero")
            .await;
        return Err((
            "Prepared-volume started but reported height 0".to_string(),
            "BOOTSTRAP_FAILED",
        ));
    }

    if let Some(requested) = requested_height {
        if height < requested {
            match advance_prepared_instance_to_requested_height(
                config,
                instance,
                height,
                requested,
                startup_timeout,
                features,
            )
            .await
            {
                Ok(advanced_height) => {
                    height = advanced_height;
                }
                Err(err) => {
                    cleanup_prepared_volume_instance_after_create_failure(
                        config,
                        instance,
                        "forward-import",
                    )
                    .await;
                    return Err(err);
                }
            }
        }
        if height > requested {
            let clamped_to_prepared_base = base_height
                .map(|base| base > requested && height == base)
                .unwrap_or(false);
            if clamped_to_prepared_base {
                info!(
                    "Prepared-volume clamped requested fork_height {} to prepared base height {} for instance {}",
                    requested, height, instance.id
                );
                instance.fork_height = height;
                generate_config(instance, config, features).map_err(|e| {
                    (
                        format!(
                            "Failed to refresh local debug config after prepared-volume clamp: {}",
                            e
                        ),
                        "INTERNAL_ERROR",
                    )
                })?;
            } else {
                cleanup_prepared_volume_instance_after_create_failure(
                    config,
                    instance,
                    "height-mismatch",
                )
                .await;
                return Err((
                    format!(
                        "Prepared-volume node reported height {} for requested fork_height {} and prepared base height {:?}. Expected the requested height or a clamp to the prepared base.",
                        height, requested, base_height
                    ),
                    "ROLLBACK_FAILED",
                ));
            }
        }
    }

    if fork_height_mode == ForkHeightMode::AutoDetect {
        instance.fork_height = height;
        generate_config(instance, config, features).map_err(|e| {
            (
                format!("Failed to refresh local debug config: {}", e),
                "INTERNAL_ERROR",
            )
        })?;
    }
    instance.fork_height = height;

    if startup_forward_base_height.is_some() {
        verify_prepared_shadow_hash_matches_source(
            config,
            instance,
            height,
            "prepared-volume create",
        )
        .await?;
    }
    verify_prepared_blockchaininfo_height(
        config,
        instance,
        height,
        "prepared-volume create",
        startup_timeout,
    )
    .await?;

    info!(
        "Prepared-volume create complete: instance={} height={} total_s={:.1}",
        instance.id,
        height,
        setup_start.elapsed().as_secs_f64()
    );
    Ok(height)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::sync::Arc;
    use std::time::{Duration, SystemTime};

    use axum::extract::State;
    use axum::http::StatusCode;
    use axum::Json;
    use uuid::Uuid;

    use crate::api::types::CreateInstanceRequest;
    use crate::config::InstanceBackend;
    use crate::dogecoind::{ForkFeatures, ForkHeightMode};
    use crate::instance::lifecycle::create_instance;
    use crate::instance::state::AppState;
    use crate::instance::{InstanceMetadata, InstanceStatus};
    use crate::prepared_volume::provisioner::PREPARED_FORWARD_DELTA_TOO_LARGE;
    use crate::test_support::{
        configure_loadblock_forward_test_io, configure_loadblock_forward_test_io_with_divergence,
        test_config, test_instance, write_executable, write_fake_loadblock_cli,
        write_fake_source_unavailable_cli,
    };

    #[tokio::test]
    async fn prepared_volume_parse_failure_records_fallback_cleanup_state() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let provisioner = tempdir.path().join("invalid-json-provisioner.sh");
        fs::write(&provisioner, "#!/usr/bin/env bash\nprintf 'not-json\\n'\n")
            .expect("write provisioner");
        let mut permissions = fs::metadata(&provisioner).expect("metadata").permissions();
        use std::os::unix::fs::PermissionsExt;
        permissions.set_mode(0o755);
        fs::set_permissions(&provisioner, permissions).expect("chmod");

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.prepared_volume.provisioner = provisioner;
        config.prepared_volume.namespace = "shadowfork".to_string();
        config.prepared_volume.resource_scope = "scope-a".to_string();
        config.prepared_volume.snapshot_id = Some("snap-123".to_string());
        config.prepared_volume.availability_zone = Some("us-east-1f".to_string());
        config.prepared_volume.image = "dogecoin:test".to_string();

        let id = Uuid::parse_str("12345678-90ab-cdef-1234-567890abcdef").expect("uuid");
        let mut instance = test_instance(
            id,
            "parse failure",
            tempdir.path().join("instances").join(id.to_string()),
            SystemTime::now(),
        );
        instance.backend = InstanceBackend::PreparedVolume;
        instance.status = InstanceStatus::Starting;

        let err = setup_instance_prepared_volume(
            None,
            &config,
            &mut instance,
            &tempdir.path().join("instances").join(id.to_string()),
            ForkHeightMode::Requested,
            Duration::from_secs(config.instance_startup_timeout_secs),
            ForkFeatures::default(),
        )
        .await
        .expect_err("invalid provisioner JSON should fail");

        assert_eq!(err.1, "BOOTSTRAP_FAILED");
        let prepared = instance.prepared_volume.as_ref().expect("fallback state");
        assert_eq!(prepared.namespace, "shadowfork");
        assert_eq!(prepared.service_name, "sf-12345678-parse-failure-svc");
        assert_eq!(prepared.pvc_name, "sf-12345678-parse-failure-pvc");
        assert_eq!(prepared.volume_id, None);
        assert_eq!(prepared.resource_scope.as_deref(), Some("scope-a"));
        assert_eq!(prepared.availability_zone.as_deref(), Some("us-east-1f"));
    }

    #[tokio::test]
    async fn create_higher_prepared_request_forward_imports_from_base() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");

        let provisioner = tempdir.path().join("prepared-provisioner.sh");
        write_executable(
            &provisioner,
            r#"#!/usr/bin/env bash
set -euo pipefail
if [[ "${1:-}" == "create" ]]; then
  printf '%s\n' '{"namespace":"shadowfork","service_name":"svc","pod_name":"pod","pvc_name":"pvc","pv_name":"pv","volume_id":"vol-test","availability_zone":"us-east-1f","resource_scope":"scope-a","rpc_host":"svc.shadowfork.svc.cluster.local","base_height":200}'
  exit 0
elif [[ "${1:-}" == "delete" ]]; then
  exit 0
else
  exit 64
fi
"#,
        );
        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.prepared_volume.provisioner = provisioner;
        config.prepared_volume.namespace = "shadowfork".to_string();
        config.prepared_volume.resource_scope = "scope-a".to_string();
        config.prepared_volume.snapshot_id = Some("snap-123".to_string());
        config.prepared_volume.availability_zone = Some("us-east-1f".to_string());
        config.prepared_volume.image = "dogecoin:test".to_string();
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

        let response = create_instance(
            State(state.clone()),
            Json(CreateInstanceRequest {
                name: "forward-prepared".to_string(),
                fork_height: Some(203),
                use_reflinks: None,
                startup_timeout_secs: None,
                disabled_features: None,
            }),
        )
        .await
        .expect("higher requested height should forward import");

        let info = response.0.instance;
        assert_eq!(info.requested_fork_height, Some(203));
        assert_eq!(info.fork_height, 203);
        assert_eq!(info.prepared_base_height, Some(200));
        assert_eq!(info.forward_imported_blocks, Some(3));
        assert!(!info.clamped_to_prepared_base);
        assert_eq!(
            fs::read_to_string(state_dir.join("shadow-height"))
                .expect("read height")
                .trim(),
            "203"
        );
        let metadata_path = state
            .config
            .data_root
            .join(info.id.to_string())
            .join("instance.json");
        let metadata = fs::read_to_string(metadata_path).expect("persisted metadata");
        let metadata: InstanceMetadata = serde_json::from_str(&metadata).expect("metadata json");
        assert_eq!(metadata.requested_fork_height, Some(203));
        assert_eq!(
            metadata
                .prepared_volume
                .as_ref()
                .and_then(|prepared| prepared.base_height),
            Some(200)
        );
        assert_eq!(state.instances.read().await.len(), 1);
    }

    #[tokio::test]
    async fn create_lower_prepared_request_clamps_to_base() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");

        let provisioner = tempdir.path().join("prepared-provisioner.sh");
        write_executable(
            &provisioner,
            r#"#!/usr/bin/env bash
set -euo pipefail
if [[ "${1:-}" == "create" ]]; then
  printf '%s\n' '{"namespace":"shadowfork","service_name":"svc","pod_name":"pod","pvc_name":"pvc","pv_name":"pv","volume_id":"vol-test","availability_zone":"us-east-1f","resource_scope":"scope-a","rpc_host":"svc.shadowfork.svc.cluster.local","base_height":200}'
  exit 0
elif [[ "${1:-}" == "delete" ]]; then
  exit 0
else
  exit 64
fi
"#,
        );

        let fake_cli = tempdir.path().join("dogecoin-cli");
        let remote_dir = tempdir.path().join("remote");
        fs::create_dir_all(&remote_dir).expect("remote dir");
        write_fake_loadblock_cli(&fake_cli, &state_dir, 205, &remote_dir, 200, None);

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.dogecoin_cli_path = fake_cli;
        config.prepared_volume.provisioner = provisioner;
        config.prepared_volume.namespace = "shadowfork".to_string();
        config.prepared_volume.resource_scope = "scope-a".to_string();
        config.prepared_volume.snapshot_id = Some("snap-123".to_string());
        config.prepared_volume.availability_zone = Some("us-east-1f".to_string());
        config.prepared_volume.image = "dogecoin:test".to_string();
        config.prepared_volume.base_height = Some(200);
        config.prepared_volume.max_forward_blocks = 10;
        let state = Arc::new(AppState::new(config));

        let response = create_instance(
            State(state.clone()),
            Json(CreateInstanceRequest {
                name: "clamped-prepared".to_string(),
                fork_height: Some(199),
                use_reflinks: None,
                startup_timeout_secs: None,
                disabled_features: None,
            }),
        )
        .await
        .expect("below-base request should clamp to prepared base");

        let info = response.0.instance;
        assert_eq!(info.requested_fork_height, Some(199));
        assert_eq!(info.fork_height, 200);
        assert_eq!(info.prepared_base_height, Some(200));
        assert_eq!(info.forward_imported_blocks, None);
        assert!(info.clamped_to_prepared_base);
        let conf = fs::read_to_string(
            state
                .config
                .data_root
                .join(info.id.to_string())
                .join("dogecoin.conf"),
        )
        .expect("dogecoin.conf");
        assert!(conf.lines().any(|line| line == "shadowfork=1"));
        assert!(conf.lines().any(|line| line == "shadowforkheight=200"));
        assert!(
            !remote_dir.join("shadowfork-forward.dat").exists(),
            "below-base clamp must not run forward loadblock import"
        );
        assert_eq!(state.instances.read().await.len(), 1);
    }

    #[tokio::test]
    async fn create_clamped_prepared_request_skips_source_tip_verification() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");
        let cleanup_marker = tempdir.path().join("deleted");

        let provisioner = tempdir.path().join("prepared-provisioner.sh");
        write_executable(
            &provisioner,
            &format!(
                r#"#!/usr/bin/env bash
set -euo pipefail
if [[ "${{1:-}}" == "create" ]]; then
  printf '%s\n' '{{"namespace":"shadowfork","service_name":"svc","pod_name":"pod","pvc_name":"pvc","pv_name":"pv","volume_id":"vol-test","availability_zone":"us-east-1f","resource_scope":"scope-a","rpc_host":"svc.shadowfork.svc.cluster.local","base_height":200}}'
  exit 0
elif [[ "${{1:-}}" == "delete" ]]; then
  printf deleted >"{cleanup_marker}"
  exit 0
else
  exit 64
fi
"#,
                cleanup_marker = cleanup_marker.display(),
            ),
        );

        let fake_cli = tempdir.path().join("dogecoin-cli");
        let remote_dir = tempdir.path().join("remote");
        fs::create_dir_all(&remote_dir).expect("remote dir");
        write_fake_loadblock_cli(&fake_cli, &state_dir, 205, &remote_dir, 200, Some(200));

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.dogecoin_cli_path = fake_cli;
        config.prepared_volume.provisioner = provisioner;
        config.prepared_volume.namespace = "shadowfork".to_string();
        config.prepared_volume.resource_scope = "scope-a".to_string();
        config.prepared_volume.snapshot_id = Some("snap-123".to_string());
        config.prepared_volume.availability_zone = Some("us-east-1f".to_string());
        config.prepared_volume.image = "dogecoin:test".to_string();
        config.prepared_volume.base_height = Some(200);
        config.prepared_volume.max_forward_blocks = 10;
        let state = Arc::new(AppState::new(config));

        let response = create_instance(
            State(state.clone()),
            Json(CreateInstanceRequest {
                name: "clamped-tip-mismatch".to_string(),
                fork_height: Some(199),
                use_reflinks: None,
                startup_timeout_secs: None,
                disabled_features: None,
            }),
        )
        .await
        .expect("below-base clamp should not require source hash verification");

        let info = response.0.instance;
        assert_eq!(info.requested_fork_height, Some(199));
        assert_eq!(info.fork_height, 200);
        assert_eq!(info.prepared_base_height, Some(200));
        assert!(info.clamped_to_prepared_base);
        assert!(!cleanup_marker.exists());
        assert_eq!(state.instances.read().await.len(), 1);
        assert!(!remote_dir.join("shadowfork-forward.dat").exists());
    }

    #[tokio::test]
    async fn create_exact_prepared_request_succeeds_when_source_hash_unavailable() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");
        let cleanup_marker = tempdir.path().join("deleted");

        let provisioner = tempdir.path().join("prepared-provisioner.sh");
        write_executable(
            &provisioner,
            &format!(
                r#"#!/usr/bin/env bash
set -euo pipefail
if [[ "${{1:-}}" == "create" ]]; then
  printf '%s\n' '{{"namespace":"shadowfork","service_name":"svc","pod_name":"pod","pvc_name":"pvc","pv_name":"pv","volume_id":"vol-test","availability_zone":"us-east-1f","resource_scope":"scope-a","rpc_host":"svc.shadowfork.svc.cluster.local","base_height":200}}'
  exit 0
elif [[ "${{1:-}}" == "delete" ]]; then
  printf deleted >"{cleanup_marker}"
  exit 0
else
  exit 64
fi
"#,
                cleanup_marker = cleanup_marker.display(),
            ),
        );

        let fake_cli = tempdir.path().join("dogecoin-cli");
        write_fake_source_unavailable_cli(&fake_cli, &state_dir);

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.dogecoin_cli_path = fake_cli;
        config.prepared_volume.provisioner = provisioner;
        config.prepared_volume.namespace = "shadowfork".to_string();
        config.prepared_volume.resource_scope = "scope-a".to_string();
        config.prepared_volume.snapshot_id = Some("snap-123".to_string());
        config.prepared_volume.availability_zone = Some("us-east-1f".to_string());
        config.prepared_volume.image = "dogecoin:test".to_string();
        config.prepared_volume.base_height = Some(200);
        config.prepared_volume.max_forward_blocks = 10;
        let state = Arc::new(AppState::new(config));

        let response = create_instance(
            State(state.clone()),
            Json(CreateInstanceRequest {
                name: "exact-source-unavailable".to_string(),
                fork_height: Some(200),
                use_reflinks: None,
                startup_timeout_secs: None,
                disabled_features: None,
            }),
        )
        .await
        .expect("exact-base request should not require source hash verification");

        let info = response.0.instance;
        assert_eq!(info.requested_fork_height, Some(200));
        assert_eq!(info.fork_height, 200);
        assert_eq!(info.prepared_base_height, Some(200));
        assert_eq!(info.forward_imported_blocks, None);
        assert!(!info.clamped_to_prepared_base);
        assert!(!cleanup_marker.exists());
        assert_eq!(state.instances.read().await.len(), 1);
    }

    #[tokio::test]
    async fn create_prepared_request_rejects_unexpected_height_overshoot() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");
        let cleanup_marker = tempdir.path().join("deleted");

        let provisioner = tempdir.path().join("prepared-provisioner.sh");
        write_executable(
            &provisioner,
            &format!(
                r#"#!/usr/bin/env bash
set -euo pipefail
if [[ "${{1:-}}" == "create" ]]; then
  printf '%s\n' '{{"namespace":"shadowfork","service_name":"svc","pod_name":"pod","pvc_name":"pvc","pv_name":"pv","volume_id":"vol-test","availability_zone":"us-east-1f","resource_scope":"scope-a","rpc_host":"svc.shadowfork.svc.cluster.local","base_height":198}}'
  exit 0
elif [[ "${{1:-}}" == "delete" ]]; then
  printf deleted >"{cleanup_marker}"
  exit 0
else
  exit 64
fi
"#,
                cleanup_marker = cleanup_marker.display(),
            ),
        );

        let fake_cli = tempdir.path().join("dogecoin-cli");
        let remote_dir = tempdir.path().join("remote");
        fs::create_dir_all(&remote_dir).expect("remote dir");
        write_fake_loadblock_cli(&fake_cli, &state_dir, 205, &remote_dir, 200, None);

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.dogecoin_cli_path = fake_cli;
        config.prepared_volume.provisioner = provisioner;
        config.prepared_volume.namespace = "shadowfork".to_string();
        config.prepared_volume.resource_scope = "scope-a".to_string();
        config.prepared_volume.snapshot_id = Some("snap-123".to_string());
        config.prepared_volume.availability_zone = Some("us-east-1f".to_string());
        config.prepared_volume.image = "dogecoin:test".to_string();
        config.prepared_volume.base_height = None;
        config.prepared_volume.max_forward_blocks = 10;
        let state = Arc::new(AppState::new(config));

        let (status, Json(error)) = create_instance(
            State(state.clone()),
            Json(CreateInstanceRequest {
                name: "overshot-prepared".to_string(),
                fork_height: Some(199),
                use_reflinks: None,
                startup_timeout_secs: None,
                disabled_features: None,
            }),
        )
        .await
        .expect_err("unexpected overshoot should fail create");

        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(error.code, "ROLLBACK_FAILED");
        assert!(error.error.contains("node reported height 200"));
        assert!(cleanup_marker.exists());
        assert!(state.instances.read().await.is_empty());
    }

    #[tokio::test]
    async fn create_prepared_request_cleans_up_when_initial_metadata_persist_fails() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let data_root = tempdir.path().join("instances");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");
        let cleanup_marker = tempdir.path().join("deleted");

        let provisioner = tempdir.path().join("prepared-provisioner.sh");
        write_executable(
            &provisioner,
            &format!(
                r#"#!/usr/bin/env bash
set -euo pipefail
if [[ "${{1:-}}" == "create" ]]; then
  for dir in "{data_root}"/*; do
    [[ -d "$dir" ]] || continue
    # Replace the intent metadata file with a directory so the next
    # atomic rename onto instance.json fails.
    rm -f "$dir/instance.json"
    mkdir -p "$dir/instance.json"
  done
  printf '%s\n' '{{"namespace":"shadowfork","service_name":"svc","pod_name":"pod","pvc_name":"pvc","pv_name":"pv","volume_id":"vol-test","availability_zone":"us-east-1f","resource_scope":"scope-a","rpc_host":"svc.shadowfork.svc.cluster.local","base_height":200}}'
  exit 0
elif [[ "${{1:-}}" == "delete" ]]; then
  printf deleted >"{cleanup_marker}"
  exit 0
else
  exit 64
fi
"#,
                data_root = data_root.display(),
                cleanup_marker = cleanup_marker.display(),
            ),
        );

        let fake_cli = tempdir.path().join("dogecoin-cli");
        let remote_dir = tempdir.path().join("remote");
        fs::create_dir_all(&remote_dir).expect("remote dir");
        write_fake_loadblock_cli(&fake_cli, &state_dir, 205, &remote_dir, 200, None);

        let mut config = test_config(data_root);
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.dogecoin_cli_path = fake_cli;
        config.prepared_volume.provisioner = provisioner;
        config.prepared_volume.namespace = "shadowfork".to_string();
        config.prepared_volume.resource_scope = "scope-a".to_string();
        config.prepared_volume.snapshot_id = Some("snap-123".to_string());
        config.prepared_volume.availability_zone = Some("us-east-1f".to_string());
        config.prepared_volume.image = "dogecoin:test".to_string();
        config.prepared_volume.base_height = Some(200);
        config.prepared_volume.max_forward_blocks = 10;
        let state = Arc::new(AppState::new(config));

        let (status, Json(error)) = create_instance(
            State(state.clone()),
            Json(CreateInstanceRequest {
                name: "metadata-persist-fails".to_string(),
                fork_height: Some(200),
                use_reflinks: None,
                startup_timeout_secs: None,
                disabled_features: None,
            }),
        )
        .await
        .expect_err("metadata persist failure should fail create");

        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(error.code, "BOOTSTRAP_FAILED");
        assert!(error
            .error
            .contains("Failed to persist prepared-volume metadata"));
        assert!(cleanup_marker.exists());
        assert!(state.instances.read().await.is_empty());
    }

    #[tokio::test]
    async fn create_higher_prepared_request_cleans_up_when_forward_import_stalls() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");
        let cleanup_marker = tempdir.path().join("deleted");

        let provisioner = tempdir.path().join("prepared-provisioner.sh");
        write_executable(
            &provisioner,
            &format!(
                r#"#!/usr/bin/env bash
set -euo pipefail
if [[ "${{1:-}}" == "create" ]]; then
  printf '%s\n' '{{"namespace":"shadowfork","service_name":"svc","pod_name":"pod","pvc_name":"pvc","pv_name":"pv","volume_id":"vol-test","availability_zone":"us-east-1f","resource_scope":"scope-a","rpc_host":"svc.shadowfork.svc.cluster.local","base_height":200}}'
  exit 0
elif [[ "${{1:-}}" == "delete" ]]; then
  printf deleted >"{cleanup_marker}"
  exit 0
else
  exit 64
fi
"#,
                cleanup_marker = cleanup_marker.display(),
            ),
        );

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.prepared_volume.provisioner = provisioner;
        config.prepared_volume.namespace = "shadowfork".to_string();
        config.prepared_volume.resource_scope = "scope-a".to_string();
        config.prepared_volume.snapshot_id = Some("snap-123".to_string());
        config.prepared_volume.availability_zone = Some("us-east-1f".to_string());
        config.prepared_volume.image = "dogecoin:test".to_string();
        config.prepared_volume.base_height = Some(200);
        config.prepared_volume.max_forward_blocks = 10;
        let _source_server = configure_loadblock_forward_test_io(
            &mut config,
            tempdir.path(),
            &state_dir,
            205,
            201,
            201,
            203,
        )
        .await;
        let state = Arc::new(AppState::new(config));

        let (status, Json(error)) = create_instance(
            State(state.clone()),
            Json(CreateInstanceRequest {
                name: "stalled-create-forward".to_string(),
                fork_height: Some(203),
                use_reflinks: None,
                startup_timeout_secs: Some(1),
                disabled_features: None,
            }),
        )
        .await
        .expect_err("stalled forward import should fail create");

        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(error.code, "RPC_TIMEOUT");
        assert!(error
            .error
            .contains("prepared-volume startup forward loadblock"));
        assert!(cleanup_marker.exists());
        assert!(state.instances.read().await.is_empty());
        assert_eq!(
            fs::read_to_string(state_dir.join("shadow-height"))
                .expect("read height")
                .trim(),
            "200"
        );
    }

    #[tokio::test]
    async fn create_higher_prepared_request_rejects_post_import_tip_mismatch() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");
        let cleanup_marker = tempdir.path().join("deleted");

        let provisioner = tempdir.path().join("prepared-provisioner.sh");
        write_executable(
            &provisioner,
            &format!(
                r#"#!/usr/bin/env bash
set -euo pipefail
if [[ "${{1:-}}" == "create" ]]; then
  printf '%s\n' '{{"namespace":"shadowfork","service_name":"svc","pod_name":"pod","pvc_name":"pvc","pv_name":"pv","volume_id":"vol-test","availability_zone":"us-east-1f","resource_scope":"scope-a","rpc_host":"svc.shadowfork.svc.cluster.local","base_height":200}}'
  exit 0
elif [[ "${{1:-}}" == "delete" ]]; then
  printf deleted >"{cleanup_marker}"
  exit 0
else
  exit 64
fi
"#,
                cleanup_marker = cleanup_marker.display(),
            ),
        );

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.prepared_volume.provisioner = provisioner;
        config.prepared_volume.namespace = "shadowfork".to_string();
        config.prepared_volume.resource_scope = "scope-a".to_string();
        config.prepared_volume.snapshot_id = Some("snap-123".to_string());
        config.prepared_volume.availability_zone = Some("us-east-1f".to_string());
        config.prepared_volume.image = "dogecoin:test".to_string();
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

        let (status, Json(error)) = create_instance(
            State(state.clone()),
            Json(CreateInstanceRequest {
                name: "tip-mismatch-forward".to_string(),
                fork_height: Some(203),
                use_reflinks: None,
                startup_timeout_secs: None,
                disabled_features: None,
            }),
        )
        .await
        .expect_err("tip hash mismatch should fail create");

        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(error.code, "BOOTSTRAP_FAILED");
        assert!(error.error.contains("tip hash mismatch"));
        assert!(cleanup_marker.exists());
        assert!(state.instances.read().await.is_empty());
        assert_eq!(
            fs::read_to_string(state_dir.join("shadow-height"))
                .expect("read height")
                .trim(),
            "203"
        );
    }

    #[tokio::test]
    async fn create_higher_prepared_request_rejects_stale_blockchaininfo_height() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");
        fs::write(state_dir.join("blockchaininfo-height"), "200").expect("chaininfo height");
        let cleanup_marker = tempdir.path().join("deleted");

        let provisioner = tempdir.path().join("prepared-provisioner.sh");
        write_executable(
            &provisioner,
            &format!(
                r#"#!/usr/bin/env bash
set -euo pipefail
if [[ "${{1:-}}" == "create" ]]; then
  printf '%s\n' '{{"namespace":"shadowfork","service_name":"svc","pod_name":"pod","pvc_name":"pvc","pv_name":"pv","volume_id":"vol-test","availability_zone":"us-east-1f","resource_scope":"scope-a","rpc_host":"svc.shadowfork.svc.cluster.local","base_height":200}}'
  exit 0
elif [[ "${{1:-}}" == "delete" ]]; then
  printf deleted >"{cleanup_marker}"
  exit 0
else
  exit 64
fi
"#,
                cleanup_marker = cleanup_marker.display(),
            ),
        );

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.prepared_volume.provisioner = provisioner;
        config.prepared_volume.namespace = "shadowfork".to_string();
        config.prepared_volume.resource_scope = "scope-a".to_string();
        config.prepared_volume.snapshot_id = Some("snap-123".to_string());
        config.prepared_volume.availability_zone = Some("us-east-1f".to_string());
        config.prepared_volume.image = "dogecoin:test".to_string();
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

        let (status, Json(error)) = create_instance(
            State(state.clone()),
            Json(CreateInstanceRequest {
                name: "stale-chaininfo-forward".to_string(),
                fork_height: Some(203),
                use_reflinks: None,
                startup_timeout_secs: None,
                disabled_features: None,
            }),
        )
        .await
        .expect_err("stale getblockchaininfo height should fail create");

        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(error.code, "BOOTSTRAP_FAILED");
        assert!(error
            .error
            .contains("getblockchaininfo.blocks for prepared-volume startup forward loadblock activation is 200"));
        assert!(cleanup_marker.exists());
        assert!(state.instances.read().await.is_empty());
        assert_eq!(
            fs::read_to_string(state_dir.join("shadow-height"))
                .expect("read height")
                .trim(),
            "203"
        );
    }

    #[tokio::test]
    async fn create_prepared_request_rejects_forward_delta_above_cap_before_provisioning() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");

        let fake_cli = tempdir.path().join("dogecoin-cli");
        let remote_dir = tempdir.path().join("remote");
        fs::create_dir_all(&remote_dir).expect("remote dir");
        write_fake_loadblock_cli(&fake_cli, &state_dir, 205, &remote_dir, 205, None);

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.dogecoin_cli_path = fake_cli;
        config.prepared_volume.base_height = Some(200);
        config.prepared_volume.max_forward_blocks = 2;
        let state = Arc::new(AppState::new(config));

        let (status, Json(error)) = create_instance(
            State(state.clone()),
            Json(CreateInstanceRequest {
                name: "too-far-prepared".to_string(),
                fork_height: Some(205),
                use_reflinks: None,
                startup_timeout_secs: None,
                disabled_features: None,
            }),
        )
        .await
        .expect_err("above-cap forward request should be rejected before provisioning");

        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(error.code, PREPARED_FORWARD_DELTA_TOO_LARGE);
        assert!(error
            .error
            .contains("5 blocks above prepared snapshot base height 200"));
        assert!(state.instances.read().await.is_empty());
    }

    #[tokio::test]
    async fn create_prepared_request_rejects_configured_base_mismatch_before_forward_import() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");
        let cleanup_marker = tempdir.path().join("deleted");

        let provisioner = tempdir.path().join("prepared-provisioner.sh");
        write_executable(
            &provisioner,
            &format!(
                r#"#!/usr/bin/env bash
set -euo pipefail
if [[ "${{1:-}}" == "create" ]]; then
  printf '%s\n' '{{"namespace":"shadowfork","service_name":"svc","pod_name":"pod","pvc_name":"pvc","pv_name":"pv","volume_id":"vol-test","availability_zone":"us-east-1f","resource_scope":"scope-a","rpc_host":"svc.shadowfork.svc.cluster.local","base_height":200}}'
  exit 0
elif [[ "${{1:-}}" == "delete" ]]; then
  printf deleted >"{cleanup_marker}"
  exit 0
else
  exit 64
fi
"#,
                cleanup_marker = cleanup_marker.display(),
            ),
        );
        let fake_cli = tempdir.path().join("dogecoin-cli");
        let remote_dir = tempdir.path().join("remote");
        fs::create_dir_all(&remote_dir).expect("remote dir");
        write_fake_loadblock_cli(&fake_cli, &state_dir, 208, &remote_dir, 208, None);

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.dogecoin_cli_path = fake_cli;
        config.prepared_volume.provisioner = provisioner;
        config.prepared_volume.namespace = "shadowfork".to_string();
        config.prepared_volume.resource_scope = "scope-a".to_string();
        config.prepared_volume.snapshot_id = Some("snap-123".to_string());
        config.prepared_volume.availability_zone = Some("us-east-1f".to_string());
        config.prepared_volume.image = "dogecoin:test".to_string();
        config.prepared_volume.base_height = Some(205);
        config.prepared_volume.max_forward_blocks = 5;
        let _source_server = configure_loadblock_forward_test_io(
            &mut config,
            tempdir.path(),
            &state_dir,
            208,
            208,
            206,
            208,
        )
        .await;
        let state = Arc::new(AppState::new(config));

        let (status, Json(error)) = create_instance(
            State(state.clone()),
            Json(CreateInstanceRequest {
                name: "provisioned-base-too-far".to_string(),
                fork_height: Some(208),
                use_reflinks: None,
                startup_timeout_secs: None,
                disabled_features: None,
            }),
        )
        .await
        .expect_err("setup should reject when configured base does not match snapshot metadata");

        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(error.code, "PREPARED_BASE_HEIGHT_MISMATCH");
        assert!(error
            .error
            .contains("did not match configured PREPARED_VOLUME_BASE_HEIGHT=205"));
        assert!(cleanup_marker.exists());
        assert!(state.instances.read().await.is_empty());
    }
}
