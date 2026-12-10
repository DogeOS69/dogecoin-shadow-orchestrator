//! Instance lifecycle: create, start, delete and cleanup, plus the per-instance gate for chain operations.

use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use nix::sys::signal::Signal;
use serde_json::json;
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::api::types::{CreateInstanceRequest, CreateInstanceResponse, InstanceInfo};
use crate::api::validation::{
    create_startup_timeout, validate_instance_name, MAX_DISABLED_FEATURES,
};
use crate::api::{bad_request, ErrorResponse};
use crate::audit::{append_audit_event, instance_audit_json};
use crate::config::InstanceBackend;
use crate::dogecoind::{legacy_conf_refusal, spawn_dogecoind, ForkFeatures, ForkHeightMode};
use crate::instance::state::{counts_towards_instance_limit, AppState};
use crate::instance::warm_pool::try_claim_warm_instance;
use crate::instance::{
    persist_instance_metadata, visible_name_exists, InstanceStatus, ShadowInstance,
};
use crate::local_copy::setup_instance;
use crate::prepared_volume::provisioner::{
    cleanup_prepared_volume_instance, prepared_forward_delta_error,
    should_keep_prepared_volume_after_cleanup_success, PREPARED_FORWARD_DELTA_TOO_LARGE,
};
use crate::prepared_volume::setup::setup_instance_prepared_volume;
use crate::process::{
    reap_child, run_blocking, signal_child, stop_instance_process, wait_child_exit, ChildState,
};
use crate::rpc::{query_testnet_rpc, wait_for_rpc};
use crate::source::{
    normalized_requested_fork_height, read_source_height_marker, requested_fork_height_error,
};

/// Kill a failed instance's process, then remove its datadir and release its
/// ports. If the process does not exit within `CLEANUP_KILL_WAIT`, the datadir
/// and ports stay reserved and a background task finishes the cleanup once the
/// child has been reaped, so neither is reused while dogecoind may still use it.
pub(crate) async fn cleanup_instance(state: &Arc<AppState>, inst: ShadowInstance) {
    cleanup_instance_within(
        state,
        inst,
        Signal::SIGKILL,
        CLEANUP_KILL_WAIT,
        Duration::from_secs(5),
    )
    .await
}

const CLEANUP_KILL_WAIT: Duration = Duration::from_secs(10);

async fn cleanup_instance_within(
    state: &Arc<AppState>,
    inst: ShadowInstance,
    kill_signal: Signal,
    kill_wait: Duration,
    retry_interval: Duration,
) {
    let exited = match inst.pid {
        Some(pid) => {
            signal_child(pid, kill_signal);
            wait_child_exit(pid, kill_wait).await == ChildState::Exited
        }
        None => true,
    };
    if exited {
        finish_instance_cleanup(state, &inst).await;
        return;
    }
    let pid = inst.pid.expect("pid checked above");
    error!(
        "dogecoind PID {} for instance {} did not exit after SIGKILL; keeping its datadir and ports until it does",
        pid, inst.id
    );
    let state = state.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(retry_interval).await;
            if reap_child(pid) == ChildState::Exited {
                info!(
                    "dogecoind PID {} for instance {} exited; finishing cleanup",
                    pid, inst.id
                );
                finish_instance_cleanup(&state, &inst).await;
                return;
            }
        }
    });
}

async fn finish_instance_cleanup(state: &Arc<AppState>, inst: &ShadowInstance) {
    let datadir = inst.datadir.clone();
    if let Err(e) = run_blocking(move || match std::fs::remove_dir_all(&datadir) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        other => other,
    })
    .await
    {
        warn!(
            "Failed to remove datadir {} of instance {}: {}",
            inst.datadir.display(),
            inst.id,
            e
        );
    }
    state.release_ports(inst.rpc_port, inst.p2p_port).await;
}

pub(crate) fn instance_write_unavailable(
    inst: &ShadowInstance,
) -> Option<(StatusCode, &'static str, String)> {
    if inst.status != InstanceStatus::Running {
        return Some((
            StatusCode::BAD_REQUEST,
            "NOT_RUNNING",
            format!("Instance is not running (status: {:?})", inst.status),
        ));
    }
    if inst.health_degraded {
        let actual = inst
            .runtime_actual_height
            .map(|height| height.to_string())
            .unwrap_or_else(|| "unknown".to_string());
        return Some((
            StatusCode::CONFLICT,
            "INSTANCE_DEGRADED",
            format!(
                "Instance runtime health is degraded; live height is {}, expected fork_height {}",
                actual, inst.fork_height
            ),
        ));
    }
    None
}

/// Take the instance's chain lock and return a fresh copy of the instance,
/// checked again after the wait: a DELETE queued ahead of us may have removed
/// it, or its status may have changed.
pub(crate) async fn lock_instance_for_chain_op(
    state: &AppState,
    id: Uuid,
) -> Result<(tokio::sync::OwnedMutexGuard<()>, ShadowInstance), (StatusCode, &'static str, String)>
{
    let not_found = || {
        (
            StatusCode::NOT_FOUND,
            "NOT_FOUND",
            format!("Instance {} not found", id),
        )
    };
    // Cheap existence check first so unknown ids never get a lock entry.
    if !state.instances.read().await.contains_key(&id) {
        return Err(not_found());
    }
    let guard = state.chain_lock(id).lock_owned().await;
    let instances = state.instances.read().await;
    let inst = instances.get(&id).ok_or_else(not_found)?;
    if let Some(unavailable) = instance_write_unavailable(inst) {
        return Err(unavailable);
    }
    Ok((guard, inst.clone()))
}

/// Create a new shadow fork instance
pub(crate) async fn create_instance(
    State(state): State<Arc<AppState>>,
    Json(req): Json<CreateInstanceRequest>,
) -> Result<Json<CreateInstanceResponse>, (StatusCode, Json<ErrorResponse>)> {
    let create_start = Instant::now();

    validate_instance_name(&req.name).map_err(|error| bad_request("INVALID_NAME", error))?;

    // Check duplicate name among user-visible instances. Hidden warm-pool
    // entries are internal and can be claimed/renamed below.
    {
        let instances = state.instances.read().await;
        if visible_name_exists(&instances, &req.name, None) {
            return Err((
                StatusCode::CONFLICT,
                Json(ErrorResponse {
                    error: format!("Instance with name '{}' already exists", req.name),
                    code: "DUPLICATE_NAME".to_string(),
                }),
            ));
        }
    }

    let use_reflinks = req
        .use_reflinks
        .unwrap_or(state.config.default_use_reflinks);
    let disabled_features = req.disabled_features.as_deref().unwrap_or(&[]);
    if disabled_features.len() > MAX_DISABLED_FEATURES {
        return Err(bad_request(
            "TOO_MANY_DISABLED_FEATURES",
            format!(
                "disabled_features may hold at most {} entries",
                MAX_DISABLED_FEATURES
            ),
        ));
    }
    let fork_features = ForkFeatures::from_disabled(disabled_features).map_err(|error| {
        (
            StatusCode::BAD_REQUEST,
            Json(ErrorResponse {
                error,
                code: "UNKNOWN_DISABLED_FEATURE".to_string(),
            }),
        )
    })?;
    let startup_timeout = create_startup_timeout(&state.config, req.startup_timeout_secs)?;

    // fork_height will be finalized after bootstrap (defaults to bootstrap height)
    let requested_fork_height = normalized_requested_fork_height(req.fork_height);
    let fork_height = requested_fork_height.unwrap_or(0);

    if let Some(info) = try_claim_warm_instance(
        &state,
        &req.name,
        requested_fork_height,
        req.use_reflinks,
        fork_features,
        create_start,
    )
    .await
    .map_err(|()| {
        (
            StatusCode::CONFLICT,
            Json(ErrorResponse {
                error: format!("Instance with name '{}' already exists", req.name),
                code: "DUPLICATE_NAME".to_string(),
            }),
        )
    })? {
        return Ok(Json(CreateInstanceResponse { instance: info }));
    }

    {
        let instances = state.instances.read().await;
        let active_instances = instances
            .values()
            .filter(|instance| counts_towards_instance_limit(instance))
            .count();
        if active_instances >= state.config.max_instances {
            return Err((
                StatusCode::TOO_MANY_REQUESTS,
                Json(ErrorResponse {
                    error: "Maximum instance limit reached".to_string(),
                    code: "MAX_INSTANCES".to_string(),
                }),
            ));
        }
    }

    let _create_permit = state
        .create_semaphore
        .clone()
        .try_acquire_owned()
        .map_err(|_| {
            (
                StatusCode::TOO_MANY_REQUESTS,
                Json(ErrorResponse {
                    error: "Another shadow fork create is already in progress".to_string(),
                    code: "CREATE_IN_PROGRESS".to_string(),
                }),
            )
        })?;

    if fork_height > 0 {
        let marker_height = match read_source_height_marker(&state.config) {
            Ok(Some(marker_height)) => {
                info!(
                    "Source height marker check: requested={} marker={}",
                    fork_height, marker_height
                );
                Some(marker_height)
            }
            Ok(None) => None,
            Err(e) => {
                warn!(
                    "Failed to read source height marker; continuing without early marker guard: {}",
                    e
                );
                None
            }
        };

        let source_height = match query_testnet_rpc(&state.config, "getblockcount", &[]).await {
            Ok(height_str) => match height_str.trim().parse::<u64>() {
                Ok(source_height) => Some(source_height),
                Err(e) => {
                    warn!(
                        "Failed to parse source RPC height '{}'; continuing without source RPC early guard: {}",
                        height_str.trim(),
                        e
                    );
                    None
                }
            },
            Err(e) => {
                warn!(
                    "Failed to query source RPC height; continuing without source RPC early guard: {}",
                    e
                );
                None
            }
        };

        if let (Some(marker_height), Some(source_height)) = (marker_height, source_height) {
            if marker_height != source_height {
                warn!(
                    "Source height marker differs from live RPC height: marker={} source={} requested={}",
                    marker_height, source_height, fork_height
                );
            }
        }

        if let Some((code, error)) =
            requested_fork_height_error(fork_height, marker_height, source_height)
        {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    error,
                    code: code.to_string(),
                }),
            ));
        }

        if state.config.instance_backend == InstanceBackend::PreparedVolume {
            if let Some(prepared_base_height) = state.config.prepared_volume.base_height {
                // This preflight is an early cost guard only when the configured base height
                // matches the prepared snapshot. The runtime path rechecks against the actual
                // provisioned base height before importing blocks.
                if fork_height > prepared_base_height {
                    if let Some((code, error)) = prepared_forward_delta_error(
                        fork_height,
                        prepared_base_height,
                        state.config.prepared_volume.max_forward_blocks,
                        source_height,
                    ) {
                        return Err((
                            StatusCode::BAD_REQUEST,
                            Json(ErrorResponse {
                                error,
                                code: code.to_string(),
                            }),
                        ));
                    }
                }
            }
        }
    }

    // Allocate ports
    let (rpc_port, p2p_port) = state.allocate_ports().await.ok_or_else(|| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ErrorResponse {
                error: "No ports available".to_string(),
                code: "NO_PORTS".to_string(),
            }),
        )
    })?;

    let id = Uuid::new_v4();
    let datadir = state.config.data_root.join(id.to_string());
    info!(
        "Create request accepted: instance={} name={} fork_height={} use_reflinks={} startup_timeout_s={} disabled_features={:?}",
        id,
        req.name,
        fork_height,
        use_reflinks,
        startup_timeout.as_secs(),
        disabled_features
    );

    let instance = ShadowInstance {
        id,
        name: req.name.clone(),
        backend: state.config.instance_backend,
        requested_fork_height,
        fork_height,
        rpc_port,
        p2p_port,
        rpc_host: None,
        datadir: datadir.clone(),
        rpc_user: "shadow".to_string(),
        rpc_password: String::new(), // Generated later
        pid: None,
        prepared_volume: None,
        health_degraded: false,
        runtime_actual_height: None,
        created_at: SystemTime::now(),
        status: InstanceStatus::Starting,
    };
    append_audit_event(
        &state.config,
        json!({
            "event": "create_accepted",
            "instance": instance_audit_json(&instance),
            "use_reflinks": use_reflinks,
            "startup_timeout_secs": startup_timeout.as_secs(),
            "disabled_features": disabled_features,
        }),
    );

    // Insert immediately so concurrent requests see the Starting instance
    {
        let mut instances = state.instances.write().await;
        instances.insert(id, instance.clone());
    }

    // Work on a local copy -- no lock held during long operations
    let mut local_instance = instance;

    // Run the setup steps. On failure, cleanup happens below.
    let fork_height_mode = if requested_fork_height.is_some() {
        ForkHeightMode::Requested
    } else {
        ForkHeightMode::AutoDetect
    };
    let setup_result = match state.config.instance_backend {
        InstanceBackend::LocalCopy => {
            setup_instance(
                &state.config,
                &mut local_instance,
                &datadir,
                use_reflinks,
                fork_height_mode,
                startup_timeout,
                fork_features,
            )
            .await
        }
        InstanceBackend::PreparedVolume => {
            setup_instance_prepared_volume(
                Some(&state),
                &state.config,
                &mut local_instance,
                &datadir,
                fork_height_mode,
                startup_timeout,
                fork_features,
            )
            .await
        }
    };
    let _bootstrap_height = match setup_result {
        Ok(h) => h,
        Err((msg, code)) => {
            if local_instance.backend == InstanceBackend::PreparedVolume {
                let cleanup_result =
                    cleanup_prepared_volume_instance(&state.config, &local_instance).await;
                let keep_for_retry = cleanup_result.is_err()
                    || should_keep_prepared_volume_after_cleanup_success(code, &local_instance);
                if keep_for_retry && local_instance.prepared_volume.is_some() {
                    let cleanup_error = cleanup_result.as_ref().err().map(|e| e.to_string());
                    if let Some(error) = &cleanup_error {
                        warn!(
                            "Prepared-volume cleanup failed for instance {}: {}",
                            local_instance.id, error
                        );
                    } else {
                        warn!(
                            "Prepared-volume cleanup completed for uncertain create failure {}; keeping instance {} for delayed DELETE/GC retry",
                            code, local_instance.id
                        );
                    }
                    local_instance.status = InstanceStatus::Failed;
                    if let Err(persist_err) = persist_instance_metadata(&local_instance) {
                        warn!(
                            "Failed to persist cleanup retry metadata for instance {}: {}",
                            local_instance.id, persist_err
                        );
                    }
                    let mut instances = state.instances.write().await;
                    instances.insert(id, local_instance);
                    let (error, response_code) = if let Some(cleanup_error) = cleanup_error {
                        (
                            format!(
                                "Create failed with {}; prepared-volume cleanup also failed and the instance was kept for DELETE retry: {}",
                                code, cleanup_error
                            ),
                            "CLEANUP_FAILED",
                        )
                    } else {
                        (
                            format!(
                                "Create failed with {}; prepared-volume cleanup was attempted and instance {} was kept for delayed DELETE/GC retry",
                                code, id
                            ),
                            "CLEANUP_RETRY_REQUIRED",
                        )
                    };
                    return Err((
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(ErrorResponse {
                            error,
                            code: response_code.to_string(),
                        }),
                    ));
                } else if let Err(e) = cleanup_result {
                    warn!(
                        "Prepared-volume cleanup failed for instance {} before any retry metadata was available: {}",
                        local_instance.id, e
                    );
                }
            }
            state.instances.write().await.remove(&id);
            cleanup_instance(&state, local_instance.clone()).await;
            state.prepared_health_failures.write().await.remove(&id);
            let status = match code {
                "FORK_HEIGHT_AHEAD_OF_BOOTSTRAP"
                | "FORK_HEIGHT_AHEAD_OF_SOURCE"
                | "PREPARED_BASE_HEIGHT_MISSING"
                | PREPARED_FORWARD_DELTA_TOO_LARGE => StatusCode::BAD_REQUEST,
                _ => StatusCode::INTERNAL_SERVER_ERROR,
            };
            warn!(
                "Create request failed: instance={} name={} code={} status={} total_s={:.1}",
                id,
                req.name,
                code,
                status.as_u16(),
                create_start.elapsed().as_secs_f64()
            );
            append_audit_event(
                &state.config,
                json!({
                    "event": "create_failed",
                    "instance_id": id,
                    "name": req.name,
                    "code": code,
                    "status": status.as_u16(),
                    "error": msg,
                    "total_s": create_start.elapsed().as_secs_f64(),
                }),
            );
            return Err((
                status,
                Json(ErrorResponse {
                    error: msg,
                    code: code.to_string(),
                }),
            ));
        }
    };

    local_instance.status = InstanceStatus::Running;
    if let Err(e) = persist_instance_metadata(&local_instance) {
        warn!(
            "Failed to persist instance metadata for {} ({}): {}",
            local_instance.name, local_instance.id, e
        );
    }
    let info = {
        let mut instances = state.instances.write().await;
        // Check entry still exists (concurrent DELETE may have removed it)
        if !instances.contains_key(&id) {
            drop(instances);
            if local_instance.backend == InstanceBackend::PreparedVolume {
                if let Err(e) =
                    cleanup_prepared_volume_instance(&state.config, &local_instance).await
                {
                    warn!(
                        "Prepared-volume cleanup failed for instance {} after aborted creation: {}",
                        local_instance.id, e
                    );
                }
            }
            cleanup_instance(&state, local_instance.clone()).await;
            return Err((
                StatusCode::CONFLICT,
                Json(ErrorResponse {
                    error: "Instance was deleted during creation".to_string(),
                    code: "CREATION_ABORTED".to_string(),
                }),
            ));
        }
        instances.insert(id, local_instance.clone());
        InstanceInfo::from_config(&local_instance, &state.config)
    };

    info!(
        "Created shadow fork instance: {} ({}) total_s={:.1}",
        info.name,
        info.id,
        create_start.elapsed().as_secs_f64()
    );
    append_audit_event(
        &state.config,
        json!({
            "event": "create_succeeded",
            "instance": instance_audit_json(&local_instance),
            "total_s": create_start.elapsed().as_secs_f64(),
        }),
    );
    Ok(Json(CreateInstanceResponse { instance: info }))
}

/// Delete (stop and cleanup) an instance
pub(crate) async fn delete_instance(
    State(state): State<Arc<AppState>>,
    Path(id): Path<Uuid>,
) -> Result<StatusCode, (StatusCode, Json<ErrorResponse>)> {
    delete_instance_inner(&state, id)
        .await
        .map(|_| StatusCode::NO_CONTENT)
        .map_err(|(status, err)| (status, Json(err)))
}

pub(crate) async fn delete_instance_inner(
    state: &Arc<AppState>,
    id: Uuid,
) -> Result<ShadowInstance, (StatusCode, ErrorResponse)> {
    let not_found = || {
        (
            StatusCode::NOT_FOUND,
            ErrorResponse {
                error: format!("Instance {} not found", id),
                code: "NOT_FOUND".to_string(),
            },
        )
    };
    if !state.instances.read().await.contains_key(&id) {
        return Err(not_found());
    }
    // Wait for an in-flight mine/step/reorg instead of stopping the node and
    // releasing its ports underneath it.
    let _chain_guard = state.chain_lock(id).lock_owned().await;
    let mut instance = {
        let mut instances = state.instances.write().await;
        instances.remove(&id).ok_or_else(not_found)?
    };
    append_audit_event(
        &state.config,
        json!({
            "event": "delete_requested",
            "instance": instance_audit_json(&instance),
        }),
    );

    if instance.backend == InstanceBackend::PreparedVolume {
        if let Err(e) = cleanup_prepared_volume_instance(&state.config, &instance).await {
            warn!("Prepared-volume cleanup failed for instance {}: {}", id, e);
            {
                let mut instances = state.instances.write().await;
                instances.insert(id, instance);
            }
            append_audit_event(
                &state.config,
                json!({
                    "event": "delete_failed",
                    "instance_id": id,
                    "code": "CLEANUP_FAILED",
                    "error": e.to_string(),
                }),
            );
            return Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                ErrorResponse {
                    error: format!(
                        "Prepared-volume cleanup failed; instance was kept for retry: {}",
                        e
                    ),
                    code: "CLEANUP_FAILED".to_string(),
                },
            ));
        }
    } else if instance.pid.is_some() {
        // Stop process if running
        if let Err(e) = stop_instance_process(&state.config, &mut instance).await {
            warn!("Error stopping instance {}: {}", id, e);
            {
                let mut instances = state.instances.write().await;
                instances.insert(id, instance);
            }
            append_audit_event(
                &state.config,
                json!({
                    "event": "delete_failed",
                    "instance_id": id,
                    "code": "CLEANUP_FAILED",
                    "error": e.to_string(),
                }),
            );
            return Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                ErrorResponse {
                    error: format!("Local cleanup failed; instance was kept for retry: {}", e),
                    code: "CLEANUP_FAILED".to_string(),
                },
            ));
        }
    }

    // Cleanup datadir
    if instance.datadir.exists() {
        let datadir = instance.datadir.clone();
        if let Err(e) = run_blocking(move || std::fs::remove_dir_all(datadir)).await {
            warn!(
                "Failed to remove datadir {}: {}",
                instance.datadir.display(),
                e
            );
            {
                let mut instances = state.instances.write().await;
                instances.insert(id, instance);
            }
            append_audit_event(
                &state.config,
                json!({
                    "event": "delete_failed",
                    "instance_id": id,
                    "code": "CLEANUP_FAILED",
                    "error": e.to_string(),
                }),
            );
            return Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                ErrorResponse {
                    error: format!("Datadir cleanup failed; instance was kept for retry: {}", e),
                    code: "CLEANUP_FAILED".to_string(),
                },
            ));
        }
    }

    // Release ports only after backend cleanup and local metadata deletion have
    // succeeded. Failed cleanup reinserts the instance so DELETE/GC can retry.
    state
        .release_ports(instance.rpc_port, instance.p2p_port)
        .await;
    state.prepared_health_failures.write().await.remove(&id);
    state.prepared_forward_resumes.write().await.remove(&id);
    state.forget_chain_lock(id);

    info!(
        "Deleted shadow fork instance: {} ({})",
        instance.name, instance.id
    );
    append_audit_event(
        &state.config,
        json!({
            "event": "delete_succeeded",
            "instance": instance_audit_json(&instance),
        }),
    );

    Ok(instance)
}

/// Start a stopped/failed instance by re-spawning dogecoind
pub(crate) async fn start_instance(
    State(state): State<Arc<AppState>>,
    Path(id): Path<Uuid>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<ErrorResponse>)> {
    // Take a mutable snapshot to spawn dogecoind
    let mut instance = {
        let instances = state.instances.read().await;
        let inst = instances.get(&id).ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                Json(ErrorResponse {
                    error: format!("Instance {} not found", id),
                    code: "NOT_FOUND".to_string(),
                }),
            )
        })?;

        if inst.status == InstanceStatus::Running {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    error: "Instance is already running".to_string(),
                    code: "ALREADY_RUNNING".to_string(),
                }),
            ));
        }
        if inst.backend == InstanceBackend::PreparedVolume {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    error: "start is not implemented for INSTANCE_BACKEND=prepared_volume yet"
                        .to_string(),
                    code: "BACKEND_NOT_IMPLEMENTED".to_string(),
                }),
            ));
        }
        if let Some(reason) = legacy_conf_refusal(&inst.datadir) {
            return Err((
                StatusCode::CONFLICT,
                Json(ErrorResponse {
                    error: reason,
                    code: "LEGACY_INSTANCE".to_string(),
                }),
            ));
        }

        inst.clone()
    };

    // Spawn dogecoind
    instance.status = InstanceStatus::Starting;
    {
        let mut instances = state.instances.write().await;
        if let Some(inst) = instances.get_mut(&id) {
            inst.status = InstanceStatus::Starting;
        }
    }

    if let Err(e) = spawn_dogecoind(&state.config, &mut instance) {
        let mut instances = state.instances.write().await;
        if let Some(inst) = instances.get_mut(&id) {
            inst.status = InstanceStatus::Failed;
        }
        return Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: format!("Failed to spawn dogecoind: {}", e),
                code: "SPAWN_FAILED".to_string(),
            }),
        ));
    }

    // Persist PID immediately so DELETE can kill the child during startup
    {
        let mut instances = state.instances.write().await;
        if let Some(inst) = instances.get_mut(&id) {
            inst.pid = instance.pid;
            inst.status = InstanceStatus::Starting;
        }
    }

    // Wait for RPC to become responsive
    if let Err(e) = wait_for_rpc(&state.config, &instance, Duration::from_secs(600)).await {
        let mut instances = state.instances.write().await;
        if let Some(inst) = instances.get_mut(&id) {
            inst.status = InstanceStatus::Failed;
        }
        return Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: format!("dogecoind started but RPC not responsive: {}", e),
                code: "RPC_TIMEOUT".to_string(),
            }),
        ));
    }

    // Mark running
    instance.status = InstanceStatus::Running;
    let info = {
        let mut instances = state.instances.write().await;
        if let Some(inst) = instances.get_mut(&id) {
            inst.status = InstanceStatus::Running;
        }
        InstanceInfo::from_config(&instance, &state.config)
    };

    info!("Started instance: {} ({})", info.name, info.id);
    Ok(Json(serde_json::json!({ "instance": info })))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::time::{Duration, Instant, SystemTime};

    use axum::extract::{Path, State};
    use axum::http::StatusCode;
    use axum::Json;
    use nix::sys::signal::Signal;
    use serde_json::json;
    use tokio::sync::Notify;
    use uuid::Uuid;

    use crate::api::chain::{mine_blocks, reorg_blocks};
    use crate::api::types::{CreateInstanceRequest, MineBlocksRequest};
    use crate::api::validation::MAX_STARTUP_TIMEOUT_SECS;
    use crate::config::InstanceBackend;
    use crate::instance::state::AppState;
    use crate::instance::{InstanceStatus, PreparedVolumeInstanceState};
    use crate::process::{reap_child, signal_child, ChildState};
    use crate::rpc::wait_for_rpc;
    use crate::test_support::{
        reorg_request, spawn_mock_chain, spawn_sh, state_for_mock, test_config, test_instance,
        MockChain,
    };

    #[tokio::test]
    async fn delete_prepared_volume_reinserts_instance_on_cleanup_failure() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.prepared_volume.provisioner = PathBuf::from("/bin/false");
        let state = Arc::new(AppState::new(config));
        let id = Uuid::new_v4();
        let mut instance = test_instance(
            id,
            "prepared",
            tempdir.path().join("prepared"),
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
            base_height: Some(123),
        });
        state.instances.write().await.insert(id, instance);

        let err = delete_instance_inner(&state, id)
            .await
            .expect_err("cleanup failure should be returned");
        assert_eq!(err.1.code, "CLEANUP_FAILED");
        assert!(state.instances.read().await.contains_key(&id));
    }

    #[tokio::test]
    async fn delete_local_copy_reinserts_instance_on_datadir_cleanup_failure() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state = Arc::new(AppState::new(test_config(tempdir.path().join("instances"))));
        let id = Uuid::new_v4();
        let datadir_file = tempdir.path().join("not-a-directory");
        fs::write(&datadir_file, "not a dir").expect("file");
        state.instances.write().await.insert(
            id,
            test_instance(id, "local", datadir_file.clone(), SystemTime::now()),
        );

        let err = delete_instance_inner(&state, id)
            .await
            .expect_err("datadir cleanup failure should be returned");
        assert_eq!(err.1.code, "CLEANUP_FAILED");
        assert!(state.instances.read().await.contains_key(&id));
        assert!(datadir_file.exists());
    }

    #[tokio::test]
    async fn delete_instance_clears_prepared_health_failure_counter() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state = Arc::new(AppState::new(test_config(tempdir.path().join("instances"))));
        let id = Uuid::new_v4();
        state.instances.write().await.insert(
            id,
            test_instance(id, "local", tempdir.path().join("local"), SystemTime::now()),
        );
        state.prepared_health_failures.write().await.insert(id, 2);

        delete_instance_inner(&state, id).await.expect("delete");

        assert!(!state
            .prepared_health_failures
            .read()
            .await
            .contains_key(&id));
    }

    #[test]
    fn degraded_running_instance_is_unavailable_for_writes() {
        let mut instance = test_instance(
            Uuid::new_v4(),
            "degraded",
            PathBuf::from("/tmp/degraded"),
            SystemTime::now(),
        );
        instance.status = InstanceStatus::Running;
        assert!(instance_write_unavailable(&instance).is_none());

        instance.health_degraded = true;
        instance.runtime_actual_height = Some(200);
        instance.fork_height = 203;
        let (status, code, message) =
            instance_write_unavailable(&instance).expect("degraded should block writes");

        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(code, "INSTANCE_DEGRADED");
        assert!(message.contains("live height is 200"));
        assert!(message.contains("expected fork_height 203"));
    }

    #[tokio::test]
    async fn create_rejects_invalid_names_before_any_state_change() {
        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(AppState::new(test_config(dir.path().into())));
        let err = create_instance(
            State(state.clone()),
            Json(CreateInstanceRequest {
                name: "x},{Key=Owner,Value=evil".to_string(),
                fork_height: None,
                use_reflinks: None,
                startup_timeout_secs: None,
                disabled_features: None,
            }),
        )
        .await
        .expect_err("invalid name");
        assert_eq!(err.0, StatusCode::BAD_REQUEST);
        assert_eq!(err.1 .0.code, "INVALID_NAME");
        assert!(state.instances.read().await.is_empty());
    }

    #[tokio::test]
    async fn create_rejects_too_many_disabled_features_before_any_state_change() {
        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(AppState::new(test_config(dir.path().into())));
        let request = |count: usize| CreateInstanceRequest {
            name: "features".to_string(),
            fork_height: None,
            use_reflinks: None,
            startup_timeout_secs: None,
            disabled_features: Some(vec!["skip_rewind".to_string(); count]),
        };
        let err = create_instance(
            State(state.clone()),
            Json(request(MAX_DISABLED_FEATURES + 1)),
        )
        .await
        .expect_err("too many features");
        assert_eq!(err.0, StatusCode::BAD_REQUEST);
        assert_eq!(err.1 .0.code, "TOO_MANY_DISABLED_FEATURES");
        let err = create_instance(
            State(state.clone()),
            Json(CreateInstanceRequest {
                startup_timeout_secs: Some(MAX_STARTUP_TIMEOUT_SECS + 1),
                ..request(MAX_DISABLED_FEATURES)
            }),
        )
        .await
        .expect_err("timeout too long");
        assert_eq!(err.1 .0.code, "INVALID_STARTUP_TIMEOUT");
        assert!(state.instances.read().await.is_empty());
    }
    /// Poll `fut` exactly once; true if it is still pending.
    async fn poll_once_pending<F: std::future::Future + Unpin>(fut: &mut F) -> bool {
        tokio::select! {
            biased;
            _ = fut => false,
            _ = std::future::ready(()) => true,
        }
    }

    #[tokio::test]
    async fn queued_mine_sees_a_delete_that_was_queued_first() {
        let dir = tempfile::tempdir().unwrap();
        let (state, id) = state_for_mock(dir.path(), 1).await;
        let held = state.chain_lock(id).lock_owned().await;

        let mut delete = Box::pin(delete_instance_inner(&state, id));
        assert!(
            poll_once_pending(&mut delete).await,
            "delete waits for the lock"
        );
        let mut mine = Box::pin(mine_blocks(
            State(state.clone()),
            Path(id),
            Json(MineBlocksRequest {
                count: 1,
                address: None,
            }),
        ));
        assert!(
            poll_once_pending(&mut mine).await,
            "mine queues behind delete"
        );

        drop(held);
        let (deleted, mined) = tokio::join!(delete, mine);
        deleted.expect("delete");
        let (status, Json(error)) = mined.expect_err("instance is gone");
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(error.code, "NOT_FOUND");
    }

    #[tokio::test]
    async fn delete_waits_for_an_active_reorg() {
        let dir = tempfile::tempdir().unwrap();
        let reached = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let mock = spawn_mock_chain(
            130,
            MockChain {
                hold_template: Some((reached.clone(), release.clone())),
                ..MockChain::default()
            },
        )
        .await;
        let (state, id) = state_for_mock(dir.path(), mock.port).await;

        let reorg = tokio::spawn(reorg_blocks(
            State(state.clone()),
            Path(id),
            Json(reorg_request(json!({"to_height": 129}))),
        ));
        // The reorg is now inside its chain-changing section.
        reached.notified().await;

        let mut delete = Box::pin(delete_instance_inner(&state, id));
        assert!(
            poll_once_pending(&mut delete).await,
            "delete waits for the reorg"
        );
        assert!(state.instances.read().await.contains_key(&id));

        release.notify_one();
        delete.await.expect("delete after reorg");
        assert!(reorg.is_finished(), "reorg completed before delete");
        let _ = reorg.await.unwrap().expect("reorg succeeded");
        assert!(!state.instances.read().await.contains_key(&id));
        mock.task.abort();
    }

    // ---------------------------------------------------------------
    // Child process supervision.
    // ---------------------------------------------------------------

    #[tokio::test]
    async fn crashed_startup_fails_fast_and_cleanup_sends_no_stale_signal() {
        let dir = tempfile::tempdir().unwrap();
        let (state, id) = state_for_mock(dir.path(), 1).await;
        let mut instance = state.instances.read().await[&id].clone();
        fs::create_dir_all(&instance.datadir).unwrap();
        fs::write(instance.datadir.join("dogecoind.log"), "boom\n").unwrap();
        let (rpc_port, p2p_port) = state.allocate_ports().await.expect("ports");
        instance.rpc_port = rpc_port;
        instance.p2p_port = p2p_port;
        instance.pid = Some(spawn_sh("exit 1"));

        let started = Instant::now();
        let err = wait_for_rpc(&state.config, &instance, Duration::from_secs(120))
            .await
            .expect_err("child exited");
        assert!(err.to_string().contains("exited prematurely"), "{}", err);
        assert!(err.to_string().contains("boom"));
        assert!(started.elapsed() < Duration::from_secs(30));

        let child = instance.pid.unwrap();
        cleanup_instance(&state, instance.clone()).await;
        assert!(!signal_child(child, Signal::SIGKILL));
        assert!(!instance.datadir.exists());
        assert!(!state.allocated_ports.read().await.contains(&rpc_port));
    }

    #[tokio::test]
    async fn cleanup_keeps_datadir_and_ports_until_a_stuck_child_exits() {
        let dir = tempfile::tempdir().unwrap();
        let (state, id) = state_for_mock(dir.path(), 1).await;
        let mut instance = state.instances.read().await[&id].clone();
        fs::create_dir_all(&instance.datadir).unwrap();
        let (rpc_port, p2p_port) = state.allocate_ports().await.expect("ports");
        instance.rpc_port = rpc_port;
        instance.p2p_port = p2p_port;
        // Survives the cleanup signal (SIGTERM stands in for a SIGKILL that
        // has not taken effect yet). Wait until the trap is installed.
        let ready = dir.path().join("ready");
        let child = spawn_sh(&format!(
            "trap '' TERM; touch '{}'; while :; do sleep 0.05; done",
            ready.display()
        ));
        instance.pid = Some(child);
        let deadline = Instant::now() + Duration::from_secs(10);
        while !ready.exists() {
            assert!(Instant::now() < deadline, "child did not start");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        cleanup_instance_within(
            &state,
            instance.clone(),
            Signal::SIGTERM,
            Duration::from_millis(200),
            Duration::from_millis(20),
        )
        .await;
        assert!(
            instance.datadir.exists(),
            "datadir kept while the child lives"
        );
        assert!(state.allocated_ports.read().await.contains(&rpc_port));
        assert_eq!(reap_child(child), ChildState::Running);

        assert!(signal_child(child, Signal::SIGKILL));
        let deadline = Instant::now() + Duration::from_secs(10);
        while instance.datadir.exists() || state.allocated_ports.read().await.contains(&rpc_port) {
            assert!(Instant::now() < deadline, "deferred cleanup did not finish");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(!state.allocated_ports.read().await.contains(&p2p_port));
    }

    // ---------------------------------------------------------------
    // Amounts, files, block bootstrap.
    // ---------------------------------------------------------------
}
