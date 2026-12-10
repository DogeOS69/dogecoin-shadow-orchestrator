//! Instance lifecycle: create, start and delete, the single cleanup owner, and
//! the per-instance gate for chain operations.
//!
//! Every create, start and delete runs as a supervised task that owns the
//! instance (`ShadowInstance::owner`) until it finishes:
//! - The work keeps running if the HTTP client goes away.
//! - If it panics, the supervisor releases its ownership and marks the
//!   instance `Failed`, so a later DELETE can clean it up.
//! - A DELETE that finds an owner only marks the instance `Deleting` (202);
//!   the owner notices and runs the cleanup itself. Nothing is ever cleaned
//!   up twice or removed and re-inserted.

use std::future::Future;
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
use crate::dogecoind::{
    legacy_conf_refusal, prepare_dogecoind_command, ForkFeatures, ForkHeightMode,
};
use crate::instance::state::{admit, next_op, reserve_capacity, AdmitError, AppState, HookPoint};
use crate::instance::warm_pool::{
    evict_one_for_ports, finish_assigned_eviction, try_claim_warm_instance,
};
use crate::instance::{
    persist_instance_metadata, InstanceStatus, Owner, OwnerKind, ShadowInstance,
};
use crate::local_copy::setup_instance;
use crate::prepared_volume::provisioner::{
    cleanup_prepared_volume_instance, prepared_forward_delta_error,
    should_keep_prepared_volume_after_cleanup_success, PREPARED_FORWARD_DELTA_TOO_LARGE,
};
use crate::prepared_volume::runtime::stop_forward_resume;
use crate::prepared_volume::setup::setup_instance_prepared_volume;
use crate::process::{
    reap_child, run_blocking, signal_child, spawn_tracked_child, stop_instance_process,
    wait_child_exit, ChildState,
};
use crate::rpc::{query_testnet_rpc, wait_for_rpc};
use crate::source::{
    normalized_requested_fork_height, read_source_height_marker, requested_fork_height_error,
};

type ApiError = (StatusCode, Json<ErrorResponse>);

fn api_error(status: StatusCode, code: &str, error: impl Into<String>) -> ApiError {
    (
        status,
        Json(ErrorResponse {
            error: error.into(),
            code: code.to_string(),
        }),
    )
}

/// Write instance.json, logging (not failing) on error. Called with the
/// instances write lock held, after the generation/owner check, so a stale
/// writer can never overwrite newer metadata.
pub(crate) fn persist_best_effort(inst: &ShadowInstance, what: &str) {
    if let Err(e) = persist_instance_metadata(inst) {
        warn!(
            "Failed to persist {} metadata for instance {}: {}",
            what, inst.id, e
        );
    }
}

// ---------------------------------------------------------------------------
// Supervision
// ---------------------------------------------------------------------------

/// Run `work` for lifecycle operation `op` on instance `id` in its own task.
/// The caller may stop waiting (an HTTP client disconnect drops it); the
/// work continues. Returns `None` if the work panicked, after releasing the
/// operation's ownership (see `release_after_panic`).
pub(crate) async fn run_supervised<T, F>(
    state: &Arc<AppState>,
    id: Uuid,
    op: u64,
    work: F,
) -> Option<T>
where
    F: Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    let state = state.clone();
    let supervisor = tokio::spawn(async move {
        match tokio::spawn(work).await {
            Ok(value) => Some(value),
            Err(e) => {
                error!(
                    "Lifecycle operation {} on instance {} failed: {}",
                    op, id, e
                );
                release_after_panic(&state, id, op).await;
                None
            }
        }
    });
    supervisor.await.ok().flatten()
}

/// The owner of `op` died. Return its capacity to any assigned warm slots in
/// the same locked section that marks its instance Failed, whatever
/// its status (a DELETE may have marked it Deleting meanwhile). Its child,
/// published in the shared child slot, is stopped by the next DELETE.
async fn release_after_panic(state: &AppState, id: Uuid, op: u64) {
    let mut table = state.instances.write().await;
    let mut warm = state.warm_pool();
    warm.release_evictions_of(op);
    if let Some(inst) = table.get_mut(&id) {
        if inst.owner.map(|owner| owner.op) == Some(op) {
            inst.owner = None;
            inst.transition(InstanceStatus::Failed);
            persist_best_effort(inst, "failed-operation");
        }
    }
}

// ---------------------------------------------------------------------------
// Cleanup owner
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StopMode {
    /// RPC `stop`, then SIGKILL (DELETE).
    Graceful,
    /// SIGKILL right away (failed create); a child that does not exit in time
    /// is reaped in the background and the entry stays `Deleting` until then.
    Kill {
        signal: Signal,
        wait: Duration,
        retry: Duration,
    },
}

const KILL_STOP: StopMode = StopMode::Kill {
    signal: Signal::SIGKILL,
    wait: Duration::from_secs(10),
    retry: Duration::from_secs(5),
};

#[derive(Debug)]
pub(crate) enum CleanupOutcome {
    /// Backend resources, process and datadir are gone; the entry was
    /// removed and its ports released.
    Removed(Box<ShadowInstance>),
    /// The backend cleanup succeeded but the caller asked to keep the entry
    /// (an uncertain prepared create): it is `Failed` for a delayed retry.
    Kept,
    /// The child did not exit yet; a background task finishes the cleanup.
    Deferred,
    /// Cleanup failed; the entry is `Failed`, kept for retry.
    Failed(String),
}

/// Clean up instance `id` on behalf of the operation `op` that owns it, then
/// remove it. Marks it `Deleting` first. Only the owner calls this, so it
/// runs at most once per instance at a time.
async fn cleanup_owned(
    state: &Arc<AppState>,
    id: Uuid,
    op: u64,
    stop: StopMode,
    keep_after_backend: bool,
) -> CleanupOutcome {
    let mut inst = {
        let mut table = state.instances.write().await;
        let Some(entry) = table.get_mut(&id) else {
            return CleanupOutcome::Failed(format!("instance {} is no longer tracked", id));
        };
        if entry.owner.map(|owner| owner.op) != Some(op) {
            return CleanupOutcome::Failed(format!(
                "instance {} is owned by another operation",
                id
            ));
        }
        if entry.status != InstanceStatus::Deleting {
            entry.transition(InstanceStatus::Deleting);
            persist_best_effort(entry, "deleting");
        }
        entry.clone()
    };

    if let Err(e) = stop_forward_resume(state, id).await {
        return fail_cleanup(state, id, op, e).await;
    }
    state.hook(HookPoint::DeleteBackendCleanup).await;

    if inst.backend == InstanceBackend::PreparedVolume {
        if inst.prepared_volume.is_some() {
            if let Err(e) = cleanup_prepared_volume_instance(&state.config, &inst).await {
                warn!("Prepared-volume cleanup failed for instance {}: {}", id, e);
                return fail_cleanup(
                    state,
                    id,
                    op,
                    format!("Prepared-volume cleanup failed: {}", e),
                )
                .await;
            }
        }
        if keep_after_backend {
            let mut table = state.instances.write().await;
            if let Some(entry) = table.get_mut(&id) {
                if entry.owner.map(|owner| owner.op) == Some(op) {
                    entry.owner = None;
                    entry.transition(InstanceStatus::Failed);
                    persist_best_effort(entry, "cleanup-retry");
                }
            }
            return CleanupOutcome::Kept;
        }
    }

    match stop {
        StopMode::Graceful => {
            if let Err(e) = stop_instance_process(&state.config, &mut inst).await {
                warn!("Error stopping instance {}: {}", id, e);
                return fail_cleanup(state, id, op, format!("Local cleanup failed: {}", e)).await;
            }
        }
        StopMode::Kill {
            signal,
            wait,
            retry,
        } => {
            if let Some(child) = inst.pid.get() {
                signal_child(child, signal);
                if wait_child_exit(child, wait).await != ChildState::Exited {
                    error!(
                        "dogecoind PID {} for instance {} did not exit after {:?}; keeping its datadir and ports until it does",
                        child, id, signal
                    );
                    let state = state.clone();
                    tokio::spawn(async move {
                        loop {
                            tokio::time::sleep(retry).await;
                            if reap_child(child) == ChildState::Exited {
                                info!(
                                    "dogecoind PID {} for instance {} exited; finishing cleanup",
                                    child, id
                                );
                                inst.pid.clear_if(child);
                                let _ = finish_removal(&state, id, op, &inst).await;
                                return;
                            }
                        }
                    });
                    return CleanupOutcome::Deferred;
                }
                inst.pid.clear_if(child);
            }
        }
    }

    finish_removal(state, id, op, &inst).await
}

/// Remove the datadir, then the entry (which releases its ports).
async fn finish_removal(
    state: &Arc<AppState>,
    id: Uuid,
    op: u64,
    inst: &ShadowInstance,
) -> CleanupOutcome {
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
            id,
            e
        );
        return fail_cleanup(state, id, op, format!("Datadir cleanup failed: {}", e)).await;
    }

    let removed = {
        let mut table = state.instances.write().await;
        match table.get(&id) {
            Some(entry) if entry.owner.map(|owner| owner.op) == Some(op) => {
                table.remove(&id).map(|(inst, _lease)| Box::new(inst))
            }
            _ => None,
        }
    };
    state.forget_chain_lock(id);
    match removed {
        Some(inst) => CleanupOutcome::Removed(inst),
        None => CleanupOutcome::Failed(format!("instance {} changed owner during cleanup", id)),
    }
}

async fn fail_cleanup(state: &AppState, id: Uuid, op: u64, error: String) -> CleanupOutcome {
    let mut table = state.instances.write().await;
    if let Some(entry) = table.get_mut(&id) {
        if entry.owner.map(|owner| owner.op) == Some(op) {
            entry.owner = None;
            entry.transition(InstanceStatus::Failed);
            persist_best_effort(entry, "cleanup-failed");
        }
    }
    CleanupOutcome::Failed(error)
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

// ---------------------------------------------------------------------------
// Create
// ---------------------------------------------------------------------------

fn admit_error(error: AdmitError, name: &str) -> ApiError {
    match error {
        AdmitError::DuplicateName => api_error(
            StatusCode::CONFLICT,
            "DUPLICATE_NAME",
            format!("Instance with name '{}' already exists", name),
        ),
        AdmitError::MaxInstances => api_error(
            StatusCode::TOO_MANY_REQUESTS,
            "MAX_INSTANCES",
            "Maximum instance limit reached",
        ),
    }
}

/// Create a new shadow fork instance
pub(crate) async fn create_instance(
    State(state): State<Arc<AppState>>,
    Json(req): Json<CreateInstanceRequest>,
) -> Result<Json<CreateInstanceResponse>, ApiError> {
    let create_start = Instant::now();

    validate_instance_name(&req.name).map_err(|error| bad_request("INVALID_NAME", error))?;

    // Early duplicate check (the authoritative one is in `admit`).
    if state.instances.read().await.name_taken(&req.name) {
        return Err(admit_error(AdmitError::DuplicateName, &req.name));
    }

    let use_reflinks = req
        .use_reflinks
        .unwrap_or(state.config.instance.default_use_reflinks);
    let disabled_features = req.disabled_features.clone().unwrap_or_default();
    if disabled_features.len() > MAX_DISABLED_FEATURES {
        return Err(bad_request(
            "TOO_MANY_DISABLED_FEATURES",
            format!(
                "disabled_features may hold at most {} entries",
                MAX_DISABLED_FEATURES
            ),
        ));
    }
    let fork_features = ForkFeatures::from_disabled(&disabled_features)
        .map_err(|error| api_error(StatusCode::BAD_REQUEST, "UNKNOWN_DISABLED_FEATURE", error))?;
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
    .map_err(|()| admit_error(AdmitError::DuplicateName, &req.name))?
    {
        return Ok(Json(CreateInstanceResponse { instance: info }));
    }

    let create_permit = state
        .create_semaphore
        .clone()
        .try_acquire_owned()
        .map_err(|_| {
            api_error(
                StatusCode::TOO_MANY_REQUESTS,
                "CREATE_IN_PROGRESS",
                "Another shadow fork create is already in progress",
            )
        })?;

    if fork_height > 0 {
        create_preflight(&state, fork_height).await?;
    }

    let id = Uuid::new_v4();
    let op = next_op();
    let datadir = state.config.instance.data_root.join(id.to_string());
    let instance = ShadowInstance {
        id,
        name: req.name.clone(),
        backend: state.config.instance.instance_backend,
        requested_fork_height,
        fork_height,
        rpc_port: 0,
        p2p_port: 0,
        rpc_host: None,
        datadir: datadir.clone(),
        rpc_user: "shadow".to_string(),
        rpc_password: String::new(), // Generated later
        pid: Default::default(),
        prepared_volume: None,
        health_degraded: false,
        runtime_actual_height: None,
        created_at: SystemTime::now(),
        status: InstanceStatus::Starting,
        generation: 0,
        deleting_counted: false,
        owner: Some(Owner {
            kind: OwnerKind::Create,
            op,
        }),
        health_failures: 0,
    };

    // Name check, limit and insert in one locked section.
    let evicted = {
        let mut table = state.instances.write().await;
        let mut warm = state.warm_pool();
        admit(
            &mut table,
            &mut warm,
            state.config.instance.max_instances,
            instance.clone(),
            op,
        )
        .map_err(|e| admit_error(e, &req.name))?
    };

    info!(
        "Create request accepted: instance={} name={} fork_height={} use_reflinks={} startup_timeout_s={} disabled_features={:?}",
        id,
        req.name,
        fork_height,
        use_reflinks,
        startup_timeout.as_secs(),
        disabled_features
    );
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

    let work_state = state.clone();
    let name = req.name.clone();
    let result = run_supervised(&state, id, op, async move {
        let _create_permit = create_permit;
        run_create(
            work_state,
            instance,
            evicted,
            CreateParams {
                use_reflinks,
                startup_timeout,
                fork_features,
                fork_height_mode: if requested_fork_height.is_some() {
                    ForkHeightMode::Requested
                } else {
                    ForkHeightMode::AutoDetect
                },
                disabled_features,
                create_start,
            },
        )
        .await
    })
    .await;
    match result {
        Some(result) => result.map(|instance| Json(CreateInstanceResponse { instance })),
        None => Err(api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "INTERNAL_ERROR",
            format!(
                "Create of '{}' failed unexpectedly; instance {} was kept as failed for DELETE",
                name, id
            ),
        )),
    }
}

/// Source-height and forward-delta checks that need no instance.
async fn create_preflight(state: &AppState, fork_height: u64) -> Result<(), ApiError> {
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
        return Err(api_error(StatusCode::BAD_REQUEST, code, error));
    }

    if state.config.instance.instance_backend == InstanceBackend::PreparedVolume {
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
                    return Err(api_error(StatusCode::BAD_REQUEST, code, error));
                }
            }
        }
    }
    Ok(())
}

struct CreateParams {
    use_reflinks: bool,
    startup_timeout: Duration,
    fork_features: ForkFeatures,
    fork_height_mode: ForkHeightMode,
    disabled_features: Vec<String>,
    create_start: Instant,
}

/// The body of a create, run as the owner of the admitted entry.
async fn run_create(
    state: Arc<AppState>,
    instance: ShadowInstance,
    evicted: Option<ShadowInstance>,
    params: CreateParams,
) -> Result<InstanceInfo, ApiError> {
    let id = instance.id;
    let op = instance.owner.expect("create owns its instance").op;

    // A warm slot gave this create its capacity: it must be gone before this
    // instance uses ports or starts a node.
    if let Some(slot) = evicted {
        if !finish_assigned_eviction(&state, &slot).await {
            drop_reservation(&state, id, op).await;
            return Err(api_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "WARM_EVICTION_FAILED",
                "A warm-pool instance had to be stopped to make room and did not stop; retry later",
            ));
        }
    }

    let lease = match state.lease_ports() {
        Some(lease) => Some(lease),
        None if evict_one_for_ports(&state).await => state.lease_ports(),
        None => None,
    };
    let Some(lease) = lease else {
        drop_reservation(&state, id, op).await;
        return Err(api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "NO_PORTS",
            "No ports available",
        ));
    };
    let mut local_instance = instance;
    local_instance.rpc_port = lease.rpc_port();
    local_instance.p2p_port = lease.p2p_port();
    state.instances.write().await.set_lease(id, lease);

    let datadir = local_instance.datadir.clone();
    let setup_result = match state.config.instance.instance_backend {
        InstanceBackend::LocalCopy => {
            setup_instance(
                &state.config,
                &mut local_instance,
                &datadir,
                params.use_reflinks,
                params.fork_height_mode,
                params.startup_timeout,
                params.fork_features,
            )
            .await
        }
        InstanceBackend::PreparedVolume => {
            setup_instance_prepared_volume(
                Some(&state),
                &state.config,
                &mut local_instance,
                &datadir,
                params.fork_height_mode,
                params.startup_timeout,
                params.fork_features,
            )
            .await
        }
    };

    // An uncertain prepared create may still allocate cloud resources after
    // one cleanup pass, whatever the client is told: keep its record.
    let uncertain = matches!(
        &setup_result,
        Err((_, code)) if should_keep_prepared_volume_after_cleanup_success(code, &local_instance)
    );
    // Publish the result, or find out that a DELETE asked us to stop.
    let error = {
        let mut table = state.instances.write().await;
        let entry = table
            .get_mut(&id)
            .expect("an owned instance stays in the table");
        sync_from_creator(entry, &local_instance);
        match setup_result {
            Ok(_) if entry.status == InstanceStatus::Starting => {
                entry.owner = None;
                entry.transition(InstanceStatus::Running);
                persist_best_effort(entry, "instance");
                let info = InstanceInfo::from_config(entry, &state.config);
                drop(table);
                info!(
                    "Created shadow fork instance: {} ({}) total_s={:.1}",
                    info.name,
                    info.id,
                    params.create_start.elapsed().as_secs_f64()
                );
                append_audit_event(
                    &state.config,
                    json!({
                        "event": "create_succeeded",
                        "instance": instance_audit_json(&local_instance),
                        "total_s": params.create_start.elapsed().as_secs_f64(),
                    }),
                );
                return Ok(info);
            }
            Ok(_) => (
                "Instance was deleted during creation".to_string(),
                "CREATION_ABORTED",
            ),
            Err(_) if entry.status == InstanceStatus::Deleting => (
                "Instance was deleted during creation".to_string(),
                "CREATION_ABORTED",
            ),
            Err(error) => error,
        }
    };
    let (msg, code) = error;
    let keep = uncertain;
    let outcome = cleanup_owned(&state, id, op, KILL_STOP, keep).await;

    let status = match code {
        "CREATION_ABORTED" => StatusCode::CONFLICT,
        "FORK_HEIGHT_AHEAD_OF_BOOTSTRAP"
        | "FORK_HEIGHT_AHEAD_OF_SOURCE"
        | "PREPARED_BASE_HEIGHT_MISSING"
        | PREPARED_FORWARD_DELTA_TOO_LARGE => StatusCode::BAD_REQUEST,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    let (status, response_code, error) = match outcome {
        CleanupOutcome::Removed(_) | CleanupOutcome::Deferred => (status, code, msg.clone()),
        CleanupOutcome::Kept => (
            StatusCode::INTERNAL_SERVER_ERROR,
            "CLEANUP_RETRY_REQUIRED",
            format!(
                "Create failed with {}; prepared-volume cleanup was attempted and instance {} was kept for delayed DELETE/GC retry",
                code, id
            ),
        ),
        CleanupOutcome::Failed(cleanup_error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            "CLEANUP_FAILED",
            format!(
                "Create failed with {}; cleanup also failed and the instance was kept for DELETE retry: {}",
                code, cleanup_error
            ),
        ),
    };
    warn!(
        "Create request failed: instance={} name={} code={} status={} total_s={:.1}",
        id,
        local_instance.name,
        code,
        status.as_u16(),
        params.create_start.elapsed().as_secs_f64()
    );
    append_audit_event(
        &state.config,
        json!({
            "event": "create_failed",
            "instance_id": id,
            "name": local_instance.name,
            "code": code,
            "status": status.as_u16(),
            "error": msg,
            "response_code": response_code,
            "disabled_features": params.disabled_features,
            "total_s": params.create_start.elapsed().as_secs_f64(),
        }),
    );
    Err(api_error(status, response_code, error))
}

/// Copy what setup learned into the table entry (the entry is what cleanup,
/// DELETE and recovery see). The child slot is already shared.
fn sync_from_creator(entry: &mut ShadowInstance, local: &ShadowInstance) {
    entry.requested_fork_height = local.requested_fork_height;
    entry.fork_height = local.fork_height;
    entry.rpc_host = local.rpc_host.clone();
    entry.rpc_user = local.rpc_user.clone();
    entry.rpc_password = local.rpc_password.clone();
    entry.prepared_volume = local.prepared_volume.clone();
}

/// Abandon an admitted entry that never got resources (no ports, no datadir).
async fn drop_reservation(state: &AppState, id: Uuid, op: u64) {
    let mut table = state.instances.write().await;
    if table
        .get(&id)
        .is_some_and(|entry| entry.owner.map(|owner| owner.op) == Some(op))
    {
        drop(table.remove(&id));
    }
    state.warm_pool().release_evictions_of(op);
}

// ---------------------------------------------------------------------------
// Delete
// ---------------------------------------------------------------------------

#[derive(Debug)]
pub(crate) enum DeleteOutcome {
    /// Cleanup finished; the instance is gone (204).
    Deleted,
    /// Another operation owns the instance and will finish the cleanup, or
    /// the cleanup continues in the background (202).
    Accepted,
}

/// Delete (stop and cleanup) an instance
pub(crate) async fn delete_instance(
    State(state): State<Arc<AppState>>,
    Path(id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    match delete_instance_inner(&state, id).await {
        Ok(DeleteOutcome::Deleted) => Ok(StatusCode::NO_CONTENT),
        Ok(DeleteOutcome::Accepted) => Ok(StatusCode::ACCEPTED),
        Err((status, err)) => Err((status, Json(err))),
    }
}

pub(crate) async fn delete_instance_inner(
    state: &Arc<AppState>,
    id: Uuid,
) -> Result<DeleteOutcome, (StatusCode, ErrorResponse)> {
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
    let chain_guard = state.chain_lock(id).lock_owned().await;
    let op = next_op();
    {
        let mut table = state.instances.write().await;
        let entry = table.get_mut(&id).ok_or_else(not_found)?;
        if let Some(owner) = entry.owner {
            if entry.status != InstanceStatus::Deleting {
                entry.transition(InstanceStatus::Deleting);
                persist_best_effort(entry, "deleting");
            }
            info!(
                "Delete of instance {} accepted; the in-flight {:?} finishes the cleanup",
                id, owner.kind
            );
            append_audit_event(
                &state.config,
                json!({
                    "event": "delete_deferred",
                    "instance": instance_audit_json(entry),
                    "owner": format!("{:?}", owner.kind),
                }),
            );
            return Ok(DeleteOutcome::Accepted);
        }
        entry.owner = Some(Owner {
            kind: OwnerKind::Delete,
            op,
        });
        append_audit_event(
            &state.config,
            json!({
                "event": "delete_requested",
                "instance": instance_audit_json(entry),
            }),
        );
    }

    let work_state = state.clone();
    let outcome = run_supervised(state, id, op, async move {
        let _chain_guard = chain_guard;
        cleanup_owned(&work_state, id, op, StopMode::Graceful, false).await
    })
    .await;
    let error = match outcome {
        Some(CleanupOutcome::Removed(instance)) => {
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
            return Ok(DeleteOutcome::Deleted);
        }
        Some(CleanupOutcome::Deferred) => return Ok(DeleteOutcome::Accepted),
        Some(CleanupOutcome::Failed(error)) => error,
        Some(CleanupOutcome::Kept) => "cleanup kept the instance".to_string(),
        None => "the delete task failed unexpectedly".to_string(),
    };
    append_audit_event(
        &state.config,
        json!({
            "event": "delete_failed",
            "instance_id": id,
            "code": "CLEANUP_FAILED",
            "error": error,
        }),
    );
    Err((
        StatusCode::INTERNAL_SERVER_ERROR,
        ErrorResponse {
            error: format!("{}; instance was kept for retry", error),
            code: "CLEANUP_FAILED".to_string(),
        },
    ))
}

// ---------------------------------------------------------------------------
// Start
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StartMode {
    /// `POST /start`: from Stopped or Failed.
    Api,
    /// Restart recovery: from Stopped only.
    AutoStart,
}

/// Start a stopped/failed instance by re-spawning dogecoind
pub(crate) async fn start_instance(
    State(state): State<Arc<AppState>>,
    Path(id): Path<Uuid>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let instance = start_local_instance(&state, id, StartMode::Api).await?;
    let info = InstanceInfo::from_config(&instance, &state.config);
    info!("Started instance: {} ({})", info.name, info.id);
    Ok(Json(json!({ "instance": info })))
}

/// Start (or auto-start) a local-copy instance. One compare-and-swap moves it
/// to Starting and makes this call its owner; the child is spawned and
/// published inside a locked section, so a concurrent DELETE either sees the
/// child or sees that none was started.
pub(crate) async fn start_local_instance(
    state: &Arc<AppState>,
    id: Uuid,
    mode: StartMode,
) -> Result<ShadowInstance, ApiError> {
    let op = next_op();
    let (snapshot, previous_status, evicted) = {
        let mut table = state.instances.write().await;
        let Some(inst) = table.get(&id) else {
            return Err(api_error(
                StatusCode::NOT_FOUND,
                "NOT_FOUND",
                format!("Instance {} not found", id),
            ));
        };
        let (status, backend, owner, datadir, child_slot) = (
            inst.status,
            inst.backend,
            inst.owner,
            inst.datadir.clone(),
            inst.pid.clone(),
        );
        if status == InstanceStatus::Running {
            return Err(api_error(
                StatusCode::BAD_REQUEST,
                "ALREADY_RUNNING",
                "Instance is already running",
            ));
        }
        if backend == InstanceBackend::PreparedVolume {
            return Err(api_error(
                StatusCode::BAD_REQUEST,
                "BACKEND_NOT_IMPLEMENTED",
                "start is not implemented for INSTANCE_BACKEND=prepared_volume yet",
            ));
        }
        let startable = match mode {
            StartMode::Api => matches!(status, InstanceStatus::Stopped | InstanceStatus::Failed),
            StartMode::AutoStart => status == InstanceStatus::Stopped,
        };
        if owner.is_some() || !startable {
            return Err(api_error(
                StatusCode::CONFLICT,
                "NOT_STARTABLE",
                format!("Instance cannot be started in status {:?}", status),
            ));
        }
        if table.values().any(|other| {
            other.id != id
                && other.name == inst.name
                && matches!(
                    other.status,
                    InstanceStatus::Starting | InstanceStatus::Running | InstanceStatus::Deleting
                )
        }) {
            return Err(api_error(
                StatusCode::CONFLICT,
                "DUPLICATE_NAME",
                "Another active instance has this name; DELETE this conflicting record or its namesake before starting",
            ));
        }
        if let Some(reason) = legacy_conf_refusal(&datadir) {
            return Err(api_error(StatusCode::CONFLICT, "LEGACY_INSTANCE", reason));
        }
        if let Some(child) = child_slot.get() {
            if reap_child(child) == ChildState::Running {
                return Err(api_error(
                    StatusCode::CONFLICT,
                    "CHILD_STILL_RUNNING",
                    format!(
                        "dogecoind PID {} of this instance is still running; DELETE the instance instead",
                        child
                    ),
                ));
            }
            child_slot.clear_if(child);
        }
        let ports_owned = table
            .lease_mut(&id)
            .is_some_and(|lease| lease.try_complete());
        if !ports_owned {
            return Err(api_error(
                StatusCode::CONFLICT,
                "PORT_CONFLICT",
                "This instance's ports belong to another instance; it cannot start until they are free",
            ));
        }
        let evicted = {
            let mut warm = state.warm_pool();
            reserve_capacity(
                &table,
                &mut warm,
                state.config.instance.max_instances,
                Some(op),
            )
            .map_err(|e| admit_error(e, ""))?
        };
        let inst = table.get_mut(&id).expect("checked above");
        let previous_status = inst.status;
        inst.owner = Some(Owner {
            kind: OwnerKind::Start,
            op,
        });
        inst.transition(InstanceStatus::Starting);
        (inst.clone(), previous_status, evicted)
    };

    let work_state = state.clone();
    let result = run_supervised(state, id, op, async move {
        run_start(work_state, snapshot, previous_status, evicted).await
    })
    .await;
    result.unwrap_or_else(|| {
        Err(api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "INTERNAL_ERROR",
            "start failed unexpectedly; the instance was marked failed",
        ))
    })
}

async fn run_start(
    state: Arc<AppState>,
    mut instance: ShadowInstance,
    previous_status: InstanceStatus,
    evicted: Option<ShadowInstance>,
) -> Result<ShadowInstance, ApiError> {
    let id = instance.id;
    let op = instance.owner.expect("start owns its instance").op;

    if let Some(slot) = evicted {
        if !finish_assigned_eviction(&state, &slot).await {
            give_up_start(&state, id, op, previous_status).await;
            return Err(api_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "WARM_EVICTION_FAILED",
                "A warm-pool instance had to be stopped to make room and did not stop; retry later",
            ));
        }
    }

    let mut cmd = match prepare_dogecoind_command(&state.config, &instance) {
        Ok(cmd) => cmd,
        Err(e) => {
            return Err(start_failed(
                &state,
                id,
                op,
                "SPAWN_FAILED",
                format!("Failed to spawn dogecoind: {}", e),
            )
            .await);
        }
    };
    // Fork and publish under the lock: DELETE sees either the child or
    // the Deleting status we check here.
    let spawned = {
        let table = state.instances.write().await;
        match table.get(&id) {
            Some(entry) if entry.status == InstanceStatus::Starting => {
                Some(spawn_tracked_child(&mut cmd).map(|child| entry.pid.set(child)))
            }
            _ => None,
        }
    };
    match spawned {
        None => return Err(start_aborted(&state, id, op).await),
        Some(Err(e)) => {
            return Err(start_failed(
                &state,
                id,
                op,
                "SPAWN_FAILED",
                format!("Failed to spawn dogecoind: {}", e),
            )
            .await);
        }
        Some(Ok(())) => {}
    }
    info!(
        "Spawned dogecoind with PID {:?} for instance {}",
        instance.pid.get(),
        id
    );

    let rpc = tokio::select! {
        result = wait_for_rpc(&state.config, &instance, Duration::from_secs(600)) => Some(result),
        () = wait_until_deleting(&state, id) => None,
    };
    match rpc {
        None => Err(start_aborted(&state, id, op).await),
        Some(Err(e)) => {
            warn!("Instance {} started but RPC failed: {}", id, e);
            if let Err(stop_error) = stop_instance_process(&state.config, &mut instance).await {
                warn!(
                    "Could not stop dogecoind of instance {}: {}",
                    id, stop_error
                );
            }
            Err(start_failed(
                &state,
                id,
                op,
                "RPC_TIMEOUT",
                format!("dogecoind started but RPC not responsive: {}", e),
            )
            .await)
        }
        Some(Ok(())) => {
            let mut table = state.instances.write().await;
            match table.get_mut(&id) {
                Some(entry) if entry.status == InstanceStatus::Starting => {
                    entry.owner = None;
                    entry.transition(InstanceStatus::Running);
                    persist_best_effort(entry, "instance");
                    Ok(entry.clone())
                }
                _ => {
                    drop(table);
                    Err(start_aborted(&state, id, op).await)
                }
            }
        }
    }
}

/// Resolves once the instance is gone or marked Deleting.
async fn wait_until_deleting(state: &AppState, id: Uuid) {
    loop {
        tokio::time::sleep(Duration::from_millis(250)).await;
        let table = state.instances.read().await;
        if table
            .get(&id)
            .is_none_or(|entry| entry.status == InstanceStatus::Deleting)
        {
            return;
        }
    }
}

/// A DELETE arrived during the start: this owner does the cleanup.
async fn start_aborted(state: &Arc<AppState>, id: Uuid, op: u64) -> ApiError {
    let outcome = cleanup_owned(state, id, op, StopMode::Graceful, false).await;
    info!("Start of instance {} aborted by DELETE: {:?}", id, outcome);
    api_error(
        StatusCode::CONFLICT,
        "START_ABORTED",
        "Instance was deleted during start",
    )
}

async fn start_failed(
    state: &Arc<AppState>,
    id: Uuid,
    op: u64,
    code: &str,
    error: String,
) -> ApiError {
    let deleting = {
        let mut table = state.instances.write().await;
        match table.get_mut(&id) {
            Some(entry) if entry.owner.map(|owner| owner.op) == Some(op) => {
                if entry.status == InstanceStatus::Deleting {
                    true
                } else {
                    entry.owner = None;
                    entry.transition(InstanceStatus::Failed);
                    // Persisted, so a restart does not auto-start it.
                    persist_best_effort(entry, "start-failed");
                    false
                }
            }
            _ => false,
        }
    };
    if deleting {
        return start_aborted(state, id, op).await;
    }
    api_error(StatusCode::INTERNAL_SERVER_ERROR, code, error)
}

/// Undo a start that never spawned anything (its warm eviction failed).
async fn give_up_start(state: &Arc<AppState>, id: Uuid, op: u64, previous_status: InstanceStatus) {
    let deleting = {
        let mut table = state.instances.write().await;
        let mut warm = state.warm_pool();
        let deleting = match table.get_mut(&id) {
            Some(entry) if entry.owner.map(|owner| owner.op) == Some(op) => {
                if entry.status == InstanceStatus::Deleting {
                    // This start never spawned: its donor takes back capacity,
                    // while the existing owner still finishes the pending DELETE.
                    entry.deleting_counted = false;
                    true
                } else {
                    entry.owner = None;
                    entry.transition(previous_status);
                    false
                }
            }
            _ => false,
        };
        warm.release_evictions_of(op);
        deleting
    };
    if deleting {
        let _ = cleanup_owned(state, id, op, StopMode::Graceful, false).await;
    }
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
    use crate::config::{Config, InstanceBackend};
    use crate::dogecoind::generate_config;
    use crate::instance::state::{AppState, HookAction, HookPoint, ResumeHandle};
    use crate::instance::warm_pool::WarmSlotState;
    use crate::instance::{InstanceStatus, Owner, OwnerKind, PreparedVolumeInstanceState};
    use crate::process::{reap_child, signal_child, ChildState};
    use crate::rpc::wait_for_rpc;
    use crate::test_support::{
        configure_loadblock_forward_test_io, reorg_request, spawn_mock_chain, spawn_sh,
        state_for_mock, test_config, test_instance, write_executable, MockChain,
    };

    fn prepared_state() -> PreparedVolumeInstanceState {
        PreparedVolumeInstanceState {
            namespace: "default".to_string(),
            service_name: "svc".to_string(),
            pod_name: "pod".to_string(),
            pvc_name: "pvc".to_string(),
            pv_name: Some("pv".to_string()),
            volume_id: Some("vol-123".to_string()),
            availability_zone: Some("us-east-1f".to_string()),
            resource_scope: Some("scope-a".to_string()),
            base_height: Some(123),
        }
    }

    /// A stopped local instance with a current conf and its own ports.
    async fn stopped_local(state: &AppState, name: &str) -> Uuid {
        let id = Uuid::new_v4();
        let datadir = state.config.instance.data_root.join(id.to_string());
        fs::create_dir_all(&datadir).unwrap();
        let lease = state.lease_ports().expect("ports");
        let mut instance = test_instance(id, name, datadir, SystemTime::now());
        instance.rpc_port = lease.rpc_port();
        instance.p2p_port = lease.p2p_port();
        instance.status = InstanceStatus::Stopped;
        generate_config(&mut instance, &state.config, ForkFeatures::default()).expect("conf");
        state
            .instances
            .write()
            .await
            .insert_owned(instance, Some(lease));
        id
    }

    /// A ready warm slot (no child) holding one unit of capacity.
    fn ready_warm_slot(state: &AppState) -> Uuid {
        let id = Uuid::new_v4();
        let datadir = state.config.instance.data_root.join(id.to_string());
        fs::create_dir_all(&datadir).unwrap();
        let mut inst = test_instance(id, "__warm-slot", datadir, SystemTime::now());
        inst.status = InstanceStatus::Warm;
        let lease = state.lease_ports();
        state.warm_pool().insert_ready_for_test(inst, lease);
        id
    }

    fn pause_at(state: &AppState, point: HookPoint) -> (Arc<Notify>, Arc<Notify>) {
        let reached = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        state.set_hook(
            point,
            Some(HookAction::Pause {
                reached: reached.clone(),
                release: release.clone(),
            }),
        );
        (reached, release)
    }

    async fn status_of(state: &AppState, id: Uuid) -> Option<InstanceStatus> {
        state
            .instances
            .read()
            .await
            .get(&id)
            .map(|inst| inst.status)
    }

    // ---------------------------------------------------------------
    // DELETE: failure keeps the instance, Failed, for retry.
    // ---------------------------------------------------------------

    /// spec/AdmissionCapacity.cfg: deleting a Failed record cannot acquire
    /// capacity that was already admitted to its replacement.
    #[tokio::test]
    async fn tla_delete_of_failed_instance_exceeds_max_instances() {
        for initial_status in [InstanceStatus::Failed, InstanceStatus::Stopped] {
            let tempdir = tempfile::tempdir().expect("tempdir");
            let mut config = test_config(tempdir.path().join("instances"));
            config.instance.max_instances = 1;
            let state = Arc::new(AppState::new(config));
            let failed_id = stopped_local(&state, "failed").await;
            {
                let mut table = state.instances.write().await;
                table
                    .get_mut(&failed_id)
                    .unwrap()
                    .transition(initial_status);
                let mut replacement = test_instance(
                    Uuid::new_v4(),
                    "replacement",
                    tempdir.path().join("replacement"),
                    SystemTime::now(),
                );
                replacement.status = InstanceStatus::Starting;
                let mut warm = state.warm_pool();
                admit(&mut table, &mut warm, 1, replacement, next_op())
                    .expect("Failed does not consume admission capacity");
                assert_eq!(table.counted() + warm.counted(), 1);
            }
            let (reached, release) = pause_at(&state, HookPoint::DeleteBackendCleanup);
            let deleting_state = state.clone();
            let deletion =
                tokio::spawn(
                    async move { delete_instance_inner(&deleting_state, failed_id).await },
                );
            tokio::time::timeout(Duration::from_secs(5), reached.notified())
                .await
                .expect("DELETE reached cleanup");
            let counted = state.instances.read().await.counted() + state.warm_pool().counted();
            // Always release and join cleanup before checking the budget.
            release.notify_one();
            deletion
                .await
                .expect("delete task")
                .expect("delete succeeds");
            assert!(
                counted <= state.config.instance.max_instances,
                "counted instances {counted} exceed MAX_INSTANCES={} during DELETE",
                state.config.instance.max_instances
            );
        }
    }

    /// spec/RecoveryStart.cfg: a recovered Failed namesake must not start
    /// alongside the record that was auto-started.
    #[tokio::test]
    async fn tla_start_of_recovered_name_collision_duplicates_live_names() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let daemon = tempdir.path().join("fake-dogecoind");
        write_executable(
            &daemon,
            "#!/bin/sh\nif [ \"$1\" = -version ]; then\n  echo 'Shadow fork capabilities: shadowfork-flags-v2 shadowfork-cut-v1'\nelse\n  exec sleep 30\nfi\n",
        );
        let cli = tempdir.path().join("fake-cli");
        write_executable(&cli, "#!/bin/sh\necho '{}'\n");
        let mut config = test_config(tempdir.path().join("instances"));
        config.instance.max_instances = 2;
        config.instance.dogecoind_path = daemon;
        config.instance.dogecoin_cli_path = cli;
        let before_restart = AppState::new(config.clone());
        // Simulate two retained on-disk records with the same name and
        // disjoint leased ports; no real node or network port is used.
        let a = stopped_local(&before_restart, "same-name").await;
        let b = stopped_local(&before_restart, "same-name").await;
        for id in [a, b] {
            persist_instance_metadata(&before_restart.instances.read().await[&id]).unwrap();
        }
        drop(before_restart);
        let state = Arc::new(AppState::new(config));
        crate::instance::recovery::recover_instances_from_disk(&state).await;
        let (stopped, failed) = {
            let table = state.instances.read().await;
            let stopped = [a, b]
                .into_iter()
                .find(|id| table[id].status == InstanceStatus::Stopped)
                .unwrap();
            let failed = [a, b]
                .into_iter()
                .find(|id| table[id].status == InstanceStatus::Failed)
                .unwrap();
            (stopped, failed)
        };
        let first = start_local_instance(&state, stopped, StartMode::AutoStart).await;
        let second = start_local_instance(&state, failed, StartMode::Api).await;
        let running = state
            .instances
            .read()
            .await
            .values()
            .filter(|inst| inst.status == InstanceStatus::Running && inst.name == "same-name")
            .count();
        // Stop and delete the winner, then verify the retained namesake can
        // start. Clean up exact tracked PIDs before asserting either result.
        if let Some(child) = state.instances.read().await[&stopped].pid.get() {
            signal_child(child, Signal::SIGKILL);
            assert_eq!(
                wait_child_exit(child, Duration::from_secs(5)).await,
                ChildState::Exited
            );
        }
        delete_instance_inner(&state, stopped)
            .await
            .expect("cleanup winner");
        let retry = start_local_instance(&state, failed, StartMode::Api).await;
        if let Some(child) = state.instances.read().await[&failed].pid.get() {
            signal_child(child, Signal::SIGKILL);
            assert_eq!(
                wait_child_exit(child, Duration::from_secs(5)).await,
                ChildState::Exited
            );
        }
        delete_instance_inner(&state, failed)
            .await
            .expect("cleanup namesake");
        first.expect("auto-start of the non-conflicting record succeeds");
        let err = second.expect_err("recovered namesake must be rejected");
        assert_eq!(err.0, StatusCode::CONFLICT);
        assert_eq!(err.1 .0.code, "DUPLICATE_NAME");
        assert!(err.1 .0.error.contains("DELETE"));
        assert_eq!(running, 1, "exactly one recovered namesake can run");
        retry.expect("namesake can start after the winner is deleted");
    }

    #[tokio::test]
    async fn failed_prepared_delete_keeps_instance_failed_for_retry() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let mut config = test_config(tempdir.path().join("instances"));
        config.instance.instance_backend = InstanceBackend::PreparedVolume;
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
        instance.prepared_volume = Some(prepared_state());
        state.instances.write().await.insert(id, instance);

        let err = delete_instance_inner(&state, id)
            .await
            .expect_err("cleanup failure should be returned");
        assert_eq!(err.1.code, "CLEANUP_FAILED");
        let instances = state.instances.read().await;
        assert_eq!(instances[&id].status, InstanceStatus::Failed);
        assert!(instances[&id].owner.is_none());
    }

    #[tokio::test]
    async fn failed_local_delete_keeps_instance_failed_for_retry() {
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
        assert_eq!(status_of(&state, id).await, Some(InstanceStatus::Failed));
        assert!(datadir_file.exists());
    }

    #[tokio::test]
    async fn panicking_delete_leaves_instance_failed_and_a_retry_deletes_it() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state = Arc::new(AppState::new(test_config(tempdir.path().join("instances"))));
        let id = stopped_local(&state, "panics").await;
        state.set_hook(HookPoint::DeleteBackendCleanup, Some(HookAction::Panic));

        let err = delete_instance_inner(&state, id).await.expect_err("panic");
        assert_eq!(err.1.code, "CLEANUP_FAILED");
        {
            let instances = state.instances.read().await;
            assert_eq!(instances[&id].status, InstanceStatus::Failed);
            assert!(
                instances[&id].owner.is_none(),
                "the dead delete released it"
            );
        }

        state.set_hook(HookPoint::DeleteBackendCleanup, None);
        assert!(matches!(
            delete_instance_inner(&state, id).await,
            Ok(DeleteOutcome::Deleted)
        ));
        assert!(status_of(&state, id).await.is_none());
    }

    #[tokio::test]
    async fn delete_of_an_owned_instance_is_accepted_and_left_to_the_owner() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state = Arc::new(AppState::new(test_config(tempdir.path().join("instances"))));
        let id = stopped_local(&state, "owned").await;
        let generation = {
            let mut table = state.instances.write().await;
            let inst = table.get_mut(&id).unwrap();
            inst.owner = Some(Owner {
                kind: OwnerKind::Start,
                op: 42,
            });
            inst.transition(InstanceStatus::Starting);
            inst.generation
        };

        assert!(matches!(
            delete_instance_inner(&state, id).await,
            Ok(DeleteOutcome::Accepted)
        ));
        let instances = state.instances.read().await;
        let inst = &instances[&id];
        assert_eq!(inst.status, InstanceStatus::Deleting);
        assert!(inst.generation > generation, "a stale writer is fenced off");
        assert_eq!(
            inst.owner.map(|owner| owner.op),
            Some(42),
            "owner token intact"
        );
        assert!(inst.datadir.exists(), "nothing cleaned up by the DELETE");
    }

    // ---------------------------------------------------------------
    // Forward resume vs DELETE.
    // ---------------------------------------------------------------

    fn register_fake_resume(
        state: &AppState,
        id: Uuid,
    ) -> (
        tokio::task::JoinHandle<()>,
        tokio::sync::watch::Sender<bool>,
    ) {
        let task = tokio::spawn(std::future::pending::<()>());
        let (done_tx, done_rx) = tokio::sync::watch::channel(false);
        state.resumes().insert(
            id,
            ResumeHandle {
                resume: 1,
                abort: task.abort_handle(),
                done: done_rx,
                cancelled: Default::default(),
            },
        );
        (task, done_tx)
    }

    #[tokio::test]
    async fn delete_waits_for_the_forward_resume_to_confirm_it_stopped() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state = Arc::new(AppState::new(test_config(tempdir.path().join("instances"))));
        let id = stopped_local(&state, "resuming").await;
        let (task, done_tx) = register_fake_resume(&state, id);

        let delete = tokio::spawn({
            let state = state.clone();
            async move { delete_instance_inner(&state, id).await }
        });
        // The resume is aborted; the DELETE keeps everything until it confirms.
        assert!(task.await.unwrap_err().is_cancelled());
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!delete.is_finished());
        assert_eq!(status_of(&state, id).await, Some(InstanceStatus::Deleting));
        done_tx.send(true).unwrap();
        assert!(matches!(delete.await.unwrap(), Ok(DeleteOutcome::Deleted)));
    }

    #[tokio::test]
    async fn delete_keeps_the_instance_if_the_resume_never_confirms() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let mut state = AppState::new(test_config(tempdir.path().join("instances")));
        state.resume_ack_timeout = Duration::from_millis(100);
        let state = Arc::new(state);
        let id = stopped_local(&state, "stuck-resume").await;
        let (_task, _done_tx) = register_fake_resume(&state, id);

        let err = delete_instance_inner(&state, id)
            .await
            .expect_err("unconfirmed resume");
        assert_eq!(err.1.code, "CLEANUP_FAILED");
        let instances = state.instances.read().await;
        assert_eq!(instances[&id].status, InstanceStatus::Failed);
        assert!(instances[&id].datadir.exists());
    }

    // ---------------------------------------------------------------
    // Create.
    // ---------------------------------------------------------------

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

    /// A provisioner that logs every call to `calls` and, on create, waits
    /// for `release` after touching `reached`.
    fn gated_provisioner(dir: &std::path::Path) -> (PathBuf, PathBuf, PathBuf, PathBuf) {
        gated_provisioner_with(dir, true)
    }

    /// With `create_ok == false` the create fails without reporting a volume
    /// id (an uncertain create: the volume may still appear later).
    fn gated_provisioner_with(
        dir: &std::path::Path,
        create_ok: bool,
    ) -> (PathBuf, PathBuf, PathBuf, PathBuf) {
        let script = dir.join("gated-provisioner.sh");
        let calls = dir.join("calls");
        let reached = dir.join("reached");
        let release = dir.join("release");
        write_executable(
            &script,
            &format!(
                r#"#!/usr/bin/env bash
set -euo pipefail
echo "$1" >> '{calls}'
if [[ "$1" == "create" ]]; then
  touch '{reached}'
  while [[ ! -e '{release}' ]]; do sleep 0.02; done
  {fail}
  printf '%s\n' '{{"namespace":"shadowfork","service_name":"svc","pod_name":"pod","pvc_name":"pvc","pv_name":"pv","volume_id":"vol-test","availability_zone":"us-east-1f","resource_scope":"scope-a","rpc_host":"svc.shadowfork.svc.cluster.local","base_height":200}}'
fi
exit 0
"#,
                calls = calls.display(),
                reached = reached.display(),
                release = release.display(),
                fail = if create_ok {
                    ""
                } else {
                    "echo 'create timed out' >&2; exit 1"
                },
            ),
        );
        (script, calls, reached, release)
    }

    fn prepared_config(dir: &std::path::Path, provisioner: PathBuf) -> Config {
        let mut config = test_config(dir.join("instances"));
        config.instance.instance_backend = InstanceBackend::PreparedVolume;
        config.prepared_volume.provisioner = provisioner;
        config.prepared_volume.namespace = "shadowfork".to_string();
        config.prepared_volume.resource_scope = "scope-a".to_string();
        config.prepared_volume.snapshot_id = Some("snap-123".to_string());
        config.prepared_volume.availability_zone = Some("us-east-1f".to_string());
        config.prepared_volume.image = "dogecoin:test".to_string();
        config.prepared_volume.base_height = Some(200);
        config.prepared_volume.max_forward_blocks = 10;
        config
    }

    /// Optional milestone projection for spec/Lifecycle.tla. Only this race
    /// test writes SHADOW_TLA_TRACE; credentials and paths are never emitted.
    async fn record_prepared_create_trace(action: &str, state: &AppState, id: Uuid) {
        use std::io::Write;
        let Some(path) = std::env::var_os("SHADOW_TLA_TRACE") else {
            return;
        };
        let table = state.instances.read().await;
        let projection = match table.get(&id) {
            Some(inst) => json!({
                "status": format!("{:?}", inst.status),
                "owner": inst.owner.map(|o| format!("{:?}", o.kind))
                    .unwrap_or_else(|| "None".to_string()),
                "intent": inst.prepared_volume.is_some(),
                "pending": inst.status == InstanceStatus::Deleting,
                "...": 0,
            }),
            None => json!({"status": "Deleted", "owner": "None", "pending": false,
                           "outcome": "Deleted", "...": 0}),
        };
        let mut trace = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(action == "PreflightOK")
            .append(action != "PreflightOK")
            .open(path)
            .expect("trace output");
        writeln!(
            trace,
            "{}",
            json!({"action": action, "state": {"x": projection}})
        )
        .expect("trace milestone");
    }

    #[tokio::test]
    async fn delete_during_prepared_create_is_cleaned_up_once_by_the_create() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).unwrap();
        fs::write(state_dir.join("shadow-height"), "200").unwrap();
        let (provisioner, calls, reached, release) = gated_provisioner(tempdir.path());
        let mut config = prepared_config(tempdir.path(), provisioner);
        let _source = configure_loadblock_forward_test_io(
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

        let create = tokio::spawn(create_instance(
            State(state.clone()),
            Json(CreateInstanceRequest {
                name: "deleted-mid-create".to_string(),
                fork_height: Some(203),
                use_reflinks: None,
                startup_timeout_secs: None,
                disabled_features: None,
            }),
        ));
        let deadline = Instant::now() + Duration::from_secs(10);
        while !reached.exists() {
            assert!(Instant::now() < deadline, "provisioner not reached");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let id = *state
            .instances
            .read()
            .await
            .keys()
            .next()
            .expect("admitted");

        record_prepared_create_trace("PreflightOK", &state, id).await;
        assert!(matches!(
            delete_instance_inner(&state, id).await,
            Ok(DeleteOutcome::Accepted)
        ));
        assert_eq!(status_of(&state, id).await, Some(InstanceStatus::Deleting));
        record_prepared_create_trace("Delete", &state, id).await;
        fs::write(&release, "").unwrap();

        let err = create.await.unwrap().expect_err("aborted");
        assert_eq!(err.0, StatusCode::CONFLICT);
        assert_eq!(err.1 .0.code, "CREATION_ABORTED");
        assert!(status_of(&state, id).await.is_none());
        let calls = fs::read_to_string(calls).unwrap();
        assert_eq!(calls.lines().collect::<Vec<_>>(), ["create", "delete"]);
        assert!(!state
            .config
            .instance
            .data_root
            .join(id.to_string())
            .exists());
        record_prepared_create_trace("Remove", &state, id).await;
    }

    #[tokio::test]
    async fn rejected_prepared_request_never_calls_the_provisioner() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let (provisioner, calls, _, _) = gated_provisioner(tempdir.path());
        let mut config = prepared_config(tempdir.path(), provisioner);
        config.instance.dogecoin_cli_path = PathBuf::from("/nonexistent/dogecoin-cli");
        let state = Arc::new(AppState::new(config));

        let err = create_instance(
            State(state.clone()),
            Json(CreateInstanceRequest {
                name: "too-far".to_string(),
                fork_height: Some(500),
                use_reflinks: None,
                startup_timeout_secs: None,
                disabled_features: None,
            }),
        )
        .await
        .expect_err("forward delta too large");
        assert_eq!(err.0, StatusCode::BAD_REQUEST);
        assert_eq!(err.1 .0.code, PREPARED_FORWARD_DELTA_TOO_LARGE);
        assert!(
            !calls.exists(),
            "no provisioner call for a rejected request"
        );
        assert!(state.instances.read().await.is_empty());
    }

    // ---------------------------------------------------------------
    // Start.
    // ---------------------------------------------------------------

    #[tokio::test]
    async fn start_at_the_limit_without_warm_slots_is_rejected() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let mut config = test_config(tempdir.path().join("instances"));
        config.instance.max_instances = 1;
        let state = Arc::new(AppState::new(config));
        let stopped = stopped_local(&state, "stopped").await;
        let running = stopped_local(&state, "running").await;
        state
            .instances
            .write()
            .await
            .get_mut(&running)
            .unwrap()
            .transition(InstanceStatus::Running);

        let err = start_local_instance(&state, stopped, StartMode::Api)
            .await
            .expect_err("limit");
        assert_eq!(err.0, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(err.1 .0.code, "MAX_INSTANCES");
        assert_eq!(
            status_of(&state, stopped).await,
            Some(InstanceStatus::Stopped)
        );
    }

    #[tokio::test]
    async fn deleting_namesake_blocks_start_until_cleanup_finishes() {
        let tempdir = tempfile::tempdir().unwrap();
        let mut config = test_config(tempdir.path().join("instances"));
        config.instance.dogecoind_path = PathBuf::from("/nonexistent/dogecoind");
        let state = Arc::new(AppState::new(config));
        let first = stopped_local(&state, "same-name").await;
        let second = stopped_local(&state, "same-name").await;
        let (reached, release) = pause_at(&state, HookPoint::DeleteBackendCleanup);
        let deletion = tokio::spawn({
            let state = state.clone();
            async move { delete_instance_inner(&state, first).await }
        });
        reached.notified().await;
        let blocked = start_local_instance(&state, second, StartMode::AutoStart).await;
        release.notify_one();
        deletion.await.unwrap().expect("cleanup");
        let err = blocked.expect_err("Deleting reserves the name even when uncounted");
        assert_eq!(err.0, StatusCode::CONFLICT);
        assert_eq!(err.1 .0.code, "DUPLICATE_NAME");
        let retry = start_local_instance(&state, second, StartMode::AutoStart).await;
        assert_eq!(retry.expect_err("missing binary").1 .0.code, "SPAWN_FAILED");
    }

    #[tokio::test]
    async fn start_without_its_ports_is_a_port_conflict() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state = Arc::new(AppState::new(test_config(tempdir.path().join("instances"))));
        let owner = stopped_local(&state, "owner").await;
        let (rpc, p2p) = {
            let table = state.instances.read().await;
            (table[&owner].rpc_port, table[&owner].p2p_port)
        };
        // A recovered instance that claims the same ports.
        let id = Uuid::new_v4();
        let datadir = state.config.instance.data_root.join(id.to_string());
        fs::create_dir_all(&datadir).unwrap();
        let mut inst = test_instance(id, "collides", datadir, SystemTime::now());
        inst.rpc_port = rpc;
        inst.p2p_port = p2p;
        inst.status = InstanceStatus::Failed;
        generate_config(&mut inst, &state.config, ForkFeatures::default()).unwrap();
        let lease = state.reserve_ports(rpc, p2p);
        assert!(!lease.is_complete());
        state
            .instances
            .write()
            .await
            .insert_owned(inst, Some(lease));

        let err = start_local_instance(&state, id, StartMode::Api)
            .await
            .expect_err("conflict");
        assert_eq!(err.1 .0.code, "PORT_CONFLICT");
        assert_eq!(status_of(&state, id).await, Some(InstanceStatus::Failed));
    }

    #[tokio::test]
    async fn start_evicts_a_warm_slot_and_a_second_start_or_admission_waits_its_turn() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let mut config = test_config(tempdir.path().join("instances"));
        config.instance.max_instances = 1;
        config.instance.dogecoind_path = PathBuf::from("/nonexistent/dogecoind");
        let state = Arc::new(AppState::new(config));
        let id = stopped_local(&state, "evicts").await;
        let namesake = stopped_local(&state, "evicts").await;
        let slot = ready_warm_slot(&state);
        let (reached, release) = pause_at(&state, HookPoint::EvictionTeardown);

        let start = tokio::spawn({
            let state = state.clone();
            async move { start_local_instance(&state, id, StartMode::Api).await }
        });
        reached.notified().await;
        // The slot's capacity now belongs to the start.
        let start_op = state.instances.read().await[&id].owner.unwrap().op;
        assert_eq!(
            state.warm_pool().state_of(&slot),
            Some(WarmSlotState::Evicting {
                for_op: Some(start_op)
            })
        );
        assert_eq!(state.warm_pool().counted(), 0);
        let again = start_local_instance(&state, id, StartMode::Api)
            .await
            .expect_err("already starting");
        assert_eq!(again.1 .0.code, "NOT_STARTABLE");
        for mode in [StartMode::Api, StartMode::AutoStart] {
            let err = start_local_instance(&state, namesake, mode)
                .await
                .expect_err("name reserved by Starting");
            assert_eq!(err.0, StatusCode::CONFLICT);
            assert_eq!(err.1 .0.code, "DUPLICATE_NAME");
            assert!(err.1 .0.error.contains("DELETE"));
        }
        {
            let table = state.instances.read().await;
            let mut warm = state.warm_pool();
            assert!(matches!(
                reserve_capacity(&table, &mut warm, 1, None),
                Err(AdmitError::MaxInstances)
            ));
        }

        release.notify_one();
        let err = start.await.unwrap().expect_err("no dogecoind binary");
        assert_eq!(err.1 .0.code, "SPAWN_FAILED");
        assert_eq!(state.warm_pool().len(), 0, "evicted slot is gone");
        let instances = state.instances.read().await;
        assert_eq!(instances[&id].status, InstanceStatus::Failed);
        assert!(instances[&id].owner.is_none());
    }

    /// A failed donor teardown must not briefly count both the donor and
    /// the create reservation while the caller is about to abandon admission.
    #[tokio::test]
    async fn failed_eviction_keeps_capacity_assigned_until_create_abandons() {
        let tempdir = tempfile::tempdir().unwrap();
        let state = Arc::new(AppState::new(test_config(tempdir.path().join("instances"))));
        let slot = ready_warm_slot(&state);
        let slot_dir = state.config.instance.data_root.join(slot.to_string());
        fs::remove_dir(&slot_dir).unwrap();
        fs::write(&slot_dir, "not a directory").unwrap();
        let id = Uuid::new_v4();
        let op = next_op();
        let donor = {
            let mut inst = test_instance(id, "new", tempdir.path().join("new"), SystemTime::now());
            inst.status = InstanceStatus::Starting;
            inst.owner = Some(Owner {
                kind: OwnerKind::Create,
                op,
            });
            let mut table = state.instances.write().await;
            let mut warm = state.warm_pool();
            admit(&mut table, &mut warm, 1, inst, op).unwrap().unwrap()
        };
        assert!(!finish_assigned_eviction(&state, &donor).await);
        {
            let table = state.instances.read().await;
            assert_eq!(table.counted() + state.warm_pool().counted(), 1);
        }
        drop_reservation(&state, id, op).await;
        let table = state.instances.read().await;
        assert!(!table.contains_key(&id));
        assert_eq!(table.counted() + state.warm_pool().counted(), 1);
        assert_eq!(
            state.warm_pool().state_of(&slot),
            Some(WarmSlotState::Evicting { for_op: None })
        );
    }

    #[tokio::test]
    async fn failed_start_eviction_returns_capacity_before_pending_delete_cleanup() {
        let tempdir = tempfile::tempdir().unwrap();
        let state = Arc::new(AppState::new(test_config(tempdir.path().join("instances"))));
        let id = stopped_local(&state, "delete-after-eviction-failure").await;
        let slot = ready_warm_slot(&state);
        let slot_dir = state.config.instance.data_root.join(slot.to_string());
        fs::remove_dir(&slot_dir).unwrap();
        fs::write(&slot_dir, "not a directory").unwrap();
        let (evicting, finish_eviction) = pause_at(&state, HookPoint::EvictionTeardown);
        let (cleaning, finish_cleanup) = pause_at(&state, HookPoint::DeleteBackendCleanup);
        let start = tokio::spawn({
            let state = state.clone();
            async move { start_local_instance(&state, id, StartMode::Api).await }
        });
        evicting.notified().await;
        assert!(matches!(
            delete_instance_inner(&state, id).await,
            Ok(DeleteOutcome::Accepted)
        ));
        finish_eviction.notify_one();
        cleaning.notified().await;
        let counted = {
            let table = state.instances.read().await;
            assert_eq!(table[&id].status, InstanceStatus::Deleting);
            table.counted() + state.warm_pool().counted()
        };
        finish_cleanup.notify_one();
        let err = start.await.unwrap().expect_err("eviction failed");
        assert_eq!(err.1 .0.code, "WARM_EVICTION_FAILED");
        assert_eq!(counted, 1, "only the donor counts during DELETE cleanup");
        assert!(status_of(&state, id).await.is_none());
        assert_eq!(state.warm_pool().counted(), 1);
    }

    #[tokio::test]
    async fn panic_during_eviction_restores_the_slot_count_and_fails_the_start() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let mut config = test_config(tempdir.path().join("instances"));
        config.instance.max_instances = 1;
        let state = Arc::new(AppState::new(config));
        let id = stopped_local(&state, "evict-panics").await;
        let slot = ready_warm_slot(&state);
        state.set_hook(HookPoint::EvictionTeardown, Some(HookAction::Panic));

        let err = start_local_instance(&state, id, StartMode::Api)
            .await
            .expect_err("panic");
        assert_eq!(err.0, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(
            state.warm_pool().state_of(&slot),
            Some(WarmSlotState::Evicting { for_op: None }),
            "the slot counts again until it is torn down"
        );
        assert_eq!(state.warm_pool().counted(), 1);
        let instances = state.instances.read().await;
        assert_eq!(instances[&id].status, InstanceStatus::Failed);
        assert!(instances[&id].owner.is_none());
    }

    #[tokio::test]
    async fn delete_during_start_is_cleaned_up_by_the_start() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let mut config = test_config(tempdir.path().join("instances"));
        config.instance.max_instances = 1;
        let state = Arc::new(AppState::new(config));
        let id = stopped_local(&state, "deleted-mid-start").await;
        ready_warm_slot(&state);
        let (reached, release) = pause_at(&state, HookPoint::EvictionTeardown);

        let start = tokio::spawn({
            let state = state.clone();
            async move { start_local_instance(&state, id, StartMode::Api).await }
        });
        reached.notified().await;
        assert!(matches!(
            delete_instance_inner(&state, id).await,
            Ok(DeleteOutcome::Accepted)
        ));
        release.notify_one();

        let err = start.await.unwrap().expect_err("aborted");
        assert_eq!(err.0, StatusCode::CONFLICT);
        assert_eq!(err.1 .0.code, "START_ABORTED");
        assert!(status_of(&state, id).await.is_none());
        assert!(!state
            .config
            .instance
            .data_root
            .join(id.to_string())
            .exists());
    }

    // ---------------------------------------------------------------
    // Chain operations vs DELETE.
    // ---------------------------------------------------------------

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

    /// Make `op` the owner of `id` (as a create would be).
    async fn own(state: &AppState, id: Uuid) -> u64 {
        let op = next_op();
        state.instances.write().await.get_mut(&id).unwrap().owner = Some(Owner {
            kind: OwnerKind::Create,
            op,
        });
        op
    }

    #[tokio::test]
    async fn crashed_startup_fails_fast_and_cleanup_sends_no_stale_signal() {
        let tempdir = tempfile::tempdir().unwrap();
        let state = Arc::new(AppState::new(test_config(tempdir.path().join("instances"))));
        let id = stopped_local(&state, "crashes").await;
        let instance = state.instances.read().await[&id].clone();
        fs::write(instance.datadir.join("dogecoind.log"), "boom\n").unwrap();
        instance.pid.set(spawn_sh("exit 1"));

        let started = Instant::now();
        let err = wait_for_rpc(&state.config, &instance, Duration::from_secs(120))
            .await
            .expect_err("child exited");
        assert!(err.to_string().contains("exited prematurely"), "{}", err);
        assert!(err.to_string().contains("boom"));
        assert!(started.elapsed() < Duration::from_secs(30));

        let child = instance.pid.get().unwrap();
        let op = own(&state, id).await;
        assert!(matches!(
            cleanup_owned(&state, id, op, KILL_STOP, false).await,
            CleanupOutcome::Removed(_)
        ));
        assert!(!signal_child(child, Signal::SIGKILL));
        assert!(!instance.datadir.exists());
        assert!(!state.port_in_use(instance.rpc_port));
    }

    #[tokio::test]
    async fn cleanup_keeps_datadir_and_ports_until_a_stuck_child_exits() {
        let tempdir = tempfile::tempdir().unwrap();
        let state = Arc::new(AppState::new(test_config(tempdir.path().join("instances"))));
        let id = stopped_local(&state, "stuck").await;
        let instance = state.instances.read().await[&id].clone();
        // Survives the cleanup signal (SIGTERM stands in for a SIGKILL that
        // has not taken effect yet). Wait until the trap is installed.
        let ready = tempdir.path().join("ready");
        let child = spawn_sh(&format!(
            "trap '' TERM; touch '{}'; while :; do sleep 0.05; done",
            ready.display()
        ));
        instance.pid.set(child);
        let deadline = Instant::now() + Duration::from_secs(10);
        while !ready.exists() {
            assert!(Instant::now() < deadline, "child did not start");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        let op = own(&state, id).await;
        let stop = StopMode::Kill {
            signal: Signal::SIGTERM,
            wait: Duration::from_millis(200),
            retry: Duration::from_millis(20),
        };
        assert!(matches!(
            cleanup_owned(&state, id, op, stop, false).await,
            CleanupOutcome::Deferred
        ));
        assert!(
            instance.datadir.exists(),
            "datadir kept while the child lives"
        );
        assert!(state.port_in_use(instance.rpc_port));
        assert_eq!(status_of(&state, id).await, Some(InstanceStatus::Deleting));
        assert_eq!(reap_child(child), ChildState::Running);

        assert!(signal_child(child, Signal::SIGKILL));
        let deadline = Instant::now() + Duration::from_secs(10);
        while instance.datadir.exists() || state.port_in_use(instance.rpc_port) {
            assert!(Instant::now() < deadline, "deferred cleanup did not finish");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(!state.port_in_use(instance.p2p_port));
        assert!(status_of(&state, id).await.is_none());
    }

    #[tokio::test]
    async fn a_child_published_before_a_panic_is_stopped_by_the_next_delete() {
        let tempdir = tempfile::tempdir().unwrap();
        let state = Arc::new(AppState::new(test_config(tempdir.path().join("instances"))));
        let id = stopped_local(&state, "orphan").await;
        let op = own(&state, id).await;
        let worker_state = state.clone();
        let child = spawn_sh("while :; do sleep 0.05; done");
        // The owner publishes its child in the shared slot, then panics.
        let result = run_supervised(&state, id, op, async move {
            let table = worker_state.instances.read().await;
            table[&id].pid.set(child);
            drop(table);
            panic!("owner died after spawning");
        })
        .await;
        assert!(result.is_none());
        {
            let instances = state.instances.read().await;
            assert_eq!(instances[&id].status, InstanceStatus::Failed);
            assert_eq!(instances[&id].pid.get(), Some(child));
        }
        // DELETE (graceful: RPC stop fails fast, then SIGKILL) stops it.
        assert!(matches!(
            delete_instance_inner(&state, id).await,
            Ok(DeleteOutcome::Deleted)
        ));
        assert_eq!(reap_child(child), ChildState::Exited);
    }

    /// An uncertain prepared create (no volume id reported) keeps its record
    /// for a delayed retry even if a DELETE arrived meanwhile: one cleanup
    /// pass cannot prove that no volume appears later.
    #[tokio::test]
    async fn uncertain_prepared_create_keeps_its_record_despite_a_delete() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).unwrap();
        fs::write(state_dir.join("shadow-height"), "200").unwrap();
        let (provisioner, calls, reached, release) = gated_provisioner_with(tempdir.path(), false);
        let mut config = prepared_config(tempdir.path(), provisioner);
        let _source = configure_loadblock_forward_test_io(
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

        let create = tokio::spawn(create_instance(
            State(state.clone()),
            Json(CreateInstanceRequest {
                name: "uncertain".to_string(),
                fork_height: Some(203),
                use_reflinks: None,
                startup_timeout_secs: None,
                disabled_features: None,
            }),
        ));
        let deadline = Instant::now() + Duration::from_secs(10);
        while !reached.exists() {
            assert!(Instant::now() < deadline, "provisioner not reached");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let id = *state
            .instances
            .read()
            .await
            .keys()
            .next()
            .expect("admitted");
        assert!(matches!(
            delete_instance_inner(&state, id).await,
            Ok(DeleteOutcome::Accepted)
        ));
        fs::write(&release, "").unwrap();

        let err = create.await.unwrap().expect_err("uncertain");
        assert_eq!(err.1 .0.code, "CLEANUP_RETRY_REQUIRED");
        let calls = fs::read_to_string(calls).unwrap();
        assert_eq!(calls.lines().collect::<Vec<_>>(), ["create", "delete"]);
        let instances = state.instances.read().await;
        assert_eq!(instances[&id].status, InstanceStatus::Failed);
        assert!(instances[&id].owner.is_none());
        assert!(instances[&id].prepared_volume.is_some());
    }

    /// A start that fails is recorded on disk, so a restart does not
    /// auto-start it.
    #[tokio::test]
    async fn failed_start_survives_a_restart_as_failed() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let mut config = test_config(tempdir.path().join("instances"));
        config.instance.dogecoind_path = PathBuf::from("/nonexistent/dogecoind");
        let state = Arc::new(AppState::new(config.clone()));
        let id = stopped_local(&state, "start-fails").await;
        let err = start_local_instance(&state, id, StartMode::Api)
            .await
            .expect_err("no binary");
        assert_eq!(err.1 .0.code, "SPAWN_FAILED");
        drop(state);

        let state = Arc::new(AppState::new(config));
        crate::instance::recovery::recover_instances_from_disk(&state).await;
        assert_eq!(status_of(&state, id).await, Some(InstanceStatus::Failed));
    }

    /// The metadata a failed cleanup leaves behind is recovered as Failed
    /// (and the instance can then be deleted).
    #[tokio::test]
    async fn instance_left_by_a_failed_delete_is_recovered_failed() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let config = test_config(tempdir.path().join("instances"));
        let state = Arc::new(AppState::new(config.clone()));
        let id = stopped_local(&state, "delete-fails").await;
        state.set_hook(HookPoint::DeleteBackendCleanup, Some(HookAction::Panic));
        assert!(delete_instance_inner(&state, id).await.is_err());
        drop(state);

        let state = Arc::new(AppState::new(config));
        crate::instance::recovery::recover_instances_from_disk(&state).await;
        assert_eq!(status_of(&state, id).await, Some(InstanceStatus::Failed));
        assert!(matches!(
            delete_instance_inner(&state, id).await,
            Ok(DeleteOutcome::Deleted)
        ));
    }
}
