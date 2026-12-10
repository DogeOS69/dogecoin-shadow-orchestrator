//! Shadow Fork Orchestrator Server
//!
//! HTTP API server for managing ephemeral shadow fork dogecoind instances.
//!
//! ## Architecture
//!
//! - Shadow fork instances: Ephemeral dogecoind processes in shadowfork mode
//! - This server: Manages instance lifecycle, port allocation, and RPC access
//! - Bootstrap: Source chain data (blocks/ + chainstate/) is copied at creation
//!   so instances start with real canonical chain state
//! - Step: Additional blocks can be imported from the source node via RPC
//! - Mine: Trivial PoW mining for testing after forking from canonical state
//! - Reorg: Roll back chain and re-mine blocks with custom tx inclusion/exclusion
//!
//! ## API Endpoints
//!
//! - POST   /v1/shadowforks       - Create a new shadow fork instance
//! - GET    /v1/shadowforks       - List all instances
//! - GET    /v1/shadowforks/{id}  - Get instance status
//! - DELETE /v1/shadowforks/{id}  - Stop and cleanup instance
//! - POST   /v1/shadowforks/gc    - Dry-run or delete stale instances
//! - GET    /v1/audit             - List recent lifecycle/cleanup audit events
//! - POST   /v1/shadowforks/{id}/mine - Mine blocks on instance
//! - POST   /v1/shadowforks/{id}/step - Import blocks from source chain
//! - POST   /v1/shadowforks/{id}/reorg - Roll back and re-mine with custom txs
//! - POST   /v1/shadowforks/{id}/rpc  - Proxy arbitrary RPC calls
//! - POST   /v1/shadowforks/{id}/send - Send transaction with sentinel signature

mod api;
mod audit;
mod block_builder;
mod config;
mod dogecoind;
mod forward_import;
mod fs_util;
mod instance;
mod local_copy;
mod prepared_volume;
mod process;
mod rpc;
mod snapshot;
mod source;
#[cfg(test)]
mod test_support;

use std::fs;
use std::io;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use tracing::{info, warn};
use uuid::Uuid;

use crate::api::build_router;
use crate::api::rpc_proxy::RpcProxyPolicy;
use crate::api::types::InstanceInfo;
use crate::config::{
    default_bind_addr, default_data_root, default_gc_default_limit,
    default_gc_default_min_age_secs, default_instance_backend, default_instance_dbcache_mb,
    default_instance_maxmempool_mb, default_instance_rpc_threads, default_instance_rpc_workqueue,
    default_instance_startup_timeout_secs, default_max_concurrent_creates, default_max_instances,
    default_network, default_port_range, default_recovery_auto_cleanup_stale,
    default_source_flush_before_copy, default_source_flush_timeout_secs,
    default_source_height_marker, default_stale_instance_warning_age_secs, default_use_reflinks,
    default_warm_pool_size, env_bool, validate_startup_config, Config, InstanceBackend,
    PreparedVolumeConfig, RpcConfig,
};
use crate::dogecoind::{legacy_conf_refusal, spawn_dogecoind, ForkFeatures, ForkHeightMode};
use crate::instance::lifecycle::cleanup_instance;
use crate::instance::state::AppState;
use crate::instance::{
    instance_age_secs, is_warm_instance, persist_instance_metadata, visible_name_exists,
    InstanceMetadata, InstanceStatus, ShadowInstance, WARM_INSTANCE_MARKER, WARM_INSTANCE_PREFIX,
};
use crate::local_copy::setup_instance;
use crate::prepared_volume::provisioner::{
    cleanup_prepared_volume_instance, refresh_prepared_volume_state_from_file,
};
use crate::prepared_volume::runtime::{
    apply_prepared_volume_runtime_status, recoverable_prepared_volume_status,
    try_spawn_prepared_forward_resume, PreparedVolumeHeightCheck, PreparedVolumeRuntimeStatus,
};
use crate::process::{reap_child, ChildState};
use crate::rpc::{query_testnet_rpc, wait_for_rpc};
use crate::snapshot::run_build_snapshot_command;
use crate::source::read_source_height_marker;

fn warm_claim_target_height(
    requested_fork_height: Option<u64>,
    marker_height: Option<u64>,
    source_height: Option<u64>,
) -> Option<u64> {
    requested_fork_height.or(source_height).or(marker_height)
}

fn warm_pool_initial_fork_height(config: &Config) -> u64 {
    match read_source_height_marker(config) {
        Ok(Some(height)) if height > 0 => {
            info!(
                "Warm pool using source height marker as initial fork height: {}",
                height
            );
            height
        }
        Ok(Some(_)) => {
            warn!("Ignoring zero source height marker for warm pool initial fork height");
            0
        }
        Ok(None) => {
            info!("Warm pool source height marker unavailable; using auto-height bootstrap");
            0
        }
        Err(e) => {
            warn!(
                "Failed to read source height marker for warm pool initial fork height; using auto-height bootstrap: {}",
                e
            );
            0
        }
    }
}

async fn try_claim_warm_instance(
    state: &Arc<AppState>,
    name: &str,
    requested_fork_height: Option<u64>,
    use_reflinks: Option<bool>,
    features: ForkFeatures,
    create_start: Instant,
) -> Result<Option<InstanceInfo>, ()> {
    if state.config.instance_backend != InstanceBackend::LocalCopy {
        return Ok(None);
    }
    // Preserve use_reflinks as an explicit bootstrap-mode test knob: only use
    // the warm pool when the request omits it or matches the default warm mode.
    if let Some(requested_reflinks) = use_reflinks {
        if requested_reflinks != state.config.default_use_reflinks {
            return Ok(None);
        }
    }
    if features.has_disabled_features() {
        return Ok(None);
    }

    let warm_claim_height = if let Some(fork_height) = requested_fork_height {
        Some(fork_height)
    } else {
        let marker_height = match read_source_height_marker(&state.config) {
            Ok(Some(marker_height)) if marker_height > 0 => Some(marker_height),
            Ok(Some(_)) | Ok(None) => None,
            Err(e) => {
                warn!(
                    "Failed to read source height marker while evaluating warm claim freshness: {}",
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
                        "Failed to parse source RPC height '{}' while evaluating warm claim freshness: {}",
                        height_str.trim(),
                        e
                    );
                    None
                }
            },
            Err(e) => {
                warn!(
                    "Failed to query source RPC height while evaluating warm claim freshness: {}",
                    e
                );
                None
            }
        };

        let warm_claim_height =
            warm_claim_target_height(requested_fork_height, marker_height, source_height);
        if warm_claim_height.is_none() {
            info!("Skipping warm claim because auto fork freshness could not be verified");
        }
        warm_claim_height
    };
    let Some(warm_claim_height) = warm_claim_height else {
        return Ok(None);
    };

    let mut instances = state.instances.write().await;
    if visible_name_exists(&instances, name, None) {
        return Err(());
    }

    let Some(warm_id) = instances
        .iter()
        .filter(|(_, inst)| is_warm_instance(inst))
        .filter(|(_, inst)| inst.status == InstanceStatus::Warm)
        .find_map(|(id, inst)| {
            if warm_claim_height == inst.fork_height {
                Some(*id)
            } else {
                None
            }
        })
    else {
        return Ok(None);
    };

    let Some(inst) = instances.get_mut(&warm_id) else {
        return Ok(None);
    };
    let old_name = inst.name.clone();
    inst.name = name.to_string();
    inst.requested_fork_height = requested_fork_height;
    inst.status = InstanceStatus::Running;
    inst.created_at = SystemTime::now();
    let marker_path = inst.datadir.join(WARM_INSTANCE_MARKER);
    if let Err(e) = fs::remove_file(&marker_path) {
        if e.kind() != io::ErrorKind::NotFound {
            warn!(
                "Failed to remove warm marker {} while claiming {}: {}",
                marker_path.display(),
                warm_id,
                e
            );
        }
    }

    let info = InstanceInfo::from_config(&*inst, &state.config);
    info!(
        "Claimed warm shadow fork instance: {} -> {} ({}) fork_height={} total_s={:.1}",
        old_name,
        info.name,
        info.id,
        info.fork_height,
        create_start.elapsed().as_secs_f64()
    );
    Ok(Some(info))
}

async fn cleanup_failed_warm_instances(state: &Arc<AppState>) {
    let failed: Vec<ShadowInstance> = {
        let mut instances = state.instances.write().await;
        let failed_ids: Vec<Uuid> = instances
            .iter()
            .filter(|(_, inst)| is_warm_instance(inst))
            .filter(|(_, inst)| inst.status == InstanceStatus::Failed)
            .map(|(id, _)| *id)
            .collect();

        failed_ids
            .into_iter()
            .filter_map(|id| instances.remove(&id))
            .collect()
    };

    for instance in failed {
        state
            .prepared_health_failures
            .write()
            .await
            .remove(&instance.id);
        cleanup_instance(state, instance.clone()).await;
        warn!(
            "Cleaned up failed warm shadow fork instance: {} ({})",
            instance.name, instance.id
        );
    }
}

async fn create_warm_instance(state: Arc<AppState>) -> anyhow::Result<()> {
    let _create_permit = state
        .create_semaphore
        .clone()
        .try_acquire_owned()
        .map_err(|_| anyhow::anyhow!("create already in progress"))?;

    {
        let instances = state.instances.read().await;
        if instances.len() >= state.config.max_instances {
            anyhow::bail!(
                "warm pool skipped because instance limit is full ({}/{})",
                instances.len(),
                state.config.max_instances
            );
        }
    }

    let (rpc_port, p2p_port) = state
        .allocate_ports()
        .await
        .ok_or_else(|| anyhow::anyhow!("no ports available for warm instance"))?;

    let id = Uuid::new_v4();
    let datadir = state.config.data_root.join(id.to_string());
    let warm_name = format!("{}{}", WARM_INSTANCE_PREFIX, &id.to_string()[..8]);
    let warm_fork_height = warm_pool_initial_fork_height(&state.config);
    fs::create_dir_all(&datadir)?;
    fs::write(datadir.join(WARM_INSTANCE_MARKER), b"warm\n")?;

    let instance = ShadowInstance {
        id,
        name: warm_name.clone(),
        backend: InstanceBackend::LocalCopy,
        requested_fork_height: None,
        fork_height: warm_fork_height,
        rpc_port,
        p2p_port,
        rpc_host: None,
        datadir: datadir.clone(),
        rpc_user: "shadow".to_string(),
        rpc_password: String::new(),
        pid: None,
        prepared_volume: None,
        health_degraded: false,
        runtime_actual_height: None,
        created_at: SystemTime::now(),
        status: InstanceStatus::Starting,
    };

    {
        let mut instances = state.instances.write().await;
        instances.insert(id, instance.clone());
    }

    let mut local_instance = instance;
    info!(
        "Warm pool create started: instance={} name={} fork_height={} use_reflinks={}",
        id, warm_name, warm_fork_height, state.config.default_use_reflinks
    );

    match setup_instance(
        &state.config,
        &mut local_instance,
        &datadir,
        state.config.default_use_reflinks,
        ForkHeightMode::AutoDetect,
        Duration::from_secs(state.config.instance_startup_timeout_secs),
        ForkFeatures::default(),
    )
    .await
    {
        Ok(bootstrap_height) => {
            local_instance.status = InstanceStatus::Warm;
            let mut instances = state.instances.write().await;
            if let std::collections::hash_map::Entry::Occupied(mut entry) = instances.entry(id) {
                entry.insert(local_instance.clone());
                info!(
                    "Warm pool instance ready: {} ({}) fork_height={} bootstrap_height={}",
                    local_instance.name,
                    local_instance.id,
                    local_instance.fork_height,
                    bootstrap_height
                );
            } else {
                drop(instances);
                cleanup_instance(&state, local_instance.clone()).await;
                warn!(
                    "Warm pool instance {} disappeared before ready; cleaned up",
                    id
                );
            }
            Ok(())
        }
        Err((msg, code)) => {
            state.instances.write().await.remove(&id);
            cleanup_instance(&state, local_instance.clone()).await;
            state.prepared_health_failures.write().await.remove(&id);
            anyhow::bail!("warm instance setup failed ({}): {}", code, msg);
        }
    }
}

async fn warm_pool_manager(state: Arc<AppState>) {
    if state.config.warm_pool_size == 0 {
        return;
    }
    if state.config.instance_backend != InstanceBackend::LocalCopy {
        info!(
            "Warm pool disabled for backend {:?}; set INSTANCE_BACKEND=local_copy to re-enable it",
            state.config.instance_backend
        );
        return;
    }

    info!(
        "Warm pool manager enabled: target={} max_instances={}",
        state.config.warm_pool_size, state.config.max_instances
    );

    let mut interval = tokio::time::interval(Duration::from_secs(15));
    loop {
        interval.tick().await;
        cleanup_failed_warm_instances(&state).await;

        let warm_count = {
            let instances = state.instances.read().await;
            instances
                .values()
                .filter(|inst| is_warm_instance(inst))
                .filter(|inst| {
                    matches!(inst.status, InstanceStatus::Starting | InstanceStatus::Warm)
                })
                .count()
        };

        let target = state.config.warm_pool_size.min(state.config.max_instances);
        if warm_count >= target {
            continue;
        }

        if let Err(e) = create_warm_instance(state.clone()).await {
            warn!("Warm pool fill skipped/failed: {}", e);
        }
    }
}

/// On startup, scan the data root for instance directories from a previous pod lifecycle.
/// Parse each instance's `dogecoin.conf` to reconstruct the `ShadowInstance` in Stopped state.
/// The user can then list, restart, or delete recovered instances via the API.
async fn recover_instances_from_disk(state: &Arc<AppState>) {
    let data_root = &state.config.data_root;
    let entries = match std::fs::read_dir(data_root) {
        Ok(entries) => entries,
        Err(e) => {
            if e.kind() != std::io::ErrorKind::NotFound {
                warn!("Failed to read data root {:?}: {}", data_root, e);
            }
            return;
        }
    };

    let mut recovered = 0u64;

    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }

        if path.join(WARM_INSTANCE_MARKER).exists() {
            info!(
                "Removing stale warm pool instance directory after restart: {}",
                path.display()
            );
            if let Err(e) = std::fs::remove_dir_all(&path) {
                warn!(
                    "Failed to remove stale warm pool directory {}: {}",
                    path.display(),
                    e
                );
            }
            continue;
        }

        let dir_name = match path.file_name().and_then(|n| n.to_str()) {
            Some(name) => name.to_string(),
            None => continue,
        };

        let id = match Uuid::parse_str(&dir_name) {
            Ok(id) => id,
            Err(_) => continue,
        };

        let metadata_path = path.join("instance.json");
        if metadata_path.exists() {
            match std::fs::read_to_string(&metadata_path)
                .map_err(anyhow::Error::from)
                .and_then(|raw| {
                    serde_json::from_str::<InstanceMetadata>(&raw)
                        .map_err(anyhow::Error::from)
                        .and_then(|metadata| metadata.into_instance(path.clone()))
                }) {
                Ok(mut instance) => {
                    if instance.backend == InstanceBackend::LocalCopy {
                        instance.status = match legacy_conf_refusal(&instance.datadir) {
                            None => InstanceStatus::Stopped,
                            Some(reason) => {
                                warn!(
                                    "Not restarting recovered instance {}: {}",
                                    instance.id, reason
                                );
                                InstanceStatus::Failed
                            }
                        };
                    } else {
                        if refresh_prepared_volume_state_from_file(&mut instance) {
                            info!(
                                "Recovered prepared-volume state file for instance {} before Kubernetes status check",
                                instance.id
                            );
                        }
                        match recoverable_prepared_volume_status(
                            &state.config,
                            &instance,
                            PreparedVolumeHeightCheck::Skip,
                        )
                        .await
                        {
                            Ok(Some(runtime_status)) => {
                                let _ = apply_prepared_volume_runtime_status(
                                    &mut instance,
                                    runtime_status,
                                );
                            }
                            Ok(None) => {
                                if state.config.recovery_auto_cleanup_stale {
                                    warn!(
                                        "Stale prepared-volume metadata {} has no live Kubernetes pod/service; attempting configured recovery cleanup",
                                        metadata_path.display()
                                    );
                                    match cleanup_prepared_volume_instance(&state.config, &instance)
                                        .await
                                    {
                                        Ok(()) => {
                                            if let Err(remove_err) = std::fs::remove_dir_all(&path)
                                            {
                                                warn!(
                                                    "Failed to remove stale prepared-volume directory {} after cleanup: {}",
                                                    path.display(),
                                                    remove_err
                                                );
                                            }
                                            continue;
                                        }
                                        Err(cleanup_err) => {
                                            warn!(
                                                "Recovery cleanup failed for stale prepared-volume instance {}; keeping it visible as Failed: {}",
                                                instance.id, cleanup_err
                                            );
                                            let marker = path.join("recovery-cleanup-failed");
                                            let _ = std::fs::write(
                                                marker,
                                                format!("{}\n", cleanup_err),
                                            );
                                            instance.status = InstanceStatus::Failed;
                                        }
                                    }
                                } else {
                                    warn!(
                                        "Recovered stale prepared-volume metadata {} as Failed because Kubernetes pod/service is not live; delete or GC it to cleanup resources",
                                        metadata_path.display()
                                    );
                                    instance.status = InstanceStatus::Failed;
                                }
                            }
                            Err(e) => {
                                warn!(
                                    "Skipping prepared-volume metadata {}: failed to verify Kubernetes pod/service: {}",
                                    metadata_path.display(),
                                    e
                                );
                                continue;
                            }
                        }
                    }

                    {
                        let mut ports = state.allocated_ports.write().await;
                        ports.insert(instance.rpc_port);
                        ports.insert(instance.p2p_port);
                    }
                    {
                        let mut instances = state.instances.write().await;
                        instances.insert(id, instance.clone());
                    }

                    info!(
                        "Recovered instance {} (backend={:?}, fork_height={}, rpc_port={}, status={:?})",
                        id,
                        instance.backend,
                        instance.fork_height,
                        instance.rpc_port,
                        instance.status
                    );
                    recovered += 1;
                    continue;
                }
                Err(e) => {
                    warn!(
                        "Skipping instance metadata {}: {}; falling back to dogecoin.conf",
                        metadata_path.display(),
                        e
                    );
                }
            }
        }

        // Parse dogecoin.conf to recover instance parameters
        let conf_path = path.join("dogecoin.conf");
        let conf = match std::fs::read_to_string(&conf_path) {
            Ok(c) => c,
            Err(e) => {
                warn!(
                    "Skipping instance dir {} — cannot read dogecoin.conf: {}",
                    dir_name, e
                );
                continue;
            }
        };

        // Current configs carry `shadowforkheight`; legacy ones put the height in
        // `shadowfork=<height>` (parsed for display only: they are never restarted).
        let fork_height = match parse_conf_value(&conf, "shadowforkheight") {
            Some(height) => height.parse::<u64>().ok(),
            None if legacy_conf_refusal(&path).is_some() => {
                parse_conf_value(&conf, "shadowfork").and_then(|v| v.parse::<u64>().ok())
            }
            None => None,
        }
        .unwrap_or(0);
        let legacy_refusal = legacy_conf_refusal(&path);
        let rpc_port = parse_conf_value(&conf, "rpcport")
            .and_then(|v| v.parse::<u16>().ok())
            .unwrap_or(0);
        let rpc_user = parse_conf_value(&conf, "rpcuser").unwrap_or_else(|| "shadow".to_string());
        let rpc_password = parse_conf_value(&conf, "rpcpassword").unwrap_or_default();
        let p2p_port = rpc_port.wrapping_add(1);

        // Use directory creation time as created_at, fall back to now
        let created_at = std::fs::metadata(&path)
            .and_then(|m| m.created())
            .unwrap_or_else(|_| SystemTime::now());

        let mut instance = ShadowInstance {
            id,
            name: format!("recovered-{}", &dir_name[..8]),
            backend: InstanceBackend::LocalCopy,
            requested_fork_height: None,
            fork_height,
            rpc_port,
            p2p_port,
            rpc_host: None,
            datadir: path.clone(),
            rpc_user,
            rpc_password,
            pid: None,
            prepared_volume: None,
            health_degraded: false,
            runtime_actual_height: None,
            created_at,
            status: InstanceStatus::Stopped,
        };
        if let Some(reason) = &legacy_refusal {
            warn!("Not restarting recovered instance {}: {}", id, reason);
            instance.status = InstanceStatus::Failed;
        }
        if refresh_prepared_volume_state_from_file(&mut instance) {
            warn!(
                "Recovered prepared-volume state for instance {} without instance metadata; keeping it visible as Failed for DELETE/GC cleanup",
                id
            );
            instance.backend = InstanceBackend::PreparedVolume;
            instance.status = InstanceStatus::Failed;
        }

        info!(
            "Recovered instance {} (fork_height={}, rpc_port={}, status={:?})",
            id, fork_height, rpc_port, instance.status
        );

        // Register ports so they aren't double-allocated
        {
            let mut ports = state.allocated_ports.write().await;
            ports.insert(rpc_port);
            ports.insert(p2p_port);
        }

        {
            let mut instances = state.instances.write().await;
            instances.insert(id, instance);
        }

        recovered += 1;
    }

    if recovered > 0 {
        info!("Recovered {} instance(s) from disk", recovered);
    } else {
        info!("No instance directories found to recover");
    }
}

/// Background task: auto-start all recovered instances that are in Stopped state.
/// Runs after the HTTP server is bound so health checks pass immediately.
async fn auto_start_recovered_instances(state: Arc<AppState>) {
    // Collect IDs of stopped instances
    let stopped_ids: Vec<Uuid> = {
        let instances = state.instances.read().await;
        instances
            .iter()
            .filter(|(_, inst)| inst.status == InstanceStatus::Stopped)
            .map(|(id, _)| *id)
            .collect()
    };

    if stopped_ids.is_empty() {
        return;
    }

    info!(
        "Auto-starting {} recovered instance(s) in background…",
        stopped_ids.len()
    );

    for id in stopped_ids {
        // Mark as Starting
        {
            let mut instances = state.instances.write().await;
            if let Some(inst) = instances.get_mut(&id) {
                inst.status = InstanceStatus::Starting;
            }
        }

        // Clone instance data for spawn
        let mut instance = {
            let instances = state.instances.read().await;
            match instances.get(&id) {
                Some(inst) => inst.clone(),
                None => continue,
            }
        };

        match spawn_dogecoind(&state.config, &mut instance) {
            Ok(()) => {
                // Update pid immediately
                {
                    let mut instances = state.instances.write().await;
                    if let Some(inst) = instances.get_mut(&id) {
                        inst.pid = instance.pid;
                    }
                }

                match wait_for_rpc(&state.config, &instance, Duration::from_secs(600)).await {
                    Ok(()) => {
                        let mut instances = state.instances.write().await;
                        if let Some(inst) = instances.get_mut(&id) {
                            inst.status = InstanceStatus::Running;
                        }
                        info!("Auto-started instance {} (pid={:?})", id, instance.pid);
                    }
                    Err(e) => {
                        warn!("Auto-start: instance {} spawned but RPC failed: {}", id, e);
                        let mut instances = state.instances.write().await;
                        if let Some(inst) = instances.get_mut(&id) {
                            inst.status = InstanceStatus::Failed;
                        }
                    }
                }
            }
            Err(e) => {
                warn!(
                    "Auto-start: failed to spawn dogecoind for instance {}: {}",
                    id, e
                );
                let mut instances = state.instances.write().await;
                if let Some(inst) = instances.get_mut(&id) {
                    inst.status = InstanceStatus::Failed;
                }
            }
        }
    }

    info!("Auto-start of recovered instances complete");
}

/// Parse a simple `key=value` line from a dogecoin.conf-style config.
fn parse_conf_value(conf: &str, key: &str) -> Option<String> {
    for line in conf.lines() {
        let line = line.trim();
        if line.starts_with('#') || line.is_empty() {
            continue;
        }
        if let Some(rest) = line.strip_prefix(key) {
            if let Some(value) = rest.strip_prefix('=') {
                return Some(value.trim().to_string());
            }
        }
    }
    None
}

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

async fn health_monitor(state: Arc<AppState>) {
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

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Initialize tracing
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive("shadow_orchestrator=info".parse()?),
        )
        .init();

    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().map(String::as_str) == Some("build-snapshot") {
        return run_build_snapshot_command(&args[1..]);
    }

    // TODO: Load from config file; currently uses env vars with defaults
    let config = Config {
        bind_addr: default_bind_addr(),
        dogecoind_path: PathBuf::from(
            std::env::var("DOGECOIND_PATH")
                .unwrap_or_else(|_| "/opt/dogecoin/bin/dogecoind".to_string()),
        ),
        dogecoin_cli_path: PathBuf::from(
            std::env::var("DOGECOIN_CLI_PATH")
                .unwrap_or_else(|_| "/opt/dogecoin/bin/dogecoin-cli".to_string()),
        ),
        data_root: default_data_root(),
        testnet_rpc: RpcConfig {
            host: std::env::var("TESTNET_RPC_HOST").unwrap_or_else(|_| "127.0.0.1".to_string()),
            port: std::env::var("TESTNET_RPC_PORT")
                .ok()
                .and_then(|p| p.parse().ok())
                .unwrap_or(44555),
            user: std::env::var("TESTNET_RPC_USER").unwrap_or_else(|_| "shadowfork".to_string()),
            // No default: validate_startup_config refuses an empty password.
            password: std::env::var("TESTNET_RPC_PASS").unwrap_or_default(),
        },
        port_range: default_port_range(),
        max_instances: default_max_instances(),
        instance_backend: default_instance_backend(),
        max_concurrent_creates: default_max_concurrent_creates(),
        default_use_reflinks: default_use_reflinks(),
        instance_dbcache_mb: default_instance_dbcache_mb(),
        instance_maxmempool_mb: default_instance_maxmempool_mb(),
        instance_rpc_workqueue: default_instance_rpc_workqueue(),
        instance_rpc_threads: default_instance_rpc_threads(),
        prepared_volume: PreparedVolumeConfig::default(),
        source_height_marker: default_source_height_marker(),
        source_flush_before_copy: default_source_flush_before_copy(),
        source_flush_timeout_secs: default_source_flush_timeout_secs(),
        instance_startup_timeout_secs: default_instance_startup_timeout_secs(),
        warm_pool_size: default_warm_pool_size(),
        stale_instance_warning_age_secs: default_stale_instance_warning_age_secs(),
        gc_default_min_age_secs: default_gc_default_min_age_secs(),
        gc_default_limit: default_gc_default_limit(),
        recovery_auto_cleanup_stale: default_recovery_auto_cleanup_stale(),
        api_key: std::env::var("API_KEY").ok(),
        allow_unauthenticated: env_bool("ALLOW_UNAUTHENTICATED"),
        rpc_proxy: RpcProxyPolicy::from_env()?,
        source_datadir: PathBuf::from(
            std::env::var("SOURCE_DATADIR")
                .expect("SOURCE_DATADIR env var required (e.g., /home/user/.dogecoin/testnet3)"),
        ),
        network: default_network(),
    };

    // Validate before anything touches instances: recovery, auto-start, the
    // health monitor and the warm pool all run only after this succeeds.
    for warning in validate_startup_config(&config)? {
        warn!("{}", warning);
    }

    info!("Shadow Fork Orchestrator starting...");
    info!("  Bind address: {}", config.bind_addr);
    info!(
        "  API auth: {}",
        if config.api_key.is_some() {
            "X-API-Key required"
        } else {
            "DISABLED (ALLOW_UNAUTHENTICATED=true, loopback only)"
        }
    );
    info!("  RPC proxy methods: {}", config.rpc_proxy.describe());
    info!("  Data root: {:?}", config.data_root);
    info!("  Source datadir: {:?}", config.source_datadir);
    info!(
        "  Testnet RPC: {}:{}",
        config.testnet_rpc.host, config.testnet_rpc.port
    );
    info!("  Port range: {:?}", config.port_range);
    info!("  Max instances: {}", config.max_instances);
    info!("  Instance backend: {:?}", config.instance_backend);
    info!(
        "  Max concurrent creates: {}",
        config.max_concurrent_creates
    );
    info!("  Default use reflinks: {}", config.default_use_reflinks);
    info!("  Instance dbcache MiB: {}", config.instance_dbcache_mb);
    info!(
        "  Instance maxmempool MiB: {}",
        config.instance_maxmempool_mb
    );
    info!(
        "  Instance RPC capacity: workqueue={}, threads={}",
        config.instance_rpc_workqueue, config.instance_rpc_threads
    );
    if config.instance_backend == InstanceBackend::PreparedVolume {
        info!(
            "  Prepared-volume: provisioner={} namespace={} resource_scope={} snapshot_id={:?} base_height={:?} max_forward_blocks={} image={}",
            config.prepared_volume.provisioner.display(),
            config.prepared_volume.namespace,
            config.prepared_volume.resource_scope,
            config.prepared_volume.snapshot_id,
            config.prepared_volume.base_height,
            config.prepared_volume.max_forward_blocks,
            config.prepared_volume.image
        );
        if config.prepared_volume.base_height.is_none() {
            warn!(
                "PREPARED_VOLUME_BASE_HEIGHT is unset; oversized above-base prepared-volume requests can only be rejected after provisioning reports its actual base height"
            );
        }
    }
    info!("  Source height marker: {:?}", config.source_height_marker);
    info!(
        "  Source flush before copy: {} (timeout_s={})",
        config.source_flush_before_copy, config.source_flush_timeout_secs
    );
    info!(
        "  Instance startup timeout seconds: {}",
        config.instance_startup_timeout_secs
    );
    info!("  Warm pool size: {}", config.warm_pool_size);
    info!(
        "  Stale warning age seconds: {}",
        config.stale_instance_warning_age_secs
    );
    info!(
        "  GC default minimum age seconds: {}",
        config.gc_default_min_age_secs
    );
    info!("  GC default limit: {}", config.gc_default_limit);
    info!(
        "  Recovery auto cleanup stale prepared-volume metadata: {}",
        config.recovery_auto_cleanup_stale
    );

    let state = Arc::new(AppState::new(config.clone()));

    // Recover instance state from disk after pod restart.
    // In-memory state is lost on restart, but data directories and dogecoin.conf remain.
    // Parse each instance's config to reconstruct the ShadowInstance, marked as Stopped.
    recover_instances_from_disk(&state).await;

    // Spawn background task to auto-start all recovered (Stopped) instances.
    // This runs after the HTTP server starts so health checks pass immediately.
    let autostart_state = state.clone();
    tokio::spawn(async move { auto_start_recovered_instances(autostart_state).await });

    // Spawn health monitor background task
    let monitor_state = state.clone();
    tokio::spawn(async move { health_monitor(monitor_state).await });

    // Spawn warm pool manager background task
    let warm_pool_state = state.clone();
    tokio::spawn(async move { warm_pool_manager(warm_pool_state).await });

    let app = build_router(state);

    let addr: SocketAddr = config.bind_addr.parse()?;
    info!("Listening on {}", addr);

    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app).await?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::extract::{Path, State};
    use axum::http::StatusCode;

    use crate::api::rpc_proxy::rpc_method_allowed_while_degraded;
    use crate::dogecoind::{generate_config, ForkFeatures};
    use crate::instance::lifecycle::{instance_write_unavailable, start_instance};
    use crate::instance::state::AppState;
    use crate::instance::{persist_instance_metadata, InstanceStatus, PreparedVolumeInstanceState};
    use crate::prepared_volume::runtime::{
        apply_prepared_volume_runtime_status, PreparedVolumeHeightCheck,
        PreparedVolumeRuntimeStatus,
    };
    use crate::test_support::{recovered_prepared_instance, test_config, test_instance};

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

    #[test]
    fn warm_claim_target_height_prefers_requested_height() {
        assert_eq!(
            warm_claim_target_height(Some(50), Some(100), Some(200)),
            Some(50)
        );
    }

    #[test]
    fn warm_claim_target_height_prefers_live_source_for_auto_claims() {
        assert_eq!(
            warm_claim_target_height(None, Some(100), Some(200)),
            Some(200)
        );
    }

    #[test]
    fn warm_claim_target_height_falls_back_to_marker_when_rpc_unavailable() {
        assert_eq!(warm_claim_target_height(None, Some(100), None), Some(100));
        assert_eq!(warm_claim_target_height(None, None, None), None);
    }

    #[tokio::test]
    async fn recovery_and_start_refuse_legacy_local_instances() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let data_root = tempdir.path().join("instances");
        let config = test_config(data_root.clone());

        // Recovered from instance.json, with a conf written by the old orchestrator.
        let with_metadata = Uuid::new_v4();
        let datadir = data_root.join(with_metadata.to_string());
        fs::create_dir_all(&datadir).expect("datadir");
        let mut instance = test_instance(
            with_metadata,
            "legacy-meta",
            datadir.clone(),
            SystemTime::now(),
        );
        instance.status = InstanceStatus::Running;
        persist_instance_metadata(&instance).expect("metadata");
        fs::write(
            datadir.join("dogecoin.conf"),
            "# Shadow fork configuration (auto-generated)\nshadowfork=123\nrpcport=18443\n",
        )
        .expect("legacy conf");

        // Recovered from the conf alone.
        let conf_only = Uuid::new_v4();
        let conf_only_dir = data_root.join(conf_only.to_string());
        fs::create_dir_all(&conf_only_dir).expect("datadir");
        fs::write(
            conf_only_dir.join("dogecoin.conf"),
            "# Shadow fork configuration (auto-generated)\nshadowfork=456\nrpcport=18445\n",
        )
        .expect("legacy conf");

        // A current instance next to them is recovered as Stopped (auto-start candidate).
        let current = Uuid::new_v4();
        let current_dir = data_root.join(current.to_string());
        fs::create_dir_all(&current_dir).expect("datadir");
        let mut current_instance =
            test_instance(current, "current", current_dir.clone(), SystemTime::now());
        current_instance.rpc_port = 18447;
        current_instance.p2p_port = 18448;
        generate_config(&mut current_instance, &config, ForkFeatures::default()).expect("conf");
        persist_instance_metadata(&current_instance).expect("metadata");

        let state = Arc::new(AppState::new(config));
        recover_instances_from_disk(&state).await;
        {
            let instances = state.instances.read().await;
            assert_eq!(instances[&with_metadata].status, InstanceStatus::Failed);
            assert_eq!(instances[&conf_only].status, InstanceStatus::Failed);
            assert_eq!(instances[&conf_only].fork_height, 456);
            assert_eq!(instances[&current].status, InstanceStatus::Stopped);
            assert_eq!(instances[&current].fork_height, 123);
        }

        for id in [with_metadata, conf_only] {
            let err = start_instance(State(state.clone()), Path(id))
                .await
                .expect_err("legacy instance must not start");
            assert_eq!(err.0, StatusCode::CONFLICT);
            assert_eq!(err.1 .0.code, "LEGACY_INSTANCE");
            let instances = state.instances.read().await;
            assert_eq!(instances[&id].status, InstanceStatus::Failed);
            assert!(instances[&id].pid.is_none());
        }
    }
}
