//! Restart recovery: rebuild instances from their datadirs and auto-start them.

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use tracing::{info, warn};
use uuid::Uuid;

use crate::config::InstanceBackend;
use crate::dogecoind::{legacy_conf_refusal, spawn_dogecoind};
use crate::instance::state::AppState;
use crate::instance::{InstanceMetadata, InstanceStatus, ShadowInstance, WARM_INSTANCE_MARKER};
use crate::prepared_volume::provisioner::{
    cleanup_prepared_volume_instance, refresh_prepared_volume_state_from_file,
};
use crate::prepared_volume::runtime::{
    apply_prepared_volume_runtime_status, recoverable_prepared_volume_status,
    PreparedVolumeHeightCheck,
};
use crate::rpc::wait_for_rpc;

/// On startup, scan the data root for instance directories from a previous pod lifecycle.
/// Parse each instance's `dogecoin.conf` to reconstruct the `ShadowInstance` in Stopped state.
/// The user can then list, restart, or delete recovered instances via the API.
pub(crate) async fn recover_instances_from_disk(state: &Arc<AppState>) {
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
pub(crate) async fn auto_start_recovered_instances(state: Arc<AppState>) {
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
pub(crate) fn parse_conf_value(conf: &str, key: &str) -> Option<String> {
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::sync::Arc;
    use std::time::SystemTime;

    use axum::extract::{Path, State};
    use axum::http::StatusCode;
    use uuid::Uuid;

    use crate::dogecoind::{generate_config, ForkFeatures};
    use crate::instance::lifecycle::start_instance;
    use crate::instance::state::AppState;
    use crate::instance::{persist_instance_metadata, InstanceStatus};
    use crate::test_support::{test_config, test_instance};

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
