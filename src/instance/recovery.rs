//! Restart recovery: rebuild instances from their datadirs and auto-start them.

use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;
use std::time::SystemTime;

use tracing::{info, warn};
use uuid::Uuid;

use crate::config::InstanceBackend;
use crate::dogecoind::legacy_conf_refusal;
use crate::instance::lifecycle::{start_local_instance, StartMode};
use crate::instance::state::AppState;
use crate::instance::{
    is_warm_name, InstanceMetadata, InstanceStatus, ShadowInstance, WARM_INSTANCE_MARKER,
};
use crate::prepared_volume::forward::FORWARD_SCRATCH_DIR;
use crate::prepared_volume::provisioner::{
    cleanup_prepared_volume_instance, refresh_prepared_volume_state_from_file,
};
use crate::prepared_volume::runtime::{
    apply_prepared_volume_runtime_status, recoverable_prepared_volume_status,
    PreparedVolumeHeightCheck,
};

fn read_instance_metadata(path: &Path) -> anyhow::Result<ShadowInstance> {
    let raw = std::fs::read_to_string(path.join("instance.json"))?;
    let metadata = serde_json::from_str::<InstanceMetadata>(&raw)?;
    metadata.into_instance(path.to_path_buf())
}

/// On startup, scan the data root for instance directories from a previous pod lifecycle.
/// Each is rebuilt from `instance.json` (or, for old instances, `dogecoin.conf`).
/// Instances that were running come back `Stopped` (auto-start candidates);
/// anything that failed, or whose delete did not finish, comes back `Failed`
/// and stays visible until DELETE/GC cleans it up.
pub(crate) async fn recover_instances_from_disk(state: &Arc<AppState>) {
    let data_root = &state.config.instance.data_root;
    let scratch = data_root.join(FORWARD_SCRATCH_DIR);
    if scratch.exists() {
        if let Err(e) = std::fs::remove_dir_all(&scratch) {
            warn!("Failed to empty {}: {}", scratch.display(), e);
        }
    }
    let entries = match std::fs::read_dir(data_root) {
        Ok(entries) => entries,
        Err(e) => {
            if e.kind() != std::io::ErrorKind::NotFound {
                warn!("Failed to read data root {:?}: {}", data_root, e);
            }
            return;
        }
    };

    let mut plain = Vec::new();
    let mut warm = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        if path.join(WARM_INSTANCE_MARKER).exists() {
            warm.push(path);
        } else {
            plain.push(path);
        }
    }
    // Deterministic order; user dirs first so that a claimed warm dir whose
    // name collides with a user instance is the one marked as conflicting.
    plain.sort();
    warm.sort();

    let mut names = HashSet::new();
    let mut recovered = 0u64;
    for path in plain {
        if recover_dir(state, &path, &mut names).await {
            recovered += 1;
        }
    }
    for path in warm {
        // A `.warm-pool` dir is a claimed user fork only if it carries valid
        // metadata for a user name (the claim writes instance.json before it
        // removes the marker); anything else is a stale warm slot.
        match read_instance_metadata(&path) {
            Ok(instance) if !is_warm_name(&instance.name) => {
                info!(
                    "Recovering claimed warm instance {} ({}) whose marker was left behind",
                    instance.id, instance.name
                );
                if let Err(e) = std::fs::remove_file(path.join(WARM_INSTANCE_MARKER)) {
                    warn!(
                        "Failed to remove stale warm marker in {}: {}",
                        path.display(),
                        e
                    );
                }
                if recover_dir(state, &path, &mut names).await {
                    recovered += 1;
                }
            }
            _ => {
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
            }
        }
    }

    if recovered > 0 {
        info!("Recovered {} instance(s) from disk", recovered);
    } else {
        info!("No instance directories found to recover");
    }
}

/// Rebuild one instance directory and register it. Returns whether an
/// instance was registered.
async fn recover_dir(state: &Arc<AppState>, path: &Path, names: &mut HashSet<String>) -> bool {
    let Some(id) = path
        .file_name()
        .and_then(|n| n.to_str())
        .and_then(|name| Uuid::parse_str(name).ok())
    else {
        return false;
    };

    let instance = if path.join("instance.json").exists() {
        match read_instance_metadata(path) {
            Ok(instance) => recover_from_metadata(state, path, instance).await,
            Err(e) => {
                warn!(
                    "Skipping instance metadata {}: {}; falling back to dogecoin.conf",
                    path.join("instance.json").display(),
                    e
                );
                recover_from_conf(state, path, id)
            }
        }
    } else {
        recover_from_conf(state, path, id)
    };
    let Some(mut instance) = instance else {
        return false;
    };

    if !names.insert(instance.name.clone()) {
        warn!(
            "Recovered instance {} has the same name '{}' as another recovered instance; keeping it as failed (DELETE it when it is no longer needed)",
            instance.id, instance.name
        );
        instance.status = InstanceStatus::Failed;
    }
    let lease = state.reserve_ports(instance.rpc_port, instance.p2p_port);
    // Only a local dogecoind binds these ports on this host; a prepared pod
    // listens in its own network namespace, so a collision there is harmless.
    if !lease.is_complete() && instance.backend == InstanceBackend::LocalCopy {
        warn!(
            "Recovered instance {} uses ports {}/{} that another recovered instance owns; keeping it as failed and not starting it",
            instance.id, instance.rpc_port, instance.p2p_port
        );
        instance.status = InstanceStatus::Failed;
    }
    info!(
        "Recovered instance {} (backend={:?}, fork_height={}, rpc_port={}, status={:?})",
        instance.id, instance.backend, instance.fork_height, instance.rpc_port, instance.status
    );
    state
        .instances
        .write()
        .await
        .insert_owned(instance, Some(lease));
    true
}

async fn recover_from_metadata(
    state: &Arc<AppState>,
    path: &Path,
    mut instance: ShadowInstance,
) -> Option<ShadowInstance> {
    // A delete that did not finish must be retried, never resumed.
    if instance.status == InstanceStatus::Deleting {
        instance.status = InstanceStatus::Failed;
    }
    if instance.backend == InstanceBackend::LocalCopy {
        instance.status = match (instance.status, legacy_conf_refusal(&instance.datadir)) {
            (_, Some(reason)) => {
                warn!(
                    "Not restarting recovered instance {}: {}",
                    instance.id, reason
                );
                InstanceStatus::Failed
            }
            (InstanceStatus::Failed, None) => InstanceStatus::Failed,
            (_, None) => InstanceStatus::Stopped,
        };
        return Some(instance);
    }

    if refresh_prepared_volume_state_from_file(&state.config, &mut instance) {
        info!(
            "Recovered prepared-volume state file for instance {} before Kubernetes status check",
            instance.id
        );
    }
    // A persisted Failed is never promoted by what Kubernetes reports: only
    // the verified forward-resume path may bring a Failed instance back.
    let persisted_failed = instance.status == InstanceStatus::Failed;
    let metadata_path = path.join("instance.json");
    match recoverable_prepared_volume_status(
        &state.config,
        &instance,
        PreparedVolumeHeightCheck::Skip,
    )
    .await
    {
        Ok(Some(runtime_status)) => {
            if !persisted_failed {
                let _ = apply_prepared_volume_runtime_status(&mut instance, runtime_status);
            }
        }
        Ok(None) => {
            if state.config.maintenance.recovery_auto_cleanup_stale {
                warn!(
                    "Stale prepared-volume metadata {} has no live Kubernetes pod/service; attempting configured recovery cleanup",
                    metadata_path.display()
                );
                match cleanup_prepared_volume_instance(&state.config, &instance).await {
                    Ok(()) => {
                        if let Err(remove_err) = std::fs::remove_dir_all(path) {
                            warn!(
                                "Failed to remove stale prepared-volume directory {} after cleanup: {}",
                                path.display(),
                                remove_err
                            );
                        }
                        return None;
                    }
                    Err(cleanup_err) => {
                        warn!(
                            "Recovery cleanup failed for stale prepared-volume instance {}; keeping it visible as Failed: {}",
                            instance.id, cleanup_err
                        );
                        let marker = path.join("recovery-cleanup-failed");
                        let _ = std::fs::write(marker, format!("{}\n", cleanup_err));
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
            // Transient kubectl trouble must not hide an instance that may own
            // cloud resources: keep it visible with writes blocked; the health
            // monitor re-verifies it and clears the flag.
            warn!(
                "Could not verify prepared-volume instance {} with Kubernetes ({}); keeping it as {:?} with writes blocked until the health monitor verifies it",
                instance.id, e, instance.status
            );
            if !persisted_failed {
                instance.health_degraded = true;
            }
        }
    }
    Some(instance)
}

fn recover_from_conf(state: &AppState, path: &Path, id: Uuid) -> Option<ShadowInstance> {
    let dir_name = id.to_string();
    // Parse dogecoin.conf to recover instance parameters
    let conf_path = path.join("dogecoin.conf");
    let conf = match std::fs::read_to_string(&conf_path) {
        Ok(c) => c,
        Err(e) => {
            warn!(
                "Skipping instance dir {} — cannot read dogecoin.conf: {}",
                dir_name, e
            );
            return None;
        }
    };

    // Current configs carry `shadowforkheight`; legacy ones put the height in
    // `shadowfork=<height>` (parsed for display only: they are never restarted).
    let fork_height = match parse_conf_value(&conf, "shadowforkheight") {
        Some(height) => height.parse::<u64>().ok(),
        None if legacy_conf_refusal(path).is_some() => {
            parse_conf_value(&conf, "shadowfork").and_then(|v| v.parse::<u64>().ok())
        }
        None => None,
    }
    .unwrap_or(0);
    let legacy_refusal = legacy_conf_refusal(path);
    let rpc_port = parse_conf_value(&conf, "rpcport")
        .and_then(|v| v.parse::<u16>().ok())
        .unwrap_or(0);
    let rpc_user = parse_conf_value(&conf, "rpcuser").unwrap_or_else(|| "shadow".to_string());
    let rpc_password = parse_conf_value(&conf, "rpcpassword").unwrap_or_default();
    let p2p_port = rpc_port.wrapping_add(1);

    // Use directory creation time as created_at, fall back to now
    let created_at = std::fs::metadata(path)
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
        datadir: path.to_path_buf(),
        rpc_user,
        rpc_password,
        pid: Default::default(),
        prepared_volume: None,
        health_degraded: false,
        runtime_actual_height: None,
        created_at,
        status: InstanceStatus::Stopped,
        generation: 0,
        deleting_counted: false,
        owner: None,
        health_failures: 0,
    };
    if let Some(reason) = &legacy_refusal {
        warn!("Not restarting recovered instance {}: {}", id, reason);
        instance.status = InstanceStatus::Failed;
    }
    if refresh_prepared_volume_state_from_file(&state.config, &mut instance) {
        warn!(
            "Recovered prepared-volume state for instance {} without instance metadata; keeping it visible as Failed for DELETE/GC cleanup",
            id
        );
        instance.backend = InstanceBackend::PreparedVolume;
        instance.status = InstanceStatus::Failed;
    }
    Some(instance)
}

/// Background task: auto-start all recovered instances that are in Stopped state.
/// Runs after the HTTP server is bound so health checks pass immediately.
/// Uses the same compare-and-swap as `POST /start` (from Stopped only), so a
/// concurrent start or delete can never lead to a second dogecoind.
pub(crate) async fn auto_start_recovered_instances(state: Arc<AppState>) {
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
        match start_local_instance(&state, id, StartMode::AutoStart).await {
            Ok(instance) => info!(
                "Auto-started instance {} (pid={:?})",
                id,
                instance.pid.get()
            ),
            Err((status, error)) => warn!(
                "Auto-start of instance {} skipped/failed ({} {}): {}",
                id, status, error.code, error.error
            ),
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
            assert!(instances[&id].pid.get().is_none());
        }
    }

    fn local_on_disk(
        config: &crate::config::Config,
        name: &str,
        status: InstanceStatus,
        rpc_port: u16,
    ) -> Uuid {
        let id = Uuid::new_v4();
        let datadir = config.instance.data_root.join(id.to_string());
        fs::create_dir_all(&datadir).expect("datadir");
        let mut instance = test_instance(id, name, datadir, SystemTime::now());
        instance.rpc_port = rpc_port;
        instance.p2p_port = rpc_port + 1;
        generate_config(&mut instance, config, ForkFeatures::default()).expect("conf");
        instance.status = status;
        persist_instance_metadata(&instance).expect("metadata");
        id
    }

    /// SM-3: what failed, or was being deleted, before the restart comes back
    /// Failed (visible, never auto-started); what ran comes back Stopped.
    #[tokio::test]
    async fn recovery_never_revives_failed_or_deleting_instances() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let config = test_config(tempdir.path().join("instances"));
        let running = local_on_disk(&config, "was-running", InstanceStatus::Running, 18501);
        let failed = local_on_disk(&config, "was-failed", InstanceStatus::Failed, 18503);
        let deleting = local_on_disk(&config, "was-deleting", InstanceStatus::Deleting, 18505);

        let state = Arc::new(AppState::new(config));
        recover_instances_from_disk(&state).await;
        let instances = state.instances.read().await;
        assert_eq!(instances[&running].status, InstanceStatus::Stopped);
        assert_eq!(instances[&failed].status, InstanceStatus::Failed);
        assert_eq!(instances[&deleting].status, InstanceStatus::Failed);
    }

    #[tokio::test]
    async fn recovery_keeps_name_and_port_collisions_visible_as_failed() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let config = test_config(tempdir.path().join("instances"));
        let a = local_on_disk(&config, "same-name", InstanceStatus::Running, 18511);
        let b = local_on_disk(&config, "same-name", InstanceStatus::Running, 18513);
        let c = local_on_disk(&config, "port-a", InstanceStatus::Running, 18515);
        let d = local_on_disk(&config, "port-b", InstanceStatus::Running, 18515);

        let state = Arc::new(AppState::new(config));
        recover_instances_from_disk(&state).await;
        let instances = state.instances.read().await;
        assert_eq!(instances.len(), 4, "nothing is dropped or deleted");
        let failed = |ids: [Uuid; 2]| {
            ids.iter()
                .filter(|id| instances[*id].status == InstanceStatus::Failed)
                .count()
        };
        assert_eq!(
            failed([a, b]),
            1,
            "one of the same-named instances is failed"
        );
        assert_eq!(
            failed([c, d]),
            1,
            "one of the port-sharing instances is failed"
        );
    }

    #[tokio::test]
    async fn recovery_keeps_claimed_warm_dirs_and_removes_stale_ones() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let config = test_config(tempdir.path().join("instances"));
        // A claim that persisted instance.json but crashed before removing the marker.
        let claimed = local_on_disk(&config, "claimed-fork", InstanceStatus::Running, 18521);
        let claimed_dir = config.instance.data_root.join(claimed.to_string());
        fs::write(
            claimed_dir.join(crate::instance::WARM_INSTANCE_MARKER),
            "{}",
        )
        .unwrap();
        // A slot that was never claimed.
        let stale = local_on_disk(&config, "__warm-abc", InstanceStatus::Warm, 18523);
        let stale_dir = config.instance.data_root.join(stale.to_string());
        fs::write(stale_dir.join(crate::instance::WARM_INSTANCE_MARKER), "{}").unwrap();
        // A slot that never got metadata at all.
        let bare_dir = config.instance.data_root.join(Uuid::new_v4().to_string());
        fs::create_dir_all(&bare_dir).unwrap();
        fs::write(bare_dir.join(crate::instance::WARM_INSTANCE_MARKER), "{}").unwrap();

        let state = Arc::new(AppState::new(config));
        recover_instances_from_disk(&state).await;
        let instances = state.instances.read().await;
        assert_eq!(instances[&claimed].name, "claimed-fork");
        assert_eq!(instances[&claimed].status, InstanceStatus::Stopped);
        assert!(!claimed_dir
            .join(crate::instance::WARM_INSTANCE_MARKER)
            .exists());
        assert!(!instances.contains_key(&stale));
        assert!(!stale_dir.exists());
        assert!(!bare_dir.exists());
    }

    fn prepared_on_disk(
        config: &crate::config::Config,
        name: &str,
        status: InstanceStatus,
        kube: Result<Option<crate::prepared_volume::runtime::PreparedVolumeRuntimeStatus>, String>,
    ) -> Uuid {
        let id = Uuid::new_v4();
        let datadir = config.instance.data_root.join(id.to_string());
        fs::create_dir_all(&datadir).expect("datadir");
        let instance =
            crate::test_support::recovered_prepared_instance(id, name, datadir, 200, 200, status);
        persist_instance_metadata(&instance).expect("metadata");
        crate::prepared_volume::runtime::FAKE_KUBE_STATUS
            .lock()
            .unwrap()
            .insert(id, kube);
        id
    }

    /// SM-3: Kubernetes trouble at restart keeps prepared instances visible
    /// (writes blocked); persisted Failed/Deleting are never promoted by what
    /// Kubernetes reports.
    #[tokio::test]
    async fn prepared_recovery_keeps_instances_visible_and_never_promotes_failed() {
        use crate::prepared_volume::runtime::PreparedVolumeRuntimeStatus;

        let tempdir = tempfile::tempdir().expect("tempdir");
        let config = test_config(tempdir.path().join("instances"));
        let unreachable = prepared_on_disk(
            &config,
            "kube-down",
            InstanceStatus::Running,
            Err("kubectl: connection refused".to_string()),
        );
        let failed = prepared_on_disk(
            &config,
            "was-failed",
            InstanceStatus::Failed,
            Ok(Some(PreparedVolumeRuntimeStatus::new(
                InstanceStatus::Running,
            ))),
        );
        let deleting = prepared_on_disk(
            &config,
            "was-deleting",
            InstanceStatus::Deleting,
            Ok(Some(PreparedVolumeRuntimeStatus::new(
                InstanceStatus::Running,
            ))),
        );

        let state = Arc::new(AppState::new(config));
        recover_instances_from_disk(&state).await;
        let instances = state.instances.read().await;
        assert_eq!(instances[&unreachable].status, InstanceStatus::Running);
        assert!(instances[&unreachable].health_degraded);
        assert_eq!(instances[&failed].status, InstanceStatus::Failed);
        assert_eq!(instances[&deleting].status, InstanceStatus::Failed);
    }

    /// Forward loadblock scratch files left by an aborted resume are removed
    /// at startup; they never live in an instance datadir.
    #[tokio::test]
    async fn recovery_empties_the_forward_scratch_dir() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let config = test_config(tempdir.path().join("instances"));
        let scratch = config.instance.data_root.join(FORWARD_SCRATCH_DIR);
        fs::create_dir_all(&scratch).unwrap();
        fs::write(scratch.join("x-forward-1-2-0.dat"), "partial").unwrap();
        let state = Arc::new(AppState::new(config));
        recover_instances_from_disk(&state).await;
        assert!(!scratch.exists());
        assert!(state.instances.read().await.is_empty());
    }
}
