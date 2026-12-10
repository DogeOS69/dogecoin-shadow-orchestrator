//! The warm pool: pre-started local-copy instances that a create can claim.
//!
//! Warm slots live here, not in the instance table: list, GET, GC, the RPC
//! proxy and name checks never see them. They do count toward
//! `max_instances`, and a user create or start that finds the limit full
//! takes over (evicts) one ready slot instead of failing.

use std::collections::HashMap;
use std::fs;
use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use nix::sys::signal::Signal;
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::api::types::InstanceInfo;
use crate::config::{Config, InstanceBackend};
use crate::dogecoind::{ForkFeatures, ForkHeightMode};
use crate::instance::state::{reserve_capacity, AppState, HookPoint, PortLease};
use crate::instance::{
    persist_instance_metadata, InstanceStatus, ShadowInstance, WARM_INSTANCE_MARKER,
    WARM_INSTANCE_PREFIX,
};
use crate::local_copy::setup_instance;
use crate::process::{reap_child, run_blocking, signal_child, wait_child_exit, ChildState};
use crate::rpc::query_testnet_rpc;
use crate::source::read_source_height_marker;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WarmSlotState {
    /// Being created by the warm pool manager.
    Starting,
    /// Running and claimable.
    Ready,
    /// Being torn down. `for_op` names the create/start that took over this
    /// slot's capacity (the slot then no longer counts toward the limit; that
    /// operation's own reservation does). With `None` the slot still counts:
    /// nobody has taken its capacity, e.g. because its child survived SIGKILL.
    Evicting { for_op: Option<u64> },
}

pub(crate) struct WarmSlot {
    pub(crate) inst: ShadowInstance,
    lease: Option<PortLease>,
    pub(crate) state: WarmSlotState,
}

#[derive(Default)]
pub(crate) struct WarmPool {
    slots: HashMap<Uuid, WarmSlot>,
}

impl WarmPool {
    /// Slots that occupy capacity.
    pub(crate) fn counted(&self) -> usize {
        self.slots
            .values()
            .filter(|slot| !matches!(slot.state, WarmSlotState::Evicting { for_op: Some(_) }))
            .count()
    }

    /// Slots that serve the pool target (being created or ready).
    fn active(&self) -> usize {
        self.slots
            .values()
            .filter(|slot| matches!(slot.state, WarmSlotState::Starting | WarmSlotState::Ready))
            .count()
    }

    pub(crate) fn len(&self) -> usize {
        self.slots.len()
    }

    #[cfg(test)]
    pub(crate) fn state_of(&self, id: &Uuid) -> Option<WarmSlotState> {
        self.slots.get(id).map(|slot| slot.state)
    }

    fn insert_starting(&mut self, inst: ShadowInstance) {
        self.slots.insert(
            inst.id,
            WarmSlot {
                inst,
                lease: None,
                state: WarmSlotState::Starting,
            },
        );
    }

    fn set_lease(&mut self, id: Uuid, lease: PortLease) -> bool {
        match self.slots.get_mut(&id) {
            Some(slot) => {
                slot.inst.rpc_port = lease.rpc_port();
                slot.inst.p2p_port = lease.p2p_port();
                slot.lease = Some(lease);
                true
            }
            None => false,
        }
    }

    /// Give one ready slot's capacity to operation `op`; returns the slot for
    /// the operation to tear down.
    pub(crate) fn assign_eviction(&mut self, op: u64) -> Option<ShadowInstance> {
        let slot = self
            .slots
            .values_mut()
            .find(|slot| slot.state == WarmSlotState::Ready)?;
        slot.state = WarmSlotState::Evicting { for_op: Some(op) };
        Some(slot.inst.clone())
    }

    /// Start tearing down one ready slot without handing its capacity to
    /// anyone (it keeps counting until it is gone).
    pub(crate) fn evict_unassigned(&mut self) -> Option<ShadowInstance> {
        let slot = self
            .slots
            .values_mut()
            .find(|slot| slot.state == WarmSlotState::Ready)?;
        slot.state = WarmSlotState::Evicting { for_op: None };
        Some(slot.inst.clone())
    }

    /// The operation that took over these slots' capacity failed or
    /// panicked: the slots count again until the reaper removes them.
    pub(crate) fn release_evictions_of(&mut self, op: u64) {
        for slot in self.slots.values_mut() {
            if slot.state == (WarmSlotState::Evicting { for_op: Some(op) }) {
                slot.state = WarmSlotState::Evicting { for_op: None };
            }
        }
    }

    fn restore_eviction(&mut self, id: Uuid) {
        if let Some(slot) = self.slots.get_mut(&id) {
            slot.state = WarmSlotState::Evicting { for_op: None };
        }
    }

    /// Remove a slot; dropping the returned lease releases its ports.
    fn take(&mut self, id: &Uuid) -> Option<(ShadowInstance, Option<PortLease>)> {
        self.slots.remove(id).map(|slot| (slot.inst, slot.lease))
    }

    #[cfg(test)]
    pub(crate) fn insert_ready_for_test(&mut self, inst: ShadowInstance, lease: Option<PortLease>) {
        self.slots.insert(
            inst.id,
            WarmSlot {
                inst,
                lease,
                state: WarmSlotState::Ready,
            },
        );
    }
}

const WARM_TEARDOWN_KILL_WAIT: Duration = Duration::from_secs(10);

/// Kill a warm slot's child and remove its datadir. Returns false (nothing
/// removed) if the child is still alive after SIGKILL or the datadir could
/// not be removed; the caller keeps the slot counted and retries later.
async fn teardown_slot(inst: &ShadowInstance) -> bool {
    if let Some(child) = inst.pid.get() {
        signal_child(child, Signal::SIGKILL);
        if wait_child_exit(child, WARM_TEARDOWN_KILL_WAIT).await != ChildState::Exited {
            error!(
                "warm slot {} child {} survived SIGKILL; keeping the slot until it exits",
                inst.id, child
            );
            return false;
        }
        inst.pid.clear_if(child);
    }
    let datadir = inst.datadir.clone();
    match run_blocking(move || match fs::remove_dir_all(&datadir) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        other => other,
    })
    .await
    {
        Ok(()) => true,
        Err(e) => {
            warn!(
                "Failed to remove warm slot datadir {}: {}",
                inst.datadir.display(),
                e
            );
            false
        }
    }
}

/// Tear down a slot whose capacity was transferred to operation `op`. On
/// success the slot is gone (ports released). On failure it stays assigned;
/// the caller must atomically return capacity while abandoning its reservation.
pub(crate) async fn finish_assigned_eviction(state: &AppState, slot: &ShadowInstance) -> bool {
    state.hook(HookPoint::EvictionTeardown).await;
    let ok = teardown_slot(slot).await;
    let mut warm = state.warm_pool();
    if ok {
        drop(warm.take(&slot.id));
        info!("Evicted warm slot {} to make room", slot.id);
    }
    ok
}

/// Free the ports of one ready slot (no capacity transfer). Used when a
/// create finds the port range exhausted by warm slots.
pub(crate) async fn evict_one_for_ports(state: &AppState) -> bool {
    let Some(slot) = state.warm_pool().evict_unassigned() else {
        return false;
    };
    let ok = teardown_slot(&slot).await;
    if ok {
        drop(state.warm_pool().take(&slot.id));
    }
    ok
}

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

pub(crate) async fn try_claim_warm_instance(
    state: &Arc<AppState>,
    name: &str,
    requested_fork_height: Option<u64>,
    use_reflinks: Option<bool>,
    features: ForkFeatures,
    create_start: Instant,
) -> Result<Option<InstanceInfo>, ()> {
    if state.config.instance.instance_backend != InstanceBackend::LocalCopy {
        return Ok(None);
    }
    // Preserve use_reflinks as an explicit bootstrap-mode test knob: only use
    // the warm pool when the request omits it or matches the default warm mode.
    if let Some(requested_reflinks) = use_reflinks {
        if requested_reflinks != state.config.instance.default_use_reflinks {
            return Ok(None);
        }
    }
    if features.has_disabled_features() {
        return Ok(None);
    }
    if state.warm_pool().len() == 0 {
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
    claim_ready_slot(
        state,
        name,
        requested_fork_height,
        warm_claim_height,
        create_start,
    )
    .await
}

/// Move a ready slot at `height` into the instance table under `name`. The
/// claimed identity is written to `instance.json` before the slot leaves the
/// pool; if that write fails (even partly: the rename may have happened) the
/// slot is torn down rather than reused, and the create takes the normal path.
async fn claim_ready_slot(
    state: &Arc<AppState>,
    name: &str,
    requested_fork_height: Option<u64>,
    height: u64,
    create_start: Instant,
) -> Result<Option<InstanceInfo>, ()> {
    let mut uncertain = None;
    let claimed = {
        let mut table = state.instances.write().await;
        if table.name_taken(name) {
            return Err(());
        }
        let mut warm = state.warm_pool();
        let Some(slot_id) = warm
            .slots
            .values()
            .find(|slot| slot.state == WarmSlotState::Ready && slot.inst.fork_height == height)
            .map(|slot| slot.inst.id)
        else {
            return Ok(None);
        };
        let mut claimed = warm.slots[&slot_id].inst.clone();
        claimed.name = name.to_string();
        claimed.requested_fork_height = requested_fork_height;
        claimed.created_at = SystemTime::now();
        claimed.owner = None;
        claimed.transition(InstanceStatus::Running);
        match persist_instance_metadata(&claimed) {
            Ok(()) => {
                let (_, lease) = warm.take(&slot_id).expect("slot present");
                table.insert_owned(claimed.clone(), lease);
                Some(claimed)
            }
            Err(e) => {
                warn!(
                    "Could not persist claimed warm slot {} as '{}': {}; tearing the slot down instead of claiming it",
                    slot_id, name, e
                );
                // The write may have failed after the rename (directory
                // sync): never leave metadata naming a user fork in a slot
                // nobody was given, or a restart would recover it as claimed.
                let metadata = claimed.datadir.join("instance.json");
                if let Err(e) = fs::remove_file(&metadata) {
                    if e.kind() != io::ErrorKind::NotFound {
                        error!(
                            "Could not remove {} of unclaimed warm slot {}: {}",
                            metadata.display(),
                            slot_id,
                            e
                        );
                    }
                }
                warm.restore_eviction(slot_id);
                uncertain = Some(warm.slots[&slot_id].inst.clone());
                None
            }
        }
    };
    if let Some(slot) = uncertain {
        if teardown_slot(&slot).await {
            drop(state.warm_pool().take(&slot.id));
        }
        return Ok(None);
    }
    let Some(claimed) = claimed else {
        return Ok(None);
    };

    // instance.json is durable; a leftover marker next to it is harmless
    // (recovery treats marker + valid instance.json as a claimed fork).
    let marker_path = claimed.datadir.join(WARM_INSTANCE_MARKER);
    if let Err(e) = fs::remove_file(&marker_path) {
        if e.kind() != io::ErrorKind::NotFound {
            warn!(
                "Failed to remove warm marker {} while claiming {}: {}",
                marker_path.display(),
                claimed.id,
                e
            );
        }
    }

    let info = InstanceInfo::from_config(&claimed, &state.config);
    info!(
        "Claimed warm shadow fork instance {} as {} fork_height={} total_s={:.1}",
        info.id,
        info.name,
        info.fork_height,
        create_start.elapsed().as_secs_f64()
    );
    Ok(Some(info))
}

/// Remove dead, stale and leftover-evicting slots.
async fn reap_warm_slots(state: &Arc<AppState>) {
    let marker_height = match read_source_height_marker(&state.config) {
        Ok(Some(height)) if height > 0 => Some(height),
        _ => None,
    };
    let doomed: Vec<ShadowInstance> = {
        let mut warm = state.warm_pool();
        let mut doomed = Vec::new();
        for slot in warm.slots.values_mut() {
            match slot.state {
                WarmSlotState::Ready => {
                    let dead = match slot.inst.pid.get() {
                        Some(child) => reap_child(child) == ChildState::Exited,
                        None => true,
                    };
                    let stale = marker_height.is_some_and(|h| h != slot.inst.fork_height);
                    if dead || stale {
                        if dead {
                            warn!("Warm slot {} has died; removing it", slot.inst.id);
                        } else {
                            info!(
                                "Warm slot {} is at height {} but the source marker is at {:?}; replacing it",
                                slot.inst.id, slot.inst.fork_height, marker_height
                            );
                        }
                        slot.state = WarmSlotState::Evicting { for_op: None };
                        doomed.push(slot.inst.clone());
                    }
                }
                WarmSlotState::Evicting { for_op: None } => doomed.push(slot.inst.clone()),
                _ => {}
            }
        }
        doomed
    };
    for slot in doomed {
        if teardown_slot(&slot).await {
            drop(state.warm_pool().take(&slot.id));
        }
    }
}

async fn create_warm_instance(state: Arc<AppState>) -> anyhow::Result<()> {
    let _create_permit = state
        .create_semaphore
        .clone()
        .try_acquire_owned()
        .map_err(|_| anyhow::anyhow!("create already in progress"))?;

    let id = Uuid::new_v4();
    let datadir = state.config.instance.data_root.join(id.to_string());
    let warm_name = format!("{}{}", WARM_INSTANCE_PREFIX, &id.to_string()[..8]);
    let warm_fork_height = warm_pool_initial_fork_height(&state.config);
    let mut instance = ShadowInstance {
        id,
        name: warm_name.clone(),
        backend: InstanceBackend::LocalCopy,
        requested_fork_height: None,
        fork_height: warm_fork_height,
        rpc_port: 0,
        p2p_port: 0,
        rpc_host: None,
        datadir: datadir.clone(),
        rpc_user: "shadow".to_string(),
        rpc_password: String::new(),
        pid: Default::default(),
        prepared_volume: None,
        health_degraded: false,
        runtime_actual_height: None,
        created_at: SystemTime::now(),
        status: InstanceStatus::Starting,
        generation: 0,
        deleting_counted: false,
        owner: None,
        health_failures: 0,
    };

    {
        let table = state.instances.read().await;
        let mut warm = state.warm_pool();
        if reserve_capacity(&table, &mut warm, state.config.instance.max_instances, None).is_err() {
            anyhow::bail!(
                "warm pool skipped because instance limit is full ({})",
                state.config.instance.max_instances
            );
        }
        warm.insert_starting(instance.clone());
    }
    let Some(lease) = state.lease_ports() else {
        drop(state.warm_pool().take(&id));
        anyhow::bail!("no ports available for warm instance");
    };
    instance.rpc_port = lease.rpc_port();
    instance.p2p_port = lease.p2p_port();
    state.warm_pool().set_lease(id, lease);

    let prepared = fs::create_dir_all(&datadir)
        .and_then(|()| fs::write(datadir.join(WARM_INSTANCE_MARKER), b"warm\n"));
    if let Err(e) = prepared {
        if teardown_slot(&instance).await {
            drop(state.warm_pool().take(&id));
        } else {
            state.warm_pool().restore_eviction(id);
        }
        anyhow::bail!("failed to prepare warm datadir: {}", e);
    }

    info!(
        "Warm pool create started: instance={} name={} fork_height={} use_reflinks={}",
        id, warm_name, warm_fork_height, state.config.instance.default_use_reflinks
    );
    // The slot in the pool shares this copy's child slot, so the reaper and
    // evictions see the child as soon as it is spawned.
    let result = setup_instance(
        &state.config,
        &mut instance,
        &datadir,
        state.config.instance.default_use_reflinks,
        ForkHeightMode::AutoDetect,
        Duration::from_secs(state.config.instance.instance_startup_timeout_secs),
        ForkFeatures::default(),
    )
    .await;
    match result {
        Ok(bootstrap_height) => {
            instance.status = InstanceStatus::Warm;
            let mut warm = state.warm_pool();
            if let Some(slot) = warm.slots.get_mut(&id) {
                if slot.state == WarmSlotState::Starting {
                    slot.inst = instance.clone();
                    slot.state = WarmSlotState::Ready;
                }
            }
            info!(
                "Warm pool instance ready: {} ({}) fork_height={} bootstrap_height={}",
                instance.name, instance.id, instance.fork_height, bootstrap_height
            );
            Ok(())
        }
        Err((msg, code)) => {
            state.warm_pool().restore_eviction(id);
            if teardown_slot(&instance).await {
                drop(state.warm_pool().take(&id));
            }
            anyhow::bail!("warm instance setup failed ({}): {}", code, msg);
        }
    }
}

pub(crate) async fn warm_pool_manager(state: Arc<AppState>) {
    if state.config.maintenance.warm_pool_size == 0 {
        return;
    }
    if state.config.instance.instance_backend != InstanceBackend::LocalCopy {
        info!(
            "Warm pool disabled for backend {:?}; set INSTANCE_BACKEND=local_copy to re-enable it",
            state.config.instance.instance_backend
        );
        return;
    }

    info!(
        "Warm pool manager enabled: target={} max_instances={}",
        state.config.maintenance.warm_pool_size, state.config.instance.max_instances
    );

    let mut interval = tokio::time::interval(Duration::from_secs(15));
    loop {
        interval.tick().await;
        reap_warm_slots(&state).await;

        let active = state.warm_pool().active();
        let target = state
            .config
            .maintenance
            .warm_pool_size
            .min(state.config.instance.max_instances);
        if active >= target {
            continue;
        }

        if let Err(e) = create_warm_instance(state.clone()).await {
            warn!("Warm pool fill skipped/failed: {}", e);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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

    /// SM-1: a claim whose instance.json cannot be written does not hand out
    /// the slot (a restart would lose or misidentify it): the slot is torn
    /// down instead and the create falls back to a normal create.
    #[tokio::test]
    async fn claim_that_cannot_persist_tears_the_slot_down() {
        use crate::test_support::{test_config, test_instance};

        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(AppState::new(test_config(dir.path().join("instances"))));
        let id = Uuid::new_v4();
        let datadir = state.config.instance.data_root.join(id.to_string());
        fs::create_dir_all(datadir.join("instance.json")).unwrap();
        fs::write(datadir.join(WARM_INSTANCE_MARKER), "{}").unwrap();
        let mut slot = test_instance(id, "__warm-1", datadir.clone(), SystemTime::now());
        slot.status = InstanceStatus::Warm;
        slot.fork_height = 150;
        let lease = state.lease_ports();
        let port = lease.as_ref().map(|lease| lease.rpc_port());
        state.warm_pool().insert_ready_for_test(slot, lease);

        let claimed = claim_ready_slot(&state, "user-fork", Some(150), 150, Instant::now())
            .await
            .expect("no name conflict");
        assert!(claimed.is_none());
        assert_eq!(state.warm_pool().len(), 0);
        assert!(state.instances.read().await.is_empty());
        assert!(!datadir.exists());
        if let Some(port) = port {
            assert!(!state.port_in_use(port));
        }
    }

    #[tokio::test]
    async fn claim_persists_the_new_identity_before_handing_out_the_slot() {
        use crate::instance::InstanceMetadata;
        use crate::test_support::{test_config, test_instance};

        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(AppState::new(test_config(dir.path().join("instances"))));
        let id = Uuid::new_v4();
        let datadir = state.config.instance.data_root.join(id.to_string());
        fs::create_dir_all(&datadir).unwrap();
        fs::write(datadir.join(WARM_INSTANCE_MARKER), "{}").unwrap();
        let mut slot = test_instance(id, "__warm-1", datadir.clone(), SystemTime::now());
        slot.status = InstanceStatus::Warm;
        slot.fork_height = 150;
        state
            .warm_pool()
            .insert_ready_for_test(slot, state.lease_ports());

        let info = claim_ready_slot(&state, "user-fork", None, 150, Instant::now())
            .await
            .unwrap()
            .expect("claimed");
        assert_eq!(info.name, "user-fork");
        let metadata: InstanceMetadata =
            serde_json::from_str(&fs::read_to_string(datadir.join("instance.json")).unwrap())
                .unwrap();
        assert_eq!(metadata.name, "user-fork");
        assert_eq!(metadata.status, InstanceStatus::Running);
        assert!(!datadir.join(WARM_INSTANCE_MARKER).exists());
        assert_eq!(
            state.instances.read().await[&id].status,
            InstanceStatus::Running
        );
        assert_eq!(state.warm_pool().len(), 0);
    }

    /// The metadata write can fail after the new file was renamed into place
    /// (directory sync). The slot is still not handed out, and no metadata
    /// naming the user fork is left behind for a restart to recover.
    #[tokio::test]
    async fn claim_failing_after_the_metadata_rename_is_not_handed_out() {
        use crate::instance::FAIL_AFTER_RENAME;
        use crate::test_support::{test_config, test_instance};

        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(AppState::new(test_config(dir.path().join("instances"))));
        let id = Uuid::new_v4();
        let datadir = state.config.instance.data_root.join(id.to_string());
        fs::create_dir_all(&datadir).unwrap();
        fs::write(datadir.join(WARM_INSTANCE_MARKER), "{}").unwrap();
        let mut slot = test_instance(id, "__warm-1", datadir.clone(), SystemTime::now());
        slot.status = InstanceStatus::Warm;
        slot.fork_height = 150;
        state
            .warm_pool()
            .insert_ready_for_test(slot, state.lease_ports());
        FAIL_AFTER_RENAME.lock().unwrap().insert(datadir.clone());

        let claimed = claim_ready_slot(&state, "user-fork", None, 150, Instant::now())
            .await
            .expect("no name conflict");
        FAIL_AFTER_RENAME.lock().unwrap().remove(&datadir);
        assert!(claimed.is_none());
        assert_eq!(state.warm_pool().len(), 0, "never reused");
        assert!(state.instances.read().await.is_empty());
        assert!(!datadir.join("instance.json").exists());
        assert!(!datadir.exists());
    }
}
