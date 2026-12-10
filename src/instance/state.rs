//! Shared server state: the instance table, port leases, admission and capacity.
//!
//! Invariants kept here:
//! - An instance stays in the table from admission until its single cleanup
//!   owner removes it; it is never removed and re-inserted.
//! - Ports belong to exactly one `PortLease`. A lease is released only by being
//!   dropped, and only for the ports it actually owns, so no port is released
//!   twice or released while another instance still uses it.
//! - Name uniqueness, the instance limit and the insert are decided in one
//!   locked section (`admit`), so concurrent creates cannot both pass.
//! - Lock order: `instances` (async), then `warm`, then `forward_resumes` and
//!   the port pool (std mutexes, never held across an await).

use std::collections::HashMap;
use std::ops::Deref;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::{watch, RwLock, Semaphore};
use uuid::Uuid;

use crate::config::Config;
use crate::instance::warm_pool::WarmPool;
use crate::instance::{is_warm_name, InstanceStatus, ShadowInstance};

type LeaseId = u64;

#[derive(Default)]
struct PortPool {
    owners: HashMap<u16, LeaseId>,
    next_lease: LeaseId,
}

impl PortPool {
    fn new_lease_id(&mut self) -> LeaseId {
        self.next_lease += 1;
        self.next_lease
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

/// Ownership of an instance's (RPC, P2P) port pair. Not `Clone`: dropping the
/// lease releases the ports it owns, so whoever holds it decides when the
/// ports become reusable. A lease recovered from disk may own only part of
/// its pair (another recovered instance claimed the rest); such an instance
/// must not start until `try_complete` succeeds.
#[must_use]
pub(crate) struct PortLease {
    pool: Arc<Mutex<PortPool>>,
    id: LeaseId,
    rpc_port: u16,
    p2p_port: u16,
    owns_rpc: bool,
    owns_p2p: bool,
}

impl PortLease {
    pub(crate) fn rpc_port(&self) -> u16 {
        self.rpc_port
    }

    pub(crate) fn p2p_port(&self) -> u16 {
        self.p2p_port
    }

    pub(crate) fn is_complete(&self) -> bool {
        self.owns_rpc && self.owns_p2p
    }

    /// Claim the ports of the pair this lease does not own yet, if they are
    /// free now. Returns whether the lease owns the whole pair.
    pub(crate) fn try_complete(&mut self) -> bool {
        if self.is_complete() {
            return true;
        }
        let mut pool = lock(&self.pool);
        let free = |port: u16, owned: bool| owned || !pool.owners.contains_key(&port);
        if !free(self.rpc_port, self.owns_rpc) || !free(self.p2p_port, self.owns_p2p) {
            return false;
        }
        for port in [self.rpc_port, self.p2p_port] {
            pool.owners.insert(port, self.id);
        }
        self.owns_rpc = true;
        self.owns_p2p = true;
        true
    }
}

impl Drop for PortLease {
    fn drop(&mut self) {
        let mut pool = lock(&self.pool);
        for (port, owned) in [
            (self.rpc_port, self.owns_rpc),
            (self.p2p_port, self.owns_p2p),
        ] {
            if owned && pool.owners.get(&port) == Some(&self.id) {
                pool.owners.remove(&port);
            }
        }
    }
}

impl std::fmt::Debug for PortLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "PortLease({}{}, {}{})",
            self.rpc_port,
            if self.owns_rpc { "" } else { "?" },
            self.p2p_port,
            if self.owns_p2p { "" } else { "?" }
        )
    }
}

/// The user-visible instances and the port leases they own. Reads go through
/// `Deref` to the map; every mutation goes through a method here so that no
/// code path can drop an entry without also dealing with its lease.
#[derive(Default)]
pub struct InstanceTable {
    entries: HashMap<Uuid, ShadowInstance>,
    leases: HashMap<Uuid, PortLease>,
}

impl Deref for InstanceTable {
    type Target = HashMap<Uuid, ShadowInstance>;

    fn deref(&self) -> &Self::Target {
        &self.entries
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AdmitError {
    DuplicateName,
    MaxInstances,
}

impl InstanceTable {
    pub(crate) fn get_mut(&mut self, id: &Uuid) -> Option<&mut ShadowInstance> {
        self.entries.get_mut(id)
    }

    /// Insert an instance that already passed admission (or was recovered).
    pub(crate) fn insert_owned(&mut self, inst: ShadowInstance, lease: Option<PortLease>) {
        let id = inst.id;
        if let Some(lease) = lease {
            self.leases.insert(id, lease);
        }
        self.entries.insert(id, inst);
    }

    /// Remove an instance; its lease is returned so the caller decides when
    /// the ports are released (normally: right away, by dropping it).
    pub(crate) fn remove(&mut self, id: &Uuid) -> Option<(ShadowInstance, Option<PortLease>)> {
        let inst = self.entries.remove(id)?;
        Some((inst, self.leases.remove(id)))
    }

    pub(crate) fn lease_mut(&mut self, id: &Uuid) -> Option<&mut PortLease> {
        self.leases.get_mut(id)
    }

    pub(crate) fn set_lease(&mut self, id: Uuid, lease: PortLease) {
        if let Some(inst) = self.entries.get_mut(&id) {
            inst.rpc_port = lease.rpc_port();
            inst.p2p_port = lease.p2p_port();
            self.leases.insert(id, lease);
        }
    }

    pub(crate) fn name_taken(&self, name: &str) -> bool {
        self.entries.values().any(|inst| inst.name == name)
    }

    pub(crate) fn counted(&self) -> usize {
        self.entries
            .values()
            .filter(|inst| counts_towards_instance_limit(inst.status))
            .count()
    }

    /// Test helper: insert without a lease (ports not reserved).
    #[cfg(test)]
    pub(crate) fn insert(&mut self, id: Uuid, inst: ShadowInstance) {
        assert_eq!(id, inst.id);
        self.entries.insert(id, inst);
    }
}

/// A forward-resume task registered for an instance. `done` turns true only
/// after the task has finished (completed, cancelled or panicked).
pub(crate) struct ResumeHandle {
    pub(crate) resume: u64,
    pub(crate) abort: tokio::task::AbortHandle,
    pub(crate) done: watch::Receiver<bool>,
    /// Set by DELETE before it aborts the task: a result the task produces
    /// after that point (e.g. it was in a blocking section) is discarded.
    pub(crate) cancelled: Arc<std::sync::atomic::AtomicBool>,
}

/// Points where tests can pause or panic a lifecycle operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum HookPoint {
    /// A create or start is about to tear down the warm slot it evicted.
    EvictionTeardown,
    /// A DELETE is about to run the backend cleanup.
    DeleteBackendCleanup,
}

#[cfg(test)]
#[derive(Clone)]
pub(crate) enum HookAction {
    Pause {
        reached: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    },
    Panic,
}

/// Shared application state
pub struct AppState {
    pub config: Config,
    pub instances: RwLock<InstanceTable>,
    pub(crate) warm: Mutex<WarmPool>,
    pub(crate) forward_resumes: Mutex<HashMap<Uuid, ResumeHandle>>,
    ports: Arc<Mutex<PortPool>>,
    pub http_client: reqwest::Client,
    pub create_semaphore: Arc<Semaphore>,
    /// Per-instance lock serializing chain-changing operations (mine, step,
    /// reorg) with each other and with DELETE.
    chain_locks: Mutex<HashMap<Uuid, Arc<tokio::sync::Mutex<()>>>>,
    /// How long DELETE waits for an aborted forward resume to confirm it has
    /// stopped before giving up (and keeping the instance for retry).
    pub(crate) resume_ack_timeout: Duration,
    #[cfg(test)]
    pub(crate) test_hooks: Mutex<HashMap<HookPoint, HookAction>>,
}

static NEXT_OP: AtomicU64 = AtomicU64::new(1);

/// A fresh lifecycle operation id (see `Owner::op`).
pub(crate) fn next_op() -> u64 {
    NEXT_OP.fetch_add(1, Ordering::Relaxed)
}

impl AppState {
    pub fn new(config: Config) -> Self {
        let max_concurrent_creates = config.max_concurrent_creates;

        // Connection pool tuning: dogecoind closes idle HTTP keep-alive sockets
        // aggressively, and AWS NLB silently breaks connections idle for ~350s.
        // Reusing a stale pooled connection surfaces as a generic transport
        // error to callers (which we then surface as 502). Cap idle lifetime
        // well below the NLB timeout and disable per-host pooling so each RPC
        // call gets a fresh, healthy socket.
        let http_client = reqwest::Client::builder()
            .timeout(Duration::from_secs(600))
            .pool_idle_timeout(Duration::from_secs(60))
            .pool_max_idle_per_host(0)
            .build()
            .expect("Failed to create HTTP client");
        Self {
            config,
            instances: RwLock::new(InstanceTable::default()),
            warm: Mutex::new(WarmPool::default()),
            forward_resumes: Mutex::new(HashMap::new()),
            ports: Arc::new(Mutex::new(PortPool::default())),
            http_client,
            create_semaphore: Arc::new(Semaphore::new(max_concurrent_creates)),
            chain_locks: Mutex::new(HashMap::new()),
            resume_ack_timeout: Duration::from_secs(30),
            #[cfg(test)]
            test_hooks: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) fn chain_lock(&self, id: Uuid) -> Arc<tokio::sync::Mutex<()>> {
        lock(&self.chain_locks).entry(id).or_default().clone()
    }

    pub(crate) fn forget_chain_lock(&self, id: Uuid) {
        lock(&self.chain_locks).remove(&id);
    }

    pub(crate) fn warm_pool(&self) -> std::sync::MutexGuard<'_, WarmPool> {
        lock(&self.warm)
    }

    pub(crate) fn resumes(&self) -> std::sync::MutexGuard<'_, HashMap<Uuid, ResumeHandle>> {
        lock(&self.forward_resumes)
    }

    /// Lease a free (RPC, P2P) pair from the configured range.
    pub(crate) fn lease_ports(&self) -> Option<PortLease> {
        let mut pool = lock(&self.ports);
        let (start, end) = self.config.port_range;
        for rpc_port in (start..end).step_by(2) {
            let p2p_port = rpc_port + 1;
            if pool.owners.contains_key(&rpc_port) || pool.owners.contains_key(&p2p_port) {
                continue;
            }
            // Verify ports are actually free on the system (non-blocking).
            let rpc_free = std::net::TcpListener::bind(("127.0.0.1", rpc_port)).is_ok();
            let p2p_free = std::net::TcpListener::bind(("127.0.0.1", p2p_port)).is_ok();
            if !rpc_free || !p2p_free {
                continue;
            }
            let id = pool.new_lease_id();
            pool.owners.insert(rpc_port, id);
            pool.owners.insert(p2p_port, id);
            return Some(PortLease {
                pool: self.ports.clone(),
                id,
                rpc_port,
                p2p_port,
                owns_rpc: true,
                owns_p2p: true,
            });
        }
        None
    }

    /// Claim a specific pair (restart recovery). Ports another lease already
    /// owns are not taken over; check `is_complete` on the result.
    pub(crate) fn reserve_ports(&self, rpc_port: u16, p2p_port: u16) -> PortLease {
        let mut pool = lock(&self.ports);
        let id = pool.new_lease_id();
        let mut claim = |port: u16| match pool.owners.entry(port) {
            std::collections::hash_map::Entry::Occupied(_) => false,
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(id);
                true
            }
        };
        let owns_rpc = claim(rpc_port);
        let owns_p2p = rpc_port != p2p_port && claim(p2p_port);
        PortLease {
            pool: self.ports.clone(),
            id,
            rpc_port,
            p2p_port,
            owns_rpc,
            owns_p2p,
        }
    }

    #[cfg(test)]
    pub(crate) fn port_in_use(&self, port: u16) -> bool {
        lock(&self.ports).owners.contains_key(&port)
    }

    /// A point where tests can pause or panic; does nothing in production.
    pub(crate) async fn hook(&self, point: HookPoint) {
        #[cfg(test)]
        {
            let action = lock(&self.test_hooks).get(&point).cloned();
            match action {
                Some(HookAction::Pause { reached, release }) => {
                    reached.notify_one();
                    release.notified().await;
                }
                Some(HookAction::Panic) => panic!("test hook panic at {:?}", point),
                None => {}
            }
        }
        #[cfg(not(test))]
        let _ = point;
    }

    #[cfg(test)]
    pub(crate) fn set_hook(&self, point: HookPoint, action: Option<HookAction>) {
        let mut hooks = lock(&self.test_hooks);
        match action {
            Some(action) => hooks.insert(point, action),
            None => hooks.remove(&point),
        };
    }
}

pub(crate) fn counts_towards_instance_limit(status: InstanceStatus) -> bool {
    matches!(
        status,
        InstanceStatus::Starting | InstanceStatus::Running | InstanceStatus::Deleting
    )
}

/// Decide, in the caller's locked section, whether one more counted instance
/// fits. When the limit is full and `evict_for` names an operation, one ready
/// warm slot gives its capacity to that operation: the slot stops counting
/// and the caller's reservation (inserted in the same locked section) counts
/// instead, so the total never changes. The caller must tear the returned
/// slot down before it leases ports or spawns anything.
pub(crate) fn reserve_capacity(
    table: &InstanceTable,
    warm: &mut WarmPool,
    max_instances: usize,
    evict_for: Option<u64>,
) -> Result<Option<ShadowInstance>, AdmitError> {
    if table.counted() + warm.counted() < max_instances {
        return Ok(None);
    }
    if let Some(op) = evict_for {
        if let Some(slot) = warm.assign_eviction(op) {
            return Ok(Some(slot));
        }
    }
    Err(AdmitError::MaxInstances)
}

/// Admit a new user instance: name check, capacity and insert in one locked
/// section. Returns the warm slot whose capacity was transferred, if any.
pub(crate) fn admit(
    table: &mut InstanceTable,
    warm: &mut WarmPool,
    max_instances: usize,
    inst: ShadowInstance,
    op: u64,
) -> Result<Option<ShadowInstance>, AdmitError> {
    if is_warm_name(&inst.name) || table.name_taken(&inst.name) {
        return Err(AdmitError::DuplicateName);
    }
    let evicted = reserve_capacity(table, warm, max_instances, Some(op))?;
    table.insert_owned(inst, None);
    Ok(evicted)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::time::SystemTime;

    use crate::instance::{Owner, OwnerKind};
    use crate::test_support::{test_config, test_instance};

    fn starting(name: &str) -> ShadowInstance {
        let mut inst = test_instance(
            Uuid::new_v4(),
            name,
            PathBuf::from("/tmp/admit"),
            SystemTime::now(),
        );
        inst.status = InstanceStatus::Starting;
        inst.owner = Some(Owner {
            kind: OwnerKind::Create,
            op: next_op(),
        });
        inst
    }

    #[test]
    fn port_lease_releases_exactly_its_own_ports_once() {
        let dir = tempfile::tempdir().unwrap();
        let state = AppState::new(test_config(dir.path().into()));
        let lease = state.lease_ports().expect("lease");
        let (rpc, p2p) = (lease.rpc_port(), lease.p2p_port());
        assert!(state.port_in_use(rpc) && state.port_in_use(p2p));
        drop(lease);
        assert!(!state.port_in_use(rpc) && !state.port_in_use(p2p));

        // Leased by someone else: another holder of the same numbers can not
        // release them (it would have to own the lease to do so).
        let again = state.lease_ports().expect("lease again");
        let (rpc, p2p) = (again.rpc_port(), again.p2p_port());
        let stale = state.reserve_ports(rpc, p2p);
        assert!(!stale.is_complete());
        drop(stale);
        assert!(state.port_in_use(rpc) && state.port_in_use(p2p));
    }

    #[test]
    fn overlapping_recovered_leases_never_free_each_others_ports() {
        let dir = tempfile::tempdir().unwrap();
        let state = AppState::new(test_config(dir.path().into()));
        let first = state.reserve_ports(32000, 32001);
        assert!(first.is_complete());
        // Full overlap.
        let full = state.reserve_ports(32000, 32001);
        assert!(!full.is_complete());
        // Partial overlap: owns 32002 only.
        let mut partial = state.reserve_ports(32001, 32002);
        assert!(!partial.is_complete());
        assert!(state.port_in_use(32002));

        drop(full);
        assert!(state.port_in_use(32000) && state.port_in_use(32001));
        assert!(!partial.try_complete(), "32001 still belongs to first");

        // Deleting the original owner lets the conflicting record reacquire.
        drop(first);
        assert!(!state.port_in_use(32000));
        assert!(partial.try_complete());
        drop(partial);
        assert!(!state.port_in_use(32001) && !state.port_in_use(32002));
    }

    #[test]
    fn admission_is_atomic_for_names_and_limit() {
        let mut table = InstanceTable::default();
        let mut warm = WarmPool::default();
        assert!(admit(&mut table, &mut warm, 2, starting("a"), next_op())
            .unwrap()
            .is_none());
        assert_eq!(
            admit(&mut table, &mut warm, 2, starting("a"), next_op()).err(),
            Some(AdmitError::DuplicateName)
        );
        assert_eq!(
            admit(&mut table, &mut warm, 2, starting("__warm-x"), next_op()).err(),
            Some(AdmitError::DuplicateName)
        );
        assert!(admit(&mut table, &mut warm, 2, starting("b"), next_op()).is_ok());
        assert_eq!(
            admit(&mut table, &mut warm, 2, starting("c"), next_op()).err(),
            Some(AdmitError::MaxInstances)
        );
        // Deleting still holds resources and counts; Failed/Stopped do not.
        let id = *table.keys().next().unwrap();
        table.get_mut(&id).unwrap().status = InstanceStatus::Deleting;
        assert_eq!(table.counted(), 2);
        table.get_mut(&id).unwrap().status = InstanceStatus::Failed;
        assert!(admit(&mut table, &mut warm, 2, starting("c"), next_op()).is_ok());
    }

    /// Many concurrent creates for one name and for the last free slot: exactly
    /// one wins each race.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_admissions_respect_name_and_limit() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = test_config(dir.path().into());
        config.max_instances = 3;
        let state = Arc::new(AppState::new(config));
        let mut tasks = Vec::new();
        for i in 0..16 {
            let state = state.clone();
            tasks.push(tokio::spawn(async move {
                let name = if i % 2 == 0 {
                    "same".to_string()
                } else {
                    format!("n{}", i)
                };
                let mut table = state.instances.write().await;
                let mut warm = state.warm_pool();
                admit(
                    &mut table,
                    &mut warm,
                    state.config.max_instances,
                    starting(&name),
                    next_op(),
                )
            }));
        }
        let mut admitted = 0;
        for task in tasks {
            if task.await.unwrap().is_ok() {
                admitted += 1;
            }
        }
        let table = state.instances.read().await;
        assert_eq!(admitted, 3);
        assert_eq!(table.len(), 3);
        assert!(table.values().filter(|i| i.name == "same").count() <= 1);
    }
}
