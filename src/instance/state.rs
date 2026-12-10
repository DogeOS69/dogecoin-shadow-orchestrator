//! Shared server state: the instance map, port allocation and admission limits.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::{RwLock, Semaphore};
use uuid::Uuid;

use crate::config::Config;
use crate::instance::{InstanceStatus, ShadowInstance};

/// Shared application state
pub struct AppState {
    pub config: Config,
    pub instances: RwLock<HashMap<Uuid, ShadowInstance>>,
    pub prepared_health_failures: RwLock<HashMap<Uuid, u8>>,
    pub prepared_forward_resumes: RwLock<HashSet<Uuid>>,
    pub allocated_ports: RwLock<HashSet<u16>>,
    pub http_client: reqwest::Client,
    pub create_semaphore: Arc<Semaphore>,
    /// Per-instance lock serializing chain-changing operations (mine, step,
    /// reorg) with each other and with DELETE.
    chain_locks: Mutex<HashMap<Uuid, Arc<tokio::sync::Mutex<()>>>>,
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
            instances: RwLock::new(HashMap::new()),
            prepared_health_failures: RwLock::new(HashMap::new()),
            prepared_forward_resumes: RwLock::new(HashSet::new()),
            allocated_ports: RwLock::new(HashSet::new()),
            http_client,
            create_semaphore: Arc::new(Semaphore::new(max_concurrent_creates)),
            chain_locks: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) fn chain_lock(&self, id: Uuid) -> Arc<tokio::sync::Mutex<()>> {
        self.chain_locks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(id)
            .or_default()
            .clone()
    }

    pub(crate) fn forget_chain_lock(&self, id: Uuid) {
        self.chain_locks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&id);
    }

    /// Allocate a pair of ports (RPC, P2P) from the configured range
    pub async fn allocate_ports(&self) -> Option<(u16, u16)> {
        let mut allocated = self.allocated_ports.write().await;
        let (start, end) = self.config.port_range;

        for rpc_port in (start..end).step_by(2) {
            let p2p_port = rpc_port + 1;
            if allocated.contains(&rpc_port) || allocated.contains(&p2p_port) {
                continue;
            }
            // Verify ports are actually free on the system
            let rpc_free = std::net::TcpListener::bind(("127.0.0.1", rpc_port)).is_ok();
            let p2p_free = std::net::TcpListener::bind(("127.0.0.1", p2p_port)).is_ok();
            if !rpc_free || !p2p_free {
                continue;
            }
            allocated.insert(rpc_port);
            allocated.insert(p2p_port);
            return Some((rpc_port, p2p_port));
        }
        None
    }

    /// Release ports back to the pool
    pub async fn release_ports(&self, rpc_port: u16, p2p_port: u16) {
        let mut allocated = self.allocated_ports.write().await;
        allocated.remove(&rpc_port);
        allocated.remove(&p2p_port);
    }
}

pub(crate) fn counts_towards_instance_limit(instance: &ShadowInstance) -> bool {
    matches!(
        instance.status,
        InstanceStatus::Starting | InstanceStatus::Running | InstanceStatus::Warm
    )
}
