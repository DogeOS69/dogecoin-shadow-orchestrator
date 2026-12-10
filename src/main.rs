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

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use tracing::{info, warn};

use crate::api::build_router;
use crate::api::rpc_proxy::RpcProxyPolicy;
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
use crate::instance::health::health_monitor;
use crate::instance::recovery::{auto_start_recovered_instances, recover_instances_from_disk};
use crate::instance::state::AppState;
use crate::instance::warm_pool::warm_pool_manager;
use crate::snapshot::run_build_snapshot_command;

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
