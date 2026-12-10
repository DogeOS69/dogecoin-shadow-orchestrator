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
//! - GET    /health                   - Unauthenticated liveness check
//! - POST   /v1/shadowforks           - Create a new shadow fork instance
//! - GET    /v1/shadowforks           - List all instances
//! - GET    /v1/shadowforks/{id}      - Get instance status
//! - POST   /v1/shadowforks/{id}/start - Start a stopped/failed local-copy instance
//! - DELETE /v1/shadowforks/{id}      - Stop and cleanup instance
//! - POST   /v1/shadowforks/gc        - Dry-run or delete stale instances
//! - GET    /v1/audit                 - List recent lifecycle/cleanup audit events
//! - POST   /v1/shadowforks/{id}/mine - Mine blocks on instance
//! - POST   /v1/shadowforks/{id}/step - Import blocks from source chain
//! - POST   /v1/shadowforks/{id}/reorg - Roll back and re-mine with custom txs
//! - POST   /v1/shadowforks/{id}/rpc  - Proxy allowlisted RPC calls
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
use std::sync::Arc;

use tracing::{info, warn};

use crate::api::build_router;
use crate::config::{validate_startup_config, Config};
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

    let config = Config::from_env()?;

    // Validate before anything touches instances: recovery, auto-start, the
    // health monitor and the warm pool all run only after this succeeds.
    for warning in validate_startup_config(&config)? {
        warn!("{}", warning);
    }

    info!("Shadow Fork Orchestrator starting...");
    config.log_summary();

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

    let addr: SocketAddr = config.server.bind_addr.parse()?;
    info!("Listening on {}", addr);

    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;

    Ok(())
}

/// Stop accepting requests on SIGINT/SIGTERM and let active handlers finish.
async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("install SIGINT handler")
    };
    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("install SIGTERM handler")
            .recv()
            .await;
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
    info!("Shutdown requested; draining HTTP requests");
}
