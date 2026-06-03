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
//! - POST   /v1/shadowforks/{id}/mine - Mine blocks on instance
//! - POST   /v1/shadowforks/{id}/step - Import blocks from source chain
//! - POST   /v1/shadowforks/{id}/reorg - Roll back and re-mine with custom txs
//! - POST   /v1/shadowforks/{id}/rpc  - Proxy arbitrary RPC calls
//! - POST   /v1/shadowforks/{id}/send - Send transaction with sentinel signature

mod block_builder;

use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::net::SocketAddr;
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime};

use axum::{
    body::Bytes,
    extract::{Path, Request, State},
    http::{header::CONTENT_TYPE, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
    routing::{delete, get, post},
    Json, Router,
};
use nix::sys::signal::{self, Signal};
use nix::sys::wait::{waitpid, WaitPidFlag};
use nix::unistd::Pid;
use rand::Rng;
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::process::Command as TokioCommand;
use tokio::sync::{RwLock, Semaphore};
use tracing::{error, info, warn};
use uuid::Uuid;

// =============================================================================
// Configuration
// =============================================================================

/// Server configuration
#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    /// HTTP server bind address
    #[serde(default = "default_bind_addr")]
    pub bind_addr: String,

    /// Path to dogecoind binary
    pub dogecoind_path: PathBuf,

    /// Path to dogecoin-cli binary
    pub dogecoin_cli_path: PathBuf,

    /// Base directory for shadow fork data directories
    #[serde(default = "default_data_root")]
    pub data_root: PathBuf,

    /// Testnet node RPC configuration
    pub testnet_rpc: RpcConfig,

    /// Port range for shadow fork instances (start, end)
    #[serde(default = "default_port_range")]
    pub port_range: (u16, u16),

    #[cfg(test)]
    #[serde(default)]
    pub skip_port_bind_for_tests: bool,

    #[cfg(test)]
    #[serde(default)]
    pub fail_persist_instance_metadata_for_tests: bool,

    /// Maximum concurrent instances
    #[serde(default = "default_max_instances")]
    pub max_instances: usize,

    /// Instance backend used for create/delete lifecycle.
    #[serde(default = "default_instance_backend")]
    pub instance_backend: InstanceBackend,

    /// Maximum concurrent fork creation operations.
    #[serde(default = "default_max_concurrent_creates")]
    pub max_concurrent_creates: usize,

    /// Default per-create reflink behavior. Request body `use_reflinks`
    /// overrides this.
    #[serde(default = "default_use_reflinks")]
    pub default_use_reflinks: bool,

    /// dogecoind dbcache for fork instances, in MiB.
    #[serde(default = "default_instance_dbcache_mb")]
    pub instance_dbcache_mb: u64,

    /// dogecoind maxmempool for fork instances, in MiB.
    #[serde(default = "default_instance_maxmempool_mb")]
    pub instance_maxmempool_mb: u64,

    /// dogecoind RPC work queue for fork instances.
    #[serde(default = "default_instance_rpc_workqueue")]
    pub instance_rpc_workqueue: u64,

    /// dogecoind RPC thread count for fork instances.
    #[serde(default = "default_instance_rpc_threads")]
    pub instance_rpc_threads: u64,

    /// Prepared-volume backend settings. Used only when instance_backend is prepared_volume.
    #[serde(default)]
    pub prepared_volume: PreparedVolumeConfig,

    /// Optional authoritative/cached source datadir height marker. When set,
    /// explicit fork requests above this height are rejected before bootstrap.
    #[serde(default = "default_source_height_marker")]
    pub source_height_marker: Option<PathBuf>,

    /// Flush the source node chainstate via RPC before copying its datadir.
    #[serde(default = "default_source_flush_before_copy")]
    pub source_flush_before_copy: bool,

    /// Timeout for the source flush RPC, in seconds.
    #[serde(default = "default_source_flush_timeout_secs")]
    pub source_flush_timeout_secs: u64,

    /// Number of hidden preloaded fork instances to keep warm.
    #[serde(default = "default_warm_pool_size")]
    pub warm_pool_size: usize,

    /// Instance age at which list/get responses include a stale warning.
    #[serde(default = "default_stale_instance_warning_age_secs")]
    pub stale_instance_warning_age_secs: u64,

    /// Default minimum age for the remote GC endpoint.
    #[serde(default = "default_gc_default_min_age_secs")]
    pub gc_default_min_age_secs: u64,

    /// Default maximum number of instances a single GC call can delete.
    #[serde(default = "default_gc_default_limit")]
    pub gc_default_limit: usize,

    /// Automatically cleanup stale prepared-volume metadata during startup recovery.
    /// Disabled by default so recovered resources stay visible through list/delete/GC.
    #[serde(default = "default_recovery_auto_cleanup_stale")]
    pub recovery_auto_cleanup_stale: bool,

    /// API key for authentication (optional)
    pub api_key: Option<String>,

    /// Path to source node's chain data directory (e.g., ~/.dogecoin/testnet3/).
    /// Must contain blocks/ (with blocks/index/) and chainstate/.
    /// The source node should be stopped when the orchestrator is started.
    pub source_datadir: PathBuf,

    /// Dogecoin network: "main", "test", or "regtest".
    /// Controls the `shadowforkchain` parameter in the generated dogecoind config.
    /// Must match the source chain data.
    #[serde(default = "default_network")]
    pub network: String,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum InstanceBackend {
    #[default]
    LocalCopy,
    PreparedVolume,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PreparedVolumeConfig {
    #[serde(default = "default_prepared_volume_provisioner")]
    pub provisioner: PathBuf,
    #[serde(default = "default_prepared_volume_namespace")]
    pub namespace: String,
    #[serde(default = "default_prepared_volume_resource_scope")]
    pub resource_scope: String,
    #[serde(default = "default_prepared_volume_snapshot_id")]
    pub snapshot_id: Option<String>,
    #[serde(default = "default_prepared_volume_availability_zone")]
    pub availability_zone: Option<String>,
    #[serde(default = "default_prepared_volume_storage_class")]
    pub storage_class: String,
    #[serde(default = "default_prepared_volume_node_name")]
    pub node_name: Option<String>,
    #[serde(default = "default_prepared_volume_image")]
    pub image: String,
    #[serde(default = "default_prepared_volume_dogecoind_bin")]
    pub dogecoind_bin: String,
    #[serde(default = "default_prepared_volume_type")]
    pub volume_type: String,
    #[serde(default = "default_prepared_volume_iops")]
    pub iops: u64,
    #[serde(default = "default_prepared_volume_throughput")]
    pub throughput: u64,
    #[serde(default = "default_prepared_volume_skip_wallet_rescan")]
    pub skip_wallet_rescan: bool,
    #[serde(default = "default_prepared_volume_memory_only_wallet")]
    pub memory_only_wallet: bool,
    #[serde(default = "default_prepared_volume_trust_startup_cut")]
    pub trust_startup_cut: bool,
    #[serde(default = "default_prepared_volume_disable_wallet")]
    pub disable_wallet: bool,
    #[serde(default = "default_prepared_volume_wallet_file")]
    pub wallet_file: String,
    #[serde(default = "default_prepared_volume_wallet_keypool")]
    pub wallet_keypool: u64,
    #[serde(default = "default_prepared_volume_base_height")]
    pub base_height: Option<u64>,
}

const PREPARED_VOLUME_PLACEHOLDER_IMAGE: &str = "docker.io/dogeos69/dogecoin:1.14.9";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SetupErrorCode {
    InternalError,
    BootstrapFailed,
    CleanupFailed,
    PreparedCreateUncertain,
    PreparedBaseAboveRequest,
    PreparedBaseHeightMissing,
    RpcTimeout,
    RollbackFailed,
    ForkHeightAheadOfBootstrap,
    SpawnFailed,
    RestartFailed,
    IbdTimeout,
    WrongChainMode,
}

impl SetupErrorCode {
    fn as_str(self) -> &'static str {
        match self {
            Self::InternalError => "INTERNAL_ERROR",
            Self::BootstrapFailed => "BOOTSTRAP_FAILED",
            Self::CleanupFailed => "CLEANUP_FAILED",
            Self::PreparedCreateUncertain => "PREPARED_CREATE_UNCERTAIN",
            Self::PreparedBaseAboveRequest => "PREPARED_BASE_ABOVE_REQUEST",
            Self::PreparedBaseHeightMissing => "PREPARED_BASE_HEIGHT_MISSING",
            Self::RpcTimeout => "RPC_TIMEOUT",
            Self::RollbackFailed => "ROLLBACK_FAILED",
            Self::ForkHeightAheadOfBootstrap => "FORK_HEIGHT_AHEAD_OF_BOOTSTRAP",
            Self::SpawnFailed => "SPAWN_FAILED",
            Self::RestartFailed => "RESTART_FAILED",
            Self::IbdTimeout => "IBD_TIMEOUT",
            Self::WrongChainMode => "WRONG_CHAIN_MODE",
        }
    }

    fn http_status(self) -> StatusCode {
        match self {
            Self::PreparedBaseHeightMissing | Self::ForkHeightAheadOfBootstrap => {
                StatusCode::BAD_REQUEST
            }
            Self::InternalError
            | Self::BootstrapFailed
            | Self::CleanupFailed
            | Self::PreparedCreateUncertain
            | Self::PreparedBaseAboveRequest
            | Self::RpcTimeout
            | Self::RollbackFailed
            | Self::SpawnFailed
            | Self::RestartFailed
            | Self::IbdTimeout
            | Self::WrongChainMode => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }
}

impl std::fmt::Display for SetupErrorCode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SetupError {
    message: String,
    code: SetupErrorCode,
}

impl SetupError {
    fn new(message: impl Into<String>, code: SetupErrorCode) -> Self {
        Self {
            message: message.into(),
            code,
        }
    }

    fn into_http_response(self) -> (StatusCode, Json<ErrorResponse>) {
        (
            self.code.http_status(),
            Json(ErrorResponse {
                error: self.message,
                code: self.code.as_str().to_string(),
            }),
        )
    }
}

impl Default for PreparedVolumeConfig {
    fn default() -> Self {
        Self {
            provisioner: default_prepared_volume_provisioner(),
            namespace: default_prepared_volume_namespace(),
            resource_scope: default_prepared_volume_resource_scope(),
            snapshot_id: default_prepared_volume_snapshot_id(),
            availability_zone: default_prepared_volume_availability_zone(),
            storage_class: default_prepared_volume_storage_class(),
            node_name: default_prepared_volume_node_name(),
            image: default_prepared_volume_image(),
            dogecoind_bin: default_prepared_volume_dogecoind_bin(),
            volume_type: default_prepared_volume_type(),
            iops: default_prepared_volume_iops(),
            throughput: default_prepared_volume_throughput(),
            skip_wallet_rescan: default_prepared_volume_skip_wallet_rescan(),
            memory_only_wallet: default_prepared_volume_memory_only_wallet(),
            trust_startup_cut: default_prepared_volume_trust_startup_cut(),
            disable_wallet: default_prepared_volume_disable_wallet(),
            wallet_file: default_prepared_volume_wallet_file(),
            wallet_keypool: default_prepared_volume_wallet_keypool(),
            base_height: default_prepared_volume_base_height(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct RpcConfig {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
}

fn default_bind_addr() -> String {
    std::env::var("LISTEN_ADDR").unwrap_or_else(|_| "127.0.0.1:8080".to_string())
}

fn default_data_root() -> PathBuf {
    if let Ok(dir) = std::env::var("INSTANCE_BASE_DIR") {
        return PathBuf::from(dir);
    }
    dirs::data_local_dir()
        .unwrap_or_else(|| PathBuf::from("/tmp"))
        .join("shadow-orchestrator")
}

fn default_port_range() -> (u16, u16) {
    (32000, 32100)
}

fn default_max_instances() -> usize {
    std::env::var("MAX_INSTANCES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(10)
}

fn default_instance_backend() -> InstanceBackend {
    match std::env::var("INSTANCE_BACKEND")
        .unwrap_or_else(|_| "local_copy".to_string())
        .as_str()
    {
        "prepared_volume" => InstanceBackend::PreparedVolume,
        _ => InstanceBackend::LocalCopy,
    }
}

fn default_max_concurrent_creates() -> usize {
    std::env::var("MAX_CONCURRENT_CREATES")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|v| *v > 0)
        .unwrap_or(1)
}

fn default_use_reflinks() -> bool {
    env_bool("DEFAULT_USE_REFLINKS")
}

fn env_bool(name: &str) -> bool {
    std::env::var(name)
        .ok()
        .map(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"))
        .unwrap_or(false)
}

fn parse_bool_env(value: &str) -> Option<bool> {
    match value.to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Some(true),
        "0" | "false" | "no" | "off" => Some(false),
        _ => None,
    }
}

fn default_instance_dbcache_mb() -> u64 {
    std::env::var("INSTANCE_DBCACHE_MB")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|v| *v > 0)
        .unwrap_or(50)
}

fn default_instance_maxmempool_mb() -> u64 {
    std::env::var("INSTANCE_MAXMEMPOOL_MB")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|v| *v > 0)
        .unwrap_or(50)
}

fn default_instance_rpc_workqueue() -> u64 {
    std::env::var("INSTANCE_RPC_WORKQUEUE")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|v| *v > 0)
        .unwrap_or(128)
}

fn default_instance_rpc_threads() -> u64 {
    std::env::var("INSTANCE_RPC_THREADS")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|v| *v > 0)
        .unwrap_or(16)
}

fn default_prepared_volume_provisioner() -> PathBuf {
    std::env::var("PREPARED_VOLUME_PROVISIONER")
        .map(PathBuf::from)
        .unwrap_or_else(|_| {
            PathBuf::from("/opt/shadow-orchestrator/scripts/prepared_volume_instance.sh")
        })
}

fn default_prepared_volume_namespace() -> String {
    std::env::var("PREPARED_VOLUME_NAMESPACE").unwrap_or_else(|_| "default".to_string())
}

fn env_nonempty(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn default_prepared_volume_resource_scope() -> String {
    env_nonempty("PREPARED_VOLUME_RESOURCE_SCOPE")
        .or_else(|| env_nonempty("SHADOWFORK_RESOURCE_SCOPE"))
        .or_else(|| env_nonempty("CLUSTER_NAME"))
        .unwrap_or_else(|| {
            sanitize_k8s_name(&format!(
                "orchestrator-{}",
                default_prepared_volume_namespace()
            ))
        })
}

fn default_prepared_volume_snapshot_id() -> Option<String> {
    std::env::var("PREPARED_VOLUME_SNAPSHOT_ID")
        .ok()
        .filter(|v| !v.trim().is_empty())
}

fn default_prepared_volume_availability_zone() -> Option<String> {
    std::env::var("PREPARED_VOLUME_AVAILABILITY_ZONE")
        .ok()
        .filter(|v| !v.trim().is_empty())
}

fn default_prepared_volume_storage_class() -> String {
    std::env::var("PREPARED_VOLUME_STORAGE_CLASS").unwrap_or_else(|_| "gp3-xfs-retain".to_string())
}

fn default_prepared_volume_node_name() -> Option<String> {
    std::env::var("PREPARED_VOLUME_NODE_NAME")
        .ok()
        .filter(|v| !v.trim().is_empty())
}

fn default_prepared_volume_image() -> String {
    std::env::var("PREPARED_VOLUME_IMAGE")
        .or_else(|_| std::env::var("DOGECOIN_IMAGE"))
        .unwrap_or_else(|_| PREPARED_VOLUME_PLACEHOLDER_IMAGE.to_string())
}

fn default_prepared_volume_dogecoind_bin() -> String {
    std::env::var("PREPARED_VOLUME_DOGECOIND_BIN")
        .unwrap_or_else(|_| "/usr/local/bin/dogecoind".to_string())
}

fn default_prepared_volume_type() -> String {
    std::env::var("PREPARED_VOLUME_TYPE").unwrap_or_else(|_| "gp3".to_string())
}

fn default_prepared_volume_iops() -> u64 {
    std::env::var("PREPARED_VOLUME_IOPS")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|v| *v > 0)
        .unwrap_or(10000)
}

fn default_prepared_volume_throughput() -> u64 {
    std::env::var("PREPARED_VOLUME_THROUGHPUT")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|v| *v > 0)
        .unwrap_or(250)
}

fn default_prepared_volume_disable_wallet() -> bool {
    std::env::var("PREPARED_VOLUME_DISABLE_WALLET")
        .ok()
        .and_then(|v| parse_bool_env(&v))
        .unwrap_or(false)
}

fn default_prepared_volume_skip_wallet_rescan() -> bool {
    std::env::var("PREPARED_VOLUME_SKIP_WALLET_RESCAN")
        .ok()
        .and_then(|v| parse_bool_env(&v))
        .unwrap_or(true)
}

fn default_prepared_volume_memory_only_wallet() -> bool {
    std::env::var("PREPARED_VOLUME_MEMORY_ONLY_WALLET")
        .ok()
        .and_then(|v| parse_bool_env(&v))
        .unwrap_or(false)
}

fn default_prepared_volume_trust_startup_cut() -> bool {
    std::env::var("PREPARED_VOLUME_TRUST_STARTUP_CUT")
        .ok()
        .and_then(|v| parse_bool_env(&v))
        .unwrap_or(false)
}

fn default_prepared_volume_wallet_file() -> String {
    std::env::var("PREPARED_VOLUME_WALLET_FILE")
        .ok()
        .filter(|v| !v.trim().is_empty())
        .unwrap_or_else(|| "shadowfork-wallet.dat".to_string())
}

fn default_prepared_volume_wallet_keypool() -> u64 {
    std::env::var("PREPARED_VOLUME_WALLET_KEYPOOL")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1)
}

fn default_prepared_volume_base_height() -> Option<u64> {
    std::env::var("PREPARED_VOLUME_BASE_HEIGHT")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|v| *v > 0)
}

fn default_source_height_marker() -> Option<PathBuf> {
    std::env::var("SOURCE_HEIGHT_MARKER")
        .ok()
        .filter(|v| !v.trim().is_empty())
        .map(PathBuf::from)
}

fn default_source_flush_before_copy() -> bool {
    env_bool("SOURCE_FLUSH_BEFORE_COPY")
}

fn default_source_flush_timeout_secs() -> u64 {
    std::env::var("SOURCE_FLUSH_TIMEOUT_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|v| *v > 0)
        .unwrap_or(300)
}

fn default_warm_pool_size() -> usize {
    std::env::var("WARM_POOL_SIZE")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}

fn default_stale_instance_warning_age_secs() -> u64 {
    std::env::var("STALE_INSTANCE_WARNING_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|v| *v > 0)
        .unwrap_or(6 * 60 * 60)
}

fn default_gc_default_min_age_secs() -> u64 {
    std::env::var("GC_DEFAULT_MIN_AGE_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|v| *v > 0)
        .unwrap_or(24 * 60 * 60)
}

fn default_gc_default_limit() -> usize {
    std::env::var("GC_DEFAULT_LIMIT")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|v| *v > 0)
        .unwrap_or(10)
}

fn default_recovery_auto_cleanup_stale() -> bool {
    env_bool("RECOVERY_AUTO_CLEANUP_STALE")
}

fn default_network() -> String {
    std::env::var("NETWORK").unwrap_or_else(|_| "test".to_string())
}

fn parse_height_marker(contents: &str) -> anyhow::Result<u64> {
    let trimmed = contents.trim();
    if trimmed.is_empty() {
        anyhow::bail!("height marker is empty");
    }

    if let Ok(height) = trimmed.parse::<u64>() {
        return Ok(height);
    }

    let value: serde_json::Value = serde_json::from_str(trimmed)?;
    value
        .get("height")
        .and_then(|height| height.as_u64())
        .ok_or_else(|| anyhow::anyhow!("height marker must be an integer or JSON with height"))
}

fn read_source_height_marker(config: &Config) -> anyhow::Result<Option<u64>> {
    let Some(path) = &config.source_height_marker else {
        return Ok(None);
    };

    if !path.exists() {
        return Ok(None);
    }

    let contents = fs::read_to_string(path)?;
    parse_height_marker(&contents).map(Some)
}

fn source_height_marker_write_lock() -> &'static Mutex<()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
}

fn write_source_height_marker(config: &Config, height: u64) -> anyhow::Result<()> {
    let Some(path) = &config.source_height_marker else {
        return Ok(());
    };

    let _guard = source_height_marker_write_lock()
        .lock()
        .expect("source height marker lock poisoned");

    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }

    match read_source_height_marker(config) {
        Ok(Some(current_height)) if current_height >= height => return Ok(()),
        Ok(_) => {}
        Err(e) => warn!(
            "Failed to read existing source height marker before write; continuing with update to {}: {}",
            height, e
        ),
    }

    let tmp_path = path.with_extension(format!("tmp.{}.{}", std::process::id(), Uuid::new_v4()));
    fs::write(&tmp_path, format!("{}\n", height))?;
    fs::rename(&tmp_path, path)?;
    Ok(())
}

fn requested_fork_height_error(
    fork_height: u64,
    marker_height: Option<u64>,
    source_height: Option<u64>,
) -> Option<(&'static str, String)> {
    if let Some(source_height) = source_height {
        if fork_height > source_height {
            return Some((
                "FORK_HEIGHT_AHEAD_OF_SOURCE",
                format!(
                    "Requested fork_height {} is ahead of source RPC height {}. Retry with a height <= {}.",
                    fork_height, source_height, source_height
                ),
            ));
        }
        return None;
    }

    if let Some(marker_height) = marker_height {
        if fork_height > marker_height {
            return Some((
                "FORK_HEIGHT_AHEAD_OF_SOURCE_MARKER",
                format!(
                    "Requested fork_height {} is ahead of source height marker {}. Retry with a height <= {} or refresh the frozen source marker.",
                    fork_height, marker_height, marker_height
                ),
            ));
        }
    }

    None
}

fn normalized_requested_fork_height(fork_height: Option<u64>) -> Option<u64> {
    fork_height.filter(|height| *height > 0)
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

/// Physically copy a file via userspace read/write. This intentionally avoids
/// CoW/reflink helpers for mutable LevelDB and chainstate files.
fn copy_file_physical(src: &std::path::Path, dst: &std::path::Path) -> io::Result<()> {
    if let Some(parent) = dst.parent() {
        fs::create_dir_all(parent)?;
    }

    let mut reader = File::open(src)?;
    let mut writer = File::create(dst)?;
    let mut buf = vec![0; 1024 * 1024];
    loop {
        let read = reader.read(&mut buf)?;
        if read == 0 {
            break;
        }
        writer.write_all(&buf[..read])?;
    }

    if let Ok(metadata) = fs::metadata(src) {
        let _ = fs::set_permissions(dst, metadata.permissions());
    }

    Ok(())
}

/// Recursively copy a directory tree using physical copies only.
fn copy_dir_physical(src: &std::path::Path, dst: &std::path::Path) -> io::Result<()> {
    fs::create_dir_all(dst)?;
    for entry in fs::read_dir(src)? {
        let entry = entry?;
        let dest_path = dst.join(entry.file_name());
        let file_type = entry.file_type()?;
        if file_type.is_dir() {
            copy_dir_physical(&entry.path(), &dest_path)?;
        } else if file_type.is_symlink() {
            let target = fs::read_link(entry.path())?;
            std::os::unix::fs::symlink(target, &dest_path)?;
        } else {
            copy_file_physical(&entry.path(), &dest_path)?;
        }
    }
    Ok(())
}

/// Test whether a file can be reflinked from the source filesystem into the
/// destination directory without modifying the source tree.
fn can_reflink_to_dir(src_file: &std::path::Path, dst_dir: &std::path::Path) -> bool {
    let test_dst = dst_dir.join(format!(".reflink_test_dst_{}", std::process::id()));
    let result = reflink_copy::reflink(src_file, &test_dst).is_ok();
    let _ = fs::remove_file(&test_dst);
    result
}

/// Bootstrap blocks/ using either reflinks or symlinks for immutable block data files.
///
/// We never reflink mutable data:
/// - `blocks/index/` is LevelDB and must be a physical copy.
/// - The latest blk/rev file may be appended to and must be a physical copy.
/// - Unknown files are physical copies.
/// - Older blk/rev files are immutable in practice and can be reflinked when
///   explicitly requested and supported; otherwise they are symlinked.
fn bootstrap_blocks(
    src: &std::path::Path,
    dst: &std::path::Path,
    use_reflinks: bool,
) -> io::Result<()> {
    fs::create_dir_all(dst)?;

    let mut blk_files: Vec<String> = Vec::new();
    let mut rev_files: Vec<String> = Vec::new();

    for entry in fs::read_dir(src)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().to_string();
        if entry.file_type()?.is_dir() {
            // Subdirectories (blocks/index/) — LevelDB must be a physical copy.
            copy_dir_physical(&entry.path(), &dst.join(entry.file_name()))?;
        } else if name.starts_with("blk") && name.ends_with(".dat") {
            blk_files.push(name);
        } else if name.starts_with("rev") && name.ends_with(".dat") {
            rev_files.push(name);
        } else {
            // Any other file — copy it physically.
            copy_file_physical(&entry.path(), &dst.join(&name))?;
        }
    }

    blk_files.sort();
    rev_files.sort();

    let reflink_blocks = if use_reflinks {
        let probe_file = blk_files.first().or_else(|| rev_files.first());
        match probe_file {
            Some(name) if can_reflink_to_dir(&src.join(name), dst) => {
                info!("Using reflinks for immutable blk/rev files");
                true
            }
            Some(_) => {
                warn!("Requested reflinks, but source-to-destination reflink probe failed; falling back to symlinks for immutable blk/rev files");
                false
            }
            None => false,
        }
    } else {
        false
    };

    // Symlink all blk/rev files EXCEPT the last one (which may be appended to).
    // Copy the last one so it's writable.
    for files in [&blk_files, &rev_files] {
        let last = files.last().map(|s| s.as_str());
        for name in files {
            let src_path = src.join(name);
            let dst_path = dst.join(name);
            if Some(name.as_str()) == last {
                copy_file_physical(&src_path, &dst_path)?;
            } else if reflink_blocks {
                reflink_copy::reflink(&src_path, &dst_path)?;
            } else {
                std::os::unix::fs::symlink(&src_path, &dst_path)?;
            }
        }
    }

    Ok(())
}

fn source_shadow_snapshot_dir(config: &Config) -> Option<PathBuf> {
    match config.network.as_str() {
        "main" => Some(config.source_datadir.join("shadow-snapshots").join("main")),
        "test" => config
            .source_datadir
            .parent()
            .map(|parent| parent.join("shadow-snapshots").join("test")),
        _ => None,
    }
}

fn copy_optional_shadow_snapshot(config: &Config, datadir: &std::path::Path) -> io::Result<bool> {
    let Some(src_dir) = source_shadow_snapshot_dir(config) else {
        return Ok(false);
    };
    let src_file = src_dir.join("blockindex.dat");
    if !src_file.is_file() {
        return Ok(false);
    }

    let dst_root = datadir.join("shadow-snapshots");
    let dst_dir = dst_root.join(&config.network);
    let tmp_dir = dst_root.join(format!(".{}-tmp-{}", config.network, std::process::id()));

    let _ = fs::remove_dir_all(&tmp_dir);
    fs::create_dir_all(&dst_root)?;

    if let Err(err) = copy_dir_physical(&src_dir, &tmp_dir) {
        let _ = fs::remove_dir_all(&tmp_dir);
        return Err(err);
    }

    if dst_dir.exists() {
        fs::remove_dir_all(&dst_dir)?;
    }

    if let Err(err) = fs::rename(&tmp_dir, &dst_dir) {
        let _ = fs::remove_dir_all(&tmp_dir);
        return Err(err);
    }

    Ok(true)
}

fn copy_optional_wallet_state(
    source_datadir: &std::path::Path,
    shadow_datadir: &std::path::Path,
) -> io::Result<bool> {
    let mut copied_any = false;

    for file_name in ["wallet.dat", "db.log"] {
        let src = source_datadir.join(file_name);
        if src.is_file() {
            copy_file_physical(&src, &shadow_datadir.join(file_name))?;
            copied_any = true;
        }
    }

    for dir_name in ["database", "wallets"] {
        let src = source_datadir.join(dir_name);
        let dst = shadow_datadir.join(dir_name);
        if src.is_dir() {
            if dst.exists() {
                fs::remove_dir_all(&dst)?;
            }
            copy_dir_physical(&src, &dst)?;
            copied_any = true;
        }
    }

    Ok(copied_any)
}

// =============================================================================
// Instance Management
// =============================================================================

const WARM_INSTANCE_PREFIX: &str = "__warm-";
const WARM_INSTANCE_MARKER: &str = ".warm-pool";

/// A running shadow fork instance
#[derive(Debug, Clone)]
pub struct ShadowInstance {
    pub id: Uuid,
    pub name: String,
    pub backend: InstanceBackend,
    pub requested_backend: InstanceBackend,
    pub backend_fallback_reason: Option<String>,
    pub requested_fork_height: Option<u64>,
    pub fork_height: u64,
    pub rpc_port: u16,
    pub p2p_port: u16,
    pub rpc_host: Option<String>,
    pub datadir: PathBuf,
    pub rpc_user: String,
    pub rpc_password: String,
    pub pid: Option<u32>,
    pub prepared_volume: Option<PreparedVolumeInstanceState>,
    pub created_at: SystemTime,
    pub status: InstanceStatus,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PreparedVolumeInstanceState {
    pub namespace: String,
    pub service_name: String,
    pub pod_name: String,
    pub pvc_name: String,
    pub pv_name: Option<String>,
    pub volume_id: Option<String>,
    #[serde(default)]
    pub availability_zone: Option<String>,
    #[serde(default)]
    pub resource_scope: Option<String>,
    pub base_height: Option<u64>,
}

#[derive(Debug, Serialize, Deserialize)]
struct InstanceMetadata {
    version: u32,
    id: Uuid,
    name: String,
    backend: InstanceBackend,
    #[serde(default)]
    requested_backend: Option<InstanceBackend>,
    #[serde(default)]
    backend_fallback_reason: Option<String>,
    #[serde(default)]
    requested_fork_height: Option<u64>,
    fork_height: u64,
    rpc_port: u16,
    p2p_port: u16,
    rpc_host: Option<String>,
    rpc_user: String,
    rpc_password: String,
    created_at: u64,
    status: InstanceStatus,
    prepared_volume: Option<PreparedVolumeInstanceState>,
}

impl From<&ShadowInstance> for InstanceMetadata {
    fn from(inst: &ShadowInstance) -> Self {
        Self {
            version: 1,
            id: inst.id,
            name: inst.name.clone(),
            backend: inst.backend,
            requested_backend: Some(inst.requested_backend),
            backend_fallback_reason: inst.backend_fallback_reason.clone(),
            requested_fork_height: inst.requested_fork_height,
            fork_height: inst.fork_height,
            rpc_port: inst.rpc_port,
            p2p_port: inst.p2p_port,
            rpc_host: inst.rpc_host.clone(),
            rpc_user: inst.rpc_user.clone(),
            rpc_password: inst.rpc_password.clone(),
            created_at: inst
                .created_at
                .duration_since(SystemTime::UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0),
            status: inst.status,
            prepared_volume: inst.prepared_volume.clone(),
        }
    }
}

impl InstanceMetadata {
    fn into_instance(self, datadir: PathBuf) -> anyhow::Result<ShadowInstance> {
        if self.version != 1 {
            anyhow::bail!("unsupported instance metadata version {}", self.version);
        }
        Ok(ShadowInstance {
            id: self.id,
            name: self.name,
            backend: self.backend,
            requested_backend: self.requested_backend.unwrap_or(self.backend),
            backend_fallback_reason: self.backend_fallback_reason,
            requested_fork_height: self.requested_fork_height,
            fork_height: self.fork_height,
            rpc_port: self.rpc_port,
            p2p_port: self.p2p_port,
            rpc_host: self.rpc_host,
            datadir,
            rpc_user: self.rpc_user,
            rpc_password: self.rpc_password,
            pid: None,
            prepared_volume: self.prepared_volume,
            created_at: SystemTime::UNIX_EPOCH + Duration::from_secs(self.created_at),
            status: self.status,
        })
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum InstanceStatus {
    Starting,
    Running,
    Warm,
    Stopped,
    Failed,
}

/// Instance info returned by API (without process handle)
#[derive(Debug, Serialize)]
pub struct InstanceInfo {
    pub id: Uuid,
    pub name: String,
    pub backend: InstanceBackend,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requested_backend: Option<InstanceBackend>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub backend_fallback_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requested_fork_height: Option<u64>,
    pub fork_height: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prepared_base_height: Option<u64>,
    /// Compatibility field for older clients. Exact-height creates no longer
    /// clamp historical requests upward.
    pub clamped_to_prepared_base: bool,
    pub rpc_port: u16,
    pub p2p_port: u16,
    pub rpc_url: String,
    pub rpc_user: String,
    pub rpc_password: String,
    pub status: InstanceStatus,
    pub created_at: u64,
    pub age_secs: u64,
    pub stale: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub warning: Option<String>,
}

impl InstanceInfo {
    fn from_config(inst: &ShadowInstance, config: &Config) -> Self {
        InstanceInfo::new(
            inst,
            Some(config.stale_instance_warning_age_secs),
            SystemTime::now(),
        )
    }

    fn new(inst: &ShadowInstance, stale_warning_age_secs: Option<u64>, now: SystemTime) -> Self {
        let prepared_base_height = inst
            .prepared_volume
            .as_ref()
            .and_then(|prepared| prepared.base_height);
        let clamped_to_prepared_base = legacy_clamped_to_prepared_base(inst, prepared_base_height);
        let requested_backend =
            (inst.requested_backend != inst.backend).then_some(inst.requested_backend);
        // Keep this independent from requested_backend: recovered or legacy
        // instances can carry a useful fallback reason even when backend and
        // requested_backend currently match.
        let backend_fallback_reason = inst.backend_fallback_reason.clone();
        let created_at = inst
            .created_at
            .duration_since(SystemTime::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let age_secs = instance_age_secs(inst, now);
        let stale = stale_warning_age_secs
            .map(|threshold| threshold > 0 && age_secs >= threshold && !is_warm_instance(inst))
            .unwrap_or(false);
        let warning = if stale {
            let threshold = stale_warning_age_secs.unwrap_or_default();
            Some(format!(
                "Shadowfork is {} seconds old, which exceeds the stale warning threshold of {} seconds. Delete it or exclude it from GC if it is still needed.",
                age_secs, threshold
            ))
        } else {
            None
        };
        Self {
            id: inst.id,
            name: inst.name.clone(),
            backend: inst.backend,
            requested_backend,
            backend_fallback_reason,
            requested_fork_height: inst.requested_fork_height,
            fork_height: inst.fork_height,
            prepared_base_height,
            clamped_to_prepared_base,
            rpc_port: inst.rpc_port,
            p2p_port: inst.p2p_port,
            rpc_url: format!(
                "http://{}:{}",
                inst.rpc_host.as_deref().unwrap_or("127.0.0.1"),
                inst.rpc_port
            ),
            rpc_user: inst.rpc_user.clone(),
            rpc_password: inst.rpc_password.clone(),
            status: inst.status,
            created_at,
            age_secs,
            stale,
            warning,
        }
    }
}

fn legacy_clamped_to_prepared_base(
    inst: &ShadowInstance,
    prepared_base_height: Option<u64>,
) -> bool {
    if inst.backend != InstanceBackend::PreparedVolume {
        return false;
    }
    let Some(requested) = inst.requested_fork_height else {
        return false;
    };
    let Some(base) = prepared_base_height else {
        return false;
    };
    requested > 0 && requested < base && inst.fork_height == base
}

fn instance_age_secs(inst: &ShadowInstance, now: SystemTime) -> u64 {
    now.duration_since(inst.created_at)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn is_warm_instance(inst: &ShadowInstance) -> bool {
    inst.name.starts_with(WARM_INSTANCE_PREFIX)
}

fn visible_name_exists(
    instances: &HashMap<Uuid, ShadowInstance>,
    name: &str,
    exclude_id: Option<Uuid>,
) -> bool {
    instances
        .iter()
        .any(|(id, inst)| Some(*id) != exclude_id && !is_warm_instance(inst) && inst.name == name)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ForkHeightMode {
    /// The caller requested this fork height exactly.
    Requested,
    /// The caller wants the copied source tip. A nonzero initial height may be
    /// used only as a dogecoind startup hint, not as a rollback target.
    AutoDetect,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ForkFeatures {
    source_flush: bool,
    use_snapshot: bool,
    defer_chainstate_flush: bool,
    fast_block_index_candidates: bool,
    instant_mining: bool,
    skip_rewind: bool,
    suppress_ibd_logs: bool,
    skip_versionbits_warnings: bool,
    startup_cut: bool,
}

impl Default for ForkFeatures {
    fn default() -> Self {
        Self {
            source_flush: true,
            use_snapshot: true,
            defer_chainstate_flush: true,
            fast_block_index_candidates: true,
            instant_mining: true,
            skip_rewind: true,
            suppress_ibd_logs: true,
            skip_versionbits_warnings: true,
            startup_cut: true,
        }
    }
}

impl ForkFeatures {
    fn from_disabled(disabled_features: &[String]) -> Result<Self, String> {
        let mut features = Self::default();
        for feature in disabled_features {
            match feature.as_str() {
                "source_flush" => features.source_flush = false,
                "snapshot" => features.use_snapshot = false,
                "defer_chainstate_flush" => features.defer_chainstate_flush = false,
                "fast_block_index_candidates" => features.fast_block_index_candidates = false,
                "instant_mining" => features.instant_mining = false,
                "skip_rewind" => features.skip_rewind = false,
                "suppress_ibd_logs" => features.suppress_ibd_logs = false,
                "skip_versionbits_warnings" => features.skip_versionbits_warnings = false,
                "startup_cut" => features.startup_cut = false,
                other => {
                    return Err(format!(
                        "Unknown disabled feature '{}'. Supported values: source_flush, snapshot, defer_chainstate_flush, fast_block_index_candidates, instant_mining, skip_rewind, suppress_ibd_logs, skip_versionbits_warnings, startup_cut",
                        other
                    ));
                }
            }
        }
        Ok(features)
    }

    fn has_disabled_features(self) -> bool {
        self != Self::default()
    }
}

// =============================================================================
// Application State
// =============================================================================

/// Shared application state
pub struct AppState {
    pub config: Config,
    pub instances: RwLock<HashMap<Uuid, ShadowInstance>>,
    pub allocated_ports: RwLock<HashSet<u16>>,
    pub http_client: reqwest::Client,
    pub create_semaphore: Arc<Semaphore>,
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
            allocated_ports: RwLock::new(HashSet::new()),
            http_client,
            create_semaphore: Arc::new(Semaphore::new(max_concurrent_creates)),
        }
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
            #[cfg(test)]
            if self.config.skip_port_bind_for_tests {
                allocated.insert(rpc_port);
                allocated.insert(p2p_port);
                return Some((rpc_port, p2p_port));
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

fn counts_towards_instance_limit(instance: &ShadowInstance) -> bool {
    matches!(
        instance.status,
        InstanceStatus::Starting | InstanceStatus::Running | InstanceStatus::Warm
    )
}

fn known_prepared_volume_base_height(
    config: &Config,
    instances: &HashMap<Uuid, ShadowInstance>,
) -> Option<u64> {
    config.prepared_volume.base_height.or_else(|| {
        instances
            .values()
            .filter(|instance| instance.backend == InstanceBackend::PreparedVolume)
            .filter_map(|instance| {
                instance
                    .prepared_volume
                    .as_ref()
                    .and_then(|prepared| prepared.base_height)
            })
            .max()
    })
}

fn create_backend_for_request(
    config: &Config,
    instances: &HashMap<Uuid, ShadowInstance>,
    _requested_fork_height: Option<u64>,
) -> (InstanceBackend, Option<u64>) {
    if config.instance_backend != InstanceBackend::PreparedVolume {
        return (config.instance_backend, None);
    }

    let known_base = known_prepared_volume_base_height(config, instances);
    (InstanceBackend::PreparedVolume, known_base)
}

fn prepared_volume_local_copy_fallback_reason(known_base: Option<u64>, requested: u64) -> String {
    match known_base {
        Some(base) => format!(
            "prepared-volume snapshot base height {} is above requested fork_height {}; using local_copy to preserve the exact requested height",
            base, requested
        ),
        None => format!(
            "prepared-volume snapshot base is above requested fork_height {}; using local_copy to preserve the exact requested height",
            requested
        ),
    }
}

fn reset_instance_for_local_copy_fallback(instance: &mut ShadowInstance) {
    // The prepared resources are gone before this is called. Clear every
    // prepared-only field before publishing the local_copy retry.
    instance.backend = InstanceBackend::LocalCopy;
    instance.backend_fallback_reason = None;
    instance.rpc_host = None;
    instance.prepared_volume = None;
    instance.pid = None;
    instance.status = InstanceStatus::Starting;
}

fn reinsert_local_copy_fallback_instance(
    instances: &mut HashMap<Uuid, ShadowInstance>,
    id: Uuid,
    local_instance: &mut ShadowInstance,
    fallback_reason: String,
) -> bool {
    if !instances.contains_key(&id) {
        return false;
    }
    reset_instance_for_local_copy_fallback(local_instance);
    local_instance.backend_fallback_reason = Some(fallback_reason);
    instances.insert(id, local_instance.clone());
    true
}

#[derive(Debug)]
enum PreparedVolumeFallbackOutcome {
    RunLocalCopy,
    SetupFailed(SetupError),
}

async fn prepare_local_copy_fallback_after_prepared_base_mismatch(
    state: &Arc<AppState>,
    id: Uuid,
    local_instance: &mut ShadowInstance,
    rpc_port: u16,
    p2p_port: u16,
    message: &str,
) -> Result<PreparedVolumeFallbackOutcome, (StatusCode, Json<ErrorResponse>)> {
    let cleanup_result = cleanup_prepared_volume_instance(&state.config, local_instance).await;
    if cleanup_result.is_ok() {
        abort_if_deleted_after_successful_cleanup(state, id, local_instance, rpc_port, p2p_port)
            .await?;
    }
    if let Err(e) = cleanup_result {
        let resource_details = prepared_volume_retry_details(local_instance);
        warn!(
            "Prepared-volume cleanup failed before local_copy fallback for instance {} ({}): {}",
            id, resource_details, e
        );
        local_instance.status = InstanceStatus::Failed;
        if let Err(persist_err) = persist_instance_metadata(local_instance) {
            error!(
                "Failed to persist fallback cleanup retry metadata for instance {}: {}",
                id, persist_err
            );
        }
        {
            let mut instances = state.instances.write().await;
            // Cleanup failure means prepared cloud resources may still exist.
            // This intentionally resurrects a deleted placeholder as a Failed
            // entry so manual DELETE or explicit GC can retry cleanup; the
            // success paths must not do this because there are no leaked
            // resources left to discover.
            instances.insert(id, local_instance.clone());
        }
        return Ok(PreparedVolumeFallbackOutcome::SetupFailed(SetupError::new(
            format!(
                "{} Prepared-volume cleanup failed before local-copy fallback: {}",
                message, e
            ),
            SetupErrorCode::CleanupFailed,
        )));
    }

    cleanup_instance(local_instance);
    {
        let mut instances = state.instances.write().await;
        let fallback_reason = format!(
            "{} Falling back to local_copy to preserve the exact requested height.",
            message
        );
        if !reinsert_local_copy_fallback_instance(
            &mut instances,
            id,
            local_instance,
            fallback_reason,
        ) {
            drop(instances);
            cleanup_instance(local_instance);
            state.release_ports(rpc_port, p2p_port).await;
            return Err((
                StatusCode::CONFLICT,
                Json(ErrorResponse {
                    error: "Instance was deleted during creation".to_string(),
                    code: "CREATION_ABORTED".to_string(),
                }),
            ));
        }
    }

    Ok(PreparedVolumeFallbackOutcome::RunLocalCopy)
}

fn creation_aborted_error_response() -> (StatusCode, Json<ErrorResponse>) {
    (
        StatusCode::CONFLICT,
        Json(ErrorResponse {
            error: "Instance was deleted during creation".to_string(),
            code: "CREATION_ABORTED".to_string(),
        }),
    )
}

async fn cleanup_deleted_during_create(
    state: &Arc<AppState>,
    local_instance: &mut ShadowInstance,
    rpc_port: u16,
    p2p_port: u16,
    cleanup_prepared_volume: bool,
) -> (StatusCode, Json<ErrorResponse>) {
    if cleanup_prepared_volume && local_instance.backend == InstanceBackend::PreparedVolume {
        if let Err(e) = cleanup_prepared_volume_instance(&state.config, local_instance).await {
            let resource_details = prepared_volume_retry_details(local_instance);
            error!(
                "Prepared-volume cleanup failed for instance {} after aborted creation ({}): {}",
                local_instance.id, resource_details, e
            );
            local_instance.status = InstanceStatus::Failed;
            if let Err(persist_err) = persist_instance_metadata(local_instance) {
                error!(
                    "Failed to persist aborted-create cleanup retry metadata for instance {}: {}",
                    local_instance.id, persist_err
                );
            }
            {
                let mut instances = state.instances.write().await;
                // The user already deleted this create placeholder, but
                // cleanup failure means prepared resources may still exist.
                // Resurrect a Failed entry so manual DELETE or explicit GC can
                // retry cleanup.
                instances.insert(local_instance.id, local_instance.clone());
            }
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ErrorResponse {
                    error: format!(
                        "Instance was deleted during creation, but prepared-volume cleanup failed and the instance was kept for retry: {}",
                        e
                    ),
                    code: "CLEANUP_FAILED".to_string(),
                }),
            );
        }
    }
    cleanup_instance(local_instance);
    state.release_ports(rpc_port, p2p_port).await;
    creation_aborted_error_response()
}

async fn abort_if_deleted_after_successful_cleanup(
    state: &Arc<AppState>,
    id: Uuid,
    local_instance: &mut ShadowInstance,
    rpc_port: u16,
    p2p_port: u16,
) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
    let deleted_during_create = {
        let instances = state.instances.read().await;
        !instances.contains_key(&id)
    };
    if deleted_during_create {
        // The prepared resources were already cleaned successfully by the
        // caller. Finish local cleanup and release ports without reinserting
        // an instance the user concurrently deleted.
        return Err(cleanup_deleted_during_create(
            state,
            local_instance,
            rpc_port,
            p2p_port,
            false,
        )
        .await);
    }
    Ok(())
}

async fn finalize_created_instance(
    state: &Arc<AppState>,
    id: Uuid,
    local_instance: &mut ShadowInstance,
    rpc_port: u16,
    p2p_port: u16,
) -> Result<InstanceInfo, (StatusCode, Json<ErrorResponse>)> {
    let mut instances = state.instances.write().await;
    // A concurrent DELETE can remove the placeholder while create is waiting
    // on slow bootstrap/RPC work. Hold the write lock through insert so that
    // the presence check and final publish are one atomic state transition.
    if !instances.contains_key(&id) {
        drop(instances);
        return Err(
            cleanup_deleted_during_create(state, local_instance, rpc_port, p2p_port, true).await,
        );
    }
    instances.insert(id, local_instance.clone());
    Ok(InstanceInfo::from_config(local_instance, &state.config))
}

// =============================================================================
// Core Implementation Functions
// =============================================================================

/// Execute dogecoin-cli with the given connection arguments, method, and params
async fn run_cli(
    cli_path: &PathBuf,
    connection_args: &[String],
    method: &str,
    params: &[&str],
) -> anyhow::Result<String> {
    run_cli_with_timeout(
        cli_path,
        connection_args,
        method,
        params,
        Duration::from_secs(30),
    )
    .await
}

/// Execute dogecoin-cli with a configurable timeout
async fn run_cli_with_timeout(
    cli_path: &PathBuf,
    connection_args: &[String],
    method: &str,
    params: &[&str],
    timeout: Duration,
) -> anyhow::Result<String> {
    let mut cmd = TokioCommand::new(cli_path);
    for arg in connection_args {
        cmd.arg(arg);
    }
    cmd.arg(method);
    for p in params {
        cmd.arg(p);
    }
    cmd.stdout(Stdio::piped());
    cmd.stderr(Stdio::piped());
    cmd.kill_on_drop(true);

    let output = tokio::time::timeout(timeout, cmd.output())
        .await
        .map_err(|_| anyhow::anyhow!("dogecoin-cli {} timed out after {:?}", method, timeout))??;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        anyhow::bail!("dogecoin-cli {} failed: {}", method, stderr.trim());
    }
    Ok(String::from_utf8_lossy(&output.stdout).to_string())
}

fn instance_cli_args(instance: &ShadowInstance, timeout: Option<Duration>) -> Vec<String> {
    let mut args = vec![
        format!("-datadir={}", instance.datadir.display()),
        format!("-rpcport={}", instance.rpc_port),
        format!("-rpcuser={}", instance.rpc_user),
        format!("-rpcpassword={}", instance.rpc_password),
    ];
    if let Some(host) = &instance.rpc_host {
        args.push(format!("-rpcconnect={}", host));
    }
    if let Some(timeout) = timeout {
        args.push(format!("-rpcclienttimeout={}", timeout.as_secs().max(1)));
    }
    args
}

/// Shell out to dogecoin-cli with a configurable timeout
async fn call_rpc_with_timeout(
    config: &Config,
    instance: &ShadowInstance,
    method: &str,
    params: &[&str],
    timeout: Duration,
) -> anyhow::Result<String> {
    let args = instance_cli_args(instance, Some(timeout));
    run_cli_with_timeout(&config.dogecoin_cli_path, &args, method, params, timeout).await
}

/// Shell out to dogecoin-cli for an instance-specific RPC call
async fn call_rpc(
    config: &Config,
    instance: &ShadowInstance,
    method: &str,
    params: &[&str],
) -> anyhow::Result<String> {
    let args = instance_cli_args(instance, None);
    run_cli(&config.dogecoin_cli_path, &args, method, params).await
}

/// Query the source testnet node via RPC
async fn query_testnet_rpc(
    config: &Config,
    method: &str,
    params: &[&str],
) -> anyhow::Result<String> {
    query_testnet_rpc_with_timeout(config, method, params, Duration::from_secs(30)).await
}

/// Query the source testnet node via RPC with a configurable timeout.
async fn query_testnet_rpc_with_timeout(
    config: &Config,
    method: &str,
    params: &[&str],
    timeout: Duration,
) -> anyhow::Result<String> {
    let args = vec![
        format!("-rpcconnect={}", config.testnet_rpc.host),
        format!("-rpcport={}", config.testnet_rpc.port),
        format!("-rpcuser={}", config.testnet_rpc.user),
        format!("-rpcpassword={}", config.testnet_rpc.password),
        format!("-rpcclienttimeout={}", timeout.as_secs().max(1)),
    ];
    run_cli_with_timeout(&config.dogecoin_cli_path, &args, method, params, timeout).await
}

async fn flush_source_before_copy_if_enabled(
    config: &Config,
    features: ForkFeatures,
    instance_id: Uuid,
    setup_start: Instant,
) -> Option<u64> {
    if !config.source_flush_before_copy || !features.source_flush {
        return None;
    }

    let flush_start = Instant::now();
    let timeout = Duration::from_secs(config.source_flush_timeout_secs);
    info!(
        "Source flush before copy started: instance={} method=gettxoutsetinfo timeout_s={}",
        instance_id, config.source_flush_timeout_secs
    );

    match query_testnet_rpc_with_timeout(config, "gettxoutsetinfo", &[], timeout).await {
        Ok(output) => match serde_json::from_str::<serde_json::Value>(&output)
            .ok()
            .and_then(|value| value.get("height").and_then(|height| height.as_u64()))
        {
            Some(height) if height > 0 => {
                info!(
                    "Source flush before copy complete: instance={} height={} elapsed_s={:.1} total_s={:.1}",
                    instance_id,
                    height,
                    flush_start.elapsed().as_secs_f64(),
                    setup_start.elapsed().as_secs_f64()
                );
                if let Err(e) = write_source_height_marker(config, height) {
                    warn!(
                        "Failed to write source height marker after source flush at height {}: {}",
                        height, e
                    );
                }
                Some(height)
            }
            _ => {
                warn!(
                    "Source flush before copy returned without a usable height: instance={} elapsed_s={:.1} total_s={:.1}",
                    instance_id,
                    flush_start.elapsed().as_secs_f64(),
                    setup_start.elapsed().as_secs_f64()
                );
                None
            }
        },
        Err(e) => {
            warn!(
                "Source flush before copy failed; continuing with existing source datadir state: instance={} error={} elapsed_s={:.1} total_s={:.1}",
                instance_id,
                e,
                flush_start.elapsed().as_secs_f64(),
                setup_start.elapsed().as_secs_f64()
            );
            None
        }
    }
}

/// Generate dogecoin.conf with a random RPC password for the instance
fn generate_config(
    instance: &mut ShadowInstance,
    config: &Config,
    features: ForkFeatures,
) -> anyhow::Result<()> {
    // Only generate a new password if the instance doesn't already have one
    // (e.g., on first create). On restart (fork_height=0 auto-detect) we
    // regenerate the config but must keep the same password.
    if instance.rpc_password.is_empty() {
        const CHARS: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyz";
        let mut rng = rand::thread_rng();
        let password: String = (0..32)
            .map(|_| CHARS[rng.gen_range(0..CHARS.len())] as char)
            .collect();
        instance.rpc_password = password;
    }

    let conf_content = format!(
        "# Shadow fork configuration (auto-generated)\n\
         shadowfork={fork_height}\n\
         shadowforkchain={network}\n\
         shadowforkmaturity=1\n\
         \n\
         # Network isolation\n\
         listen=0\n\
         discover=0\n\
         dnsseed=0\n\
         \n\
         # Suppress safe-mode warnings (fork is isolated by design)\n\
         disablesafemode=1\n\
         \n\
         # Performance: disable block index consistency checks (O(n) per block\n\
         # with 30M+ entries makes submitblock unusably slow)\n\
         checkblockindex=0\n\
         shadowforkusesnapshot={use_snapshot}\n\
         shadowforkdeferchainstateflush={defer_chainstate_flush}\n\
         shadowforkfastblockindexcandidates={fast_block_index_candidates}\n\
         shadowforkinstantmining={instant_mining}\n\
         shadowforkskiprewind={skip_rewind}\n\
         shadowforksuppressibdlogs={suppress_ibd_logs}\n\
         shadowforkskipversionbitswarnings={skip_versionbits_warnings}\n\
         shadowforkstartupcut={startup_cut}\n\
         \n\
         # Memory: configurable per-fork cache sizing\n\
         dbcache={dbcache}\n\
         maxmempool={maxmempool}\n\
         \n\
         # Match source node's txindex setting\n\
         txindex=1\n\
         \n\
         # RPC configuration\n\
         server=1\n\
         rpcport={rpc_port}\n\
         rpcuser={rpc_user}\n\
         rpcpassword={rpc_password}\n\
         rpcworkqueue={rpc_workqueue}\n\
         rpcthreads={rpc_threads}\n\
         rpcbind=127.0.0.1\n\
         rpcallowip=127.0.0.1\n",
        fork_height = instance.fork_height,
        network = config.network,
        use_snapshot = if features.use_snapshot { 1 } else { 0 },
        defer_chainstate_flush = if features.defer_chainstate_flush {
            1
        } else {
            0
        },
        fast_block_index_candidates = if features.fast_block_index_candidates {
            1
        } else {
            0
        },
        instant_mining = if features.instant_mining { 1 } else { 0 },
        skip_rewind = if features.skip_rewind { 1 } else { 0 },
        suppress_ibd_logs = if features.suppress_ibd_logs { 1 } else { 0 },
        skip_versionbits_warnings = if features.skip_versionbits_warnings {
            1
        } else {
            0
        },
        startup_cut = if features.startup_cut { 1 } else { 0 },
        dbcache = config.instance_dbcache_mb,
        maxmempool = config.instance_maxmempool_mb,
        rpc_port = instance.rpc_port,
        rpc_user = instance.rpc_user,
        rpc_password = instance.rpc_password,
        rpc_workqueue = config.instance_rpc_workqueue,
        rpc_threads = config.instance_rpc_threads,
    );

    let conf_path = instance.datadir.join("dogecoin.conf");
    std::fs::write(&conf_path, conf_content)?;
    info!("Written config to {}", conf_path.display());

    Ok(())
}

/// Spawn a dogecoind process and store its PID
fn spawn_dogecoind(
    config: &Config,
    instance: &mut ShadowInstance,
    reindex: bool,
) -> anyhow::Result<()> {
    let mut cmd = Command::new(&config.dogecoind_path);
    cmd.arg(format!("-datadir={}", instance.datadir.display()));
    cmd.arg("-daemon=0");
    cmd.arg("-maxconnections=0");
    if reindex {
        cmd.arg("-reindex");
    }
    // Raise file descriptor limit for the child process (macOS defaults to 256)
    unsafe {
        cmd.pre_exec(|| {
            use nix::sys::resource::{getrlimit, setrlimit, Resource};
            if let Ok((_, hard)) = getrlimit(Resource::RLIMIT_NOFILE) {
                let _ = setrlimit(Resource::RLIMIT_NOFILE, hard.min(4096), hard);
            }
            Ok(())
        });
    }
    // Log to file for debugging
    let log_path = instance.datadir.join("dogecoind.log");
    let log_file = std::fs::File::create(&log_path)?;
    let log_file_err = log_file.try_clone()?;
    cmd.stdout(log_file);
    cmd.stderr(log_file_err);

    let child = cmd.spawn()?;
    let pid = child.id();
    instance.pid = Some(pid);
    info!("Spawned dogecoind with PID {}", pid);

    // Drop Child handle — process continues running, we manage via PID + nix signals.
    // drop() closes pipe fds but does NOT kill the process.
    drop(child);

    Ok(())
}

/// Poll until the instance's RPC becomes responsive
async fn wait_for_rpc(
    config: &Config,
    instance: &ShadowInstance,
    timeout: Duration,
) -> anyhow::Result<()> {
    let start = Instant::now();
    let mut delay = Duration::from_millis(100);

    loop {
        if start.elapsed() > timeout {
            anyhow::bail!("RPC did not become responsive within {:?}", timeout);
        }

        if !instance.datadir.exists() {
            anyhow::bail!(
                "instance datadir {} disappeared while waiting for RPC",
                instance.datadir.display()
            );
        }

        // Verify the dogecoind process is still alive
        if let Some(pid) = instance.pid {
            let nix_pid = Pid::from_raw(pid as i32);
            if let Err(nix::errno::Errno::ESRCH) = signal::kill(nix_pid, None) {
                let log_path = instance.datadir.join("dogecoind.log");
                let all_lines: Vec<String> = std::fs::read_to_string(&log_path)
                    .unwrap_or_default()
                    .lines()
                    .map(String::from)
                    .collect();
                let start = all_lines.len().saturating_sub(10);
                let log_tail = all_lines[start..].join("\n");
                anyhow::bail!(
                    "dogecoind process exited prematurely.\nLog tail:\n{}",
                    log_tail
                );
            }
        }

        match call_rpc(config, instance, "getblockchaininfo", &[]).await {
            Ok(_) => return Ok(()),
            Err(e) => {
                let elapsed = start.elapsed().as_secs();
                if elapsed > 10 && elapsed % 30 < 3 {
                    warn!(
                        "RPC not ready after {}s for instance {} (rpc_port={}, pwd_len={}): {}",
                        elapsed,
                        instance.id,
                        instance.rpc_port,
                        instance.rpc_password.len(),
                        e
                    );
                }
                tokio::time::sleep(delay).await;
                delay = std::cmp::min(delay * 2, Duration::from_secs(2));
            }
        }
    }
}

/// Gracefully stop an instance process, then force kill if needed
async fn stop_instance_process(
    config: &Config,
    instance: &mut ShadowInstance,
) -> anyhow::Result<()> {
    let pid = match instance.pid {
        Some(p) => p,
        None => return Ok(()),
    };

    // Try graceful RPC stop
    let _ = call_rpc(config, instance, "stop", &[]).await;

    let nix_pid = Pid::from_raw(pid as i32);
    let start = Instant::now();
    let timeout = Duration::from_secs(10);

    // Poll with waitpid(WNOHANG) to check if process is dead
    loop {
        if start.elapsed() > timeout {
            break;
        }

        match waitpid(nix_pid, Some(WaitPidFlag::WNOHANG)) {
            Ok(nix::sys::wait::WaitStatus::StillAlive) => {
                // Still running
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            Ok(_) => {
                // Process exited and reaped
                info!("Process {} exited gracefully", pid);
                instance.pid = None;
                return Ok(());
            }
            Err(nix::errno::Errno::ECHILD) => {
                // Already reaped or not our child
                instance.pid = None;
                return Ok(());
            }
            Err(e) => {
                warn!("waitpid error for {}: {}", pid, e);
                instance.pid = None;
                return Ok(());
            }
        }
    }

    // Timeout — verify PID identity before SIGKILL
    if is_dogecoind_alive(pid) {
        warn!("Force killing dogecoind PID {}", pid);
        let _ = signal::kill(nix_pid, Signal::SIGKILL);
        // Blocking waitpid to reap
        let _ = waitpid(nix_pid, None);
    } else {
        warn!("PID {} is no longer dogecoind, skipping kill", pid);
    }

    instance.pid = None;
    Ok(())
}

/// Kill the process and remove the datadir for a failed instance
fn cleanup_instance(inst: &mut ShadowInstance) {
    if let Some(pid) = inst.pid {
        let nix_pid = Pid::from_raw(pid as i32);
        let _ = signal::kill(nix_pid, Signal::SIGKILL);
        let _ = waitpid(nix_pid, None);
        inst.pid = None;
    }
    if let Err(e) = std::fs::remove_dir_all(&inst.datadir) {
        if e.kind() != io::ErrorKind::NotFound {
            warn!(
                "Failed to remove shadowfork datadir {} during cleanup: {}",
                inst.datadir.display(),
                e
            );
        }
    }
}

fn persist_instance_metadata(inst: &ShadowInstance) -> anyhow::Result<()> {
    std::fs::create_dir_all(&inst.datadir)?;
    let metadata = InstanceMetadata::from(inst);
    let bytes = serde_json::to_vec_pretty(&metadata)?;
    std::fs::write(inst.datadir.join("instance.json"), bytes)?;
    Ok(())
}

#[derive(Debug, Deserialize)]
struct PreparedVolumeCreateResponse {
    namespace: String,
    service_name: String,
    pod_name: String,
    pvc_name: String,
    pv_name: Option<String>,
    volume_id: Option<String>,
    availability_zone: Option<String>,
    resource_scope: Option<String>,
    rpc_host: String,
    base_height: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct PreparedVolumePartialState {
    namespace: Option<String>,
    service_name: Option<String>,
    pod_name: Option<String>,
    pvc_name: Option<String>,
    pv_name: Option<String>,
    volume_id: Option<String>,
    availability_zone: Option<String>,
    resource_scope: Option<String>,
    base_height: Option<u64>,
}

impl PreparedVolumePartialState {
    fn into_state(self) -> Option<PreparedVolumeInstanceState> {
        Some(PreparedVolumeInstanceState {
            namespace: self.namespace?,
            service_name: self.service_name?,
            pod_name: self.pod_name?,
            pvc_name: self.pvc_name?,
            pv_name: self.pv_name,
            volume_id: self.volume_id,
            availability_zone: self.availability_zone,
            resource_scope: self.resource_scope,
            base_height: self.base_height,
        })
    }
}

async fn run_provisioner_command(
    provisioner: &PathBuf,
    args: &[String],
    timeout: Duration,
) -> anyhow::Result<String> {
    let output = tokio::time::timeout(timeout, async {
        let mut cmd = TokioCommand::new(provisioner);
        cmd.args(args);
        cmd.stdout(Stdio::piped());
        cmd.stderr(Stdio::piped());
        cmd.kill_on_drop(true);
        cmd.output().await
    })
    .await
    .map_err(|_| anyhow::anyhow!("provisioner timed out after {:?}", timeout))??;

    if !output.status.success() {
        anyhow::bail!(
            "provisioner failed with status {}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }

    let stderr = String::from_utf8_lossy(&output.stderr);
    if !stderr.trim().is_empty() {
        info!("prepared-volume provisioner: {}", stderr.trim());
    }
    Ok(String::from_utf8_lossy(&output.stdout).to_string())
}

fn chain_subdir_for_network(network: &str) -> Result<&'static str, SetupError> {
    match network {
        "test" => Ok("testnet3"),
        "main" => Ok(""),
        other => Err(SetupError::new(
            format!(
                "prepared_volume backend supports only NETWORK=test or NETWORK=main, got '{}'",
                other
            ),
            SetupErrorCode::InternalError,
        )),
    }
}

fn bool_flag(value: bool) -> String {
    if value { "1" } else { "0" }.to_string()
}

fn sanitize_k8s_name(input: &str) -> String {
    let mut output = String::new();
    let mut last_was_dash = false;
    for ch in input.chars() {
        let next = ch.to_ascii_lowercase();
        if next.is_ascii_alphanumeric() || next == '-' {
            output.push(next);
            last_was_dash = next == '-';
        } else if !last_was_dash {
            output.push('-');
            last_was_dash = true;
        }
    }
    output = output.trim_matches('-').to_string();
    if output.len() > 40 {
        output.truncate(40);
    }
    output
}

fn prepared_volume_safe_name(instance: &ShadowInstance) -> String {
    let id = instance.id.to_string();
    let prefix = &id[..8];
    let instance_name = if instance.name.is_empty() {
        "fork"
    } else {
        instance.name.as_str()
    };
    let safe_name = sanitize_k8s_name(&format!("sf-{}-{}", prefix, instance_name));
    if safe_name.is_empty() {
        sanitize_k8s_name(&format!("sf-{}", prefix))
    } else {
        safe_name
    }
}

fn prepared_volume_fallback_state(
    config: &Config,
    instance: &ShadowInstance,
    availability_zone: &str,
) -> PreparedVolumeInstanceState {
    let safe_name = prepared_volume_safe_name(instance);
    PreparedVolumeInstanceState {
        namespace: config.prepared_volume.namespace.clone(),
        service_name: format!("{}-svc", safe_name),
        pod_name: format!("{}-pod", safe_name),
        pvc_name: format!("{}-pvc", safe_name),
        pv_name: Some(format!("{}-pv", safe_name)),
        volume_id: None,
        availability_zone: Some(availability_zone.to_string()),
        resource_scope: Some(config.prepared_volume.resource_scope.clone()),
        base_height: None,
    }
}

fn prepared_volume_create_args(
    config: &Config,
    instance: &ShadowInstance,
    features: ForkFeatures,
    snapshot_id: &str,
    availability_zone: &str,
    chain_subdir: &str,
) -> Vec<String> {
    let mut args = vec![
        "create".to_string(),
        "--namespace".to_string(),
        config.prepared_volume.namespace.clone(),
        "--resource-scope".to_string(),
        config.prepared_volume.resource_scope.clone(),
        "--network".to_string(),
        config.network.clone(),
        "--prepared-snapshot-id".to_string(),
        snapshot_id.to_string(),
        "--availability-zone".to_string(),
        availability_zone.to_string(),
        "--storage-class".to_string(),
        config.prepared_volume.storage_class.clone(),
        "--volume-type".to_string(),
        config.prepared_volume.volume_type.clone(),
        "--iops".to_string(),
        config.prepared_volume.iops.to_string(),
        "--throughput".to_string(),
        config.prepared_volume.throughput.to_string(),
        "--instance-id".to_string(),
        instance.id.to_string(),
        "--instance-name".to_string(),
        instance.name.clone(),
        "--rpc-port".to_string(),
        instance.rpc_port.to_string(),
        "--p2p-port".to_string(),
        instance.p2p_port.to_string(),
        "--rpc-user".to_string(),
        instance.rpc_user.clone(),
        "--rpc-password".to_string(),
        instance.rpc_password.clone(),
        "--fork-height".to_string(),
        instance.fork_height.to_string(),
        "--dogecoin-image".to_string(),
        config.prepared_volume.image.clone(),
        "--dogecoind-bin".to_string(),
        config.prepared_volume.dogecoind_bin.clone(),
        "--dbcache".to_string(),
        config.instance_dbcache_mb.to_string(),
        "--maxmempool".to_string(),
        config.instance_maxmempool_mb.to_string(),
        "--rpc-workqueue".to_string(),
        config.instance_rpc_workqueue.to_string(),
        "--rpc-threads".to_string(),
        config.instance_rpc_threads.to_string(),
        "--use-snapshot".to_string(),
        bool_flag(features.use_snapshot),
        "--defer-chainstate-flush".to_string(),
        bool_flag(features.defer_chainstate_flush),
        "--fast-block-index-candidates".to_string(),
        bool_flag(features.fast_block_index_candidates),
        "--instant-mining".to_string(),
        bool_flag(features.instant_mining),
        "--skip-rewind".to_string(),
        bool_flag(features.skip_rewind),
        "--suppress-ibd-logs".to_string(),
        bool_flag(features.suppress_ibd_logs),
        "--skip-versionbits-warnings".to_string(),
        bool_flag(features.skip_versionbits_warnings),
        "--startup-cut".to_string(),
        bool_flag(features.startup_cut),
        "--trust-startup-cut".to_string(),
        bool_flag(config.prepared_volume.trust_startup_cut),
        "--skip-wallet-rescan".to_string(),
        bool_flag(config.prepared_volume.skip_wallet_rescan),
        "--memory-only-wallet".to_string(),
        bool_flag(config.prepared_volume.memory_only_wallet),
        "--disable-wallet".to_string(),
        bool_flag(config.prepared_volume.disable_wallet),
        "--wallet-file".to_string(),
        config.prepared_volume.wallet_file.clone(),
        "--wallet-keypool".to_string(),
        config.prepared_volume.wallet_keypool.to_string(),
        "--chain-subdir".to_string(),
        chain_subdir.to_string(),
    ];
    if let Some(node_name) = &config.prepared_volume.node_name {
        args.extend(["--node-name".to_string(), node_name.clone()]);
    }
    args
}

fn parse_partial_prepared_volume_state(
    error: &anyhow::Error,
) -> Option<PreparedVolumeInstanceState> {
    error.to_string().lines().find_map(|line| {
        let (_, json) = line.split_once("PARTIAL_STATE_JSON=")?;
        match serde_json::from_str::<PreparedVolumePartialState>(json) {
            Ok(state) => state.into_state(),
            Err(e) => {
                warn!(
                    "failed to parse PARTIAL_STATE_JSON from prepared-volume provisioner: {}",
                    e
                );
                None
            }
        }
    })
}

fn assign_prepared_volume_state(instance: &mut ShadowInstance, state: PreparedVolumeInstanceState) {
    instance.rpc_host = Some(format!(
        "{}.{}.svc.cluster.local",
        state.service_name, state.namespace
    ));
    instance.prepared_volume = Some(state);
}

fn prepared_volume_retry_details(instance: &ShadowInstance) -> String {
    let Some(prepared) = &instance.prepared_volume else {
        return "prepared_volume=<missing>".to_string();
    };
    format!(
        "volume_id={}, pod={}, pvc={}, pv={}, service={}",
        prepared.volume_id.as_deref().unwrap_or("<unknown>"),
        prepared.pod_name,
        prepared.pvc_name,
        prepared.pv_name.as_deref().unwrap_or("<unknown>"),
        prepared.service_name
    )
}

fn should_keep_prepared_volume_after_cleanup_success(
    code: SetupErrorCode,
    instance: &ShadowInstance,
) -> bool {
    code == SetupErrorCode::PreparedCreateUncertain && instance.prepared_volume.is_some()
}

async fn cleanup_prepared_volume_instance(
    config: &Config,
    instance: &ShadowInstance,
) -> anyhow::Result<()> {
    let Some(args) = prepared_volume_delete_args(config, instance) else {
        return Ok(());
    };

    run_provisioner_command(
        &config.prepared_volume.provisioner,
        &args,
        Duration::from_secs(900),
    )
    .await?;
    Ok(())
}

fn prepared_volume_delete_args(config: &Config, instance: &ShadowInstance) -> Option<Vec<String>> {
    if instance.backend != InstanceBackend::PreparedVolume {
        return None;
    }

    let mut args = vec![
        "delete".to_string(),
        "--namespace".to_string(),
        instance
            .prepared_volume
            .as_ref()
            .map(|prepared| prepared.namespace.clone())
            .unwrap_or_else(|| config.prepared_volume.namespace.clone()),
        "--instance-id".to_string(),
        instance.id.to_string(),
    ];

    if let Some(prepared) = instance.prepared_volume.as_ref() {
        args.extend([
            "--service-name".to_string(),
            prepared.service_name.clone(),
            "--pod-name".to_string(),
            prepared.pod_name.clone(),
            "--pvc-name".to_string(),
            prepared.pvc_name.clone(),
        ]);
        if let Some(pv_name) = &prepared.pv_name {
            args.extend(["--pv-name".to_string(), pv_name.clone()]);
        }
        if let Some(volume_id) = &prepared.volume_id {
            args.extend(["--volume-id".to_string(), volume_id.clone()]);
        }
    }

    let availability_zone = instance
        .prepared_volume
        .as_ref()
        .and_then(|prepared| prepared.availability_zone.as_ref())
        .or(config.prepared_volume.availability_zone.as_ref());
    if let Some(availability_zone) = availability_zone {
        args.extend(["--availability-zone".to_string(), availability_zone.clone()]);
    }

    let resource_scope = match instance.prepared_volume.as_ref() {
        Some(prepared) => prepared.resource_scope.as_ref(),
        None => Some(&config.prepared_volume.resource_scope),
    };
    if let Some(resource_scope) = resource_scope.filter(|scope| !scope.trim().is_empty()) {
        args.extend(["--resource-scope".to_string(), resource_scope.clone()]);
    } else {
        args.push("--legacy-unscoped-volume".to_string());
    }
    Some(args)
}

fn parse_rpc_block_count_value(height_str: &str, context: &str) -> anyhow::Result<u64> {
    let height_text = height_str.trim();
    height_text.parse().map_err(|e| {
        anyhow::anyhow!(
            "{} getblockcount returned non-numeric value {:?}: {}",
            context,
            height_text,
            e
        )
    })
}

fn parse_setup_block_count(
    height_str: &str,
    context: &str,
    code: SetupErrorCode,
) -> Result<u64, SetupError> {
    parse_rpc_block_count_value(height_str, context)
        .map_err(|e| SetupError::new(e.to_string(), code))
}

fn parse_prepared_volume_block_count(height_str: &str) -> Result<u64, SetupError> {
    parse_setup_block_count(
        height_str,
        "Prepared-volume",
        SetupErrorCode::BootstrapFailed,
    )
}

async fn advance_prepared_instance_to_requested_height(
    config: &Config,
    instance: &ShadowInstance,
    current_height: u64,
    requested_height: u64,
) -> Result<u64, SetupError> {
    if current_height >= requested_height {
        return Ok(current_height);
    }

    let source_height_str = query_testnet_rpc(config, "getblockcount", &[])
        .await
        .map_err(|e| {
            SetupError::new(
                format!(
                    "Source node unreachable while advancing prepared fork: {}",
                    e
                ),
                SetupErrorCode::BootstrapFailed,
            )
        })?;
    let source_height = parse_setup_block_count(
        &source_height_str,
        "Source node",
        SetupErrorCode::BootstrapFailed,
    )?;
    if source_height < requested_height {
        return Err(SetupError::new(
            format!(
                "Requested fork_height {} is ahead of source RPC height {}. Retry with a height <= {}.",
                requested_height, source_height, source_height
            ),
            SetupErrorCode::ForkHeightAheadOfBootstrap,
        ));
    }
    if source_height < current_height {
        return Err(SetupError::new(
            format!(
                "Source height {} is behind prepared shadow height {}",
                source_height, current_height
            ),
            SetupErrorCode::BootstrapFailed,
        ));
    }

    let current_height_str = current_height.to_string();
    let shadow_hash = call_rpc(config, instance, "getblockhash", &[&current_height_str])
        .await
        .map_err(|e| {
            SetupError::new(
                format!(
                    "Failed to get prepared shadow block hash at height {}: {}",
                    current_height, e
                ),
                SetupErrorCode::BootstrapFailed,
            )
        })?;
    let source_hash = query_testnet_rpc(config, "getblockhash", &[&current_height_str])
        .await
        .map_err(|e| {
            SetupError::new(
                format!(
                    "Source node error getting block hash at height {}: {}",
                    current_height, e
                ),
                SetupErrorCode::BootstrapFailed,
            )
        })?;
    if shadow_hash.trim() != source_hash.trim() {
        return Err(SetupError::new(
            format!(
                "Prepared shadow chain diverged from source at height {}: shadow={} source={}",
                current_height,
                shadow_hash.trim(),
                source_hash.trim()
            ),
            SetupErrorCode::BootstrapFailed,
        ));
    }

    let advance_start = Instant::now();
    info!(
        "Prepared-volume forward import started: instance={} current_height={} requested_height={} blocks={}",
        instance.id,
        current_height,
        requested_height,
        requested_height - current_height
    );

    for height in (current_height + 1)..=requested_height {
        let height_str = height.to_string();
        let block_hash = query_testnet_rpc(config, "getblockhash", &[&height_str])
            .await
            .map_err(|e| {
                SetupError::new(
                    format!(
                        "Failed to get source block hash at height {}: {}",
                        height, e
                    ),
                    SetupErrorCode::BootstrapFailed,
                )
            })?;
        let block_hash = block_hash.trim().to_string();
        let block_hex = query_testnet_rpc(config, "getblock", &[&block_hash, "0"])
            .await
            .map_err(|e| {
                SetupError::new(
                    format!(
                        "Failed to get source block data at height {}: {}",
                        height, e
                    ),
                    SetupErrorCode::BootstrapFailed,
                )
            })?;
        let block_hex = block_hex.trim().to_string();

        let submit_result = call_rpc(config, instance, "submitblock", &[&block_hex])
            .await
            .map_err(|e| {
                SetupError::new(
                    format!("submitblock RPC failed at height {}: {}", height, e),
                    SetupErrorCode::BootstrapFailed,
                )
            })?;
        let trimmed = submit_result.trim();
        if !(trimmed.is_empty() || trimmed == "null" || trimmed.starts_with("duplicate")) {
            return Err(SetupError::new(
                format!("submitblock rejected at height {}: {}", height, trimmed),
                SetupErrorCode::BootstrapFailed,
            ));
        }
    }

    let new_height_str = call_rpc(config, instance, "getblockcount", &[])
        .await
        .map_err(|e| {
            SetupError::new(
                format!(
                    "Failed to get prepared block count after forward import: {}",
                    e
                ),
                SetupErrorCode::BootstrapFailed,
            )
        })?;
    let new_height = parse_setup_block_count(
        &new_height_str,
        "Prepared-volume forward import",
        SetupErrorCode::BootstrapFailed,
    )?;
    if new_height != requested_height {
        return Err(SetupError::new(
            format!(
                "Prepared-volume forward import ended at height {}, expected requested fork_height {}",
                new_height, requested_height
            ),
            SetupErrorCode::BootstrapFailed,
        ));
    }

    info!(
        "Prepared-volume forward import complete: instance={} height {} -> {} elapsed_s={:.1}",
        instance.id,
        current_height,
        new_height,
        advance_start.elapsed().as_secs_f64()
    );
    Ok(new_height)
}

async fn cleanup_prepared_volume_instance_after_create_failure(
    config: &Config,
    instance: &ShadowInstance,
    reason: &'static str,
) {
    if let Err(e) = cleanup_prepared_volume_instance(config, instance).await {
        warn!(
            instance = %instance.id,
            reason = reason,
            error = %e,
            "prepared-volume cleanup after create failure failed"
        );
    }
}

async fn setup_instance_prepared_volume(
    config: &Config,
    instance: &mut ShadowInstance,
    datadir: &PathBuf,
    fork_height_mode: ForkHeightMode,
    features: ForkFeatures,
) -> Result<u64, SetupError> {
    let setup_start = Instant::now();
    let requested_height = match fork_height_mode {
        ForkHeightMode::Requested => instance
            .requested_fork_height
            .or_else(|| normalized_requested_fork_height(Some(instance.fork_height))),
        ForkHeightMode::AutoDetect => None,
    };
    let snapshot_id = config.prepared_volume.snapshot_id.clone().ok_or_else(|| {
        SetupError::new(
            "PREPARED_VOLUME_SNAPSHOT_ID is required for prepared_volume backend".to_string(),
            SetupErrorCode::InternalError,
        )
    })?;
    let availability_zone = config
        .prepared_volume
        .availability_zone
        .clone()
        .ok_or_else(|| {
            SetupError::new(
                "PREPARED_VOLUME_AVAILABILITY_ZONE is required for prepared_volume backend"
                    .to_string(),
                SetupErrorCode::InternalError,
            )
        })?;
    let chain_subdir = chain_subdir_for_network(&config.network)?;

    std::fs::create_dir_all(datadir).map_err(|e| {
        SetupError::new(
            format!("Failed to create datadir: {}", e),
            SetupErrorCode::InternalError,
        )
    })?;
    generate_config(instance, config, features).map_err(|e| {
        SetupError::new(
            format!("Failed to generate local debug config: {}", e),
            SetupErrorCode::InternalError,
        )
    })?;

    let args = prepared_volume_create_args(
        config,
        instance,
        features,
        &snapshot_id,
        &availability_zone,
        chain_subdir,
    );

    info!(
        "Prepared-volume create started: instance={} fork_height={} image={}",
        instance.id, instance.fork_height, config.prepared_volume.image
    );
    let stdout = match run_provisioner_command(
        &config.prepared_volume.provisioner,
        &args,
        Duration::from_secs(1800),
    )
    .await
    {
        Ok(stdout) => stdout,
        Err(e) => {
            let partial_state = parse_partial_prepared_volume_state(&e).unwrap_or_else(|| {
                prepared_volume_fallback_state(config, instance, &availability_zone)
            });
            let code = if partial_state.volume_id.is_some() {
                SetupErrorCode::BootstrapFailed
            } else {
                SetupErrorCode::PreparedCreateUncertain
            };
            assign_prepared_volume_state(instance, partial_state);
            return Err(SetupError::new(
                format!("Prepared-volume provision failed: {}", e),
                code,
            ));
        }
    };

    let created: PreparedVolumeCreateResponse = match serde_json::from_str(&stdout) {
        Ok(created) => created,
        Err(e) => {
            let fallback = prepared_volume_fallback_state(config, instance, &availability_zone);
            assign_prepared_volume_state(instance, fallback);
            return Err(SetupError::new(
                format!("failed to parse provisioner JSON output: {}", e),
                SetupErrorCode::BootstrapFailed,
            ));
        }
    };

    let prepared_state = PreparedVolumeInstanceState {
        namespace: created.namespace,
        service_name: created.service_name,
        pod_name: created.pod_name,
        pvc_name: created.pvc_name,
        pv_name: created.pv_name,
        volume_id: created.volume_id,
        availability_zone: created.availability_zone,
        resource_scope: created.resource_scope,
        base_height: created.base_height,
    };
    let base_height = prepared_state.base_height;

    instance.rpc_host = Some(created.rpc_host.clone());
    instance.prepared_volume = Some(prepared_state);

    if fork_height_mode == ForkHeightMode::AutoDetect
        && instance.fork_height == 0
        && base_height.unwrap_or(0) == 0
    {
        cleanup_prepared_volume_instance_after_create_failure(
            config,
            instance,
            "prepared-base-height-missing",
        )
        .await;
        return Err(SetupError::new(
            "Prepared-volume auto-height requires shadowfork-base.json to contain a nonzero height; pass fork_height explicitly or rebuild the prepared snapshot with height metadata.".to_string(),
            SetupErrorCode::PreparedBaseHeightMissing,
        ));
    }

    if let Err(e) = wait_for_rpc(config, instance, Duration::from_secs(1800)).await {
        cleanup_prepared_volume_instance_after_create_failure(config, instance, "rpc-timeout")
            .await;
        return Err(SetupError::new(
            format!("dogecoind RPC did not become responsive: {}", e),
            SetupErrorCode::RpcTimeout,
        ));
    }

    let height_str = call_rpc(config, instance, "getblockcount", &[])
        .await
        .map_err(|e| {
            SetupError::new(
                format!("Failed to query block count: {}", e),
                SetupErrorCode::BootstrapFailed,
            )
        })?;
    let mut height: u64 = match parse_prepared_volume_block_count(&height_str) {
        Ok(height) => height,
        Err(err) => {
            cleanup_prepared_volume_instance_after_create_failure(config, instance, "height-parse")
                .await;
            return Err(err);
        }
    };
    if height == 0 {
        cleanup_prepared_volume_instance_after_create_failure(config, instance, "height-zero")
            .await;
        return Err(SetupError::new(
            "Prepared-volume started but reported height 0".to_string(),
            SetupErrorCode::BootstrapFailed,
        ));
    }

    if let Some(requested) = requested_height {
        if height < requested {
            match advance_prepared_instance_to_requested_height(config, instance, height, requested)
                .await
            {
                Ok(advanced_height) => {
                    height = advanced_height;
                }
                Err(err) => {
                    cleanup_prepared_volume_instance_after_create_failure(
                        config,
                        instance,
                        "forward-import",
                    )
                    .await;
                    return Err(err);
                }
            }
        }
        if height > requested
            && base_height
                .map(|base| base == height && base > requested)
                .unwrap_or(false)
        {
            warn!(
                "Prepared-volume clamped requested fork_height {} to prepared base height {} for instance {}",
                requested, height, instance.id
            );
            instance.fork_height = height;
            generate_config(instance, config, features).map_err(|e| {
                SetupError::new(
                    format!(
                        "Failed to refresh local debug config after prepared clamp: {}",
                        e
                    ),
                    SetupErrorCode::InternalError,
                )
            })?;
        }
        if height != requested {
            let clamped_to_prepared_base = base_height
                .map(|base| height == base && requested < base)
                .unwrap_or(false);
            if !clamped_to_prepared_base {
                cleanup_prepared_volume_instance_after_create_failure(
                    config,
                    instance,
                    "height-mismatch",
                )
                .await;
                return Err(SetupError::new(
                    format!(
                        "Prepared-volume node reported height {} for requested fork_height {} and prepared base height {:?}. Expected the requested height or a clamp to the prepared base.",
                        height, requested, base_height
                    ),
                    SetupErrorCode::RollbackFailed,
                ));
            }
        }
    }

    if fork_height_mode == ForkHeightMode::AutoDetect {
        instance.fork_height = height;
        generate_config(instance, config, features).map_err(|e| {
            SetupError::new(
                format!("Failed to refresh local debug config: {}", e),
                SetupErrorCode::InternalError,
            )
        })?;
    }

    info!(
        "Prepared-volume create complete: instance={} height={} total_s={:.1}",
        instance.id,
        height,
        setup_start.elapsed().as_secs_f64()
    );
    Ok(height)
}

/// Set up a shadow fork instance: create datadir, copy bootstrap data, generate
/// config, spawn dogecoind, and wait for RPC.
/// Returns the bootstrap height on success, or (message, error_code) on failure.
async fn setup_instance(
    config: &Config,
    instance: &mut ShadowInstance,
    datadir: &PathBuf,
    use_reflinks: bool,
    fork_height_mode: ForkHeightMode,
    features: ForkFeatures,
) -> Result<u64, SetupError> {
    let setup_start = Instant::now();
    info!(
        "Create setup started: instance={} fork_height={} fork_height_mode={:?} use_reflinks={} dbcache_mb={} maxmempool_mb={}",
        instance.id,
        instance.fork_height,
        fork_height_mode,
        use_reflinks,
        config.instance_dbcache_mb,
        config.instance_maxmempool_mb
    );

    let config_start = Instant::now();
    std::fs::create_dir_all(datadir).map_err(|e| {
        SetupError::new(
            format!("Failed to create datadir: {}", e),
            SetupErrorCode::InternalError,
        )
    })?;

    if let Some(flushed_height) =
        flush_source_before_copy_if_enabled(config, features, instance.id, setup_start).await
    {
        if fork_height_mode == ForkHeightMode::AutoDetect {
            let old_hint = instance.fork_height;
            instance.fork_height = flushed_height;
            info!(
                "Using flushed source height as auto fork startup hint: instance={} old_hint={} new_hint={}",
                instance.id, old_hint, flushed_height
            );
        }
    }

    generate_config(instance, config, features).map_err(|e| {
        SetupError::new(
            format!("Failed to generate config: {}", e),
            SetupErrorCode::InternalError,
        )
    })?;

    // Bootstrap: copy source chain data so the node starts with canonical blocks.
    // The shadowfork node looks for data under <datadir>/shadowfork/ because
    // CBaseShadowForkParams::strDataDir = "shadowfork".
    let shadow_datadir = datadir.join("shadowfork");
    std::fs::create_dir_all(&shadow_datadir).map_err(|e| {
        SetupError::new(
            format!("Failed to create shadow datadir: {}", e),
            SetupErrorCode::InternalError,
        )
    })?;
    info!(
        "Create phase config prepared: instance={} elapsed_s={:.1} total_s={:.1}",
        instance.id,
        config_start.elapsed().as_secs_f64(),
        setup_start.elapsed().as_secs_f64()
    );

    let bootstrap_start = Instant::now();
    let source_blocks = config.source_datadir.join("blocks");
    if use_reflinks {
        info!(
            "Reflinks requested for immutable block bootstrap from {:?}",
            config.source_datadir
        );
    } else {
        info!(
            "Reflinks disabled; symlinking immutable block data files from {:?}",
            config.source_datadir
        );
    }
    bootstrap_blocks(&source_blocks, &shadow_datadir.join("blocks"), use_reflinks).map_err(
        |e| {
            SetupError::new(
                format!("Failed to bootstrap blocks: {}", e),
                SetupErrorCode::BootstrapFailed,
            )
        },
    )?;

    // chainstate is always copied (always modified by the node)
    copy_dir_physical(
        &config.source_datadir.join("chainstate"),
        &shadow_datadir.join("chainstate"),
    )
    .map_err(|e| {
        SetupError::new(
            format!("Failed to copy chainstate: {}", e),
            SetupErrorCode::BootstrapFailed,
        )
    })?;

    match copy_optional_wallet_state(&config.source_datadir, &shadow_datadir) {
        Ok(true) => info!(
            "Wallet state copied for instance {} from {:?}",
            instance.id, config.source_datadir
        ),
        Ok(false) => info!(
            "No wallet state present for instance {} under {:?}",
            instance.id, config.source_datadir
        ),
        Err(e) => {
            return Err(SetupError::new(
                format!("Failed to copy wallet state: {}", e),
                SetupErrorCode::BootstrapFailed,
            ));
        }
    }

    match copy_optional_shadow_snapshot(config, datadir) {
        Ok(true) => info!(
            "Shadow snapshot copied for instance {} from source chain {}",
            instance.id, config.network
        ),
        Ok(false) => info!(
            "No shadow snapshot present for instance {} source chain {}; dogecoind will fall back to blocks/index startup",
            instance.id, config.network
        ),
        Err(e) => warn!(
            "Failed to copy shadow snapshot for instance {}: {}; dogecoind will fall back to blocks/index startup",
            instance.id, e
        ),
    }
    info!(
        "Bootstrap data copied successfully: instance={} elapsed_s={:.1} total_s={:.1}",
        instance.id,
        bootstrap_start.elapsed().as_secs_f64(),
        setup_start.elapsed().as_secs_f64()
    );

    let spawn_start = Instant::now();
    spawn_dogecoind(config, instance, false).map_err(|e| {
        SetupError::new(
            format!("Failed to spawn dogecoind: {}", e),
            SetupErrorCode::SpawnFailed,
        )
    })?;
    info!(
        "Create phase dogecoind spawned: instance={} elapsed_s={:.1} total_s={:.1}",
        instance.id,
        spawn_start.elapsed().as_secs_f64(),
        setup_start.elapsed().as_secs_f64()
    );

    let rpc_start = Instant::now();
    wait_for_rpc(config, instance, Duration::from_secs(1800))
        .await
        .map_err(|e| {
            error!("RPC wait failed for instance {}: {}", instance.id, e);
            SetupError::new(
                format!("dogecoind RPC did not become responsive: {}", e),
                SetupErrorCode::RpcTimeout,
            )
        })?;
    info!(
        "Create phase RPC responsive: instance={} elapsed_s={:.1} total_s={:.1}",
        instance.id,
        rpc_start.elapsed().as_secs_f64(),
        setup_start.elapsed().as_secs_f64()
    );

    // Wait for the node to finish loading all blocks from disk (IBD complete).
    // After CoW bootstrap, the LevelDB contains blocks up to the source tip,
    // but dogecoind replays them asynchronously. getblockcount returns a partial
    // height until replay finishes. We must wait for initialblockdownload=false
    // before checking the bootstrap height or calling invalidateblock.
    {
        let ibd_start = Instant::now();
        let ibd_timeout = Duration::from_secs(1800);
        let mut last_log = Instant::now() - Duration::from_secs(30);
        loop {
            if ibd_start.elapsed() > ibd_timeout {
                return Err(SetupError::new(
                    "Node did not finish initial block download within 30 minutes".to_string(),
                    SetupErrorCode::IbdTimeout,
                ));
            }
            match call_rpc(config, instance, "getblockchaininfo", &[]).await {
                Ok(info_str) => {
                    if let Ok(info_json) = serde_json::from_str::<serde_json::Value>(&info_str) {
                        let chain = info_json["chain"].as_str().unwrap_or("");
                        if chain != "shadowfork" {
                            error!("Node started in wrong chain mode: {}", chain);
                            return Err(SetupError::new(
                                format!("Node started in '{}' mode instead of 'shadowfork'", chain),
                                SetupErrorCode::WrongChainMode,
                            ));
                        }
                        let ibd = info_json["initialblockdownload"].as_bool().unwrap_or(true);
                        let height = info_json["blocks"].as_u64().unwrap_or(0);
                        if !ibd {
                            info!(
                                "IBD complete: node fully loaded at height {} (instance={} elapsed_s={:.1} total_s={:.1})",
                                height,
                                instance.id,
                                ibd_start.elapsed().as_secs_f64(),
                                setup_start.elapsed().as_secs_f64()
                            );
                            break;
                        }
                        if last_log.elapsed() >= Duration::from_secs(30) {
                            info!(
                                "Waiting for IBD to complete: height {} ({:.0}s elapsed)",
                                height,
                                ibd_start.elapsed().as_secs_f64()
                            );
                            last_log = Instant::now();
                        }
                    }
                }
                Err(e) => {
                    warn!("getblockchaininfo failed during IBD wait: {}", e);
                }
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    }

    // Validate bootstrap: node should be at a height > 0 after loading copied data
    let height_str = call_rpc(config, instance, "getblockcount", &[])
        .await
        .map_err(|e| {
            SetupError::new(
                format!("Failed to query block count: {}", e),
                SetupErrorCode::BootstrapFailed,
            )
        })?;
    let bootstrap_height: u64 = parse_setup_block_count(
        &height_str,
        "Local-copy bootstrap",
        SetupErrorCode::BootstrapFailed,
    )?;
    if bootstrap_height == 0 {
        return Err(SetupError::new(
            "Bootstrap failed: node at height 0 despite copied data".to_string(),
            SetupErrorCode::BootstrapFailed,
        ));
    }
    info!("Bootstrap successful: node at height {}", bootstrap_height);

    if fork_height_mode == ForkHeightMode::AutoDetect {
        if let Err(e) = write_source_height_marker(config, bootstrap_height) {
            warn!(
                "Failed to write source height marker after bootstrap at height {}: {}",
                bootstrap_height, e
            );
        }
    } else {
        info!(
            "Skipping source height marker update for requested fork height {} after startup at height {}",
            instance.fork_height, bootstrap_height
        );
    }

    if fork_height_mode == ForkHeightMode::Requested && instance.fork_height > bootstrap_height {
        return Err(SetupError::new(
            format!(
                "Requested fork_height {} is ahead of bootstrapped source datadir height {}. Retry with a height <= {} or after the source datadir catches up.",
                instance.fork_height, bootstrap_height, bootstrap_height
            ),
            SetupErrorCode::ForkHeightAheadOfBootstrap,
        ));
    }

    // When fork_height is specified and the source chain is ahead, roll back
    // to fork_height using invalidateblock. This disconnects blocks above the
    // fork point so getblockcount matches fork_height and new blocks mine on
    // top of it.
    if fork_height_mode == ForkHeightMode::Requested
        && instance.fork_height > 0
        && bootstrap_height > instance.fork_height
    {
        let rollback_start = Instant::now();
        let rollback_count = bootstrap_height - instance.fork_height;
        info!(
            "Source chain tip ({}) is ahead of requested fork_height ({}), \
             rolling back {} blocks via invalidateblock",
            bootstrap_height, instance.fork_height, rollback_count
        );

        // Get the hash of the block at fork_height + 1 (first block to invalidate)
        let target_height = (instance.fork_height + 1).to_string();
        let block_hash = call_rpc_with_timeout(
            config,
            instance,
            "getblockhash",
            &[&target_height],
            Duration::from_secs(600),
        )
            .await
            .map_err(|e| {
                SetupError::new(
                    format!(
                        "Failed to get block hash at height {} for rollback of {} blocks after {:.1}s: {}",
                        target_height,
                        rollback_count,
                        rollback_start.elapsed().as_secs_f64(),
                        e
                    ),
                    SetupErrorCode::RollbackFailed,
                )
            })?;
        let block_hash = block_hash.trim();

        // Invalidate the block — this disconnects it and all descendants in one call.
        // Use a long timeout: disconnecting thousands of blocks can take minutes.
        info!(
            "Invalidating block {} at height {}",
            block_hash, target_height
        );
        call_rpc_with_timeout(
            config,
            instance,
            "invalidateblock",
            &[block_hash],
            Duration::from_secs(600),
        )
        .await
        .map_err(|e| {
            SetupError::new(
                format!("invalidateblock failed: {}", e),
                SetupErrorCode::RollbackFailed,
            )
        })?;

        // Verify the rollback
        let new_height_str = call_rpc(config, instance, "getblockcount", &[])
            .await
            .map_err(|e| {
                SetupError::new(
                    format!("Failed to verify rollback: {}", e),
                    SetupErrorCode::RollbackFailed,
                )
            })?;
        let new_height: u64 = parse_setup_block_count(
            &new_height_str,
            "Local-copy rollback verification",
            SetupErrorCode::RollbackFailed,
        )?;
        info!(
            "Rollback complete: height {} -> {} (target was {}, instance={}, elapsed_s={:.1}, total_s={:.1})",
            bootstrap_height,
            new_height,
            instance.fork_height,
            instance.id,
            rollback_start.elapsed().as_secs_f64(),
            setup_start.elapsed().as_secs_f64()
        );

        if new_height != instance.fork_height {
            return Err(SetupError::new(
                format!(
                    "Rollback verification failed: expected height {}, got {}",
                    instance.fork_height, new_height
                ),
                SetupErrorCode::RollbackFailed,
            ));
        }
    }

    if fork_height_mode == ForkHeightMode::AutoDetect {
        let startup_hint = instance.fork_height;
        instance.fork_height = bootstrap_height;
        generate_config(instance, config, features).map_err(|e| {
            SetupError::new(
                format!("Failed to regenerate config: {}", e),
                SetupErrorCode::InternalError,
            )
        })?;

        if startup_hint > 0 {
            info!(
                "Auto-detected fork height from copied source tip without restart: instance={} startup_hint={} bootstrap_height={} total_s={:.1}",
                instance.id,
                startup_hint,
                bootstrap_height,
                setup_start.elapsed().as_secs_f64()
            );
        } else {
            // If the process started with shadowfork=0, keep the old defensive
            // restart path so runtime code observes a nonzero configured height.
            let restart_start = Instant::now();
            info!(
                "Restarting dogecoind with correct fork height {}",
                bootstrap_height
            );

            stop_instance_process(config, instance).await.map_err(|e| {
                SetupError::new(
                    format!("Failed to stop dogecoind for restart: {}", e),
                    SetupErrorCode::RestartFailed,
                )
            })?;

            spawn_dogecoind(config, instance, false).map_err(|e| {
                SetupError::new(
                    format!("Failed to restart dogecoind: {}", e),
                    SetupErrorCode::SpawnFailed,
                )
            })?;

            wait_for_rpc(config, instance, Duration::from_secs(1800))
                .await
                .map_err(|e| {
                    error!(
                        "RPC wait failed after restart for instance {}: {}",
                        instance.id, e
                    );
                    SetupError::new(
                        format!(
                            "dogecoind RPC did not become responsive after restart: {}",
                            e
                        ),
                        SetupErrorCode::RpcTimeout,
                    )
                })?;
            info!(
                "Create phase auto-height restart complete: instance={} elapsed_s={:.1} total_s={:.1}",
                instance.id,
                restart_start.elapsed().as_secs_f64(),
                setup_start.elapsed().as_secs_f64()
            );
        }
    } else if instance.fork_height == 0 {
        let restart_start = Instant::now();
        info!(
            "Restarting dogecoind with correct fork height {}",
            bootstrap_height
        );
        instance.fork_height = bootstrap_height;
        generate_config(instance, config, features).map_err(|e| {
            SetupError::new(
                format!("Failed to regenerate config: {}", e),
                SetupErrorCode::InternalError,
            )
        })?;

        stop_instance_process(config, instance).await.map_err(|e| {
            SetupError::new(
                format!("Failed to stop dogecoind for restart: {}", e),
                SetupErrorCode::RestartFailed,
            )
        })?;

        spawn_dogecoind(config, instance, false).map_err(|e| {
            SetupError::new(
                format!("Failed to restart dogecoind: {}", e),
                SetupErrorCode::SpawnFailed,
            )
        })?;

        wait_for_rpc(config, instance, Duration::from_secs(1800))
            .await
            .map_err(|e| {
                error!(
                    "RPC wait failed after restart for instance {}: {}",
                    instance.id, e
                );
                SetupError::new(
                    format!(
                        "dogecoind RPC did not become responsive after restart: {}",
                        e
                    ),
                    SetupErrorCode::RpcTimeout,
                )
            })?;
        info!(
            "Create phase auto-height restart complete: instance={} elapsed_s={:.1} total_s={:.1}",
            instance.id,
            restart_start.elapsed().as_secs_f64(),
            setup_start.elapsed().as_secs_f64()
        );
    }

    info!(
        "Create setup complete: instance={} bootstrap_height={} total_s={:.1}",
        instance.id,
        bootstrap_height,
        setup_start.elapsed().as_secs_f64()
    );

    Ok(bootstrap_height)
}

// =============================================================================
// API Types
// =============================================================================

#[derive(Debug, Deserialize)]
pub struct CreateInstanceRequest {
    /// Human-readable name for the instance
    pub name: String,

    /// Height at which to fork from the canonical chain
    /// If not specified, forks from current tip
    pub fork_height: Option<u64>,

    /// Use reflinks for immutable blk/rev files when supported. If omitted,
    /// DEFAULT_USE_REFLINKS controls behavior.
    pub use_reflinks: Option<bool>,

    /// Per-create optimization opt-outs. Supported values:
    /// source_flush, snapshot, defer_chainstate_flush,
    /// fast_block_index_candidates, instant_mining, skip_rewind,
    /// suppress_ibd_logs, skip_versionbits_warnings.
    pub disabled_features: Option<Vec<String>>,
}

#[derive(Debug, Serialize)]
pub struct CreateInstanceResponse {
    pub instance: InstanceInfo,
}

#[derive(Debug, Serialize)]
pub struct ListInstancesResponse {
    pub instances: Vec<InstanceInfo>,
}

#[derive(Debug, Deserialize)]
pub struct MineBlocksRequest {
    /// Number of blocks to mine
    #[serde(default = "default_one")]
    pub count: u32,

    /// Address to send coinbase rewards (optional, uses internal address if not specified)
    pub address: Option<String>,
}

fn default_one() -> u32 {
    1
}

#[derive(Debug, Serialize)]
pub struct MineBlocksResponse {
    pub block_hashes: Vec<String>,
}

fn default_step_count() -> u64 {
    1
}

#[derive(Debug, Deserialize)]
pub struct StepBlocksRequest {
    /// Number of blocks to import from source chain (default: 1, clamped to 1000)
    #[serde(default = "default_step_count")]
    pub count: u64,

    /// Target height (overrides count if provided, clamped to current + 1000)
    pub to_height: Option<u64>,
}

#[derive(Debug, Serialize)]
pub struct StepBlocksResponse {
    pub blocks_stepped: u64,
    pub new_height: u64,
    /// If stepping stopped early, the reason
    pub error: Option<String>,
}

// -----------------------------------------------------------------------------
// Reorg types
// -----------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
pub struct ReorgRequest {
    /// Roll back to this height (must be >= fork_height and < current_height)
    pub to_height: u64,

    /// If true, start with empty blocks (coinbase only, ignore drop_txids)
    #[serde(default)]
    pub drop_all: bool,

    /// TXIDs to exclude from re-mined blocks (ignored if drop_all is true)
    #[serde(default)]
    pub drop_txids: Vec<String>,

    /// Transactions to add to re-mined blocks
    #[serde(default)]
    pub add_txs: Vec<AddTxRequest>,

    /// Optional mining address (avoids wallet dependency if provided)
    pub mining_address: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct AddTxRequest {
    /// Raw transaction hex
    pub raw_tx: String,

    /// Which re-mined block to add this tx to (0 = first block after rollback)
    #[serde(default)]
    pub block_offset: i32,
}

#[derive(Debug, Serialize)]
pub struct ReorgResponse {
    /// Number of blocks rolled back
    pub rolled_back_blocks: u64,

    /// Re-mined blocks
    pub remined_blocks: Vec<ReminedBlock>,

    /// TXIDs that were dropped
    pub dropped_txids: Vec<String>,

    /// TXIDs that were added
    pub added_txids: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct ReminedBlock {
    pub height: u64,
    pub hash: String,
    pub tx_count: usize,
}

fn default_gc_dry_run() -> bool {
    true
}

fn default_gc_strict_exclude() -> bool {
    true
}

#[derive(Debug, Deserialize)]
pub struct GcInstancesRequest {
    /// Minimum age in seconds for GC candidates. Defaults to GC_DEFAULT_MIN_AGE_SECS.
    pub older_than_secs: Option<u64>,

    /// Maximum number of candidates to delete/report. Defaults to GC_DEFAULT_LIMIT.
    pub limit: Option<usize>,

    /// UUIDs or names to keep even when they are old enough for GC.
    #[serde(default)]
    pub exclude: Vec<String>,

    /// When true, only report what would be deleted. Defaults to true.
    #[serde(default = "default_gc_dry_run")]
    pub dry_run: bool,

    /// Required to apply a destructive GC request. Set to "apply" with dry_run=false.
    pub confirm: Option<String>,

    /// Reject apply requests when any exclude entry did not match a live candidate.
    #[serde(default = "default_gc_strict_exclude")]
    pub strict_exclude: bool,
}

#[derive(Debug, Serialize, Clone)]
pub struct GcInstanceSummary {
    pub id: Uuid,
    pub name: String,
    pub status: InstanceStatus,
    pub created_at: u64,
    pub age_secs: u64,
}

impl GcInstanceSummary {
    fn from_instance(inst: &ShadowInstance, now: SystemTime) -> Self {
        Self {
            id: inst.id,
            name: inst.name.clone(),
            status: inst.status,
            created_at: inst
                .created_at
                .duration_since(SystemTime::UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0),
            age_secs: instance_age_secs(inst, now),
        }
    }
}

#[derive(Debug, Serialize)]
pub struct GcSkippedInstance {
    pub instance: GcInstanceSummary,
    pub reason: String,
}

#[derive(Debug, Serialize)]
pub struct GcFailedInstance {
    pub instance: GcInstanceSummary,
    pub error: String,
    pub code: String,
    pub tracked: bool,
    pub retryable: bool,
}

#[derive(Debug, Serialize)]
pub struct GcInstancesResponse {
    pub dry_run: bool,
    pub partial: bool,
    pub older_than_secs: u64,
    pub limit: usize,
    pub exclude: Vec<String>,
    pub unmatched_excludes: Vec<String>,
    pub candidates: Vec<GcInstanceSummary>,
    pub deleted: Vec<GcInstanceSummary>,
    pub skipped: Vec<GcSkippedInstance>,
    pub failed: Vec<GcFailedInstance>,
}

#[derive(Debug, Serialize)]
pub struct ErrorResponse {
    pub error: String,
    pub code: String,
}

// =============================================================================
// API Handlers
// =============================================================================

/// Health check endpoint
async fn health() -> impl IntoResponse {
    Json(serde_json::json!({ "status": "ok" }))
}

/// List all shadow fork instances
async fn list_instances(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let instances = state.instances.read().await;
    let infos: Vec<InstanceInfo> = instances
        .values()
        .filter(|inst| !is_warm_instance(inst))
        .map(|inst| InstanceInfo::from_config(inst, &state.config))
        .collect();
    Json(ListInstancesResponse { instances: infos })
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

/// Create a new shadow fork instance
async fn create_instance(
    State(state): State<Arc<AppState>>,
    Json(req): Json<CreateInstanceRequest>,
) -> Result<Json<CreateInstanceResponse>, (StatusCode, Json<ErrorResponse>)> {
    let create_start = Instant::now();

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
    let fork_features = ForkFeatures::from_disabled(disabled_features).map_err(|error| {
        (
            StatusCode::BAD_REQUEST,
            Json(ErrorResponse {
                error,
                code: "UNKNOWN_DISABLED_FEATURE".to_string(),
            }),
        )
    })?;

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
    }

    let (create_backend, known_prepared_base_height) = {
        let instances = state.instances.read().await;
        create_backend_for_request(&state.config, &instances, requested_fork_height)
    };
    if state.config.instance_backend == InstanceBackend::PreparedVolume
        && create_backend == InstanceBackend::LocalCopy
    {
        warn!(
            "Prepared-volume snapshot base height {:?} is above requested fork_height {}; using local_copy without creating a prepared volume",
            known_prepared_base_height, fork_height
        );
    }
    let backend_fallback_reason = if state.config.instance_backend
        == InstanceBackend::PreparedVolume
        && create_backend == InstanceBackend::LocalCopy
    {
        Some(prepared_volume_local_copy_fallback_reason(
            known_prepared_base_height,
            fork_height,
        ))
    } else {
        None
    };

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
        "Create request accepted: instance={} name={} fork_height={} backend={:?} use_reflinks={} disabled_features={:?}",
        id, req.name, fork_height, create_backend, use_reflinks, disabled_features
    );

    let instance = ShadowInstance {
        id,
        name: req.name.clone(),
        backend: create_backend,
        requested_backend: state.config.instance_backend,
        backend_fallback_reason,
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
        created_at: SystemTime::now(),
        status: InstanceStatus::Starting,
    };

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
    let mut setup_result = match create_backend {
        InstanceBackend::LocalCopy => {
            setup_instance(
                &state.config,
                &mut local_instance,
                &datadir,
                use_reflinks,
                fork_height_mode,
                fork_features,
            )
            .await
        }
        InstanceBackend::PreparedVolume => {
            setup_instance_prepared_volume(
                &state.config,
                &mut local_instance,
                &datadir,
                fork_height_mode,
                fork_features,
            )
            .await
        }
    };
    if state.config.instance_backend == InstanceBackend::PreparedVolume {
        let prepared_base_fallback_message = match setup_result.as_ref() {
            Err(err) if err.code == SetupErrorCode::PreparedBaseAboveRequest => {
                Some(err.message.clone())
            }
            _ => None,
        };
        if let Some(msg) = prepared_base_fallback_message {
            warn!(
                    "Prepared-volume cannot satisfy exact historical fork for instance {}: {}; falling back to local_copy",
                    id, msg
                );
            match prepare_local_copy_fallback_after_prepared_base_mismatch(
                &state,
                id,
                &mut local_instance,
                rpc_port,
                p2p_port,
                &msg,
            )
            .await?
            {
                PreparedVolumeFallbackOutcome::RunLocalCopy => {
                    setup_result = setup_instance(
                        &state.config,
                        &mut local_instance,
                        &datadir,
                        use_reflinks,
                        fork_height_mode,
                        fork_features,
                    )
                    .await;
                }
                PreparedVolumeFallbackOutcome::SetupFailed(err) => {
                    setup_result = Err(err);
                }
            }
        }
    }
    let _bootstrap_height = match setup_result {
        Ok(h) => h,
        Err(err) => {
            let msg = err.message;
            let code = err.code;
            if local_instance.backend == InstanceBackend::PreparedVolume {
                let cleanup_result =
                    cleanup_prepared_volume_instance(&state.config, &local_instance).await;
                if cleanup_result.is_ok() {
                    abort_if_deleted_after_successful_cleanup(
                        &state,
                        id,
                        &mut local_instance,
                        rpc_port,
                        p2p_port,
                    )
                    .await?;
                }
                let keep_for_retry = cleanup_result.is_err()
                    || should_keep_prepared_volume_after_cleanup_success(code, &local_instance);
                if keep_for_retry {
                    let cleanup_error = cleanup_result.as_ref().err().map(|e| e.to_string());
                    if let Some(error) = &cleanup_error {
                        warn!(
                            "Prepared-volume cleanup failed for instance {}: {}",
                            local_instance.id, error
                        );
                    } else {
                        warn!(
                            "Prepared-volume cleanup completed for uncertain create failure {}; keeping instance {} for delayed manual DELETE or explicit GC retry",
                            code, local_instance.id
                        );
                    }
                    local_instance.status = InstanceStatus::Failed;
                    if let Err(persist_err) = persist_instance_metadata(&local_instance) {
                        error!(
                            "Failed to persist cleanup retry metadata for instance {}: {}",
                            local_instance.id, persist_err
                        );
                    }
                    let mut instances = state.instances.write().await;
                    // Either cleanup failed, or cleanup succeeded after an
                    // uncertain create where the provisioner reported partial
                    // state. This intentionally resurrects a deleted
                    // placeholder as a Failed entry so manual DELETE or
                    // explicit GC can retry or verify cleanup; the normal
                    // success paths must not do this because there are no
                    // uncertain resources left.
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
                                "Create failed with {}; prepared-volume cleanup was attempted and instance {} was kept for delayed manual DELETE or explicit GC retry",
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
                }
            }
            cleanup_instance(&mut local_instance);
            let mut instances = state.instances.write().await;
            instances.remove(&id);
            state.release_ports(rpc_port, p2p_port).await;
            let status = code.http_status();
            warn!(
                "Create request failed: instance={} name={} code={} status={} total_s={:.1}",
                id,
                req.name,
                code,
                status.as_u16(),
                create_start.elapsed().as_secs_f64()
            );
            return Err(SetupError::new(msg, code).into_http_response());
        }
    };

    local_instance.status = InstanceStatus::Running;
    #[cfg(test)]
    let persist_result = if state.config.fail_persist_instance_metadata_for_tests {
        Err(anyhow::anyhow!(
            "forced instance metadata persist failure for test"
        ))
    } else {
        persist_instance_metadata(&local_instance)
    };
    #[cfg(not(test))]
    let persist_result = persist_instance_metadata(&local_instance);
    if let Err(e) = persist_result {
        error!(
            "Failed to persist instance metadata for {} ({}): {}",
            local_instance.name, local_instance.id, e
        );
        let msg = format!("Failed to persist instance metadata: {}", e);
        if local_instance.backend == InstanceBackend::PreparedVolume {
            if let Err(cleanup_err) =
                cleanup_prepared_volume_instance(&state.config, &local_instance).await
            {
                error!(
                    "Prepared-volume cleanup failed after metadata persist failure for instance {}: {}",
                    local_instance.id, cleanup_err
                );
                local_instance.status = InstanceStatus::Failed;
                let mut instances = state.instances.write().await;
                instances.insert(id, local_instance);
                return Err((
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(ErrorResponse {
                        error: format!(
                            "{}; prepared-volume cleanup also failed and the instance was kept for DELETE retry: {}",
                            msg, cleanup_err
                        ),
                        code: "CLEANUP_FAILED".to_string(),
                    }),
                ));
            }
        }
        cleanup_instance(&mut local_instance);
        let mut instances = state.instances.write().await;
        instances.remove(&id);
        state.release_ports(rpc_port, p2p_port).await;
        return Err(SetupError::new(msg, SetupErrorCode::InternalError).into_http_response());
    }
    let info =
        finalize_created_instance(&state, id, &mut local_instance, rpc_port, p2p_port).await?;

    info!(
        "Created shadow fork instance: {} ({}) total_s={:.1}",
        info.name,
        info.id,
        create_start.elapsed().as_secs_f64()
    );
    Ok(Json(CreateInstanceResponse { instance: info }))
}

/// Get instance details
async fn get_instance(
    State(state): State<Arc<AppState>>,
    Path(id): Path<Uuid>,
) -> Result<Json<InstanceInfo>, (StatusCode, Json<ErrorResponse>)> {
    let instances = state.instances.read().await;
    instances
        .get(&id)
        .map(|i| Json(InstanceInfo::from_config(i, &state.config)))
        .ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                Json(ErrorResponse {
                    error: format!("Instance {} not found", id),
                    code: "NOT_FOUND".to_string(),
                }),
            )
        })
}

#[derive(Debug, Default)]
struct GcExclude {
    ids: HashMap<Uuid, Vec<String>>,
    names: HashMap<String, Vec<String>>,
}

fn parse_gc_exclude(values: &[String]) -> GcExclude {
    let mut exclude = GcExclude::default();
    for value in values {
        if let Ok(id) = Uuid::parse_str(value) {
            exclude.ids.entry(id).or_default().push(value.clone());
        } else {
            exclude
                .names
                .entry(value.to_ascii_lowercase())
                .or_default()
                .push(value.clone());
        }
    }
    exclude
}

fn gc_matching_excludes(inst: &ShadowInstance, exclude: &GcExclude) -> Vec<String> {
    let mut matches = Vec::new();
    if let Some(values) = exclude.ids.get(&inst.id) {
        matches.extend(values.iter().cloned());
    }
    if let Some(values) = exclude.names.get(&inst.name.to_ascii_lowercase()) {
        for value in values {
            if !matches.contains(value) {
                matches.push(value.clone());
            }
        }
    }
    matches
}

fn instance_created_at_secs(inst: &ShadowInstance) -> u64 {
    inst.created_at
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn gc_collects_status(status: InstanceStatus) -> bool {
    matches!(
        status,
        InstanceStatus::Running | InstanceStatus::Stopped | InstanceStatus::Failed
    )
}

/// Delete old user-visible instances in bulk. Dry-run is the default.
async fn gc_instances(
    State(state): State<Arc<AppState>>,
    Json(req): Json<GcInstancesRequest>,
) -> Result<(StatusCode, Json<GcInstancesResponse>), (StatusCode, Json<ErrorResponse>)> {
    let older_than_secs = req
        .older_than_secs
        .unwrap_or(state.config.gc_default_min_age_secs);
    if older_than_secs == 0 {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ErrorResponse {
                error: "older_than_secs must be greater than zero".to_string(),
                code: "INVALID_GC_AGE".to_string(),
            }),
        ));
    }

    let limit = req.limit.unwrap_or(state.config.gc_default_limit);
    if limit == 0 {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ErrorResponse {
                error: "limit must be greater than zero".to_string(),
                code: "INVALID_GC_LIMIT".to_string(),
            }),
        ));
    }

    let exclude_values: Vec<String> = req
        .exclude
        .iter()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .collect();
    let exclude = parse_gc_exclude(&exclude_values);
    let now = SystemTime::now();
    info!(
        "Shadowfork GC requested: dry_run={} older_than_secs={} limit={} excludes={}",
        req.dry_run,
        older_than_secs,
        limit,
        exclude_values.len()
    );
    let (candidates, skipped, matched_excludes): (
        Vec<GcInstanceSummary>,
        Vec<GcSkippedInstance>,
        HashSet<String>,
    ) = {
        let instances = state.instances.read().await;
        let mut candidates = Vec::new();
        let mut skipped = Vec::new();
        let mut matched_excludes = HashSet::new();
        let mut eligible: Vec<&ShadowInstance> = Vec::new();
        for inst in instances.values() {
            if is_warm_instance(inst) {
                continue;
            }
            let matches = gc_matching_excludes(inst, &exclude);
            for value in &matches {
                matched_excludes.insert(value.clone());
            }
            let age_secs = instance_age_secs(inst, now);
            if age_secs < older_than_secs {
                continue;
            }
            eligible.push(inst);
        }
        eligible.sort_by_key(|inst| (instance_created_at_secs(inst), inst.id));

        for inst in eligible {
            let summary = GcInstanceSummary::from_instance(inst, now);
            let matches = gc_matching_excludes(inst, &exclude);
            if !matches.is_empty() {
                skipped.push(GcSkippedInstance {
                    instance: summary,
                    reason: "excluded".to_string(),
                });
            } else if !gc_collects_status(inst.status) {
                skipped.push(GcSkippedInstance {
                    instance: summary,
                    reason: format!("status_{:?}_not_collectable", inst.status).to_lowercase(),
                });
            } else if candidates.len() >= limit {
                skipped.push(GcSkippedInstance {
                    instance: summary,
                    reason: "limit_reached".to_string(),
                });
            } else {
                candidates.push(summary);
            }
        }
        (candidates, skipped, matched_excludes)
    };
    let unmatched_excludes: Vec<String> = exclude_values
        .iter()
        .filter(|value| !matched_excludes.contains(*value))
        .cloned()
        .collect();

    if !req.dry_run {
        if req.confirm.as_deref() != Some("apply") {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    error: "GC apply requires confirm=\"apply\" with dry_run=false".to_string(),
                    code: "GC_CONFIRM_REQUIRED".to_string(),
                }),
            ));
        }
        if req.strict_exclude && !unmatched_excludes.is_empty() {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    error: format!(
                        "GC apply refused because exclude entries did not match live candidates: {}",
                        unmatched_excludes.join(", ")
                    ),
                    code: "UNMATCHED_GC_EXCLUDE".to_string(),
                }),
            ));
        }
    }

    let mut deleted = Vec::new();
    let mut failed = Vec::new();
    if !req.dry_run {
        for candidate in &candidates {
            match delete_instance_inner(&state, candidate.id).await {
                Ok(_) => deleted.push(candidate.clone()),
                Err((_status, err)) => {
                    let tracked = state.instances.read().await.contains_key(&candidate.id);
                    failed.push(GcFailedInstance {
                        instance: candidate.clone(),
                        error: err.error,
                        code: err.code,
                        tracked,
                        retryable: tracked,
                    });
                }
            }
        }
    }

    info!(
        "Shadowfork GC completed: dry_run={} older_than_secs={} limit={} candidates={} deleted={} failed={} skipped={}",
        req.dry_run,
        older_than_secs,
        limit,
        candidates.len(),
        deleted.len(),
        failed.len(),
        skipped.len()
    );

    let status = if failed.is_empty() {
        StatusCode::OK
    } else {
        StatusCode::MULTI_STATUS
    };

    Ok((
        status,
        Json(GcInstancesResponse {
            dry_run: req.dry_run,
            partial: !failed.is_empty(),
            older_than_secs,
            limit,
            exclude: exclude_values,
            unmatched_excludes,
            candidates,
            deleted,
            skipped,
            failed,
        }),
    ))
}

/// Delete (stop and cleanup) an instance
async fn delete_instance(
    State(state): State<Arc<AppState>>,
    Path(id): Path<Uuid>,
) -> Result<StatusCode, (StatusCode, Json<ErrorResponse>)> {
    delete_instance_inner(&state, id)
        .await
        .map(|_| StatusCode::NO_CONTENT)
        .map_err(|(status, err)| (status, Json(err)))
}

async fn delete_instance_inner(
    state: &Arc<AppState>,
    id: Uuid,
) -> Result<ShadowInstance, (StatusCode, ErrorResponse)> {
    let mut instance = {
        let mut instances = state.instances.write().await;
        instances.remove(&id).ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                ErrorResponse {
                    error: format!("Instance {} not found", id),
                    code: "NOT_FOUND".to_string(),
                },
            )
        })?
    };

    if instance.backend == InstanceBackend::PreparedVolume {
        if let Err(e) = cleanup_prepared_volume_instance(&state.config, &instance).await {
            warn!("Prepared-volume cleanup failed for instance {}: {}", id, e);
            {
                instance.status = InstanceStatus::Failed;
                let mut instances = state.instances.write().await;
                instances.insert(id, instance);
            }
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
                instance.status = InstanceStatus::Failed;
                let mut instances = state.instances.write().await;
                instances.insert(id, instance);
            }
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
        if let Err(e) = std::fs::remove_dir_all(&instance.datadir) {
            warn!(
                "Failed to remove datadir {}: {}",
                instance.datadir.display(),
                e
            );
            {
                instance.status = InstanceStatus::Failed;
                let mut instances = state.instances.write().await;
                instances.insert(id, instance);
            }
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
    // succeeded. Failed cleanup reinserts the instance so manual DELETE or an
    // explicit /gc apply request can retry without another fork reusing ports
    // still tied to possibly-live resources.
    state
        .release_ports(instance.rpc_port, instance.p2p_port)
        .await;

    info!(
        "Deleted shadow fork instance: {} ({})",
        instance.name, instance.id
    );

    Ok(instance)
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

    for mut instance in failed {
        state
            .release_ports(instance.rpc_port, instance.p2p_port)
            .await;
        cleanup_instance(&mut instance);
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
        requested_backend: InstanceBackend::LocalCopy,
        backend_fallback_reason: None,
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
                cleanup_instance(&mut local_instance);
                state.release_ports(rpc_port, p2p_port).await;
                warn!(
                    "Warm pool instance {} disappeared before ready; cleaned up",
                    id
                );
            }
            Ok(())
        }
        Err(err) => {
            cleanup_instance(&mut local_instance);
            let mut instances = state.instances.write().await;
            instances.remove(&id);
            drop(instances);
            state.release_ports(rpc_port, p2p_port).await;
            anyhow::bail!("warm instance setup failed ({}): {}", err.code, err.message);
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

/// Start a stopped/failed instance by re-spawning dogecoind
async fn start_instance(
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

    if let Err(e) = spawn_dogecoind(&state.config, &mut instance, false) {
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

/// Mine blocks on an instance
async fn mine_blocks(
    State(state): State<Arc<AppState>>,
    Path(id): Path<Uuid>,
    Json(req): Json<MineBlocksRequest>,
) -> Result<Json<MineBlocksResponse>, (StatusCode, Json<ErrorResponse>)> {
    let instance = {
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

        if inst.status != InstanceStatus::Running {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    error: format!("Instance is not running (status: {:?})", inst.status),
                    code: "NOT_RUNNING".to_string(),
                }),
            ));
        }
        inst.clone()
    };

    let mine_start = Instant::now();

    // Use dogecoin-cli for the mine path. The prepared-volume backend already
    // proves readiness with this route, and it avoids rare reqwest/service
    // stalls that can consume the whole harness mine timeout before dogecoind
    // receives the request.
    let address_start = Instant::now();
    let address = match req.address {
        Some(addr) => addr,
        None => {
            let addr = call_rpc_with_timeout(
                &state.config,
                &instance,
                "getnewaddress",
                &[],
                Duration::from_secs(30),
            )
            .await
            .map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(ErrorResponse {
                        error: format!("Failed to get new address: {}", e),
                        code: "RPC_ERROR".to_string(),
                    }),
                )
            })?;
            addr.trim().to_string()
        }
    };
    let address_elapsed = address_start.elapsed();

    let before_height = match call_rpc_with_timeout(
        &state.config,
        &instance,
        "getblockcount",
        &[],
        Duration::from_secs(30),
    )
    .await
    {
        Ok(height) => height.trim().parse::<u64>().ok(),
        Err(e) => {
            warn!(
                "Failed to read pre-mine height for instance {}; timeout reconciliation disabled: {}",
                id, e
            );
            None
        }
    };

    let mine_rpc_start = Instant::now();
    let count = req.count.to_string();
    let mine_timeout = std::cmp::min(
        std::cmp::max(
            Duration::from_secs(180),
            Duration::from_secs(60 + u64::from(req.count) * 5),
        ),
        Duration::from_secs(600),
    );
    let result = match call_rpc_with_timeout(
        &state.config,
        &instance,
        "generatetoaddress",
        &[&count, &address],
        mine_timeout,
    )
    .await
    {
        Ok(result) => result,
        Err(e) => {
            warn!(
                "generatetoaddress failed for instance {}; checking whether the block was mined anyway: {}",
                id, e
            );

            let mut reconciled_result = None;
            if let Some(before_height) = before_height {
                let expected_height = before_height + u64::from(req.count);
                let reconcile_deadline = Instant::now() + Duration::from_secs(20);
                while Instant::now() < reconcile_deadline {
                    let current_height = call_rpc_with_timeout(
                        &state.config,
                        &instance,
                        "getblockcount",
                        &[],
                        Duration::from_secs(15),
                    )
                    .await
                    .ok()
                    .and_then(|height| height.trim().parse::<u64>().ok());

                    if current_height.is_some_and(|height| height >= expected_height) {
                        let mut reconciled_hashes = Vec::new();
                        for height in (before_height + 1)..=expected_height {
                            let height_str = height.to_string();
                            let hash = call_rpc_with_timeout(
                                &state.config,
                                &instance,
                                "getblockhash",
                                &[&height_str],
                                Duration::from_secs(15),
                            )
                            .await
                            .map_err(|hash_err| {
                                (
                                    StatusCode::INTERNAL_SERVER_ERROR,
                                    Json(ErrorResponse {
                                        error: format!(
                                            "Mining RPC timed out and failed to reconcile block hash at height {}: {}",
                                            height, hash_err
                                        ),
                                        code: "RPC_ERROR".to_string(),
                                    }),
                                )
                            })?;
                            reconciled_hashes.push(hash.trim().to_string());
                        }

                        warn!(
                            "Reconciled timed-out generatetoaddress for instance {} as successful before_height={} expected_height={} hashes={}",
                            id,
                            before_height,
                            expected_height,
                            reconciled_hashes.len()
                        );
                        reconciled_result = Some(
                            serde_json::to_string(&reconciled_hashes).map_err(|json_err| {
                                (
                                    StatusCode::INTERNAL_SERVER_ERROR,
                                    Json(ErrorResponse {
                                        error: format!(
                                            "Failed to serialize reconciled block hashes: {}",
                                            json_err
                                        ),
                                        code: "RPC_RESPONSE_PARSE_ERROR".to_string(),
                                    }),
                                )
                            })?,
                        );
                        break;
                    }

                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }

            if let Some(result) = reconciled_result {
                result
            } else {
                return Err((
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(ErrorResponse {
                        error: format!("Failed to mine blocks: {}", e),
                        code: "RPC_ERROR".to_string(),
                    }),
                ));
            }
        }
    };
    let mine_rpc_elapsed = mine_rpc_start.elapsed();

    // Parse result as array of block hashes
    let block_hashes: Vec<String> = serde_json::from_str(result.trim()).map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: format!(
                    "Failed to parse generatetoaddress response as block hash array: {}",
                    e
                ),
                code: "RPC_RESPONSE_PARSE_ERROR".to_string(),
            }),
        )
    })?;

    info!(
        "Mined {} blocks on instance {} address_s={:.3} mine_rpc_s={:.3} total_s={:.3}",
        block_hashes.len(),
        id,
        address_elapsed.as_secs_f64(),
        mine_rpc_elapsed.as_secs_f64(),
        mine_start.elapsed().as_secs_f64()
    );

    Ok(Json(MineBlocksResponse { block_hashes }))
}

/// Import blocks from the source chain into a shadow fork instance
async fn step_blocks(
    State(state): State<Arc<AppState>>,
    Path(id): Path<Uuid>,
    Json(req): Json<StepBlocksRequest>,
) -> Result<Json<StepBlocksResponse>, (StatusCode, Json<ErrorResponse>)> {
    let instance = {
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

        if inst.status != InstanceStatus::Running {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(ErrorResponse {
                    error: format!("Instance is not running (status: {:?})", inst.status),
                    code: "NOT_RUNNING".to_string(),
                }),
            ));
        }
        inst.clone()
    };

    // Get current shadow node height
    let current_height_output = call_rpc(&state.config, &instance, "getblockcount", &[])
        .await
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ErrorResponse {
                    error: format!("Failed to get block count: {}", e),
                    code: "RPC_ERROR".to_string(),
                }),
            )
        })?;
    let current_height = parse_rpc_block_count_value(&current_height_output, "Shadow fork")
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ErrorResponse {
                    error: e.to_string(),
                    code: "RPC_ERROR".to_string(),
                }),
            )
        })?;

    // Determine target height (clamped to current + 1000)
    let target = if let Some(to) = req.to_height {
        to.min(current_height + 1000)
    } else {
        current_height + req.count.min(1000)
    };

    if target <= current_height {
        return Ok(Json(StepBlocksResponse {
            blocks_stepped: 0,
            new_height: current_height,
            error: None,
        }));
    }

    // Verify source availability and get source height
    let source_height: u64 = match query_testnet_rpc(&state.config, "getblockcount", &[]).await {
        Ok(h) => parse_rpc_block_count_value(&h, "Source node").map_err(|e| {
            (
                StatusCode::BAD_GATEWAY,
                Json(ErrorResponse {
                    error: e.to_string(),
                    code: "SOURCE_INVALID_HEIGHT".to_string(),
                }),
            )
        })?,
        Err(e) => {
            return Err((
                StatusCode::BAD_GATEWAY,
                Json(ErrorResponse {
                    error: format!("Source node unreachable: {}", e),
                    code: "SOURCE_UNREACHABLE".to_string(),
                }),
            ));
        }
    };

    if source_height < current_height {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ErrorResponse {
                error: format!(
                    "Source height ({}) is behind shadow height ({})",
                    source_height, current_height
                ),
                code: "SOURCE_BEHIND".to_string(),
            }),
        ));
    }

    // Clamp target to source height
    let target = target.min(source_height);
    if target <= current_height {
        return Ok(Json(StepBlocksResponse {
            blocks_stepped: 0,
            new_height: current_height,
            error: None,
        }));
    }

    // Divergence check: verify shadow tip matches source at current height
    let current_height_str = current_height.to_string();
    let shadow_hash = call_rpc(
        &state.config,
        &instance,
        "getblockhash",
        &[&current_height_str],
    )
    .await
    .map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: format!("Failed to get shadow block hash: {}", e),
                code: "RPC_ERROR".to_string(),
            }),
        )
    })?;

    let source_hash = query_testnet_rpc(&state.config, "getblockhash", &[&current_height_str])
        .await
        .map_err(|e| {
            (
                StatusCode::BAD_GATEWAY,
                Json(ErrorResponse {
                    error: format!("Source node error getting block hash: {}", e),
                    code: "SOURCE_UNREACHABLE".to_string(),
                }),
            )
        })?;

    if shadow_hash.trim() != source_hash.trim() {
        return Err((
            StatusCode::CONFLICT,
            Json(ErrorResponse {
                error: format!(
                    "Chain has diverged at height {}: shadow={} source={}",
                    current_height,
                    shadow_hash.trim(),
                    source_hash.trim()
                ),
                code: "CHAIN_DIVERGED".to_string(),
            }),
        ));
    }

    // Import loop: fetch blocks from source and submit to shadow node
    let mut last_error: Option<String> = None;

    for height in (current_height + 1)..=target {
        let height_str = height.to_string();

        // Get block hash from source
        let block_hash =
            match query_testnet_rpc(&state.config, "getblockhash", &[&height_str]).await {
                Ok(h) => h.trim().to_string(),
                Err(e) => {
                    last_error = Some(format!(
                        "Failed to get block hash at height {}: {}",
                        height, e
                    ));
                    break;
                }
            };

        // Get raw block hex from source
        let block_hex =
            match query_testnet_rpc(&state.config, "getblock", &[&block_hash, "0"]).await {
                Ok(hex) => hex.trim().to_string(),
                Err(e) => {
                    last_error = Some(format!(
                        "Failed to get block data at height {}: {}",
                        height, e
                    ));
                    break;
                }
            };

        // Submit block to shadow node
        match call_rpc(&state.config, &instance, "submitblock", &[&block_hex]).await {
            Ok(result) => {
                let trimmed = result.trim();
                // submitblock returns empty/null on success, "duplicate*" for already-known blocks
                if trimmed.is_empty() || trimmed == "null" || trimmed.starts_with("duplicate") {
                    // Block accepted or already known — continue to next
                } else {
                    last_error = Some(format!(
                        "submitblock rejected at height {}: {}",
                        height, trimmed
                    ));
                    break;
                }
            }
            Err(e) => {
                last_error = Some(format!(
                    "submitblock RPC failed at height {}: {}",
                    height, e
                ));
                break;
            }
        }
    }

    // Query actual height from node (more reliable than counter arithmetic
    // since "duplicate" responses don't advance height)
    let new_height_output = call_rpc(&state.config, &instance, "getblockcount", &[])
        .await
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ErrorResponse {
                    error: format!("Failed to get block count after step: {}", e),
                    code: "RPC_ERROR".to_string(),
                }),
            )
        })?;
    let new_height = parse_rpc_block_count_value(&new_height_output, "Shadow fork post-step")
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ErrorResponse {
                    error: e.to_string(),
                    code: "RPC_ERROR".to_string(),
                }),
            )
        })?;
    let blocks_stepped = new_height.saturating_sub(current_height);

    info!(
        "Stepped {} blocks on instance {} (height {} -> {})",
        blocks_stepped, id, current_height, new_height
    );

    Ok(Json(StepBlocksResponse {
        blocks_stepped,
        new_height,
        error: last_error,
    }))
}

/// Reorg: roll back to a height and re-mine blocks with custom tx inclusion/exclusion
///
/// # Limit Validation
///
/// Block size is validated against the template's `sizelimit`. Returns `BLOCK_TOO_LARGE` if exceeded.
///
/// Sigops are validated with the following policy:
/// - **Template transactions**: Exact sigops from `getblocktemplate` are enforced. Returns `TOO_MANY_SIGOPS` if exceeded.
/// - **Added transactions**: Sigops are estimated (1 per input) but **NOT enforced** during validation.
///   If the actual sigops exceed consensus limits, `submitblock` will reject the block.
///   This is acceptable for shadow fork testing where simplicity is prioritized.
async fn reorg_blocks(
    State(state): State<Arc<AppState>>,
    Path(id): Path<Uuid>,
    Json(req): Json<ReorgRequest>,
) -> Result<Json<ReorgResponse>, JsonError> {
    use crate::block_builder::BlockBuilder;

    // Get instance
    let instance = {
        let instances = state.instances.read().await;
        let inst = instances
            .get(&id)
            .ok_or_else(|| json_err(StatusCode::NOT_FOUND, "NOT_FOUND", "instance not found"))?;

        if inst.status != InstanceStatus::Running {
            return Err(json_err(
                StatusCode::BAD_REQUEST,
                "NOT_RUNNING",
                "instance is not running",
            ));
        }
        inst.clone()
    };

    // Get current height
    let current_height: u64 = json_rpc_call(&state.http_client, &instance, "getblockcount", &[])
        .await
        .map_err(|e| json_err(StatusCode::BAD_GATEWAY, "RPC_ERROR", e.message))?
        .as_u64()
        .ok_or_else(|| {
            json_err(
                StatusCode::INTERNAL_SERVER_ERROR,
                "PARSE_ERROR",
                "invalid height",
            )
        })?;

    // Validate to_height
    if req.to_height >= current_height {
        return Err(json_err(
            StatusCode::BAD_REQUEST,
            "INVALID_HEIGHT",
            format!(
                "to_height ({}) must be less than current height ({})",
                req.to_height, current_height
            ),
        ));
    }

    if req.to_height < instance.fork_height {
        return Err(json_err(
            StatusCode::BAD_REQUEST,
            "BELOW_FORK_HEIGHT",
            format!(
                "to_height ({}) must be >= fork_height ({})",
                req.to_height, instance.fork_height
            ),
        ));
    }

    let blocks_to_remine = (current_height - req.to_height) as usize;

    // Collect orphaned block info before invalidation (for tracking dropped txs)
    let mut orphaned_txids: Vec<Vec<String>> = Vec::with_capacity(blocks_to_remine);
    for height in (req.to_height + 1)..=current_height {
        let hash: String = json_rpc_call(
            &state.http_client,
            &instance,
            "getblockhash",
            &[serde_json::json!(height)],
        )
        .await
        .map_err(|e| json_err(StatusCode::BAD_GATEWAY, "RPC_ERROR", e.message))?
        .as_str()
        .ok_or_else(|| {
            json_err(
                StatusCode::INTERNAL_SERVER_ERROR,
                "PARSE_ERROR",
                "invalid hash",
            )
        })?
        .to_string();

        let block: serde_json::Value = json_rpc_call(
            &state.http_client,
            &instance,
            "getblock",
            &[serde_json::json!(hash), serde_json::json!(1)],
        )
        .await
        .map_err(|e| json_err(StatusCode::BAD_GATEWAY, "RPC_ERROR", e.message))?;

        let txids: Vec<String> = block["tx"]
            .as_array()
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(String::from))
                    .skip(1) // Skip coinbase
                    .collect()
            })
            .unwrap_or_default();

        orphaned_txids.push(txids);
    }

    // Invalidate blocks: get hash of block at to_height + 1 and invalidate it
    let invalidate_height = req.to_height + 1;
    let invalidate_hash: String = json_rpc_call(
        &state.http_client,
        &instance,
        "getblockhash",
        &[serde_json::json!(invalidate_height)],
    )
    .await
    .map_err(|e| json_err(StatusCode::BAD_GATEWAY, "RPC_ERROR", e.message))?
    .as_str()
    .ok_or_else(|| {
        json_err(
            StatusCode::INTERNAL_SERVER_ERROR,
            "PARSE_ERROR",
            "invalid hash",
        )
    })?
    .to_string();

    json_rpc_call(
        &state.http_client,
        &instance,
        "invalidateblock",
        &[serde_json::json!(invalidate_hash)],
    )
    .await
    .map_err(|e| {
        json_err(
            StatusCode::BAD_GATEWAY,
            "RPC_ERROR",
            format!("invalidateblock failed: {}", e.message),
        )
    })?;

    info!(
        "Invalidated block {} at height {}, rolled back to height {}",
        invalidate_hash, invalidate_height, req.to_height
    );

    // Get mining scriptPubKey
    let script_pubkey: Vec<u8> = if let Some(ref addr) = req.mining_address {
        // Use validateaddress (works without wallet)
        let info: serde_json::Value = json_rpc_call(
            &state.http_client,
            &instance,
            "validateaddress",
            &[serde_json::json!(addr)],
        )
        .await
        .map_err(|e| json_err(StatusCode::BAD_GATEWAY, "RPC_ERROR", e.message))?;

        if !info["isvalid"].as_bool().unwrap_or(false) {
            return Err(json_err(
                StatusCode::BAD_REQUEST,
                "INVALID_ADDRESS",
                "mining address is not valid",
            ));
        }

        let script_hex = info["scriptPubKey"].as_str().ok_or_else(|| {
            json_err(
                StatusCode::INTERNAL_SERVER_ERROR,
                "PARSE_ERROR",
                "missing scriptPubKey",
            )
        })?;

        hex::decode(script_hex).map_err(|e| {
            json_err(
                StatusCode::INTERNAL_SERVER_ERROR,
                "PARSE_ERROR",
                format!("invalid scriptPubKey hex: {}", e),
            )
        })?
    } else {
        // Generate new address (requires wallet)
        let addr: String = json_rpc_call(&state.http_client, &instance, "getnewaddress", &[])
            .await
            .map_err(|e| {
                json_err(
                    StatusCode::BAD_GATEWAY,
                    "RPC_ERROR",
                    format!("getnewaddress failed: {}", e.message),
                )
            })?
            .as_str()
            .ok_or_else(|| {
                json_err(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "PARSE_ERROR",
                    "invalid address",
                )
            })?
            .to_string();

        let info: serde_json::Value = json_rpc_call(
            &state.http_client,
            &instance,
            "getaddressinfo",
            &[serde_json::json!(addr)],
        )
        .await
        .map_err(|e| json_err(StatusCode::BAD_GATEWAY, "RPC_ERROR", e.message))?;

        let script_hex = info["scriptPubKey"].as_str().ok_or_else(|| {
            json_err(
                StatusCode::INTERNAL_SERVER_ERROR,
                "PARSE_ERROR",
                "missing scriptPubKey",
            )
        })?;

        hex::decode(script_hex).map_err(|e| {
            json_err(
                StatusCode::INTERNAL_SERVER_ERROR,
                "PARSE_ERROR",
                format!("invalid scriptPubKey hex: {}", e),
            )
        })?
    };

    // Build drop set
    let drop_set: std::collections::HashSet<String> = req.drop_txids.iter().cloned().collect();

    // Group added txs by block offset
    let mut add_by_offset: std::collections::HashMap<i32, Vec<&AddTxRequest>> =
        std::collections::HashMap::new();
    for add_req in &req.add_txs {
        add_by_offset
            .entry(add_req.block_offset)
            .or_default()
            .push(add_req);
    }

    // Re-mine blocks
    let mut remined_blocks = Vec::with_capacity(blocks_to_remine);
    let mut all_dropped_txids = Vec::new();
    let mut all_added_txids = Vec::new();

    for block_idx in 0..blocks_to_remine {
        // Get block template
        let template: serde_json::Value = json_rpc_call(
            &state.http_client,
            &instance,
            "getblocktemplate",
            &[serde_json::json!({})],
        )
        .await
        .map_err(|e| {
            json_err(
                StatusCode::BAD_GATEWAY,
                "RPC_ERROR",
                format!("getblocktemplate failed: {}", e.message),
            )
        })?;

        let mut builder = BlockBuilder::from_template(&template).map_err(|e| {
            json_err(
                StatusCode::INTERNAL_SERVER_ERROR,
                "BLOCK_BUILD_ERROR",
                e.to_string(),
            )
        })?;

        builder.set_script_pubkey(script_pubkey.clone());

        // Handle drop_all or selective dropping
        if req.drop_all {
            builder.drop_all_txs();
        } else {
            // Remove dropped txids
            for txid in &drop_set {
                let removed = builder.remove_tx(txid);
                all_dropped_txids.extend(removed);
            }
        }

        // Add new transactions for this block
        if let Some(add_reqs) = add_by_offset.get(&(block_idx as i32)) {
            for add_req in add_reqs {
                let txid = builder
                    .add_tx(&add_req.raw_tx)
                    .map_err(|e| json_err(StatusCode::BAD_REQUEST, "INVALID_TX", e.to_string()))?;
                all_added_txids.push(txid);
            }
        }

        // Validate limits
        if let Err(e) = builder.validate_limits() {
            let code = match &e {
                block_builder::BlockBuilderError::SizeLimitExceeded(_, _) => "BLOCK_TOO_LARGE",
                block_builder::BlockBuilderError::SigopLimitExceeded(_, _) => "TOO_MANY_SIGOPS",
                _ => "BLOCK_LIMIT_EXCEEDED",
            };
            return Err(json_err(StatusCode::BAD_REQUEST, code, e.to_string()));
        }

        // Build and submit block
        let (block_hex, block_hash) = builder.build().map_err(|e| {
            json_err(
                StatusCode::INTERNAL_SERVER_ERROR,
                "BLOCK_BUILD_ERROR",
                e.to_string(),
            )
        })?;

        // Submit block
        let submit_result: serde_json::Value = json_rpc_call(
            &state.http_client,
            &instance,
            "submitblock",
            &[serde_json::json!(block_hex)],
        )
        .await
        .map_err(|e| {
            json_err(
                StatusCode::BAD_GATEWAY,
                "RPC_ERROR",
                format!("submitblock failed: {}", e.message),
            )
        })?;

        // Check result (null means success, string is error)
        if !submit_result.is_null() {
            let err_msg = submit_result.as_str().unwrap_or("unknown error");
            return Err(json_err(
                StatusCode::INTERNAL_SERVER_ERROR,
                "BLOCK_REJECTED",
                format!("submitblock rejected: {}", err_msg),
            ));
        }

        // Verify the block was accepted
        let new_height: u64 = json_rpc_call(&state.http_client, &instance, "getblockcount", &[])
            .await
            .map_err(|e| json_err(StatusCode::BAD_GATEWAY, "RPC_ERROR", e.message))?
            .as_u64()
            .unwrap_or(0);

        let expected_height = req.to_height + 1 + block_idx as u64;
        if new_height != expected_height {
            return Err(json_err(
                StatusCode::INTERNAL_SERVER_ERROR,
                "BLOCK_NOT_ACCEPTED",
                format!("Expected height {} but got {}", expected_height, new_height),
            ));
        }

        // Get tx count from the block we just submitted
        let block_info: serde_json::Value = json_rpc_call(
            &state.http_client,
            &instance,
            "getblock",
            &[serde_json::json!(block_hash.clone()), serde_json::json!(1)],
        )
        .await
        .map_err(|e| json_err(StatusCode::BAD_GATEWAY, "RPC_ERROR", e.message))?;

        let tx_count = block_info["nTx"].as_u64().unwrap_or(0) as usize;

        remined_blocks.push(ReminedBlock {
            height: expected_height,
            hash: block_hash,
            tx_count,
        });

        info!(
            "Re-mined block {} at height {} with {} txs",
            remined_blocks.last().unwrap().hash,
            expected_height,
            tx_count
        );
    }

    // Deduplicate dropped txids
    all_dropped_txids.sort();
    all_dropped_txids.dedup();

    Ok(Json(ReorgResponse {
        rolled_back_blocks: blocks_to_remine as u64,
        remined_blocks,
        dropped_txids: all_dropped_txids,
        added_txids: all_added_txids,
    }))
}

// =============================================================================
// API Key Middleware
// =============================================================================

async fn check_api_key(
    State(state): State<Arc<AppState>>,
    req: Request,
    next: Next,
) -> axum::response::Response {
    if let Some(ref expected_key) = state.config.api_key {
        // Accept API key from header or query parameter
        let from_header = req
            .headers()
            .get("x-api-key")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let from_query = req.uri().query().and_then(|q| {
            q.split('&')
                .find_map(|pair| pair.strip_prefix("api_key="))
                .map(String::from)
        });
        let provided = from_header.as_deref().or(from_query.as_deref());
        if provided != Some(expected_key.as_str()) {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({"error": "invalid api key"})),
            )
                .into_response();
        }
    }
    next.run(req).await
}

// =============================================================================
// RPC Proxy (direct HTTP JSON-RPC to dogecoind instances)
// =============================================================================

/// JSON error response used by rpc_proxy and sentinel_send handlers.
type JsonError = (StatusCode, Json<serde_json::Value>);

fn json_err(status: StatusCode, error: &str, message: impl std::fmt::Display) -> JsonError {
    (
        status,
        Json(json!({"error": error, "message": message.to_string()})),
    )
}

/// Structured error from an RPC call
#[derive(Debug)]
pub struct RpcError {
    pub code: i64,
    pub message: String,
}

impl std::fmt::Display for RpcError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "RPC error {}: {}", self.code, self.message)
    }
}

impl std::error::Error for RpcError {}

/// Send a raw JSON-RPC request directly to a shadow instance's dogecoind.
///
/// Transport-level errors (connection refused, broken pipe, IO errors) are
/// retried up to 3 times with a short backoff. dogecoind sometimes drops idle
/// keep-alive connections without notice, and reqwest can hand back a stale
/// pooled socket on the first try. The retry forces a fresh connection on the
/// next attempt.
async fn send_json_rpc_request(
    client: &reqwest::Client,
    instance: &ShadowInstance,
    body: &serde_json::Value,
) -> Result<reqwest::Response, RpcError> {
    let url = format!(
        "http://{}:{}",
        instance.rpc_host.as_deref().unwrap_or("127.0.0.1"),
        instance.rpc_port
    );
    let mut last_err: Option<reqwest::Error> = None;
    for attempt in 0..3 {
        match client
            .post(&url)
            .basic_auth(&instance.rpc_user, Some(&instance.rpc_password))
            .header(CONTENT_TYPE, "text/plain")
            .json(&body)
            .send()
            .await
        {
            Ok(resp) => return Ok(resp),
            Err(e) => {
                // Only retry transport-level failures (connection/IO), not
                // protocol errors. reqwest's `is_request` covers send-side
                // failures including connection reset.
                let retriable = e.is_connect() || e.is_request() || e.is_timeout();
                if !retriable || attempt == 2 {
                    return Err(RpcError {
                        code: -1,
                        message: format!("HTTP error: {}", e),
                    });
                }
                last_err = Some(e);
                tokio::time::sleep(Duration::from_millis(200 * (attempt + 1) as u64)).await;
            }
        }
    }
    // Unreachable: loop returns on success or final attempt's error.
    Err(RpcError {
        code: -1,
        message: format!(
            "HTTP error: {}",
            last_err
                .map(|e| e.to_string())
                .unwrap_or_else(|| "unknown".into())
        ),
    })
}

/// Make a JSON-RPC call directly via HTTP to a shadow instance's dogecoind.
async fn json_rpc_call(
    client: &reqwest::Client,
    instance: &ShadowInstance,
    method: &str,
    params: &[serde_json::Value],
) -> Result<serde_json::Value, RpcError> {
    let body = json!({
        "jsonrpc": "1.0",
        "id": "proxy",
        "method": method,
        "params": params,
    });
    let resp = send_json_rpc_request(client, instance, &body).await?;

    // Dogecoin Core returns HTTP 500 for JSON-RPC errors (e.g., method not found),
    // so we still parse those. Other non-2xx codes indicate transport-level failures.
    let status = resp.status();
    if !status.is_success() && status != reqwest::StatusCode::INTERNAL_SERVER_ERROR {
        return Err(RpcError {
            code: -(status.as_u16() as i64),
            message: format!("HTTP {}", status),
        });
    }

    let rpc_resp: serde_json::Value = resp.json().await.map_err(|e| RpcError {
        code: -1,
        message: format!("Parse error: {}", e),
    })?;

    if let Some(err) = rpc_resp.get("error").filter(|e| !e.is_null()) {
        return Err(RpcError {
            code: err.get("code").and_then(|c| c.as_i64()).unwrap_or(-1),
            message: err
                .get("message")
                .and_then(|m| m.as_str())
                .unwrap_or("unknown")
                .to_string(),
        });
    }

    Ok(rpc_resp["result"].clone())
}

/// Accept both raw JSON-RPC requests and the legacy `{method, params}` shape.
fn normalize_rpc_proxy_request(body: &[u8]) -> Result<serde_json::Value, String> {
    let mut value: serde_json::Value =
        serde_json::from_slice(body).map_err(|e| format!("invalid JSON body: {}", e))?;

    let obj = value
        .as_object()
        .ok_or_else(|| "JSON-RPC body must be a JSON object".to_string())?;
    let method = obj
        .get("method")
        .and_then(|v| v.as_str())
        .filter(|m| !m.is_empty())
        .ok_or_else(|| "JSON-RPC body must include a string 'method'".to_string())?
        .to_string();

    if obj.contains_key("id") || obj.contains_key("jsonrpc") {
        if let Some(obj) = value.as_object_mut() {
            obj.entry("params".to_string()).or_insert_with(|| json!([]));
        }
        return Ok(value);
    }

    Ok(json!({
        "jsonrpc": "1.0",
        "id": "proxy",
        "method": method,
        "params": match obj.get("params") {
            Some(value) if !value.is_null() => value.clone(),
            _ => json!([]),
        },
    }))
}

async fn rpc_proxy(
    State(state): State<Arc<AppState>>,
    Path(id): Path<Uuid>,
    body: Bytes,
) -> Result<Response, JsonError> {
    let instances = state.instances.read().await;
    let instance = instances
        .get(&id)
        .ok_or_else(|| json_err(StatusCode::NOT_FOUND, "NOT_FOUND", "instance not found"))?;

    if instance.status != InstanceStatus::Running {
        return Err(json_err(
            StatusCode::BAD_REQUEST,
            "NOT_RUNNING",
            "instance is not running",
        ));
    }

    let rpc_body = normalize_rpc_proxy_request(&body)
        .map_err(|e| json_err(StatusCode::BAD_REQUEST, "INVALID_RPC_REQUEST", e))?;
    let upstream = send_json_rpc_request(&state.http_client, instance, &rpc_body)
        .await
        .map_err(|e| {
            (
                StatusCode::BAD_GATEWAY,
                Json(json!({"error": "RPC_ERROR", "message": e.message, "code": e.code})),
            )
        })?;

    let status = upstream.status();
    let content_type = upstream.headers().get(CONTENT_TYPE).cloned();
    let body = upstream.bytes().await.map_err(|e| {
        json_err(
            StatusCode::BAD_GATEWAY,
            "RPC_ERROR",
            format!("failed to read upstream response: {}", e),
        )
    })?;

    if !status.is_success() {
        let content_type = content_type
            .as_ref()
            .and_then(|v| v.to_str().ok())
            .unwrap_or("<missing>");
        warn!(
            instance_id = %id,
            status = %status,
            content_type = %content_type,
            body_len = body.len(),
            "Proxying non-success upstream RPC response"
        );
    }

    // Preserve the upstream status/body so JSON-RPC clients can inspect the raw
    // response envelope or transport failure directly.
    let mut response = (status, body).into_response();
    if let Some(content_type) = content_type {
        response.headers_mut().insert(CONTENT_TYPE, content_type);
    }

    Ok(response)
}

// =============================================================================
// Sentinel Send (spend any UTXO with sentinel signature)
// =============================================================================

/// DER-encoded sentinel signature (r=1, s=1) + SIGHASH_ALL
const SENTINEL_SIG: [u8; 9] = [0x30, 0x06, 0x02, 0x01, 0x01, 0x02, 0x01, 0x01, 0x01];

/// Push data onto script with proper opcodes
fn push_data(script: &mut Vec<u8>, data: &[u8]) {
    let len = data.len();
    if len <= 75 {
        script.push(len as u8);
    } else if len <= 0xff {
        script.push(0x4c); // OP_PUSHDATA1
        script.push(len as u8);
    } else if len <= 0xffff {
        script.push(0x4d); // OP_PUSHDATA2
        script.extend_from_slice(&(len as u16).to_le_bytes());
    } else {
        script.push(0x4e); // OP_PUSHDATA4
        script.extend_from_slice(&(len as u32).to_le_bytes());
    }
    script.extend_from_slice(data);
}

/// Bitcoin varint encoding
fn push_varint(buf: &mut Vec<u8>, n: usize) {
    if n < 0xfd {
        buf.push(n as u8);
    } else if n <= 0xffff {
        buf.push(0xfd);
        buf.extend_from_slice(&(n as u16).to_le_bytes());
    } else if n <= 0xffff_ffff {
        buf.push(0xfe);
        buf.extend_from_slice(&(n as u32).to_le_bytes());
    } else {
        buf.push(0xff);
        buf.extend_from_slice(&(n as u64).to_le_bytes());
    }
}

fn build_p2pkh_script_sig(pubkey: &[u8]) -> Vec<u8> {
    let mut script = Vec::new();
    push_data(&mut script, &SENTINEL_SIG);
    push_data(&mut script, pubkey);
    script
}

fn build_p2pk_script_sig() -> Vec<u8> {
    let mut script = Vec::new();
    push_data(&mut script, &SENTINEL_SIG);
    script
}

fn build_multisig_script_sig(m: usize) -> Vec<u8> {
    let mut script = Vec::new();
    script.push(0x00); // OP_0 (CHECKMULTISIG bug dummy)
    for _ in 0..m {
        push_data(&mut script, &SENTINEL_SIG);
    }
    script
}

fn build_p2sh_p2pkh_script_sig(pubkey: &[u8], redeem_script: &[u8]) -> Vec<u8> {
    let mut script = Vec::new();
    push_data(&mut script, &SENTINEL_SIG);
    push_data(&mut script, pubkey);
    push_data(&mut script, redeem_script);
    script
}

fn build_p2sh_multisig_script_sig(m: usize, redeem_script: &[u8]) -> Vec<u8> {
    let mut script = Vec::new();
    script.push(0x00); // OP_0
    for _ in 0..m {
        push_data(&mut script, &SENTINEL_SIG);
    }
    push_data(&mut script, redeem_script);
    script
}

/// Serialize a single-input, single-output transaction
/// A single transaction output (value + locking script).
struct TxOutput<'a> {
    value_satoshis: i64,
    script_pubkey: &'a [u8],
}

#[allow(dead_code)]
fn serialize_tx(
    txid: &[u8; 32],
    vout: u32,
    script_sig: &[u8],
    value_satoshis: i64,
    script_pubkey: &[u8],
) -> Vec<u8> {
    serialize_tx_multi(
        txid,
        vout,
        script_sig,
        &[TxOutput {
            value_satoshis,
            script_pubkey,
        }],
    )
}

fn serialize_tx_multi(
    txid: &[u8; 32],
    vout: u32,
    script_sig: &[u8],
    outputs: &[TxOutput<'_>],
) -> Vec<u8> {
    let mut tx = Vec::new();
    // Version (1)
    tx.extend_from_slice(&1u32.to_le_bytes());
    // Input count
    tx.push(1);
    // Previous output (txid in internal byte order + vout)
    let mut txid_rev = *txid;
    txid_rev.reverse();
    tx.extend_from_slice(&txid_rev);
    tx.extend_from_slice(&vout.to_le_bytes());
    // Script sig
    push_varint(&mut tx, script_sig.len());
    tx.extend_from_slice(script_sig);
    // Sequence
    tx.extend_from_slice(&0xffff_ffffu32.to_le_bytes());
    // Output count
    push_varint(&mut tx, outputs.len());
    for out in outputs {
        // Value (satoshis)
        tx.extend_from_slice(&out.value_satoshis.to_le_bytes());
        // Script pubkey
        push_varint(&mut tx, out.script_pubkey.len());
        tx.extend_from_slice(out.script_pubkey);
    }
    // Locktime
    tx.extend_from_slice(&0u32.to_le_bytes());
    tx
}

/// Parse JSON number → satoshis using string representation (no f64 rounding).
fn parse_value_to_satoshis(value: &serde_json::Value) -> Result<i64, String> {
    let s = match value {
        serde_json::Value::Number(n) => n.to_string(),
        _ => return Err("value is not a number".into()),
    };
    if s.contains('e') || s.contains('E') {
        return Err(format!("scientific notation not supported: {}", s));
    }
    let (whole_str, frac_str) = match s.split_once('.') {
        Some((w, f)) => (w, f),
        None => (s.as_str(), ""),
    };
    let whole: i64 = whole_str.parse().map_err(|e| format!("{}", e))?;
    let frac_padded = format!("{:0<8}", frac_str);
    let frac: i64 = frac_padded[..8].parse().map_err(|e| format!("{}", e))?;
    Ok(whole * 100_000_000 + if whole < 0 { -frac } else { frac })
}

fn decode_hex_exact<const N: usize>(hex_str: &str) -> Result<[u8; N], String> {
    let bytes = hex::decode(hex_str).map_err(|e| format!("invalid hex: {}", e))?;
    let len = bytes.len();
    bytes
        .try_into()
        .map_err(|_| format!("expected {} bytes, got {}", N, len))
}

fn decode_hex(hex_str: &str) -> Result<Vec<u8>, String> {
    hex::decode(hex_str).map_err(|e| format!("invalid hex: {}", e))
}

fn decode_pubkey(hex_str: &str) -> Result<Vec<u8>, String> {
    let pk = decode_hex(hex_str)?;
    if pk.len() != 33 && pk.len() != 65 {
        return Err("pubkey must be 33 or 65 bytes".into());
    }
    Ok(pk)
}

fn decode_redeem_script(hex_str: &str) -> Result<Vec<u8>, String> {
    let rs = decode_hex(hex_str)?;
    if rs.is_empty() {
        return Err("redeem_script is empty".into());
    }
    Ok(rs)
}

/// Map a validation error string into a JsonError with INVALID_UNLOCK_PARAMS.
fn unlock_err(msg: impl std::fmt::Display) -> JsonError {
    json_err(StatusCode::BAD_REQUEST, "INVALID_UNLOCK_PARAMS", msg)
}

#[derive(Debug, Deserialize)]
pub struct SentinelSendRequest {
    pub txid: String,
    pub vout: u32,
    /// Single destination (ignored when `outputs` is set).
    #[serde(default)]
    pub to_address: String,
    pub amount_sat: Option<i64>,
    #[serde(default = "default_fee_sat")]
    pub fee_sat: i64,
    pub unlock: UnlockParams,
    /// Optional change address. When set, excess value (input − amount − fee) goes here
    /// instead of being burned as fee.
    pub change_address: Option<String>,
    /// Multiple outputs. When set, replaces to_address/amount_sat.
    /// Each entry is {address, amount_sat}. Fee = input − sum(outputs).
    #[serde(default)]
    pub outputs: Vec<SentinelOutput>,
}

#[derive(Debug, Deserialize)]
pub struct SentinelOutput {
    pub address: String,
    pub amount_sat: i64,
}

fn default_fee_sat() -> i64 {
    100_000_000
} // 1 DOGE

#[derive(Debug, Deserialize)]
#[serde(tag = "type")]
pub enum UnlockParams {
    #[serde(rename = "p2pkh")]
    P2PKH { pubkey: String },
    #[serde(rename = "p2pk")]
    P2PK,
    #[serde(rename = "multisig")]
    Multisig { m: usize },
    #[serde(rename = "p2sh-p2pkh")]
    P2SHP2PKH {
        pubkey: String,
        redeem_script: String,
    },
    #[serde(rename = "p2sh-multisig")]
    P2SHMultisig { m: usize, redeem_script: String },
}

#[derive(Debug, Serialize)]
pub struct SentinelSendResponse {
    pub txid: String,
    pub hex: String,
}

async fn sentinel_send(
    State(state): State<Arc<AppState>>,
    Path(id): Path<Uuid>,
    Json(req): Json<SentinelSendRequest>,
) -> Result<Json<SentinelSendResponse>, JsonError> {
    let instances = state.instances.read().await;
    let instance = instances
        .get(&id)
        .ok_or_else(|| json_err(StatusCode::NOT_FOUND, "NOT_FOUND", "instance not found"))?;

    if instance.status != InstanceStatus::Running {
        return Err(json_err(
            StatusCode::BAD_REQUEST,
            "NOT_RUNNING",
            "instance is not running",
        ));
    }

    // Validate txid hex early
    let txid_bytes: [u8; 32] =
        decode_hex_exact(&req.txid).map_err(|e| unlock_err(format!("txid: {}", e)))?;

    // Build scriptSig based on unlock params
    let script_sig = match &req.unlock {
        UnlockParams::P2PKH { pubkey } => {
            let pk = decode_pubkey(pubkey).map_err(unlock_err)?;
            build_p2pkh_script_sig(&pk)
        }
        UnlockParams::P2PK => build_p2pk_script_sig(),
        UnlockParams::Multisig { m } => {
            if *m == 0 {
                return Err(unlock_err("m must be > 0"));
            }
            build_multisig_script_sig(*m)
        }
        UnlockParams::P2SHP2PKH {
            pubkey,
            redeem_script,
        } => {
            let pk = decode_pubkey(pubkey).map_err(unlock_err)?;
            let rs = decode_redeem_script(redeem_script).map_err(unlock_err)?;
            build_p2sh_p2pkh_script_sig(&pk, &rs)
        }
        UnlockParams::P2SHMultisig { m, redeem_script } => {
            if *m == 0 {
                return Err(unlock_err("m must be > 0"));
            }
            let rs = decode_redeem_script(redeem_script).map_err(unlock_err)?;
            build_p2sh_multisig_script_sig(*m, &rs)
        }
    };

    // Look up UTXO
    let gettxout_result = json_rpc_call(
        &state.http_client,
        instance,
        "gettxout",
        &[json!(req.txid), json!(req.vout)],
    )
    .await
    .map_err(|e| json_err(StatusCode::BAD_GATEWAY, "RPC_ERROR", e.message))?;

    if gettxout_result.is_null() {
        return Err(json_err(
            StatusCode::BAD_REQUEST,
            "UTXO_NOT_FOUND",
            "UTXO not found (spent or invalid)",
        ));
    }

    // Parse UTXO value
    let utxo_value_sat = parse_value_to_satoshis(&gettxout_result["value"]).map_err(|e| {
        json_err(
            StatusCode::INTERNAL_SERVER_ERROR,
            "PARSE_ERROR",
            format!("value parse: {}", e),
        )
    })?;

    // Validate fee
    if req.fee_sat < 0 {
        return Err(unlock_err("fee_sat must be >= 0"));
    }

    // Helper: resolve address → scriptPubKey bytes
    async fn resolve_script(
        http: &reqwest::Client,
        inst: &ShadowInstance,
        addr: &str,
    ) -> Result<Vec<u8>, JsonError> {
        let info = json_rpc_call(http, inst, "validateaddress", &[json!(addr)])
            .await
            .map_err(|e| json_err(StatusCode::BAD_GATEWAY, "RPC_ERROR", e.message))?;
        if !info
            .get("isvalid")
            .and_then(|v| v.as_bool())
            .unwrap_or(false)
        {
            return Err(json_err(
                StatusCode::BAD_REQUEST,
                "INVALID_ADDRESS",
                format!("{} is invalid", addr),
            ));
        }
        let hex = info
            .get("scriptPubKey")
            .and_then(|v| v.as_str())
            .ok_or_else(|| {
                json_err(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "PARSE_ERROR",
                    "no scriptPubKey in validateaddress response",
                )
            })?;
        decode_hex(hex).map_err(|e| {
            json_err(
                StatusCode::INTERNAL_SERVER_ERROR,
                "PARSE_ERROR",
                format!("scriptPubKey hex: {}", e),
            )
        })
    }

    // Build outputs — either multi-output mode or single-output mode.
    let output_scripts: Vec<(i64, Vec<u8>)>;
    if !req.outputs.is_empty() {
        // Multi-output mode: each entry specifies {address, amount_sat}.
        let mut pairs = Vec::with_capacity(req.outputs.len());
        let mut total_out: i64 = 0;
        for out in &req.outputs {
            if out.amount_sat <= 0 {
                return Err(json_err(
                    StatusCode::BAD_REQUEST,
                    "INSUFFICIENT_FUNDS",
                    "each output amount_sat must be > 0",
                ));
            }
            let script = resolve_script(&state.http_client, instance, &out.address).await?;
            total_out += out.amount_sat;
            pairs.push((out.amount_sat, script));
        }
        if total_out + req.fee_sat > utxo_value_sat {
            return Err(json_err(
                StatusCode::BAD_REQUEST,
                "INSUFFICIENT_FUNDS",
                format!(
                    "outputs({}) + fee({}) > utxo({})",
                    total_out, req.fee_sat, utxo_value_sat
                ),
            ));
        }
        // Optional change output for multi-output mode
        let change_sat = utxo_value_sat - total_out - req.fee_sat;
        if let Some(change_addr) = &req.change_address {
            if change_sat > 0 {
                let script = resolve_script(&state.http_client, instance, change_addr).await?;
                pairs.push((change_sat, script));
            }
        }
        output_scripts = pairs;
    } else {
        // Single-output mode (original behavior)
        let output_sat = match req.amount_sat {
            Some(amt) if amt <= 0 => {
                return Err(json_err(
                    StatusCode::BAD_REQUEST,
                    "INSUFFICIENT_FUNDS",
                    "amount_sat must be > 0",
                ));
            }
            Some(amt) => amt,
            None => utxo_value_sat - req.fee_sat,
        };
        if output_sat <= 0 || output_sat + req.fee_sat > utxo_value_sat {
            return Err(json_err(
                StatusCode::BAD_REQUEST,
                "INSUFFICIENT_FUNDS",
                format!(
                    "output({}) + fee({}) > utxo({})",
                    output_sat, req.fee_sat, utxo_value_sat
                ),
            ));
        }
        let dest_script = resolve_script(&state.http_client, instance, &req.to_address).await?;
        let mut pairs = vec![(output_sat, dest_script)];

        // Optional change for single-output
        let change_sat = utxo_value_sat - output_sat - req.fee_sat;
        if let Some(change_addr) = &req.change_address {
            if change_sat > 0 {
                let script = resolve_script(&state.http_client, instance, change_addr).await?;
                pairs.push((change_sat, script));
            }
        }
        output_scripts = pairs;
    }

    // Convert to TxOutput references for serialization
    let tx_outputs: Vec<TxOutput<'_>> = output_scripts
        .iter()
        .map(|(value, script)| TxOutput {
            value_satoshis: *value,
            script_pubkey: script,
        })
        .collect();

    // Serialize transaction
    let tx_bytes = serialize_tx_multi(&txid_bytes, req.vout, &script_sig, &tx_outputs);
    let tx_hex = hex::encode(&tx_bytes);

    // Broadcast
    let txid_result = json_rpc_call(
        &state.http_client,
        instance,
        "sendrawtransaction",
        &[json!(tx_hex)],
    )
    .await
    .map_err(|e| json_err(StatusCode::BAD_REQUEST, "TX_REJECTED", e.message))?;

    let txid_str = txid_result.as_str().unwrap_or("").to_string();
    Ok(Json(SentinelSendResponse {
        txid: txid_str,
        hex: tx_hex,
    }))
}

// =============================================================================
// Health Monitor
// =============================================================================

fn is_dogecoind_alive(pid: u32) -> bool {
    let cmdline_path = format!("/proc/{}/cmdline", pid);
    match std::fs::read_to_string(&cmdline_path) {
        Ok(cmdline) => cmdline.contains("dogecoind"),
        Err(_) => false,
    }
}

async fn kubectl_get_json(
    namespace: &str,
    kind: &str,
    name: &str,
) -> anyhow::Result<Option<serde_json::Value>> {
    let output = tokio::time::timeout(Duration::from_secs(10), async {
        let mut cmd = TokioCommand::new("kubectl");
        cmd.args(["-n", namespace, "get", kind, name, "-o", "json"]);
        cmd.stdout(Stdio::piped());
        cmd.stderr(Stdio::piped());
        cmd.kill_on_drop(true);
        cmd.output().await
    })
    .await
    .map_err(|_| anyhow::anyhow!("kubectl get {} {} timed out", kind, name))??;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        if kubectl_stderr_is_not_found(&stderr, name) {
            return Ok(None);
        }
        anyhow::bail!(
            "kubectl get {} {} failed with status {}: {}",
            kind,
            name,
            output.status,
            stderr.trim()
        );
    }

    serde_json::from_slice(&output.stdout)
        .map(Some)
        .map_err(anyhow::Error::from)
}

async fn kubectl_get_cluster_json(
    kind: &str,
    name: &str,
) -> anyhow::Result<Option<serde_json::Value>> {
    let output = tokio::time::timeout(Duration::from_secs(10), async {
        let mut cmd = TokioCommand::new("kubectl");
        cmd.args(["get", kind, name, "-o", "json"]);
        cmd.stdout(Stdio::piped());
        cmd.stderr(Stdio::piped());
        cmd.kill_on_drop(true);
        cmd.output().await
    })
    .await
    .map_err(|_| anyhow::anyhow!("kubectl get {} {} timed out", kind, name))??;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        if kubectl_stderr_is_not_found(&stderr, name) {
            return Ok(None);
        }
        anyhow::bail!(
            "kubectl get {} {} failed with status {}: {}",
            kind,
            name,
            output.status,
            stderr.trim()
        );
    }

    serde_json::from_slice(&output.stdout)
        .map(Some)
        .map_err(anyhow::Error::from)
}

fn kubectl_stderr_is_not_found(stderr: &str, name: &str) -> bool {
    stderr.contains("Error from server (NotFound):")
        && stderr.contains(&format!("\"{}\" not found", name))
}

fn resource_is_deleting(resource: &serde_json::Value) -> bool {
    resource
        .pointer("/metadata/deletionTimestamp")
        .is_some_and(|value| !value.is_null())
}

async fn recoverable_prepared_volume_status(
    instance: &ShadowInstance,
) -> anyhow::Result<Option<InstanceStatus>> {
    let Some(prepared) = &instance.prepared_volume else {
        return Ok(None);
    };

    let service = kubectl_get_json(&prepared.namespace, "service", &prepared.service_name).await?;

    let pod = kubectl_get_json(&prepared.namespace, "pod", &prepared.pod_name).await?;
    let service_live = service
        .as_ref()
        .is_some_and(|svc| !resource_is_deleting(svc));
    let pod_live = pod.as_ref().is_some_and(|pod| !resource_is_deleting(pod));

    if service_live && pod_live {
        let phase = pod
            .as_ref()
            .and_then(|pod| pod.pointer("/status/phase"))
            .and_then(|value| value.as_str())
            .unwrap_or_default();
        match phase {
            "Running" => return Ok(Some(InstanceStatus::Running)),
            "Pending" => return Ok(Some(InstanceStatus::Starting)),
            _ => {}
        }
    }

    let pvc = kubectl_get_json(&prepared.namespace, "pvc", &prepared.pvc_name).await?;
    let pvc_live = pvc.as_ref().is_some_and(|pvc| !resource_is_deleting(pvc));
    let pv_live = if let Some(pv_name) = &prepared.pv_name {
        kubectl_get_cluster_json("pv", pv_name)
            .await?
            .as_ref()
            .is_some_and(|pv| !resource_is_deleting(pv))
    } else {
        false
    };

    if service_live || pod_live || pvc_live || pv_live || prepared.volume_id.is_some() {
        return Ok(Some(InstanceStatus::Failed));
    }

    Ok(None)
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
                        instance.status = InstanceStatus::Stopped;
                    } else {
                        match recoverable_prepared_volume_status(&instance).await {
                            Ok(Some(status)) => {
                                instance.status = status;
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

        let fork_height = parse_conf_value(&conf, "shadowfork")
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0);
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

        let instance = ShadowInstance {
            id,
            name: format!("recovered-{}", &dir_name[..8]),
            backend: InstanceBackend::LocalCopy,
            requested_backend: InstanceBackend::LocalCopy,
            backend_fallback_reason: None,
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
            created_at,
            status: InstanceStatus::Stopped,
        };

        info!(
            "Recovered instance {} (fork_height={}, rpc_port={}, status=Stopped)",
            id, fork_height, rpc_port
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

        match spawn_dogecoind(&state.config, &mut instance, false) {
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
                    if !is_dogecoind_alive(pid) {
                        warn!("Instance {} (pid {}) has died", instance.id, pid);
                        let mut lock = state.instances.write().await;
                        if let Some(inst) = lock.get_mut(&instance.id) {
                            inst.status = InstanceStatus::Failed;
                            inst.pid = None;
                        }
                    }
                }
                InstanceBackend::PreparedVolume => {
                    if should_skip_prepared_volume_health_check(&instance) {
                        continue;
                    }
                    let status = recoverable_prepared_volume_status(&instance).await;
                    let mut lock = state.instances.write().await;
                    let Some(inst) = lock.get_mut(&instance.id) else {
                        continue;
                    };
                    match status {
                        Ok(Some(status)) => {
                            inst.status = status;
                        }
                        Ok(None) => {
                            warn!(
                                "Prepared-volume instance {} no longer has a live pod/service",
                                instance.id
                            );
                            inst.status = InstanceStatus::Failed;
                        }
                        Err(e) => {
                            warn!(
                                "Prepared-volume health check failed for instance {}: {}",
                                instance.id, e
                            );
                            inst.status = InstanceStatus::Failed;
                        }
                    }
                }
            }
        }
    }
}

fn should_skip_prepared_volume_health_check(instance: &ShadowInstance) -> bool {
    instance.backend == InstanceBackend::PreparedVolume
        && instance.status == InstanceStatus::Starting
        && instance.prepared_volume.is_none()
}

// =============================================================================
// Server Setup
// =============================================================================

fn build_router(state: Arc<AppState>) -> Router {
    let api_routes = Router::new()
        .route("/v1/shadowforks", get(list_instances))
        .route("/v1/shadowforks", post(create_instance))
        .route("/v1/shadowforks/gc", post(gc_instances))
        .route("/v1/shadowforks/{id}", get(get_instance))
        .route("/v1/shadowforks/{id}", delete(delete_instance))
        .route("/v1/shadowforks/{id}/mine", post(mine_blocks))
        .route("/v1/shadowforks/{id}/step", post(step_blocks))
        .route("/v1/shadowforks/{id}/reorg", post(reorg_blocks))
        .route("/v1/shadowforks/{id}/rpc", post(rpc_proxy))
        .route("/v1/shadowforks/{id}/start", post(start_instance))
        .route("/v1/shadowforks/{id}/send", post(sentinel_send))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            check_api_key,
        ));

    Router::new()
        .route("/health", get(health))
        .merge(api_routes)
        .with_state(state)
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
            password: std::env::var("TESTNET_RPC_PASS")
                .unwrap_or_else(|_| "shadowfork_testnet_password".to_string()),
        },
        port_range: default_port_range(),
        #[cfg(test)]
        skip_port_bind_for_tests: false,
        #[cfg(test)]
        fail_persist_instance_metadata_for_tests: false,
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
        warm_pool_size: default_warm_pool_size(),
        stale_instance_warning_age_secs: default_stale_instance_warning_age_secs(),
        gc_default_min_age_secs: default_gc_default_min_age_secs(),
        gc_default_limit: default_gc_default_limit(),
        recovery_auto_cleanup_stale: default_recovery_auto_cleanup_stale(),
        api_key: std::env::var("API_KEY").ok(),
        source_datadir: PathBuf::from(
            std::env::var("SOURCE_DATADIR")
                .expect("SOURCE_DATADIR env var required (e.g., /home/user/.dogecoin/testnet3)"),
        ),
        network: default_network(),
    };

    if !matches!(config.network.as_str(), "test" | "main") {
        anyhow::bail!(
            "NETWORK={} is unsupported; Dogecoin shadowfork source chains must be 'test' or 'main'",
            config.network
        );
    }
    if config.instance_backend == InstanceBackend::PreparedVolume
        && config.prepared_volume.image == PREPARED_VOLUME_PLACEHOLDER_IMAGE
    {
        anyhow::bail!(
            "INSTANCE_BACKEND=prepared_volume requires PREPARED_VOLUME_IMAGE or DOGECOIN_IMAGE to point at the reviewed Dogecoin shadowfork runtime image; refusing placeholder {}",
            PREPARED_VOLUME_PLACEHOLDER_IMAGE
        );
    }
    if config.instance_backend == InstanceBackend::PreparedVolume
        && config.prepared_volume.resource_scope.trim().is_empty()
    {
        anyhow::bail!(
            "INSTANCE_BACKEND=prepared_volume requires a non-empty PREPARED_VOLUME_RESOURCE_SCOPE, SHADOWFORK_RESOURCE_SCOPE, or CLUSTER_NAME"
        );
    }

    info!("Shadow Fork Orchestrator starting...");
    info!("  Bind address: {}", config.bind_addr);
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
            "  Prepared-volume: provisioner={} namespace={} resource_scope={} snapshot_id={:?} base_height={:?} image={}",
            config.prepared_volume.provisioner.display(),
            config.prepared_volume.namespace,
            config.prepared_volume.resource_scope,
            config.prepared_volume.snapshot_id,
            config.prepared_volume.base_height,
            config.prepared_volume.image
        );
    }
    info!("  Source height marker: {:?}", config.source_height_marker);
    info!(
        "  Source flush before copy: {} (timeout_s={})",
        config.source_flush_before_copy, config.source_flush_timeout_secs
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

    fn test_config(data_root: PathBuf) -> Config {
        Config {
            bind_addr: default_bind_addr(),
            dogecoind_path: PathBuf::from("/usr/local/bin/dogecoind"),
            dogecoin_cli_path: PathBuf::from("/usr/local/bin/dogecoin-cli"),
            data_root,
            testnet_rpc: RpcConfig {
                host: "127.0.0.1".to_string(),
                port: 44555,
                user: "user".to_string(),
                password: "pass".to_string(),
            },
            port_range: default_port_range(),
            skip_port_bind_for_tests: false,
            fail_persist_instance_metadata_for_tests: false,
            max_instances: default_max_instances(),
            instance_backend: InstanceBackend::LocalCopy,
            max_concurrent_creates: default_max_concurrent_creates(),
            default_use_reflinks: default_use_reflinks(),
            instance_dbcache_mb: default_instance_dbcache_mb(),
            instance_maxmempool_mb: default_instance_maxmempool_mb(),
            instance_rpc_workqueue: default_instance_rpc_workqueue(),
            instance_rpc_threads: default_instance_rpc_threads(),
            prepared_volume: PreparedVolumeConfig::default(),
            source_height_marker: None,
            source_flush_before_copy: default_source_flush_before_copy(),
            source_flush_timeout_secs: default_source_flush_timeout_secs(),
            warm_pool_size: default_warm_pool_size(),
            stale_instance_warning_age_secs: 60,
            gc_default_min_age_secs: 120,
            gc_default_limit: 10,
            recovery_auto_cleanup_stale: false,
            api_key: None,
            source_datadir: PathBuf::from("/tmp/source"),
            network: "test".to_string(),
        }
    }

    fn existing_command(candidates: &[&str]) -> PathBuf {
        candidates
            .iter()
            .map(PathBuf::from)
            .find(|path| path.exists())
            .unwrap_or_else(|| PathBuf::from(candidates[0]))
    }

    fn true_command() -> PathBuf {
        existing_command(&["/usr/bin/true", "/bin/true"])
    }

    fn false_command() -> PathBuf {
        existing_command(&["/usr/bin/false", "/bin/false"])
    }

    fn write_executable(path: &std::path::Path, contents: &str) {
        fs::write(path, contents).expect("write executable");
        let mut permissions = fs::metadata(path).expect("metadata").permissions();
        use std::os::unix::fs::PermissionsExt;
        permissions.set_mode(0o755);
        fs::set_permissions(path, permissions).expect("chmod");
    }

    fn write_fake_dogecoin_cli(path: &std::path::Path, height: u64) {
        write_executable(
            path,
            &format!(
                r#"#!/usr/bin/env bash
set -euo pipefail
method="${{@: -1}}"
case "$method" in
  getblockchaininfo) printf '{{"blocks":{height},"initialblockdownload":false,"chain":"shadowfork"}}\n' ;;
  getblockcount) printf '{height}\n' ;;
  *) printf '{{}}\n' ;;
esac
"#,
                height = height
            ),
        );
    }

    fn write_fake_advancing_dogecoin_cli(path: &std::path::Path, state_dir: &std::path::Path) {
        write_executable(
            path,
            &format!(
                r#"#!/usr/bin/env bash
set -euo pipefail
state_dir="{state_dir}"
shadow_height_file="${{state_dir}}/shadow-height"
mkdir -p "${{state_dir}}"
if [[ ! -e "${{shadow_height_file}}" ]]; then
  printf '200' >"${{shadow_height_file}}"
fi
method=""
params=()
seen_method=0
for arg in "$@"; do
  if [[ "${{seen_method}}" == "0" ]]; then
    if [[ "${{arg}}" == -* ]]; then
      continue
    fi
    method="${{arg}}"
    seen_method=1
  else
    params+=("${{arg}}")
  fi
done
is_shadow=0
for arg in "$@"; do
  if [[ "${{arg}}" == -datadir=* ]]; then
    is_shadow=1
  fi
done
height="$(cat "${{shadow_height_file}}")"
case "${{method}}" in
  getblockchaininfo)
    printf '{{"blocks":%s,"initialblockdownload":false,"chain":"shadowfork"}}\n' "${{height}}"
    ;;
  getblockcount)
    if [[ "${{is_shadow}}" == "1" ]]; then
      printf '%s\n' "${{height}}"
    else
      printf '202\n'
    fi
    ;;
  getblockhash)
    printf 'hash-%s\n' "${{params[0]}}"
    ;;
  getblock)
    printf 'block-%s\n' "${{params[0]#hash-}}"
    ;;
  submitblock)
    block="${{params[0]}}"
    next="${{block#block-}}"
    printf '%s' "${{next}}" >"${{shadow_height_file}}"
    printf '\n'
    ;;
  *)
    printf '{{}}\n'
    ;;
esac
"#,
                state_dir = state_dir.display()
            ),
        );
    }

    fn test_instance(
        id: Uuid,
        name: &str,
        datadir: PathBuf,
        created_at: SystemTime,
    ) -> ShadowInstance {
        ShadowInstance {
            id,
            name: name.to_string(),
            backend: InstanceBackend::LocalCopy,
            requested_backend: InstanceBackend::LocalCopy,
            backend_fallback_reason: None,
            requested_fork_height: Some(123),
            fork_height: 123,
            rpc_port: 18443,
            p2p_port: 18444,
            rpc_host: None,
            datadir,
            rpc_user: "shadow".to_string(),
            rpc_password: "secret".to_string(),
            pid: None,
            prepared_volume: None,
            created_at,
            status: InstanceStatus::Running,
        }
    }

    fn prepared_volume_test_state() -> PreparedVolumeInstanceState {
        PreparedVolumeInstanceState {
            namespace: "default".to_string(),
            service_name: "svc".to_string(),
            pod_name: "pod".to_string(),
            pvc_name: "pvc".to_string(),
            pv_name: Some("pv".to_string()),
            volume_id: Some("vol-123".to_string()),
            availability_zone: Some("us-east-1f".to_string()),
            resource_scope: Some("scope-a".to_string()),
            base_height: Some(200),
        }
    }

    fn arg_value<'a>(args: &'a [String], flag: &str) -> Option<&'a str> {
        args.iter()
            .position(|arg| arg == flag)
            .and_then(|idx| args.get(idx + 1))
            .map(String::as_str)
    }

    #[test]
    fn normalize_rpc_proxy_request_wraps_legacy_shape() {
        let body = br#"{"method":"getblockcount","params":[]}"#;

        let normalized = normalize_rpc_proxy_request(body).expect("legacy request should parse");

        assert_eq!(
            normalized,
            json!({
                "jsonrpc": "1.0",
                "id": "proxy",
                "method": "getblockcount",
                "params": [],
            })
        );
    }

    #[test]
    fn normalize_rpc_proxy_request_preserves_raw_json_rpc_id() {
        let body = br#"{"jsonrpc":"1.0","id":"curltest","method":"getblockcount"}"#;

        let normalized = normalize_rpc_proxy_request(body).expect("raw request should parse");

        assert_eq!(normalized["id"], "curltest");
        assert_eq!(normalized["jsonrpc"], "1.0");
        assert_eq!(normalized["method"], "getblockcount");
        assert_eq!(normalized["params"], json!([]));
    }

    #[test]
    fn normalize_rpc_proxy_request_coerces_legacy_null_params_to_empty_array() {
        let body = br#"{"method":"getblockcount","params":null}"#;

        let normalized = normalize_rpc_proxy_request(body).expect("legacy request should parse");

        assert_eq!(normalized["params"], json!([]));
    }

    #[test]
    fn normalize_rpc_proxy_request_rejects_missing_method() {
        let err = normalize_rpc_proxy_request(br#"{"params":[]}"#)
            .expect_err("request without method should fail");

        assert!(err.contains("method"));
    }

    #[test]
    fn fork_features_can_disable_instant_mining() {
        let disabled = vec!["instant_mining".to_string()];

        let features = ForkFeatures::from_disabled(&disabled).expect("feature should parse");

        assert!(!features.instant_mining);
        assert!(features.defer_chainstate_flush);
        assert!(features.fast_block_index_candidates);
        assert!(features.skip_rewind);
        assert!(features.startup_cut);
    }

    #[test]
    fn fork_features_can_disable_deferred_chainstate_flush() {
        let disabled = vec!["defer_chainstate_flush".to_string()];

        let features = ForkFeatures::from_disabled(&disabled).expect("feature should parse");

        assert!(!features.defer_chainstate_flush);
        assert!(features.instant_mining);
    }

    #[test]
    fn fork_features_can_disable_snapshot() {
        let disabled = vec!["snapshot".to_string()];

        let features = ForkFeatures::from_disabled(&disabled).expect("feature should parse");

        assert!(!features.use_snapshot);
        assert!(features.instant_mining);
        assert!(features.defer_chainstate_flush);
    }

    #[test]
    fn fork_features_can_disable_versionbits_warning_skip() {
        let disabled = vec!["skip_versionbits_warnings".to_string()];

        let features = ForkFeatures::from_disabled(&disabled).expect("feature should parse");

        assert!(!features.skip_versionbits_warnings);
        assert!(features.instant_mining);
        assert!(features.defer_chainstate_flush);
    }

    #[test]
    fn fork_features_can_disable_startup_cut() {
        let disabled = vec!["startup_cut".to_string()];

        let features = ForkFeatures::from_disabled(&disabled).expect("feature should parse");

        assert!(!features.startup_cut);
        assert!(features.instant_mining);
        assert!(features.defer_chainstate_flush);
    }

    #[test]
    fn fork_features_reject_unknown_feature() {
        let disabled = vec!["unknown".to_string()];

        let err = ForkFeatures::from_disabled(&disabled).expect_err("unknown feature should fail");

        assert!(err.contains("snapshot"));
        assert!(err.contains("instant_mining"));
        assert!(err.contains("skip_versionbits_warnings"));
        assert!(err.contains("startup_cut"));
    }

    #[test]
    fn prepared_volume_health_check_skips_in_flight_create_placeholder() {
        let id = Uuid::new_v4();
        let mut instance = test_instance(
            id,
            "starting-prepared",
            PathBuf::from("/tmp/starting-prepared"),
            SystemTime::now(),
        );
        instance.backend = InstanceBackend::PreparedVolume;
        instance.status = InstanceStatus::Starting;
        instance.prepared_volume = None;

        assert!(should_skip_prepared_volume_health_check(&instance));

        instance.prepared_volume = Some(prepared_volume_test_state());
        assert!(!should_skip_prepared_volume_health_check(&instance));

        instance.prepared_volume = None;
        instance.status = InstanceStatus::Running;
        assert!(!should_skip_prepared_volume_health_check(&instance));
    }

    #[test]
    fn setup_error_code_wire_strings_are_stable() {
        let cases = [
            (
                SetupErrorCode::InternalError,
                "INTERNAL_ERROR",
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
            (
                SetupErrorCode::BootstrapFailed,
                "BOOTSTRAP_FAILED",
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
            (
                SetupErrorCode::CleanupFailed,
                "CLEANUP_FAILED",
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
            (
                SetupErrorCode::PreparedCreateUncertain,
                "PREPARED_CREATE_UNCERTAIN",
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
            (
                SetupErrorCode::PreparedBaseAboveRequest,
                "PREPARED_BASE_ABOVE_REQUEST",
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
            (
                SetupErrorCode::PreparedBaseHeightMissing,
                "PREPARED_BASE_HEIGHT_MISSING",
                StatusCode::BAD_REQUEST,
            ),
            (
                SetupErrorCode::RpcTimeout,
                "RPC_TIMEOUT",
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
            (
                SetupErrorCode::RollbackFailed,
                "ROLLBACK_FAILED",
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
            (
                SetupErrorCode::ForkHeightAheadOfBootstrap,
                "FORK_HEIGHT_AHEAD_OF_BOOTSTRAP",
                StatusCode::BAD_REQUEST,
            ),
            (
                SetupErrorCode::SpawnFailed,
                "SPAWN_FAILED",
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
            (
                SetupErrorCode::RestartFailed,
                "RESTART_FAILED",
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
            (
                SetupErrorCode::IbdTimeout,
                "IBD_TIMEOUT",
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
            (
                SetupErrorCode::WrongChainMode,
                "WRONG_CHAIN_MODE",
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
        ];

        for (code, expected, expected_status) in cases {
            assert_eq!(code.as_str(), expected);
            assert_eq!(code.to_string(), expected);
            assert_eq!(code.http_status(), expected_status);
        }
    }

    #[test]
    fn instance_info_marks_stale_instances() {
        let id = Uuid::new_v4();
        let instance = test_instance(
            id,
            "old-fork",
            PathBuf::from("/tmp/old-fork"),
            SystemTime::UNIX_EPOCH,
        );

        let info = InstanceInfo::new(
            &instance,
            Some(60),
            SystemTime::UNIX_EPOCH + Duration::from_secs(61),
        );

        assert!(info.stale);
        assert_eq!(info.age_secs, 61);
        assert!(info
            .warning
            .expect("warning")
            .contains("stale warning threshold"));
    }

    #[tokio::test]
    async fn gc_dry_run_reports_old_candidates_and_exclusions() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state = Arc::new(AppState::new(test_config(tempdir.path().join("instances"))));
        let old_id = Uuid::new_v4();
        let keep_id = Uuid::new_v4();
        let young_id = Uuid::new_v4();
        let warm_id = Uuid::new_v4();
        let now = SystemTime::now();
        {
            let mut instances = state.instances.write().await;
            instances.insert(
                old_id,
                test_instance(
                    old_id,
                    "delete-me",
                    tempdir.path().join("delete-me"),
                    now - Duration::from_secs(300),
                ),
            );
            instances.insert(
                keep_id,
                test_instance(
                    keep_id,
                    "keep-me",
                    tempdir.path().join("keep-me"),
                    now - Duration::from_secs(300),
                ),
            );
            instances.insert(
                young_id,
                test_instance(
                    young_id,
                    "young",
                    tempdir.path().join("young"),
                    now - Duration::from_secs(30),
                ),
            );
            instances.insert(
                warm_id,
                test_instance(
                    warm_id,
                    "__warm-candidate",
                    tempdir.path().join("warm"),
                    now - Duration::from_secs(300),
                ),
            );
        }

        let response = gc_instances(
            State(state.clone()),
            Json(GcInstancesRequest {
                older_than_secs: Some(120),
                limit: None,
                exclude: vec!["keep-me".to_string()],
                dry_run: true,
                confirm: None,
                strict_exclude: true,
            }),
        )
        .await
        .expect("gc dry run")
        .1
         .0;

        assert!(response.dry_run);
        assert_eq!(response.candidates.len(), 1);
        assert_eq!(response.candidates[0].id, old_id);
        assert_eq!(response.skipped.len(), 1);
        assert_eq!(response.skipped[0].instance.id, keep_id);
        assert!(response.deleted.is_empty());
        assert_eq!(state.instances.read().await.len(), 4);
    }

    #[tokio::test]
    async fn gc_delete_removes_old_candidate_and_keeps_excluded() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state = Arc::new(AppState::new(test_config(tempdir.path().join("instances"))));
        let delete_id = Uuid::new_v4();
        let keep_id = Uuid::new_v4();
        let delete_dir = tempdir.path().join("delete-me");
        let keep_dir = tempdir.path().join("keep-me");
        fs::create_dir_all(&delete_dir).expect("delete dir");
        fs::create_dir_all(&keep_dir).expect("keep dir");
        let now = SystemTime::now();
        {
            let mut instances = state.instances.write().await;
            instances.insert(
                delete_id,
                test_instance(
                    delete_id,
                    "delete-me",
                    delete_dir.clone(),
                    now - Duration::from_secs(300),
                ),
            );
            instances.insert(
                keep_id,
                test_instance(
                    keep_id,
                    "keep-me",
                    keep_dir.clone(),
                    now - Duration::from_secs(300),
                ),
            );
        }

        let response = gc_instances(
            State(state.clone()),
            Json(GcInstancesRequest {
                older_than_secs: Some(120),
                limit: None,
                exclude: vec![keep_id.to_string()],
                dry_run: false,
                confirm: Some("apply".to_string()),
                strict_exclude: true,
            }),
        )
        .await
        .expect("gc delete")
        .1
         .0;

        assert!(!response.dry_run);
        assert_eq!(response.deleted.len(), 1);
        assert_eq!(response.deleted[0].id, delete_id);
        assert!(response.failed.is_empty());
        let instances = state.instances.read().await;
        assert!(!instances.contains_key(&delete_id));
        assert!(instances.contains_key(&keep_id));
        drop(instances);
        assert!(!delete_dir.exists());
        assert!(keep_dir.exists());
    }

    #[tokio::test]
    async fn gc_rejects_zero_age_and_zero_limit() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state = Arc::new(AppState::new(test_config(tempdir.path().join("instances"))));

        let zero_age = gc_instances(
            State(state.clone()),
            Json(GcInstancesRequest {
                older_than_secs: Some(0),
                limit: None,
                exclude: vec![],
                dry_run: true,
                confirm: None,
                strict_exclude: true,
            }),
        )
        .await
        .expect_err("zero age should be rejected");
        assert_eq!((zero_age.1).0.code, "INVALID_GC_AGE");

        let zero_limit = gc_instances(
            State(state),
            Json(GcInstancesRequest {
                older_than_secs: Some(120),
                limit: Some(0),
                exclude: vec![],
                dry_run: true,
                confirm: None,
                strict_exclude: true,
            }),
        )
        .await
        .expect_err("zero limit should be rejected");
        assert_eq!((zero_limit.1).0.code, "INVALID_GC_LIMIT");
    }

    #[test]
    fn gc_request_defaults_are_safe_for_empty_json() {
        let req: GcInstancesRequest = serde_json::from_str("{}").expect("gc request");
        assert_eq!(req.older_than_secs, None);
        assert_eq!(req.limit, None);
        assert!(req.exclude.is_empty());
        assert!(req.dry_run);
        assert_eq!(req.confirm, None);
        assert!(req.strict_exclude);
    }

    #[tokio::test]
    async fn gc_apply_requires_confirm_and_rejects_unmatched_excludes() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state = Arc::new(AppState::new(test_config(tempdir.path().join("instances"))));
        let id = Uuid::new_v4();
        state.instances.write().await.insert(
            id,
            test_instance(
                id,
                "delete-me",
                tempdir.path().join("delete-me"),
                SystemTime::now() - Duration::from_secs(300),
            ),
        );

        let missing_confirm = gc_instances(
            State(state.clone()),
            Json(GcInstancesRequest {
                older_than_secs: Some(120),
                limit: None,
                exclude: vec![],
                dry_run: false,
                confirm: None,
                strict_exclude: true,
            }),
        )
        .await
        .expect_err("apply without confirm should be rejected");
        assert_eq!((missing_confirm.1).0.code, "GC_CONFIRM_REQUIRED");

        for bad_confirm in ["APPLY", "apply ", ""] {
            let bad = gc_instances(
                State(state.clone()),
                Json(GcInstancesRequest {
                    older_than_secs: Some(120),
                    limit: None,
                    exclude: vec![],
                    dry_run: false,
                    confirm: Some(bad_confirm.to_string()),
                    strict_exclude: true,
                }),
            )
            .await
            .expect_err("bad confirm should be rejected");
            assert_eq!((bad.1).0.code, "GC_CONFIRM_REQUIRED");
        }

        let unmatched_exclude = gc_instances(
            State(state.clone()),
            Json(GcInstancesRequest {
                older_than_secs: Some(120),
                limit: None,
                exclude: vec!["typo".to_string()],
                dry_run: false,
                confirm: Some("apply".to_string()),
                strict_exclude: true,
            }),
        )
        .await
        .expect_err("unmatched exclude should be rejected in apply mode");
        assert_eq!((unmatched_exclude.1).0.code, "UNMATCHED_GC_EXCLUDE");
        assert!(state.instances.read().await.contains_key(&id));
    }

    #[tokio::test]
    async fn gc_excludes_case_insensitive_uuid_and_skips_starting_instances() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state = Arc::new(AppState::new(test_config(tempdir.path().join("instances"))));
        let excluded_id = Uuid::new_v4();
        let starting_id = Uuid::new_v4();
        let now = SystemTime::now();
        let mut starting = test_instance(
            starting_id,
            "starting",
            tempdir.path().join("starting"),
            now - Duration::from_secs(300),
        );
        starting.status = InstanceStatus::Starting;
        {
            let mut instances = state.instances.write().await;
            instances.insert(
                excluded_id,
                test_instance(
                    excluded_id,
                    "excluded",
                    tempdir.path().join("excluded"),
                    now - Duration::from_secs(300),
                ),
            );
            instances.insert(starting_id, starting);
        }

        let response = gc_instances(
            State(state.clone()),
            Json(GcInstancesRequest {
                older_than_secs: Some(120),
                limit: Some(10),
                exclude: vec![excluded_id.to_string().to_uppercase()],
                dry_run: false,
                confirm: Some("apply".to_string()),
                strict_exclude: true,
            }),
        )
        .await
        .expect("gc")
        .1
         .0;

        assert!(response.candidates.is_empty());
        assert!(response.deleted.is_empty());
        assert_eq!(response.skipped.len(), 2);
        assert!(response
            .skipped
            .iter()
            .any(|skip| skip.instance.id == excluded_id && skip.reason == "excluded"));
        assert!(response
            .skipped
            .iter()
            .any(|skip| skip.instance.id == starting_id
                && skip.reason == "status_starting_not_collectable"));
        let instances = state.instances.read().await;
        assert!(instances.contains_key(&excluded_id));
        assert!(instances.contains_key(&starting_id));
    }

    #[tokio::test]
    async fn gc_name_excludes_are_case_insensitive_and_report_unmatched() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state = Arc::new(AppState::new(test_config(tempdir.path().join("instances"))));
        let keep_id = Uuid::new_v4();
        state.instances.write().await.insert(
            keep_id,
            test_instance(
                keep_id,
                "Keep-Me",
                tempdir.path().join("keep-me"),
                SystemTime::now() - Duration::from_secs(300),
            ),
        );

        let response = gc_instances(
            State(state),
            Json(GcInstancesRequest {
                older_than_secs: Some(120),
                limit: None,
                exclude: vec!["keep-me".to_string(), "missing".to_string()],
                dry_run: true,
                confirm: None,
                strict_exclude: true,
            }),
        )
        .await
        .expect("gc")
        .1
         .0;

        assert!(response.candidates.is_empty());
        assert_eq!(response.skipped.len(), 1);
        assert_eq!(response.unmatched_excludes, vec!["missing".to_string()]);

        let duplicate_state = Arc::new(AppState::new(test_config(
            tempdir.path().join("other-instances"),
        )));
        let duplicate_id = Uuid::new_v4();
        duplicate_state.instances.write().await.insert(
            duplicate_id,
            test_instance(
                duplicate_id,
                "Foo",
                tempdir.path().join("foo"),
                SystemTime::now() - Duration::from_secs(300),
            ),
        );
        let duplicate_response = gc_instances(
            State(duplicate_state),
            Json(GcInstancesRequest {
                older_than_secs: Some(120),
                limit: None,
                exclude: vec!["Foo".to_string(), "foo".to_string()],
                dry_run: true,
                confirm: None,
                strict_exclude: true,
            }),
        )
        .await
        .expect("empty dry run")
        .1
         .0;
        assert!(duplicate_response.unmatched_excludes.is_empty());
        assert_eq!(duplicate_response.skipped.len(), 1);
    }

    #[tokio::test]
    async fn gc_limit_caps_candidates_and_marks_overflow_skipped() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state = Arc::new(AppState::new(test_config(tempdir.path().join("instances"))));
        let now = SystemTime::now();
        {
            let mut instances = state.instances.write().await;
            for idx in 0..3 {
                let id = Uuid::new_v4();
                instances.insert(
                    id,
                    test_instance(
                        id,
                        &format!("old-{idx}"),
                        tempdir.path().join(format!("old-{idx}")),
                        now - Duration::from_secs(300),
                    ),
                );
            }
        }

        let response = gc_instances(
            State(state),
            Json(GcInstancesRequest {
                older_than_secs: Some(120),
                limit: Some(2),
                exclude: vec![],
                dry_run: true,
                confirm: None,
                strict_exclude: true,
            }),
        )
        .await
        .expect("gc")
        .1
         .0;

        assert_eq!(response.limit, 2);
        assert_eq!(response.candidates.len(), 2);
        assert_eq!(response.skipped.len(), 1);
        assert_eq!(response.skipped[0].reason, "limit_reached");
    }

    #[tokio::test]
    async fn gc_dry_run_collects_failed_prepared_retry_instances() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state = Arc::new(AppState::new(test_config(tempdir.path().join("instances"))));
        let id = Uuid::new_v4();
        let mut failed_prepared = test_instance(
            id,
            "failed-prepared",
            tempdir.path().join("failed-prepared"),
            SystemTime::now() - Duration::from_secs(300),
        );
        failed_prepared.backend = InstanceBackend::PreparedVolume;
        failed_prepared.status = InstanceStatus::Failed;
        failed_prepared.prepared_volume = Some(prepared_volume_test_state());
        state.instances.write().await.insert(id, failed_prepared);

        let response = gc_instances(
            State(state),
            Json(GcInstancesRequest {
                older_than_secs: Some(120),
                limit: None,
                exclude: vec![],
                dry_run: true,
                confirm: None,
                strict_exclude: true,
            }),
        )
        .await
        .expect("gc dry run")
        .1
         .0;

        assert_eq!(response.candidates.len(), 1);
        assert_eq!(response.candidates[0].id, id);
        assert_eq!(response.candidates[0].status, InstanceStatus::Failed);
    }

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
        let rpc_port = instance.rpc_port;
        let p2p_port = instance.p2p_port;
        {
            let mut ports = state.allocated_ports.write().await;
            ports.insert(rpc_port);
            ports.insert(p2p_port);
        }
        state.instances.write().await.insert(id, instance);

        let err = delete_instance_inner(&state, id)
            .await
            .expect_err("cleanup failure should be returned");
        assert_eq!(err.1.code, "CLEANUP_FAILED");
        let tracked = state
            .instances
            .read()
            .await
            .get(&id)
            .expect("failed delete should keep retry instance")
            .clone();
        assert_eq!(tracked.status, InstanceStatus::Failed);
        let ports = state.allocated_ports.read().await;
        assert!(ports.contains(&rpc_port));
        assert!(ports.contains(&p2p_port));
    }

    #[tokio::test]
    async fn delete_prepared_volume_success_releases_ports_and_removes_metadata() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.prepared_volume.provisioner = true_command();
        let state = Arc::new(AppState::new(config));
        let id = Uuid::new_v4();
        let datadir = tempdir.path().join("prepared");
        fs::create_dir_all(&datadir).expect("datadir");
        fs::write(datadir.join("instance.json"), "{}").expect("metadata");
        let mut instance = test_instance(id, "prepared", datadir.clone(), SystemTime::now());
        instance.backend = InstanceBackend::PreparedVolume;
        instance.prepared_volume = Some(prepared_volume_test_state());
        let rpc_port = instance.rpc_port;
        let p2p_port = instance.p2p_port;
        {
            let mut ports = state.allocated_ports.write().await;
            ports.insert(rpc_port);
            ports.insert(p2p_port);
        }
        state.instances.write().await.insert(id, instance);

        let deleted = delete_instance_inner(&state, id)
            .await
            .expect("prepared delete should succeed");

        assert_eq!(deleted.id, id);
        assert!(!state.instances.read().await.contains_key(&id));
        assert!(!datadir.exists());
        let ports = state.allocated_ports.read().await;
        assert!(!ports.contains(&rpc_port));
        assert!(!ports.contains(&p2p_port));
    }

    #[tokio::test]
    async fn delete_prepared_volume_without_saved_state_still_runs_cleanup() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.prepared_volume.provisioner = PathBuf::from("/bin/false");
        config.prepared_volume.namespace = "shadowfork".to_string();
        config.prepared_volume.resource_scope = "scope-a".to_string();
        let state = Arc::new(AppState::new(config));
        let id = Uuid::new_v4();
        let mut instance = test_instance(
            id,
            "prepared",
            tempdir.path().join("prepared"),
            SystemTime::now(),
        );
        instance.backend = InstanceBackend::PreparedVolume;
        let rpc_port = instance.rpc_port;
        let p2p_port = instance.p2p_port;
        {
            let mut ports = state.allocated_ports.write().await;
            ports.insert(rpc_port);
            ports.insert(p2p_port);
        }
        state.instances.write().await.insert(id, instance);

        let err = delete_instance_inner(&state, id)
            .await
            .expect_err("fallback cleanup failure should be returned");
        assert_eq!(err.1.code, "CLEANUP_FAILED");
        let tracked = state
            .instances
            .read()
            .await
            .get(&id)
            .expect("failed delete should keep retry instance")
            .clone();
        assert_eq!(tracked.status, InstanceStatus::Failed);
        let ports = state.allocated_ports.read().await;
        assert!(ports.contains(&rpc_port));
        assert!(ports.contains(&p2p_port));
    }

    #[tokio::test]
    async fn wait_for_rpc_fails_fast_when_instance_datadir_is_gone() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let config = test_config(tempdir.path().join("instances"));
        let id = Uuid::new_v4();
        let instance = test_instance(
            id,
            "missing-datadir",
            tempdir.path().join("missing-datadir"),
            SystemTime::now(),
        );
        std::fs::create_dir_all(&instance.datadir).expect("datadir");
        let datadir = instance.datadir.clone();
        let remover = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(25)).await;
            std::fs::remove_dir_all(datadir).expect("remove datadir");
        });

        let err = wait_for_rpc(&config, &instance, Duration::from_secs(30))
            .await
            .expect_err("datadir removed during wait should fail");
        remover.await.expect("remover task");
        assert!(err
            .to_string()
            .contains("disappeared while waiting for RPC"));
    }

    #[test]
    fn cleanup_instance_removes_datadir_clears_pid_and_ignores_missing_dir() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let datadir = tempdir.path().join("instance");
        std::fs::create_dir_all(&datadir).expect("datadir");
        std::fs::write(datadir.join("marker"), b"data").expect("marker");
        let mut child = Command::new("sleep").arg("60").spawn().expect("sleep");
        let mut instance = test_instance(
            Uuid::new_v4(),
            "cleanup",
            datadir.clone(),
            SystemTime::now(),
        );
        instance.pid = Some(child.id());

        cleanup_instance(&mut instance);

        assert_eq!(instance.pid, None);
        assert!(!datadir.exists());
        let _ = child.kill();
        let _ = child.wait();

        let missing = tempdir.path().join("missing");
        instance.datadir = missing.clone();
        cleanup_instance(&mut instance);
        assert!(!missing.exists());
    }

    #[test]
    fn prepared_volume_delete_args_preserve_scope_and_support_legacy_unscoped() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let mut config = test_config(tempdir.path().join("instances"));
        config.prepared_volume.availability_zone = Some("us-east-1f".to_string());
        let id = Uuid::new_v4();
        let mut instance = test_instance(
            id,
            "prepared",
            PathBuf::from("/tmp/prepared"),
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

        let scoped_args = prepared_volume_delete_args(&config, &instance).expect("delete args");
        assert_eq!(arg_value(&scoped_args, "--resource-scope"), Some("scope-a"));
        assert_eq!(
            arg_value(&scoped_args, "--availability-zone"),
            Some("us-east-1f")
        );
        assert!(!scoped_args
            .iter()
            .any(|arg| arg == "--legacy-unscoped-volume"));

        instance
            .prepared_volume
            .as_mut()
            .expect("prepared")
            .resource_scope = None;
        instance
            .prepared_volume
            .as_mut()
            .expect("prepared")
            .availability_zone = None;
        let legacy_args = prepared_volume_delete_args(&config, &instance).expect("delete args");
        assert_eq!(arg_value(&legacy_args, "--resource-scope"), None);
        assert_eq!(
            arg_value(&legacy_args, "--availability-zone"),
            Some("us-east-1f")
        );
        assert!(legacy_args
            .iter()
            .any(|arg| arg == "--legacy-unscoped-volume"));
    }

    #[test]
    fn prepared_volume_delete_args_fallback_to_instance_id_when_state_missing() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let mut config = test_config(tempdir.path().join("instances"));
        config.prepared_volume.namespace = "shadowfork".to_string();
        config.prepared_volume.resource_scope = "scope-a".to_string();
        config.prepared_volume.availability_zone = Some("us-east-1f".to_string());
        let id = Uuid::new_v4();
        let mut instance = test_instance(
            id,
            "prepared",
            PathBuf::from("/tmp/prepared"),
            SystemTime::now(),
        );
        instance.backend = InstanceBackend::PreparedVolume;

        let args = prepared_volume_delete_args(&config, &instance).expect("delete args");
        let id_string = id.to_string();
        assert_eq!(arg_value(&args, "--namespace"), Some("shadowfork"));
        assert_eq!(arg_value(&args, "--instance-id"), Some(id_string.as_str()));
        assert_eq!(arg_value(&args, "--resource-scope"), Some("scope-a"));
        assert_eq!(arg_value(&args, "--availability-zone"), Some("us-east-1f"));
        assert_eq!(arg_value(&args, "--service-name"), None);
        assert_eq!(arg_value(&args, "--pod-name"), None);
        assert_eq!(arg_value(&args, "--pvc-name"), None);
        assert_eq!(arg_value(&args, "--pv-name"), None);
        assert_eq!(arg_value(&args, "--volume-id"), None);
        assert!(!args.iter().any(|arg| arg == "--legacy-unscoped-volume"));
    }

    #[test]
    fn parse_partial_prepared_volume_state_from_provisioner_error() {
        let err = anyhow::anyhow!(
            "provisioner failed with status exit status: 1: create failed\nPARTIAL_STATE_JSON={}",
            serde_json::json!({
                "namespace": "default",
                "service_name": "svc",
                "pod_name": "pod",
                "pvc_name": "pvc",
                "pv_name": "pv",
                "volume_id": "vol-123",
                "availability_zone": "us-east-1f",
                "resource_scope": "scope-a",
                "rpc_host": "svc.default.svc.cluster.local"
            })
        );

        let state = parse_partial_prepared_volume_state(&err).expect("partial state");
        assert_eq!(state.namespace, "default");
        assert_eq!(state.service_name, "svc");
        assert_eq!(state.volume_id.as_deref(), Some("vol-123"));
        assert_eq!(state.resource_scope.as_deref(), Some("scope-a"));
    }

    #[test]
    fn parse_prepared_volume_block_count_reports_non_numeric_value() {
        assert_eq!(parse_prepared_volume_block_count("123\n").unwrap(), 123);

        let err = parse_prepared_volume_block_count("not-a-height\n")
            .expect_err("non-numeric height should fail");
        assert_eq!(err.code, SetupErrorCode::BootstrapFailed);
        assert!(err
            .message
            .contains("getblockcount returned non-numeric value \"not-a-height\""));
    }

    #[test]
    fn prepared_volume_fallback_state_matches_provisioner_names() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let mut config = test_config(tempdir.path().join("instances"));
        config.prepared_volume.namespace = "shadowfork".to_string();
        config.prepared_volume.resource_scope = "scope-a".to_string();
        let id = Uuid::parse_str("12345678-90ab-cdef-1234-567890abcdef").expect("uuid");
        let instance = test_instance(
            id,
            "My Fork__Name!! With A Very Long Tail",
            PathBuf::from("/tmp/prepared"),
            SystemTime::now(),
        );

        let fallback = prepared_volume_fallback_state(&config, &instance, "us-east-1f");

        assert_eq!(fallback.namespace, "shadowfork");
        assert_eq!(
            fallback.service_name,
            "sf-12345678-my-fork-name-with-a-very-lon-svc"
        );
        assert_eq!(
            fallback.pod_name,
            "sf-12345678-my-fork-name-with-a-very-lon-pod"
        );
        assert_eq!(fallback.resource_scope.as_deref(), Some("scope-a"));
        assert_eq!(fallback.availability_zone.as_deref(), Some("us-east-1f"));
        assert_eq!(fallback.volume_id, None);
    }

    #[test]
    fn uncertain_prepared_create_requires_delayed_retry_metadata() {
        let id = Uuid::new_v4();
        let mut instance = test_instance(
            id,
            "prepared",
            PathBuf::from("/tmp/prepared"),
            SystemTime::now(),
        );
        instance.backend = InstanceBackend::PreparedVolume;

        assert!(!should_keep_prepared_volume_after_cleanup_success(
            SetupErrorCode::PreparedCreateUncertain,
            &instance
        ));

        instance.prepared_volume = Some(PreparedVolumeInstanceState {
            namespace: "default".to_string(),
            service_name: "svc".to_string(),
            pod_name: "pod".to_string(),
            pvc_name: "pvc".to_string(),
            pv_name: Some("pv".to_string()),
            volume_id: None,
            availability_zone: Some("us-east-1f".to_string()),
            resource_scope: Some("scope-a".to_string()),
            base_height: None,
        });

        assert!(should_keep_prepared_volume_after_cleanup_success(
            SetupErrorCode::PreparedCreateUncertain,
            &instance
        ));
        assert!(!should_keep_prepared_volume_after_cleanup_success(
            SetupErrorCode::BootstrapFailed,
            &instance
        ));
    }

    #[tokio::test]
    async fn prepared_volume_parse_failure_records_fallback_cleanup_state() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let provisioner = tempdir.path().join("invalid-json-provisioner.sh");
        fs::write(&provisioner, "#!/usr/bin/env bash\nprintf 'not-json\\n'\n")
            .expect("write provisioner");
        let mut permissions = fs::metadata(&provisioner).expect("metadata").permissions();
        use std::os::unix::fs::PermissionsExt;
        permissions.set_mode(0o755);
        fs::set_permissions(&provisioner, permissions).expect("chmod");

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.prepared_volume.provisioner = provisioner;
        config.prepared_volume.namespace = "shadowfork".to_string();
        config.prepared_volume.resource_scope = "scope-a".to_string();
        config.prepared_volume.snapshot_id = Some("snap-123".to_string());
        config.prepared_volume.availability_zone = Some("us-east-1f".to_string());
        config.prepared_volume.image = "dogecoin:test".to_string();

        let id = Uuid::parse_str("12345678-90ab-cdef-1234-567890abcdef").expect("uuid");
        let mut instance = test_instance(
            id,
            "parse failure",
            tempdir.path().join("instances").join(id.to_string()),
            SystemTime::now(),
        );
        instance.backend = InstanceBackend::PreparedVolume;
        instance.status = InstanceStatus::Starting;

        let err = setup_instance_prepared_volume(
            &config,
            &mut instance,
            &tempdir.path().join("instances").join(id.to_string()),
            ForkHeightMode::Requested,
            ForkFeatures::default(),
        )
        .await
        .expect_err("invalid provisioner JSON should fail");

        assert_eq!(err.code, SetupErrorCode::BootstrapFailed);
        let prepared = instance.prepared_volume.as_ref().expect("fallback state");
        assert_eq!(prepared.namespace, "shadowfork");
        assert_eq!(prepared.service_name, "sf-12345678-parse-failure-svc");
        assert_eq!(prepared.pvc_name, "sf-12345678-parse-failure-pvc");
        assert_eq!(prepared.volume_id, None);
        assert_eq!(prepared.resource_scope.as_deref(), Some("scope-a"));
        assert_eq!(prepared.availability_zone.as_deref(), Some("us-east-1f"));
    }

    #[tokio::test]
    async fn prepared_volume_height_mismatch_cleans_created_resources() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let cleanup_marker = tempdir.path().join("cleanup-ran");
        let provisioner = tempdir.path().join("height-mismatch-provisioner.sh");
        write_executable(
            &provisioner,
            &format!(
                r#"#!/usr/bin/env bash
set -euo pipefail
if [[ "${{1:-}}" == "create" ]]; then
  printf '%s\n' '{{"namespace":"shadowfork","service_name":"svc","pod_name":"pod","pvc_name":"pvc","pv_name":"pv","volume_id":"vol-test","availability_zone":"us-east-1f","resource_scope":"scope-a","rpc_host":"svc.shadowfork.svc.cluster.local","base_height":200}}'
  exit 0
elif [[ "${{1:-}}" == "delete" ]]; then
  touch "{cleanup_marker}"
  exit 0
else
  exit 64
fi
"#,
                cleanup_marker = cleanup_marker.display()
            ),
        );
        let fake_cli = tempdir.path().join("dogecoin-cli");
        write_executable(
            &fake_cli,
            r#"#!/usr/bin/env bash
set -euo pipefail
method="${@: -1}"
case "$method" in
  getblockchaininfo) printf '{"blocks":201}\n' ;;
  getblockcount) printf '201\n' ;;
  *) printf '{}\n' ;;
esac
"#,
        );

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.dogecoin_cli_path = fake_cli;
        config.prepared_volume.provisioner = provisioner;
        config.prepared_volume.namespace = "shadowfork".to_string();
        config.prepared_volume.resource_scope = "scope-a".to_string();
        config.prepared_volume.snapshot_id = Some("snap-123".to_string());
        config.prepared_volume.availability_zone = Some("us-east-1f".to_string());
        config.prepared_volume.image = "dogecoin:test".to_string();

        let id = Uuid::new_v4();
        let datadir = tempdir.path().join("prepared-height-mismatch");
        let mut instance = test_instance(id, "height-mismatch", datadir.clone(), SystemTime::now());
        instance.backend = InstanceBackend::PreparedVolume;
        instance.requested_backend = InstanceBackend::PreparedVolume;
        instance.requested_fork_height = Some(200);
        instance.fork_height = 200;

        let err = setup_instance_prepared_volume(
            &config,
            &mut instance,
            &datadir,
            ForkHeightMode::Requested,
            ForkFeatures::default(),
        )
        .await
        .expect_err("height mismatch should fail");

        assert_eq!(err.code, SetupErrorCode::RollbackFailed);
        assert!(cleanup_marker.exists());
    }

    #[tokio::test]
    async fn prepared_volume_base_above_requested_height_clamps_to_prepared_base() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let provisioner = tempdir.path().join("newer-base-provisioner.sh");
        fs::write(
            &provisioner,
            r#"#!/usr/bin/env bash
set -euo pipefail
if [[ "${1:-}" == "create" ]]; then
  printf '{"namespace":"shadowfork","service_name":"svc","pod_name":"pod","pvc_name":"pvc","pv_name":"pv","volume_id":"vol-123","availability_zone":"us-east-1f","resource_scope":"scope-a","rpc_host":"svc.default.svc.cluster.local","base_height":200}\n'
elif [[ "${1:-}" == "delete" ]]; then
  exit 0
else
  exit 64
fi
"#,
        )
        .expect("write provisioner");
        let mut permissions = fs::metadata(&provisioner).expect("metadata").permissions();
        use std::os::unix::fs::PermissionsExt;
        permissions.set_mode(0o755);
        fs::set_permissions(&provisioner, permissions).expect("chmod");

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        let fake_cli = tempdir.path().join("dogecoin-cli");
        write_fake_dogecoin_cli(&fake_cli, 200);
        config.dogecoin_cli_path = fake_cli;
        config.prepared_volume.provisioner = provisioner;
        config.prepared_volume.namespace = "shadowfork".to_string();
        config.prepared_volume.resource_scope = "scope-a".to_string();
        config.prepared_volume.snapshot_id = Some("snap-123".to_string());
        config.prepared_volume.availability_zone = Some("us-east-1f".to_string());
        config.prepared_volume.image = "dogecoin:test".to_string();

        let id = Uuid::parse_str("22345678-90ab-cdef-1234-567890abcdef").expect("uuid");
        let mut instance = test_instance(
            id,
            "older-request",
            tempdir.path().join("instances").join(id.to_string()),
            SystemTime::now(),
        );
        instance.backend = InstanceBackend::PreparedVolume;
        instance.requested_fork_height = Some(100);
        instance.fork_height = 100;
        instance.status = InstanceStatus::Starting;

        let height = setup_instance_prepared_volume(
            &config,
            &mut instance,
            &tempdir.path().join("instances").join(id.to_string()),
            ForkHeightMode::Requested,
            ForkFeatures::default(),
        )
        .await
        .expect("newer prepared base should clamp requested height to prepared base");

        assert_eq!(height, 200);
        assert_eq!(instance.fork_height, 200);
        let prepared = instance.prepared_volume.as_ref().expect("prepared state");
        assert_eq!(prepared.base_height, Some(200));
        assert_eq!(prepared.volume_id.as_deref(), Some("vol-123"));
    }

    #[tokio::test]
    async fn prepared_volume_base_below_requested_height_imports_forward() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let provisioner = tempdir.path().join("older-base-provisioner.sh");
        fs::write(
            &provisioner,
            r#"#!/usr/bin/env bash
set -euo pipefail
if [[ "${1:-}" == "create" ]]; then
  printf '{"namespace":"shadowfork","service_name":"svc","pod_name":"pod","pvc_name":"pvc","pv_name":"pv","volume_id":"vol-123","availability_zone":"us-east-1f","resource_scope":"scope-a","rpc_host":"svc.default.svc.cluster.local","base_height":200}\n'
elif [[ "${1:-}" == "delete" ]]; then
  exit 0
else
  exit 64
fi
"#,
        )
        .expect("write provisioner");
        let mut permissions = fs::metadata(&provisioner).expect("metadata").permissions();
        use std::os::unix::fs::PermissionsExt;
        permissions.set_mode(0o755);
        fs::set_permissions(&provisioner, permissions).expect("chmod");

        let fake_cli = tempdir.path().join("dogecoin-cli");
        let fake_state = tempdir.path().join("fake-cli-state");
        write_fake_advancing_dogecoin_cli(&fake_cli, &fake_state);

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.dogecoin_cli_path = fake_cli;
        config.prepared_volume.provisioner = provisioner;
        config.prepared_volume.namespace = "shadowfork".to_string();
        config.prepared_volume.resource_scope = "scope-a".to_string();
        config.prepared_volume.snapshot_id = Some("snap-123".to_string());
        config.prepared_volume.availability_zone = Some("us-east-1f".to_string());
        config.prepared_volume.image = "dogecoin:test".to_string();

        let id = Uuid::parse_str("24345678-90ab-cdef-1234-567890abcdef").expect("uuid");
        let datadir = tempdir.path().join("instances").join(id.to_string());
        let mut instance = test_instance(id, "newer-request", datadir.clone(), SystemTime::now());
        instance.backend = InstanceBackend::PreparedVolume;
        instance.requested_fork_height = Some(202);
        instance.fork_height = 202;
        instance.status = InstanceStatus::Starting;

        let height = setup_instance_prepared_volume(
            &config,
            &mut instance,
            &datadir,
            ForkHeightMode::Requested,
            ForkFeatures::default(),
        )
        .await
        .expect("prepared base should import source blocks forward");

        assert_eq!(height, 202);
        assert_eq!(instance.fork_height, 202);
        assert_eq!(
            fs::read_to_string(fake_state.join("shadow-height"))
                .expect("shadow height")
                .trim(),
            "202"
        );
    }

    #[tokio::test]
    async fn prepared_volume_create_writes_local_datadir_before_rpc_wait() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let marker = tempdir.path().join("provisioner-marker");
        let provisioner = tempdir.path().join("newer-base-provisioner.sh");
        fs::write(
            &provisioner,
            r#"#!/usr/bin/env bash
set -euo pipefail
marker="$(cd "$(dirname "$0")" && pwd)/provisioner-marker"
if [[ "${1:-}" == "create" ]]; then
  printf 'ok\n' > "$marker"
  printf '{"namespace":"shadowfork","service_name":"svc","pod_name":"pod","pvc_name":"pvc","pv_name":"pv","volume_id":"vol-123","availability_zone":"us-east-1f","resource_scope":"scope-a","rpc_host":"svc.default.svc.cluster.local","base_height":200}\n'
elif [[ "${1:-}" == "delete" ]]; then
  exit 0
else
  exit 64
fi
"#,
        )
        .expect("write provisioner");
        let mut permissions = fs::metadata(&provisioner).expect("metadata").permissions();
        use std::os::unix::fs::PermissionsExt;
        permissions.set_mode(0o755);
        fs::set_permissions(&provisioner, permissions).expect("chmod");

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        let fake_cli = tempdir.path().join("dogecoin-cli");
        write_fake_dogecoin_cli(&fake_cli, 200);
        config.dogecoin_cli_path = fake_cli;
        config.prepared_volume.provisioner = provisioner;
        config.prepared_volume.namespace = "shadowfork".to_string();
        config.prepared_volume.resource_scope = "scope-a".to_string();
        config.prepared_volume.snapshot_id = Some("snap-123".to_string());
        config.prepared_volume.availability_zone = Some("us-east-1f".to_string());
        config.prepared_volume.image = "dogecoin:test".to_string();

        let id = Uuid::parse_str("32345678-90ab-cdef-1234-567890abcdef").expect("uuid");
        let datadir = tempdir.path().join("instances").join(id.to_string());
        let mut instance = test_instance(id, "datadir", datadir.clone(), SystemTime::now());
        instance.backend = InstanceBackend::PreparedVolume;
        instance.requested_fork_height = Some(100);
        instance.fork_height = 100;
        instance.status = InstanceStatus::Starting;

        let height = setup_instance_prepared_volume(
            &config,
            &mut instance,
            &datadir,
            ForkHeightMode::Requested,
            ForkFeatures::default(),
        )
        .await
        .expect("newer prepared base should clamp and keep local datadir");

        assert_eq!(height, 200);
        assert!(marker.exists());
        assert!(datadir.join("dogecoin.conf").exists());
        let conf = fs::read_to_string(datadir.join("dogecoin.conf")).expect("conf");
        assert!(conf.contains("shadowfork=200"));
    }

    #[tokio::test]
    async fn delete_local_copy_reinserts_instance_on_datadir_cleanup_failure() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state = Arc::new(AppState::new(test_config(tempdir.path().join("instances"))));
        let id = Uuid::new_v4();
        let datadir_file = tempdir.path().join("not-a-directory");
        fs::write(&datadir_file, "not a dir").expect("file");
        let instance = test_instance(id, "local", datadir_file.clone(), SystemTime::now());
        let rpc_port = instance.rpc_port;
        let p2p_port = instance.p2p_port;
        state.instances.write().await.insert(id, instance);
        {
            let mut ports = state.allocated_ports.write().await;
            ports.insert(rpc_port);
            ports.insert(p2p_port);
        }

        let err = delete_instance_inner(&state, id)
            .await
            .expect_err("datadir cleanup failure should be returned");
        assert_eq!(err.1.code, "CLEANUP_FAILED");
        let tracked = state
            .instances
            .read()
            .await
            .get(&id)
            .expect("failed delete should keep retry instance")
            .clone();
        assert_eq!(tracked.status, InstanceStatus::Failed);
        let ports = state.allocated_ports.read().await;
        assert!(ports.contains(&rpc_port));
        assert!(ports.contains(&p2p_port));
        assert!(datadir_file.exists());
    }

    #[tokio::test]
    async fn gc_apply_reports_mixed_partial_failure() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let mut config = test_config(tempdir.path().join("instances"));
        config.prepared_volume.provisioner = PathBuf::from("/bin/false");
        let state = Arc::new(AppState::new(config));
        let local_id = Uuid::new_v4();
        let prepared_id = Uuid::new_v4();
        let local_dir = tempdir.path().join("local");
        fs::create_dir_all(&local_dir).expect("local dir");
        let now = SystemTime::now() - Duration::from_secs(300);
        let mut prepared = test_instance(
            prepared_id,
            "prepared",
            tempdir.path().join("prepared"),
            now,
        );
        prepared.backend = InstanceBackend::PreparedVolume;
        prepared.prepared_volume = Some(PreparedVolumeInstanceState {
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
        {
            let mut instances = state.instances.write().await;
            instances.insert(
                local_id,
                test_instance(local_id, "local", local_dir.clone(), now),
            );
            instances.insert(prepared_id, prepared);
        }

        let dry_run = gc_instances(
            State(state.clone()),
            Json(GcInstancesRequest {
                older_than_secs: Some(120),
                limit: None,
                exclude: vec![],
                dry_run: true,
                confirm: None,
                strict_exclude: true,
            }),
        )
        .await
        .expect("dry run")
        .1
         .0;
        assert_eq!(dry_run.candidates.len(), 2);

        let (status, Json(apply)) = gc_instances(
            State(state.clone()),
            Json(GcInstancesRequest {
                older_than_secs: Some(120),
                limit: None,
                exclude: vec![],
                dry_run: false,
                confirm: Some("apply".to_string()),
                strict_exclude: true,
            }),
        )
        .await
        .expect("apply");

        assert_eq!(status, StatusCode::MULTI_STATUS);
        assert!(apply.partial);
        assert_eq!(apply.deleted.len(), 1);
        assert_eq!(apply.failed.len(), 1);
        assert!(apply.failed[0].tracked);
        assert_eq!(apply.deleted[0].id, local_id);
        assert_eq!(apply.failed[0].instance.id, prepared_id);
        let instances = state.instances.read().await;
        assert!(!instances.contains_key(&local_id));
        let tracked = instances
            .get(&prepared_id)
            .expect("failed prepared instance should remain tracked");
        assert_eq!(tracked.status, InstanceStatus::Failed);
    }

    #[test]
    fn prepared_volume_create_args_include_trusted_startup_options() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let prepared_volume = PreparedVolumeConfig {
            namespace: "shadowfork".to_string(),
            resource_scope: "scope-a".to_string(),
            storage_class: "gp3".to_string(),
            image: "dogecoin:test".to_string(),
            dogecoind_bin: "/opt/dogecoin/bin/dogecoind".to_string(),
            volume_type: "gp3".to_string(),
            iops: 12345,
            throughput: 333,
            memory_only_wallet: true,
            trust_startup_cut: true,
            skip_wallet_rescan: false,
            disable_wallet: false,
            wallet_file: "trusted-wallet.dat".to_string(),
            wallet_keypool: 9,
            node_name: Some("node-a".to_string()),
            ..Default::default()
        };

        let config = Config {
            bind_addr: default_bind_addr(),
            dogecoind_path: PathBuf::from("/usr/local/bin/dogecoind"),
            dogecoin_cli_path: PathBuf::from("/usr/local/bin/dogecoin-cli"),
            data_root: tempdir.path().join("instances"),
            testnet_rpc: RpcConfig {
                host: "127.0.0.1".to_string(),
                port: 44555,
                user: "user".to_string(),
                password: "pass".to_string(),
            },
            port_range: default_port_range(),
            skip_port_bind_for_tests: false,
            fail_persist_instance_metadata_for_tests: false,
            max_instances: default_max_instances(),
            instance_backend: InstanceBackend::PreparedVolume,
            max_concurrent_creates: default_max_concurrent_creates(),
            default_use_reflinks: default_use_reflinks(),
            instance_dbcache_mb: 64,
            instance_maxmempool_mb: 32,
            instance_rpc_workqueue: 256,
            instance_rpc_threads: 8,
            prepared_volume,
            source_height_marker: None,
            source_flush_before_copy: default_source_flush_before_copy(),
            source_flush_timeout_secs: default_source_flush_timeout_secs(),
            warm_pool_size: default_warm_pool_size(),
            stale_instance_warning_age_secs: default_stale_instance_warning_age_secs(),
            gc_default_min_age_secs: default_gc_default_min_age_secs(),
            gc_default_limit: default_gc_default_limit(),
            recovery_auto_cleanup_stale: default_recovery_auto_cleanup_stale(),
            api_key: None,
            source_datadir: tempdir.path().join("source"),
            network: "test".to_string(),
        };
        let instance = ShadowInstance {
            id: Uuid::nil(),
            name: "fork-a".to_string(),
            backend: InstanceBackend::PreparedVolume,
            requested_backend: InstanceBackend::PreparedVolume,
            backend_fallback_reason: None,
            requested_fork_height: Some(123),
            fork_height: 123,
            rpc_port: 18443,
            p2p_port: 18444,
            rpc_host: None,
            datadir: tempdir.path().join("instances").join("fork-a"),
            rpc_user: "shadow".to_string(),
            rpc_password: "secret".to_string(),
            pid: None,
            prepared_volume: None,
            created_at: SystemTime::UNIX_EPOCH,
            status: InstanceStatus::Starting,
        };

        let args = prepared_volume_create_args(
            &config,
            &instance,
            ForkFeatures::default(),
            "snap-123",
            "us-west-2a",
            "testnet3",
        );

        assert_eq!(arg_value(&args, "--namespace"), Some("shadowfork"));
        assert_eq!(arg_value(&args, "--resource-scope"), Some("scope-a"));
        assert_eq!(arg_value(&args, "--network"), Some("test"));
        assert_eq!(arg_value(&args, "--prepared-snapshot-id"), Some("snap-123"));
        assert_eq!(arg_value(&args, "--availability-zone"), Some("us-west-2a"));
        assert_eq!(arg_value(&args, "--storage-class"), Some("gp3"));
        assert_eq!(arg_value(&args, "--volume-type"), Some("gp3"));
        assert_eq!(arg_value(&args, "--iops"), Some("12345"));
        assert_eq!(arg_value(&args, "--throughput"), Some("333"));
        assert_eq!(
            arg_value(&args, "--instance-id"),
            Some("00000000-0000-0000-0000-000000000000")
        );
        assert_eq!(arg_value(&args, "--instance-name"), Some("fork-a"));
        assert_eq!(arg_value(&args, "--rpc-port"), Some("18443"));
        assert_eq!(arg_value(&args, "--p2p-port"), Some("18444"));
        assert_eq!(arg_value(&args, "--rpc-user"), Some("shadow"));
        assert_eq!(arg_value(&args, "--rpc-password"), Some("secret"));
        assert_eq!(arg_value(&args, "--fork-height"), Some("123"));
        assert_eq!(arg_value(&args, "--dogecoin-image"), Some("dogecoin:test"));
        assert_eq!(
            arg_value(&args, "--dogecoind-bin"),
            Some("/opt/dogecoin/bin/dogecoind")
        );
        assert_eq!(arg_value(&args, "--dbcache"), Some("64"));
        assert_eq!(arg_value(&args, "--maxmempool"), Some("32"));
        assert_eq!(arg_value(&args, "--rpc-workqueue"), Some("256"));
        assert_eq!(arg_value(&args, "--rpc-threads"), Some("8"));
        assert_eq!(arg_value(&args, "--use-snapshot"), Some("1"));
        assert_eq!(arg_value(&args, "--defer-chainstate-flush"), Some("1"));
        assert_eq!(arg_value(&args, "--fast-block-index-candidates"), Some("1"));
        assert_eq!(arg_value(&args, "--instant-mining"), Some("1"));
        assert_eq!(arg_value(&args, "--skip-rewind"), Some("1"));
        assert_eq!(arg_value(&args, "--suppress-ibd-logs"), Some("1"));
        assert_eq!(arg_value(&args, "--skip-versionbits-warnings"), Some("1"));
        assert_eq!(arg_value(&args, "--startup-cut"), Some("1"));
        assert_eq!(arg_value(&args, "--trust-startup-cut"), Some("1"));
        assert_eq!(arg_value(&args, "--memory-only-wallet"), Some("1"));
        assert_eq!(arg_value(&args, "--skip-wallet-rescan"), Some("0"));
        assert_eq!(arg_value(&args, "--disable-wallet"), Some("0"));
        assert_eq!(
            arg_value(&args, "--wallet-file"),
            Some("trusted-wallet.dat")
        );
        assert_eq!(arg_value(&args, "--wallet-keypool"), Some("9"));
        assert_eq!(arg_value(&args, "--node-name"), Some("node-a"));
        assert_eq!(arg_value(&args, "--chain-subdir"), Some("testnet3"));

        let mut default_config = config.clone();
        default_config.prepared_volume = PreparedVolumeConfig {
            namespace: "shadowfork".to_string(),
            resource_scope: "scope-a".to_string(),
            storage_class: "gp3".to_string(),
            image: "dogecoin:test".to_string(),
            dogecoind_bin: "/opt/dogecoin/bin/dogecoind".to_string(),
            skip_wallet_rescan: true,
            memory_only_wallet: false,
            trust_startup_cut: false,
            disable_wallet: false,
            node_name: None,
            ..Default::default()
        };
        let default_args = prepared_volume_create_args(
            &default_config,
            &instance,
            ForkFeatures::default(),
            "snap-123",
            "us-west-2a",
            "testnet3",
        );

        assert_eq!(arg_value(&default_args, "--trust-startup-cut"), Some("0"));
        assert_eq!(arg_value(&default_args, "--memory-only-wallet"), Some("0"));
        assert_eq!(arg_value(&default_args, "--skip-wallet-rescan"), Some("1"));
        assert_eq!(arg_value(&default_args, "--disable-wallet"), Some("0"));
        assert_eq!(arg_value(&default_args, "--node-name"), None);
    }

    #[test]
    fn prepared_volume_script_renders_trusted_startup_conf_flags() {
        let script =
            fs::read_to_string("scripts/prepared_volume_instance.sh").expect("read provisioner");

        assert!(script.contains("shadowforktruststartupcut=${TRUST_STARTUP_CUT}"));
        assert!(script.contains("shadowforkmemoryonlywallet=${MEMORY_ONLY_WALLET}"));
        assert!(script.contains("shadowforkskipwalletrescan=${SKIP_WALLET_RESCAN}"));
        assert!(script.contains(
            "booting at prepared base so the orchestrator can clamp to the prepared snapshot height"
        ));
        assert!(script.contains(
            "booting at prepared base so the orchestrator can import source blocks forward"
        ));
        assert!(script.contains("base_height=\"\\${meta_height}\""));
        assert!(script.contains("wait_volume_available \"$VOLUME_ID\" 300"));
        assert!(script.contains("not visible yet on availability attempt"));
        assert!(script.contains("retryable_describe_volume_error"));
        assert!(script.contains("while waiting for availability"));
        assert!(script.contains("last observed ${last_observed:-none}"));
        assert!(script.contains("\"\"|\"None\"|\"null\")"));
        assert!(script.contains("grep -qF 'InvalidVolume.NotFound'"));
        assert!(script.contains("partial_base_height"));
        assert!(script.contains("ignoring non-numeric BASE_HEIGHT"));
        assert!(script.contains("sed -E 's/[^0-9]//g' || true)"));
        assert!(script.contains("failed to inspect shadowfork-base.json"));
        assert!(script.contains("PARTIAL_STATE_JSON=%s"));
        assert!(script.contains("wait_for_pod_ready \"$POD_NAME\" 180"));
        assert!(script.contains("disappeared while waiting for readiness"));
        assert!(script.contains("retryable_kubectl_get_error"));
        assert!(script.contains("failed to query pod/${pod_name} while waiting for readiness"));
        assert!(!script.contains("aws_ec2 wait volume-available"));
        assert!(!script.contains("kubectl -n \"$NAMESPACE\" wait --for=condition=Ready"));
        assert!(!script.contains("for volume_id in \"${VOLUME_IDS[@]:-}\""));
        assert!(script.contains("kubectl get volumeattachments"));
        assert!(script.contains("shadowfork-instance-id: \"${INSTANCE_ID}\""));
        assert!(script.contains("cleanup_all_resources"));
    }

    fn run_prepared_volume_script_with_fake_tools_command(
        tempdir: &tempfile::TempDir,
        command: &str,
        script_args: &[&str],
        aws_mode: &str,
        kubectl_mode: &str,
    ) -> std::process::Output {
        let fake_bin = tempdir.path().join("bin");
        let fake_state = tempdir.path().join("state");
        fs::create_dir_all(&fake_bin).expect("fake bin");
        fs::create_dir_all(&fake_state).expect("fake state");
        write_executable(
            &fake_bin.join("aws"),
            r#"#!/usr/bin/env bash
set -euo pipefail
args=" $* "
if [[ "$args" == *" create-volume "* ]]; then
  printf '{"VolumeId":"vol-test","Size":150}\n'
  exit 0
fi
if [[ "$args" == *" describe-volumes "* && "$args" == *"Volumes[0].State"* ]]; then
  if [[ "${FAKE_AWS_MODE}" == "auth-failure" ]]; then
    echo 'An error occurred (UnauthorizedOperation) when calling the DescribeVolumes operation: not authorized' >&2
    exit 255
  fi
  if [[ "${FAKE_AWS_MODE}" == "transient-missing-volume" ]]; then
    state_file="${FAKE_TOOL_STATE_DIR}/describe-state-count"
    count=0
    if [[ -e "$state_file" ]]; then
      count="$(cat "$state_file")"
    fi
    count=$((count + 1))
    printf '%s' "$count" >"$state_file"
    if [[ "$count" -lt 3 ]]; then
      echo 'An error occurred (InvalidVolume.NotFound) when calling the DescribeVolumes operation: not found' >&2
      exit 255
    fi
  fi
  if [[ "${FAKE_AWS_MODE}" == "delete-in-use-then-available" ]]; then
    if [[ -e "${FAKE_TOOL_STATE_DIR}/deleted-volume" ]]; then
      echo 'An error occurred (InvalidVolume.NotFound) when calling the DescribeVolumes operation: not found' >&2
      exit 255
    fi
    state_file="${FAKE_TOOL_STATE_DIR}/describe-state-count"
    count=0
    if [[ -e "$state_file" ]]; then
      count="$(cat "$state_file")"
    fi
    count=$((count + 1))
    printf '%s' "$count" >"$state_file"
    if [[ "$count" -lt 3 ]]; then
      printf 'in-use\n'
    else
      printf 'available\n'
    fi
    exit 0
  fi
  if [[ -e "${FAKE_TOOL_STATE_DIR}/deleted-volume" || "${FAKE_AWS_MODE}" == "missing-volume" ]]; then
    echo 'An error occurred (InvalidVolume.NotFound) when calling the DescribeVolumes operation: not found' >&2
    exit 255
  fi
  printf 'available\n'
  exit 0
fi
if [[ "$args" == *" describe-volumes "* && "$args" == *"Volumes[0].Tags"* ]]; then
  if [[ "${FAKE_AWS_MODE}" == "missing-volume" ]]; then
    echo 'An error occurred (InvalidVolume.NotFound) when calling the DescribeVolumes operation: not found' >&2
    exit 255
  fi
  printf '[{"Key":"ShadowForkInstanceId","Value":"test-instance"},{"Key":"ShadowForkScope","Value":"scope-a"}]\n'
  exit 0
fi
if [[ "$args" == *" describe-volumes "* && "$args" == *"Volumes[].VolumeId"* ]]; then
  exit 0
fi
if [[ "$args" == *" delete-volume "* ]]; then
  if [[ "${FAKE_AWS_MODE}" == "delete-throttle-always" ]]; then
    echo 'An error occurred (RequestLimitExceeded) when calling the DeleteVolume operation: rate exceeded' >&2
    exit 255
  fi
  if [[ "${FAKE_AWS_MODE}" == "delete-throttle-once" && ! -e "${FAKE_TOOL_STATE_DIR}/delete-throttled" ]]; then
    touch "${FAKE_TOOL_STATE_DIR}/delete-throttled"
    echo 'An error occurred (RequestLimitExceeded) when calling the DeleteVolume operation: rate exceeded' >&2
    exit 255
  fi
  touch "${FAKE_TOOL_STATE_DIR}/deleted-volume"
  exit 0
fi
exit 0
"#,
        );
        write_executable(
            &fake_bin.join("kubectl"),
            r#"#!/usr/bin/env bash
set -euo pipefail
args=" $* "
if [[ "$args" == *" apply "* ]]; then
  cat >/dev/null
  exit 0
fi
if [[ "$args" == *" get pod "* && "$args" == *" -o json"* && "$args" != *" -l "* ]]; then
  if [[ "${FAKE_KUBECTL_MODE}" == "pod-missing" ]]; then
    echo 'Error from server (NotFound): pods "sf-test-ins-prepared-test-pod" not found' >&2
    exit 1
  fi
  if [[ "${FAKE_KUBECTL_MODE}" == "pod-forbidden" ]]; then
    echo 'Error from server (Forbidden): pods "sf-test-ins-prepared-test-pod" is forbidden' >&2
    exit 1
  fi
  printf '{"metadata":{},"status":{"phase":"Running","conditions":[{"type":"Ready","status":"True"}]}}\n'
  exit 0
fi
if [[ "$args" == *" get volumeattachments "* && "$args" == *" -o json"* ]]; then
  if [[ "${FAKE_KUBECTL_MODE}" == "volumeattachment-present" ]]; then
    printf '{"items":[{"metadata":{"name":"va-test"},"spec":{"source":{"persistentVolumeName":"pv","inlineVolumeSpec":{"csi":{"volumeHandle":"vol-test"}}},"attacher":"ebs.csi.aws.com"}}]}\n'
    exit 0
  fi
  printf '{"items":[]}\n'
  exit 0
fi
if [[ "$args" == *" get "* && "$args" == *" -l "* && "$args" == *" -o json"* ]]; then
  printf '{"items":[]}\n'
  exit 0
fi
if [[ "$args" == *" get pods "* && "$args" == *" -o json"* ]]; then
  printf '{"items":[]}\n'
  exit 0
fi
if [[ "$args" == *" delete "* || "$args" == *" patch "* ]]; then
  exit 0
fi
if [[ "$args" == *" get "* ]]; then
  name="${@: -1}"
  echo "Error from server (NotFound): resource \"${name}\" not found" >&2
  exit 1
fi
exit 0
"#,
        );

        let old_path = std::env::var_os("PATH").unwrap_or_default();
        let path = format!("{}:{}", fake_bin.display(), old_path.to_string_lossy());
        let delete_attempts = if aws_mode == "delete-in-use-then-available" {
            "4"
        } else {
            "3"
        };
        std::process::Command::new("bash")
            .arg("scripts/prepared_volume_instance.sh")
            .arg(command)
            .args(script_args)
            .env("PATH", path)
            .env("AWS_REGION", "us-east-1")
            .env("AWS_DEFAULT_REGION", "us-east-1")
            .env("FAKE_AWS_MODE", aws_mode)
            .env("FAKE_KUBECTL_MODE", kubectl_mode)
            .env("FAKE_TOOL_STATE_DIR", fake_state)
            .env("PREPARED_VOLUME_DELETE_ATTEMPTS", delete_attempts)
            .env("PREPARED_VOLUME_FORCE_ATTACHMENT_AFTER", "2")
            .output()
            .expect("run prepared volume script")
    }

    fn run_prepared_volume_script_with_fake_tools(
        tempdir: &tempfile::TempDir,
        aws_mode: &str,
        kubectl_mode: &str,
    ) -> std::process::Output {
        run_prepared_volume_script_with_fake_tools_command(
            tempdir,
            "create",
            &[
                "--namespace",
                "default",
                "--network",
                "test",
                "--prepared-snapshot-id",
                "snap-123",
                "--availability-zone",
                "us-east-1f",
                "--node-name",
                "node-a",
                "--instance-id",
                "test-instance",
                "--instance-name",
                "prepared-test",
                "--rpc-port",
                "32000",
                "--p2p-port",
                "32001",
                "--rpc-user",
                "shadow",
                "--rpc-password",
                "secret",
                "--dogecoin-image",
                "dogecoin:test",
                "--resource-scope",
                "scope-a",
            ],
            aws_mode,
            kubectl_mode,
        )
    }

    fn run_prepared_volume_delete_script_with_fake_tools(
        tempdir: &tempfile::TempDir,
        aws_mode: &str,
        kubectl_mode: &str,
    ) -> std::process::Output {
        run_prepared_volume_script_with_fake_tools_command(
            tempdir,
            "delete",
            &[
                "--namespace",
                "default",
                "--instance-id",
                "test-instance",
                "--instance-name",
                "prepared-test",
                "--resource-scope",
                "scope-a",
            ],
            aws_mode,
            kubectl_mode,
        )
    }

    fn run_prepared_volume_delete_volume_script_with_fake_tools(
        tempdir: &tempfile::TempDir,
        aws_mode: &str,
        kubectl_mode: &str,
    ) -> std::process::Output {
        run_prepared_volume_script_with_fake_tools_command(
            tempdir,
            "delete",
            &[
                "--namespace",
                "default",
                "--instance-id",
                "test-instance",
                "--instance-name",
                "prepared-test",
                "--resource-scope",
                "scope-a",
                "--volume-id",
                "vol-test",
            ],
            aws_mode,
            kubectl_mode,
        )
    }

    #[test]
    fn prepared_volume_script_retries_transient_volume_not_found() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let output = run_prepared_volume_script_with_fake_tools(
            &tempdir,
            "transient-missing-volume",
            "ready",
        );
        let stderr = String::from_utf8_lossy(&output.stderr);

        assert!(output.status.success(), "stderr: {stderr}");
        assert!(stderr.contains("not visible yet on availability attempt 1/300"));
        assert!(String::from_utf8_lossy(&output.stdout).contains("\"volume_id\":\"vol-test\""));
    }

    #[test]
    fn prepared_volume_script_fails_fast_on_describe_auth_error() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let output = run_prepared_volume_script_with_fake_tools(&tempdir, "auth-failure", "ready");
        let stderr = String::from_utf8_lossy(&output.stderr);

        assert!(!output.status.success());
        assert!(stderr.contains("while waiting for availability"));
        assert!(stderr.contains("UnauthorizedOperation"));
        assert!(!stderr.contains("availability attempt 2/300"));
    }

    #[test]
    fn prepared_volume_script_fails_fast_on_pod_auth_error() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let output =
            run_prepared_volume_script_with_fake_tools(&tempdir, "available", "pod-forbidden");
        let stderr = String::from_utf8_lossy(&output.stderr);

        assert!(!output.status.success());
        assert!(stderr.contains("while waiting for readiness"));
        assert!(stderr.contains("Forbidden"));
        assert!(!stderr.contains("did not become ready"));
    }

    #[test]
    fn prepared_volume_delete_succeeds_with_empty_resource_sets() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let output =
            run_prepared_volume_delete_script_with_fake_tools(&tempdir, "available", "ready");
        let stderr = String::from_utf8_lossy(&output.stderr);

        assert!(output.status.success(), "stderr: {stderr}");
    }

    #[test]
    fn prepared_volume_delete_retries_transient_delete_volume_error() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let output = run_prepared_volume_delete_volume_script_with_fake_tools(
            &tempdir,
            "delete-throttle-once",
            "ready",
        );
        let stderr = String::from_utf8_lossy(&output.stderr);

        assert!(output.status.success(), "stderr: {stderr}");
        assert!(stderr.contains("transient EBS delete failure"));
    }

    #[test]
    fn prepared_volume_delete_reports_retry_exhaustion() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let output = run_prepared_volume_delete_volume_script_with_fake_tools(
            &tempdir,
            "delete-throttle-always",
            "ready",
        );
        let stderr = String::from_utf8_lossy(&output.stderr);

        assert!(!output.status.success());
        assert!(stderr.contains("was not deleted within 6s"));
        assert!(stderr.contains("last observed delete failed"));
        assert!(stderr.contains("may be leaked"));
    }

    #[test]
    fn prepared_volume_delete_forces_volumeattachment_cleanup_for_in_use_volume() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let output = run_prepared_volume_delete_volume_script_with_fake_tools(
            &tempdir,
            "delete-in-use-then-available",
            "volumeattachment-present",
        );
        let stderr = String::from_utf8_lossy(&output.stderr);

        assert!(output.status.success(), "stderr: {stderr}");
        assert!(stderr.contains("deleting stale VolumeAttachment va-test"));
    }

    #[test]
    fn prepared_volume_script_fails_fast_when_pod_disappears() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let output =
            run_prepared_volume_script_with_fake_tools(&tempdir, "available", "pod-missing");
        let stderr = String::from_utf8_lossy(&output.stderr);

        assert!(!output.status.success());
        assert!(stderr.contains("disappeared while waiting for readiness"));
    }

    #[test]
    fn instance_info_reports_effective_backend_and_fallback_reason() {
        let mut instance = ShadowInstance {
            id: Uuid::new_v4(),
            name: "historical-fork".to_string(),
            backend: InstanceBackend::LocalCopy,
            requested_backend: InstanceBackend::PreparedVolume,
            backend_fallback_reason: Some(
                "prepared-volume snapshot base height 55253628 is above requested fork_height 49434801; using local_copy to preserve the exact requested height".to_string(),
            ),
            requested_fork_height: Some(49_434_801),
            fork_height: 49_434_801,
            rpc_port: 18443,
            p2p_port: 18444,
            rpc_host: None,
            datadir: PathBuf::from("/tmp/historical-fork"),
            rpc_user: "shadow".to_string(),
            rpc_password: "shadow".to_string(),
            pid: None,
            prepared_volume: None,
            created_at: SystemTime::UNIX_EPOCH,
            status: InstanceStatus::Running,
        };

        let info = InstanceInfo::new(&instance, None, SystemTime::now());
        assert_eq!(info.backend, InstanceBackend::LocalCopy);
        assert_eq!(
            info.requested_backend,
            Some(InstanceBackend::PreparedVolume)
        );
        assert!(info
            .backend_fallback_reason
            .as_deref()
            .expect("fallback reason")
            .contains("using local_copy"));
        assert_eq!(info.requested_fork_height, Some(49_434_801));
        assert_eq!(info.fork_height, 49_434_801);
        assert_eq!(info.prepared_base_height, None);
        assert!(!info.clamped_to_prepared_base);

        instance.backend = InstanceBackend::PreparedVolume;
        instance.requested_backend = InstanceBackend::PreparedVolume;
        instance.backend_fallback_reason = None;
        instance.requested_fork_height = Some(55_253_628);
        instance.fork_height = 55_253_628;
        instance.rpc_host = Some("exact-fork.default.svc.cluster.local".to_string());
        instance.prepared_volume = Some(PreparedVolumeInstanceState {
            namespace: "default".to_string(),
            service_name: "sf-exact-fork".to_string(),
            pod_name: "sf-exact-fork".to_string(),
            pvc_name: "sf-exact-fork".to_string(),
            pv_name: Some("sf-exact-fork".to_string()),
            volume_id: Some("vol-123".to_string()),
            availability_zone: Some("us-east-1f".to_string()),
            resource_scope: Some("scope-a".to_string()),
            base_height: Some(55_253_628),
        });
        let exact_info = InstanceInfo::new(&instance, None, SystemTime::now());
        assert_eq!(exact_info.backend, InstanceBackend::PreparedVolume);
        assert_eq!(exact_info.requested_backend, None);
        assert_eq!(exact_info.backend_fallback_reason, None);
        assert_eq!(exact_info.prepared_base_height, Some(55_253_628));
        assert!(!exact_info.clamped_to_prepared_base);

        instance.requested_fork_height = Some(55_250_000);
        instance.fork_height = 55_253_628;
        let legacy_clamped_info = InstanceInfo::new(&instance, None, SystemTime::now());
        assert!(legacy_clamped_info.clamped_to_prepared_base);

        instance.requested_fork_height = Some(55_253_628);
        instance.fork_height = 55_253_628;
        instance.backend_fallback_reason = Some("operator note".to_string());
        let noted_info = InstanceInfo::new(&instance, None, SystemTime::now());
        assert_eq!(
            noted_info.backend_fallback_reason.as_deref(),
            Some("operator note")
        );
    }

    #[test]
    fn create_backend_uses_prepared_volume_for_configured_lower_request() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.prepared_volume.base_height = Some(200);
        let instances = HashMap::new();

        assert_eq!(
            create_backend_for_request(&config, &instances, Some(100)),
            (InstanceBackend::PreparedVolume, Some(200))
        );
        assert_eq!(
            create_backend_for_request(&config, &instances, Some(200)),
            (InstanceBackend::PreparedVolume, Some(200))
        );
        assert_eq!(
            create_backend_for_request(&config, &instances, Some(250)),
            (InstanceBackend::PreparedVolume, Some(200))
        );
    }

    #[test]
    fn create_backend_uses_recovered_prepared_base_for_historical_request() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;

        let id = Uuid::new_v4();
        let mut instance = test_instance(
            id,
            "prepared",
            tempdir.path().join("prepared"),
            SystemTime::now(),
        );
        instance.backend = InstanceBackend::PreparedVolume;
        instance.requested_backend = InstanceBackend::PreparedVolume;
        instance.prepared_volume = Some(PreparedVolumeInstanceState {
            namespace: "default".to_string(),
            service_name: "svc".to_string(),
            pod_name: "pod".to_string(),
            pvc_name: "pvc".to_string(),
            pv_name: Some("pv".to_string()),
            volume_id: Some("vol-123".to_string()),
            availability_zone: Some("us-east-1f".to_string()),
            resource_scope: Some("scope-a".to_string()),
            base_height: Some(200),
        });
        let instances = HashMap::from([(id, instance)]);

        assert_eq!(
            create_backend_for_request(&config, &instances, Some(100)),
            (InstanceBackend::PreparedVolume, Some(200))
        );
        assert_eq!(
            create_backend_for_request(&config, &instances, None),
            (InstanceBackend::PreparedVolume, Some(200))
        );
    }

    #[test]
    fn create_backend_uses_max_recovered_prepared_base_and_handles_unknown_base() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;

        let instances = HashMap::new();
        assert_eq!(
            create_backend_for_request(&config, &instances, Some(100)),
            (InstanceBackend::PreparedVolume, None)
        );

        let older_id = Uuid::new_v4();
        let newer_id = Uuid::new_v4();
        let mut older = test_instance(
            older_id,
            "older",
            tempdir.path().join("older"),
            SystemTime::now(),
        );
        older.backend = InstanceBackend::PreparedVolume;
        older.requested_backend = InstanceBackend::PreparedVolume;
        older.prepared_volume = Some(PreparedVolumeInstanceState {
            base_height: Some(150),
            ..prepared_volume_test_state()
        });
        let mut newer = test_instance(
            newer_id,
            "newer",
            tempdir.path().join("newer"),
            SystemTime::now(),
        );
        newer.backend = InstanceBackend::PreparedVolume;
        newer.requested_backend = InstanceBackend::PreparedVolume;
        newer.prepared_volume = Some(PreparedVolumeInstanceState {
            base_height: Some(250),
            ..prepared_volume_test_state()
        });
        let instances = HashMap::from([(older_id, older), (newer_id, newer)]);

        assert_eq!(
            create_backend_for_request(&config, &instances, Some(200)),
            (InstanceBackend::PreparedVolume, Some(250))
        );
        assert_eq!(
            create_backend_for_request(&config, &instances, Some(250)),
            (InstanceBackend::PreparedVolume, Some(250))
        );
        assert_eq!(
            create_backend_for_request(&config, &instances, Some(300)),
            (InstanceBackend::PreparedVolume, Some(250))
        );
    }

    #[test]
    fn local_copy_fallback_reset_clears_prepared_state_and_keeps_ports() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let id = Uuid::new_v4();
        let mut instance = test_instance(
            id,
            "prepared",
            tempdir.path().join("prepared"),
            SystemTime::now(),
        );
        instance.backend = InstanceBackend::PreparedVolume;
        instance.requested_backend = InstanceBackend::PreparedVolume;
        instance.backend_fallback_reason = Some("old fallback reason".to_string());
        instance.rpc_host = Some("svc.default.svc.cluster.local".to_string());
        instance.pid = Some(12345);
        instance.status = InstanceStatus::Failed;
        instance.prepared_volume = Some(PreparedVolumeInstanceState {
            namespace: "default".to_string(),
            service_name: "svc".to_string(),
            pod_name: "pod".to_string(),
            pvc_name: "pvc".to_string(),
            pv_name: Some("pv".to_string()),
            volume_id: Some("vol-123".to_string()),
            availability_zone: Some("us-east-1f".to_string()),
            resource_scope: Some("scope-a".to_string()),
            base_height: Some(200),
        });
        let rpc_port = instance.rpc_port;
        let p2p_port = instance.p2p_port;
        let datadir = instance.datadir.clone();

        reset_instance_for_local_copy_fallback(&mut instance);

        assert_eq!(instance.backend, InstanceBackend::LocalCopy);
        assert_eq!(instance.requested_backend, InstanceBackend::PreparedVolume);
        assert_eq!(instance.backend_fallback_reason, None);
        assert_eq!(instance.status, InstanceStatus::Starting);
        assert_eq!(instance.rpc_host, None);
        assert!(instance.prepared_volume.is_none());
        assert_eq!(instance.pid, None);
        assert_eq!(instance.rpc_port, rpc_port);
        assert_eq!(instance.p2p_port, p2p_port);
        assert_eq!(instance.datadir, datadir);
    }

    #[test]
    fn local_copy_fallback_reinsert_updates_tracked_instance() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let id = Uuid::new_v4();
        let mut local_instance = test_instance(
            id,
            "prepared",
            tempdir.path().join("prepared"),
            SystemTime::now(),
        );
        local_instance.backend = InstanceBackend::PreparedVolume;
        local_instance.requested_backend = InstanceBackend::PreparedVolume;
        local_instance.rpc_host = Some("svc.default.svc.cluster.local".to_string());
        local_instance.status = InstanceStatus::Failed;
        local_instance.prepared_volume = Some(PreparedVolumeInstanceState {
            namespace: "default".to_string(),
            service_name: "svc".to_string(),
            pod_name: "pod".to_string(),
            pvc_name: "pvc".to_string(),
            pv_name: Some("pv".to_string()),
            volume_id: Some("vol-123".to_string()),
            availability_zone: Some("us-east-1f".to_string()),
            resource_scope: Some("scope-a".to_string()),
            base_height: Some(200),
        });
        let mut instances = HashMap::from([(id, local_instance.clone())]);

        assert!(reinsert_local_copy_fallback_instance(
            &mut instances,
            id,
            &mut local_instance,
            "using local_copy for exact historical fork".to_string()
        ));

        let tracked = instances.get(&id).expect("tracked instance");
        assert_eq!(tracked.backend, InstanceBackend::LocalCopy);
        assert_eq!(tracked.status, InstanceStatus::Starting);
        assert!(tracked.rpc_host.is_none());
        assert!(tracked.prepared_volume.is_none());
        assert_eq!(tracked.requested_backend, InstanceBackend::PreparedVolume);
        assert_eq!(
            tracked.backend_fallback_reason.as_deref(),
            Some("using local_copy for exact historical fork")
        );
        assert!(local_instance.prepared_volume.is_none());
        assert_eq!(
            local_instance.backend_fallback_reason.as_deref(),
            Some("using local_copy for exact historical fork")
        );
    }

    #[test]
    fn local_copy_fallback_reinsert_refuses_deleted_instance() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let id = Uuid::new_v4();
        let mut local_instance = test_instance(
            id,
            "prepared",
            tempdir.path().join("prepared"),
            SystemTime::now(),
        );
        local_instance.backend = InstanceBackend::PreparedVolume;
        local_instance.requested_backend = InstanceBackend::PreparedVolume;
        local_instance.rpc_host = Some("svc.default.svc.cluster.local".to_string());
        let mut instances = HashMap::new();

        assert!(!reinsert_local_copy_fallback_instance(
            &mut instances,
            id,
            &mut local_instance,
            "using local_copy for exact historical fork".to_string()
        ));

        assert!(instances.is_empty());
        assert_eq!(local_instance.backend, InstanceBackend::PreparedVolume);
        assert!(local_instance.backend_fallback_reason.is_none());
        assert!(local_instance.rpc_host.is_some());
    }

    #[tokio::test]
    async fn prepared_base_fallback_cleanup_reinserts_local_copy_instance() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.prepared_volume.provisioner = true_command();
        let state = Arc::new(AppState::new(config));
        let id = Uuid::new_v4();
        let mut local_instance = test_instance(
            id,
            "prepared",
            tempdir.path().join("prepared"),
            SystemTime::now(),
        );
        local_instance.backend = InstanceBackend::PreparedVolume;
        local_instance.requested_backend = InstanceBackend::PreparedVolume;
        local_instance.rpc_host = Some("svc.default.svc.cluster.local".to_string());
        local_instance.status = InstanceStatus::Failed;
        local_instance.prepared_volume = Some(prepared_volume_test_state());
        let rpc_port = local_instance.rpc_port;
        let p2p_port = local_instance.p2p_port;
        std::fs::create_dir_all(&local_instance.datadir).expect("datadir");
        state
            .instances
            .write()
            .await
            .insert(id, local_instance.clone());
        {
            let mut ports = state.allocated_ports.write().await;
            ports.insert(rpc_port);
            ports.insert(p2p_port);
        }

        let outcome = prepare_local_copy_fallback_after_prepared_base_mismatch(
            &state,
            id,
            &mut local_instance,
            rpc_port,
            p2p_port,
            "prepared base is above requested height",
        )
        .await
        .expect("fallback cleanup should succeed");

        assert!(matches!(
            outcome,
            PreparedVolumeFallbackOutcome::RunLocalCopy
        ));
        let tracked = state
            .instances
            .read()
            .await
            .get(&id)
            .expect("tracked fallback instance")
            .clone();
        assert_eq!(tracked.backend, InstanceBackend::LocalCopy);
        assert_eq!(tracked.requested_backend, InstanceBackend::PreparedVolume);
        assert_eq!(tracked.status, InstanceStatus::Starting);
        assert!(tracked.rpc_host.is_none());
        assert!(tracked.prepared_volume.is_none());
        assert!(tracked
            .backend_fallback_reason
            .as_deref()
            .expect("fallback reason")
            .contains("Falling back to local_copy"));
        assert_eq!(local_instance.backend, InstanceBackend::LocalCopy);
        assert!(local_instance.prepared_volume.is_none());
        let ports = state.allocated_ports.read().await;
        assert!(ports.contains(&rpc_port));
        assert!(ports.contains(&p2p_port));
    }

    #[tokio::test]
    async fn prepared_base_fallback_returns_conflict_when_instance_deleted() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.prepared_volume.provisioner = true_command();
        let state = Arc::new(AppState::new(config));
        let id = Uuid::new_v4();
        let mut local_instance = test_instance(
            id,
            "prepared",
            tempdir.path().join("prepared"),
            SystemTime::now(),
        );
        local_instance.backend = InstanceBackend::PreparedVolume;
        local_instance.requested_backend = InstanceBackend::PreparedVolume;
        local_instance.rpc_host = Some("svc.default.svc.cluster.local".to_string());
        local_instance.prepared_volume = Some(prepared_volume_test_state());
        let rpc_port = local_instance.rpc_port;
        let p2p_port = local_instance.p2p_port;
        std::fs::create_dir_all(&local_instance.datadir).expect("datadir");
        {
            let mut ports = state.allocated_ports.write().await;
            ports.insert(rpc_port);
            ports.insert(p2p_port);
        }

        let err = prepare_local_copy_fallback_after_prepared_base_mismatch(
            &state,
            id,
            &mut local_instance,
            rpc_port,
            p2p_port,
            "prepared base is above requested height",
        )
        .await
        .expect_err("deleted instance should abort creation");

        assert_eq!(err.0, StatusCode::CONFLICT);
        let Json(error) = err.1;
        assert_eq!(error.code, "CREATION_ABORTED");
        let ports = state.allocated_ports.read().await;
        assert!(!ports.contains(&rpc_port));
        assert!(!ports.contains(&p2p_port));
    }

    #[tokio::test]
    async fn prepared_base_fallback_cleanup_failure_keeps_retry_metadata() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.prepared_volume.provisioner = false_command();
        let state = Arc::new(AppState::new(config));
        let id = Uuid::new_v4();
        let mut local_instance = test_instance(
            id,
            "prepared",
            tempdir.path().join("prepared"),
            SystemTime::now(),
        );
        local_instance.backend = InstanceBackend::PreparedVolume;
        local_instance.requested_backend = InstanceBackend::PreparedVolume;
        local_instance.rpc_host = Some("svc.default.svc.cluster.local".to_string());
        local_instance.prepared_volume = Some(prepared_volume_test_state());
        let rpc_port = local_instance.rpc_port;
        let p2p_port = local_instance.p2p_port;
        state
            .instances
            .write()
            .await
            .insert(id, local_instance.clone());
        {
            let mut ports = state.allocated_ports.write().await;
            ports.insert(rpc_port);
            ports.insert(p2p_port);
        }

        let outcome = prepare_local_copy_fallback_after_prepared_base_mismatch(
            &state,
            id,
            &mut local_instance,
            rpc_port,
            p2p_port,
            "prepared base is above requested height",
        )
        .await
        .expect("cleanup failure is returned to create error handling");

        let PreparedVolumeFallbackOutcome::SetupFailed(err) = outcome else {
            panic!("expected cleanup failure outcome");
        };
        assert_eq!(err.code, SetupErrorCode::CleanupFailed);
        assert!(err
            .message
            .contains("Prepared-volume cleanup failed before local-copy fallback"));
        let tracked = state
            .instances
            .read()
            .await
            .get(&id)
            .expect("prepared instance should remain tracked")
            .clone();
        assert_eq!(tracked.backend, InstanceBackend::PreparedVolume);
        assert_eq!(tracked.status, InstanceStatus::Failed);
        assert!(tracked.prepared_volume.is_some());
        assert!(tracked.datadir.join("instance.json").exists());
        assert_eq!(local_instance.backend, InstanceBackend::PreparedVolume);
        assert_eq!(local_instance.status, InstanceStatus::Failed);
        assert!(local_instance.prepared_volume.is_some());
        let ports = state.allocated_ports.read().await;
        assert!(ports.contains(&rpc_port));
        assert!(ports.contains(&p2p_port));
    }

    #[tokio::test]
    async fn create_keeps_uncertain_prepared_volume_for_cleanup_retry() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let provisioner = tempdir.path().join("uncertain-provisioner.sh");
        fs::write(
            &provisioner,
            r#"#!/usr/bin/env bash
set -euo pipefail
if [[ "${1:-}" == "create" ]]; then
  echo 'PARTIAL_STATE_JSON={"namespace":"shadowfork","service_name":"svc","pod_name":"pod","pvc_name":"pvc","pv_name":"pv","availability_zone":"us-east-1f","resource_scope":"scope-a","base_height":200}' >&2
  exit 1
elif [[ "${1:-}" == "delete" ]]; then
  exit 0
else
  exit 64
fi
"#,
        )
        .expect("write provisioner");
        let mut permissions = fs::metadata(&provisioner).expect("metadata").permissions();
        use std::os::unix::fs::PermissionsExt;
        permissions.set_mode(0o755);
        fs::set_permissions(&provisioner, permissions).expect("chmod");

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.prepared_volume.provisioner = provisioner;
        config.prepared_volume.namespace = "shadowfork".to_string();
        config.prepared_volume.resource_scope = "scope-a".to_string();
        config.prepared_volume.snapshot_id = Some("snap-123".to_string());
        config.prepared_volume.availability_zone = Some("us-east-1f".to_string());
        config.prepared_volume.image = "dogecoin:test".to_string();
        config.skip_port_bind_for_tests = true;
        let state = Arc::new(AppState::new(config));

        let err = create_instance(
            State(state.clone()),
            Json(CreateInstanceRequest {
                name: "uncertain-prepared".to_string(),
                fork_height: None,
                use_reflinks: None,
                disabled_features: None,
            }),
        )
        .await
        .expect_err("uncertain prepared create should require cleanup retry");

        assert_eq!(err.0, StatusCode::INTERNAL_SERVER_ERROR);
        let Json(error) = err.1;
        assert_eq!(error.code, "CLEANUP_RETRY_REQUIRED");
        assert!(error
            .error
            .contains("kept for delayed manual DELETE or explicit GC retry"));

        let instances = state.instances.read().await;
        let tracked = instances
            .values()
            .find(|instance| instance.name == "uncertain-prepared")
            .expect("retry instance should remain tracked");
        assert_eq!(tracked.backend, InstanceBackend::PreparedVolume);
        assert_eq!(tracked.status, InstanceStatus::Failed);
        assert!(tracked.prepared_volume.is_some());
        assert!(tracked.datadir.join("instance.json").exists());
    }

    #[tokio::test]
    async fn create_keeps_cleanup_failure_retry_even_without_prepared_state() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.prepared_volume.provisioner = false_command();
        config.prepared_volume.snapshot_id = None;
        config.skip_port_bind_for_tests = true;
        let state = Arc::new(AppState::new(config));

        let err = create_instance(
            State(state.clone()),
            Json(CreateInstanceRequest {
                name: "missing-prepared-state".to_string(),
                fork_height: None,
                use_reflinks: None,
                disabled_features: None,
            }),
        )
        .await
        .expect_err("cleanup failure should be kept for retry");

        assert_eq!(err.0, StatusCode::INTERNAL_SERVER_ERROR);
        let Json(error) = err.1;
        assert_eq!(error.code, "CLEANUP_FAILED");

        let tracked = state
            .instances
            .read()
            .await
            .values()
            .find(|instance| instance.name == "missing-prepared-state")
            .expect("failed instance should remain tracked")
            .clone();
        assert_eq!(tracked.status, InstanceStatus::Failed);
        assert_eq!(tracked.backend, InstanceBackend::PreparedVolume);
        assert!(tracked.prepared_volume.is_none());
        assert!(tracked.datadir.join("instance.json").exists());
    }

    #[tokio::test]
    async fn create_metadata_persist_failure_cleans_prepared_volume_and_releases_ports() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let cleanup_marker = tempdir.path().join("cleanup-ran");
        let provisioner = tempdir.path().join("successful-provisioner.sh");
        write_executable(
            &provisioner,
            &format!(
                r#"#!/usr/bin/env bash
set -euo pipefail
if [[ "${{1:-}}" == "create" ]]; then
  printf '%s\n' '{{"namespace":"shadowfork","service_name":"svc","pod_name":"pod","pvc_name":"pvc","pv_name":"pv","volume_id":"vol-test","availability_zone":"us-east-1f","resource_scope":"scope-a","rpc_host":"svc.shadowfork.svc.cluster.local","base_height":200}}'
  exit 0
elif [[ "${{1:-}}" == "delete" ]]; then
  touch "{cleanup_marker}"
  exit 0
else
  exit 64
fi
"#,
                cleanup_marker = cleanup_marker.display()
            ),
        );
        let fake_cli = tempdir.path().join("dogecoin-cli");
        write_fake_dogecoin_cli(&fake_cli, 200);

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.dogecoin_cli_path = fake_cli;
        config.prepared_volume.provisioner = provisioner;
        config.prepared_volume.namespace = "shadowfork".to_string();
        config.prepared_volume.resource_scope = "scope-a".to_string();
        config.prepared_volume.snapshot_id = Some("snap-123".to_string());
        config.prepared_volume.availability_zone = Some("us-east-1f".to_string());
        config.prepared_volume.image = "dogecoin:test".to_string();
        config.skip_port_bind_for_tests = true;
        config.fail_persist_instance_metadata_for_tests = true;
        let state = Arc::new(AppState::new(config));

        let err = create_instance(
            State(state.clone()),
            Json(CreateInstanceRequest {
                name: "persist-fails".to_string(),
                fork_height: None,
                use_reflinks: None,
                disabled_features: None,
            }),
        )
        .await
        .expect_err("persist failure should reject create");

        assert_eq!(err.0, StatusCode::INTERNAL_SERVER_ERROR);
        let Json(error) = err.1;
        assert_eq!(error.code, "INTERNAL_ERROR");
        assert!(error.error.contains("Failed to persist instance metadata"));
        assert!(cleanup_marker.exists());
        assert!(state.instances.read().await.is_empty());
        assert!(state.allocated_ports.read().await.is_empty());
    }

    #[tokio::test]
    async fn create_lower_requested_height_clamps_to_prepared_base() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let cleanup_marker = tempdir.path().join("cleanup-ran");
        let provisioner = tempdir.path().join("newer-base-provisioner.sh");
        write_executable(
            &provisioner,
            &format!(
                r#"#!/usr/bin/env bash
set -euo pipefail
if [[ "${{1:-}}" == "create" ]]; then
  printf '%s\n' '{{"namespace":"shadowfork","service_name":"svc","pod_name":"pod","pvc_name":"pvc","pv_name":"pv","volume_id":"vol-test","availability_zone":"us-east-1f","resource_scope":"scope-a","rpc_host":"svc.shadowfork.svc.cluster.local","base_height":200}}'
  exit 0
elif [[ "${{1:-}}" == "delete" ]]; then
  touch "{cleanup_marker}"
  exit 0
else
  exit 64
fi
"#,
                cleanup_marker = cleanup_marker.display()
            ),
        );
        let fake_cli = tempdir.path().join("dogecoin-cli");
        write_fake_dogecoin_cli(&fake_cli, 200);

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.dogecoin_cli_path = fake_cli;
        config.prepared_volume.provisioner = provisioner;
        config.prepared_volume.namespace = "shadowfork".to_string();
        config.prepared_volume.resource_scope = "scope-a".to_string();
        config.prepared_volume.snapshot_id = Some("snap-123".to_string());
        config.prepared_volume.availability_zone = Some("us-east-1f".to_string());
        config.prepared_volume.image = "dogecoin:test".to_string();
        config.skip_port_bind_for_tests = true;
        let state = Arc::new(AppState::new(config));

        let response = create_instance(
            State(state.clone()),
            Json(CreateInstanceRequest {
                name: "clamped-prepared".to_string(),
                fork_height: Some(100),
                use_reflinks: None,
                disabled_features: None,
            }),
        )
        .await
        .expect("lower requested height should clamp to prepared base");

        let info = response.0.instance;
        assert_eq!(info.backend, InstanceBackend::PreparedVolume);
        assert_eq!(info.requested_fork_height, Some(100));
        assert_eq!(info.fork_height, 200);
        assert_eq!(info.prepared_base_height, Some(200));
        assert!(info.clamped_to_prepared_base);
        assert!(!cleanup_marker.exists());
        assert_eq!(state.instances.read().await.len(), 1);
        assert_eq!(state.allocated_ports.read().await.len(), 2);
    }

    #[tokio::test]
    async fn create_prepared_bootstrap_failure_cleanup_success_is_not_kept_for_retry() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let cleanup_marker = tempdir.path().join("cleanup-ran");
        let provisioner = tempdir.path().join("bootstrap-fails-provisioner.sh");
        write_executable(
            &provisioner,
            &format!(
                r#"#!/usr/bin/env bash
set -euo pipefail
if [[ "${{1:-}}" == "create" ]]; then
  echo 'PARTIAL_STATE_JSON={{"namespace":"shadowfork","service_name":"svc","pod_name":"pod","pvc_name":"pvc","pv_name":"pv","volume_id":"vol-test","availability_zone":"us-east-1f","resource_scope":"scope-a","base_height":200}}' >&2
  exit 1
elif [[ "${{1:-}}" == "delete" ]]; then
  touch "{cleanup_marker}"
  exit 0
else
  exit 64
fi
"#,
                cleanup_marker = cleanup_marker.display()
            ),
        );

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.prepared_volume.provisioner = provisioner;
        config.prepared_volume.namespace = "shadowfork".to_string();
        config.prepared_volume.resource_scope = "scope-a".to_string();
        config.prepared_volume.snapshot_id = Some("snap-123".to_string());
        config.prepared_volume.availability_zone = Some("us-east-1f".to_string());
        config.prepared_volume.image = "dogecoin:test".to_string();
        config.skip_port_bind_for_tests = true;
        let state = Arc::new(AppState::new(config));

        let err = create_instance(
            State(state.clone()),
            Json(CreateInstanceRequest {
                name: "clean-bootstrap-failure".to_string(),
                fork_height: None,
                use_reflinks: None,
                disabled_features: None,
            }),
        )
        .await
        .expect_err("bootstrap failure should reject create");

        assert_eq!(err.0, StatusCode::INTERNAL_SERVER_ERROR);
        let Json(error) = err.1;
        assert_eq!(error.code, "BOOTSTRAP_FAILED");
        assert!(cleanup_marker.exists());
        assert!(state.instances.read().await.is_empty());
        assert!(state.allocated_ports.read().await.is_empty());
    }

    #[tokio::test]
    async fn abort_after_successful_cleanup_handles_deleted_create() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state = Arc::new(AppState::new(test_config(tempdir.path().join("instances"))));
        let id = Uuid::new_v4();
        let mut local_instance = test_instance(
            id,
            "deleted",
            tempdir.path().join("deleted"),
            SystemTime::now(),
        );
        local_instance.backend = InstanceBackend::PreparedVolume;
        local_instance.requested_backend = InstanceBackend::PreparedVolume;
        let rpc_port = local_instance.rpc_port;
        let p2p_port = local_instance.p2p_port;
        std::fs::create_dir_all(&local_instance.datadir).expect("datadir");
        {
            let mut ports = state.allocated_ports.write().await;
            ports.insert(rpc_port);
            ports.insert(p2p_port);
        }

        let err = abort_if_deleted_after_successful_cleanup(
            &state,
            id,
            &mut local_instance,
            rpc_port,
            p2p_port,
        )
        .await
        .expect_err("deleted instance should abort");

        assert_eq!(err.0, StatusCode::CONFLICT);
        let Json(error) = err.1;
        assert_eq!(error.code, "CREATION_ABORTED");
        assert!(!local_instance.datadir.exists());
        let ports = state.allocated_ports.read().await;
        assert!(!ports.contains(&rpc_port));
        assert!(!ports.contains(&p2p_port));
    }

    #[tokio::test]
    async fn abort_after_cleanup_failure_keeps_prepared_retry_metadata() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.prepared_volume.provisioner = false_command();
        let state = Arc::new(AppState::new(config));
        let id = Uuid::new_v4();
        let mut local_instance = test_instance(
            id,
            "deleted-cleanup-failure",
            tempdir.path().join("deleted-cleanup-failure"),
            SystemTime::now(),
        );
        local_instance.backend = InstanceBackend::PreparedVolume;
        local_instance.requested_backend = InstanceBackend::PreparedVolume;
        local_instance.prepared_volume = Some(prepared_volume_test_state());
        let rpc_port = local_instance.rpc_port;
        let p2p_port = local_instance.p2p_port;
        std::fs::create_dir_all(&local_instance.datadir).expect("datadir");
        {
            let mut ports = state.allocated_ports.write().await;
            ports.insert(rpc_port);
            ports.insert(p2p_port);
        }

        let (status, Json(error)) =
            cleanup_deleted_during_create(&state, &mut local_instance, rpc_port, p2p_port, true)
                .await;

        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(error.code, "CLEANUP_FAILED");
        let tracked = state
            .instances
            .read()
            .await
            .get(&id)
            .expect("failed prepared instance should remain retryable")
            .clone();
        assert_eq!(tracked.status, InstanceStatus::Failed);
        assert!(tracked.prepared_volume.is_some());
        assert!(tracked.datadir.join("instance.json").exists());
        let ports = state.allocated_ports.read().await;
        assert!(ports.contains(&rpc_port));
        assert!(ports.contains(&p2p_port));
    }

    #[tokio::test]
    async fn finalize_created_instance_aborts_deleted_prepared_create() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.prepared_volume.provisioner = true_command();
        let state = Arc::new(AppState::new(config));
        let id = Uuid::new_v4();
        let mut local_instance = test_instance(
            id,
            "prepared",
            tempdir.path().join("prepared"),
            SystemTime::now(),
        );
        local_instance.backend = InstanceBackend::PreparedVolume;
        local_instance.requested_backend = InstanceBackend::PreparedVolume;
        local_instance.prepared_volume = Some(prepared_volume_test_state());
        let rpc_port = local_instance.rpc_port;
        let p2p_port = local_instance.p2p_port;
        std::fs::create_dir_all(&local_instance.datadir).expect("datadir");
        {
            let mut ports = state.allocated_ports.write().await;
            ports.insert(rpc_port);
            ports.insert(p2p_port);
        }

        let err = finalize_created_instance(&state, id, &mut local_instance, rpc_port, p2p_port)
            .await
            .expect_err("deleted instance should abort");

        assert_eq!(err.0, StatusCode::CONFLICT);
        let Json(error) = err.1;
        assert_eq!(error.code, "CREATION_ABORTED");
        assert!(!local_instance.datadir.exists());
        let ports = state.allocated_ports.read().await;
        assert!(!ports.contains(&rpc_port));
        assert!(!ports.contains(&p2p_port));
    }

    #[tokio::test]
    async fn finalize_created_instance_publishes_running_instance() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state = Arc::new(AppState::new(test_config(tempdir.path().join("instances"))));
        let id = Uuid::new_v4();
        let mut local_instance = test_instance(
            id,
            "prepared-running",
            tempdir.path().join("prepared-running"),
            SystemTime::now(),
        );
        local_instance.backend = InstanceBackend::PreparedVolume;
        local_instance.requested_backend = InstanceBackend::PreparedVolume;
        local_instance.rpc_host = Some("svc.default.svc.cluster.local".to_string());
        local_instance.prepared_volume = Some(prepared_volume_test_state());
        local_instance.status = InstanceStatus::Running;
        let rpc_port = local_instance.rpc_port;
        let p2p_port = local_instance.p2p_port;

        let mut placeholder = local_instance.clone();
        placeholder.status = InstanceStatus::Starting;
        state.instances.write().await.insert(id, placeholder);
        {
            let mut ports = state.allocated_ports.write().await;
            ports.insert(rpc_port);
            ports.insert(p2p_port);
        }

        let info = finalize_created_instance(&state, id, &mut local_instance, rpc_port, p2p_port)
            .await
            .expect("finalize should publish running instance");

        assert_eq!(info.id, id);
        assert_eq!(info.status, InstanceStatus::Running);
        assert!(info
            .rpc_url
            .starts_with("http://svc.default.svc.cluster.local:"));
        let tracked = state
            .instances
            .read()
            .await
            .get(&id)
            .expect("instance should remain tracked")
            .clone();
        assert_eq!(tracked.status, InstanceStatus::Running);
        assert_eq!(
            tracked.rpc_host.as_deref(),
            Some("svc.default.svc.cluster.local")
        );
        assert!(tracked.prepared_volume.is_some());
    }

    #[tokio::test]
    async fn finalize_created_instance_aborts_when_delete_wins_lock_race() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.prepared_volume.provisioner = true_command();
        let state = Arc::new(AppState::new(config));
        let id = Uuid::new_v4();
        let mut local_instance = test_instance(
            id,
            "prepared-race",
            tempdir.path().join("prepared-race"),
            SystemTime::now(),
        );
        local_instance.backend = InstanceBackend::PreparedVolume;
        local_instance.requested_backend = InstanceBackend::PreparedVolume;
        local_instance.prepared_volume = Some(prepared_volume_test_state());
        let rpc_port = local_instance.rpc_port;
        let p2p_port = local_instance.p2p_port;
        std::fs::create_dir_all(&local_instance.datadir).expect("datadir");
        {
            let mut ports = state.allocated_ports.write().await;
            ports.insert(rpc_port);
            ports.insert(p2p_port);
        }

        let mut instances = state.instances.write().await;
        instances.insert(id, local_instance.clone());
        let state_for_finalize = state.clone();
        let mut finalize_instance = local_instance.clone();
        let finalize_task = tokio::spawn(async move {
            finalize_created_instance(
                &state_for_finalize,
                id,
                &mut finalize_instance,
                rpc_port,
                p2p_port,
            )
            .await
        });
        tokio::task::yield_now().await;
        instances.remove(&id);
        drop(instances);

        let err = finalize_task
            .await
            .expect("finalize task should not panic")
            .expect_err("deleted instance should abort");

        assert_eq!(err.0, StatusCode::CONFLICT);
        let Json(error) = err.1;
        assert_eq!(error.code, "CREATION_ABORTED");
        assert!(!state.instances.read().await.contains_key(&id));
        assert!(!local_instance.datadir.exists());
        let ports = state.allocated_ports.read().await;
        assert!(!ports.contains(&rpc_port));
        assert!(!ports.contains(&p2p_port));
    }

    #[tokio::test]
    async fn create_aborts_when_delete_removes_starting_placeholder() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let provisioner = tempdir.path().join("blocking-provisioner.sh");
        let started = tempdir.path().join("provisioner-started");
        let resume = tempdir.path().join("provisioner-resume");
        fs::write(
            &provisioner,
            format!(
                r#"#!/usr/bin/env bash
set -euo pipefail
if [[ "${{1:-}}" == "create" ]]; then
  touch "{started}"
  while [[ ! -e "{resume}" ]]; do
    sleep 0.02
  done
  printf '%s\n' '{{"namespace":"shadowfork","service_name":"svc","pod_name":"pod","pvc_name":"pvc","pv_name":"pv","volume_id":"vol-test","availability_zone":"us-east-1f","resource_scope":"scope-a","rpc_host":"svc.shadowfork.svc.cluster.local","base_height":200}}'
  exit 0
elif [[ "${{1:-}}" == "delete" ]]; then
  exit 0
else
  exit 64
fi
"#,
                started = started.display(),
                resume = resume.display()
            ),
        )
        .expect("write provisioner");
        let mut permissions = fs::metadata(&provisioner).expect("metadata").permissions();
        use std::os::unix::fs::PermissionsExt;
        permissions.set_mode(0o755);
        fs::set_permissions(&provisioner, permissions).expect("chmod");

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.dogecoin_cli_path = true_command();
        config.prepared_volume.provisioner = provisioner;
        config.prepared_volume.namespace = "shadowfork".to_string();
        config.prepared_volume.resource_scope = "scope-a".to_string();
        config.prepared_volume.snapshot_id = Some("snap-123".to_string());
        config.prepared_volume.availability_zone = Some("us-east-1f".to_string());
        config.prepared_volume.image = "dogecoin:test".to_string();
        config.skip_port_bind_for_tests = true;
        let state = Arc::new(AppState::new(config));

        let create_state = state.clone();
        let create_task = tokio::spawn(async move {
            create_instance(
                State(create_state),
                Json(CreateInstanceRequest {
                    name: "delete-race".to_string(),
                    fork_height: None,
                    use_reflinks: None,
                    disabled_features: None,
                }),
            )
            .await
        });

        let wait_started = async {
            while !started.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(5), wait_started)
            .await
            .expect("provisioner should start");

        let (id, rpc_port, p2p_port) = {
            let instances = state.instances.read().await;
            let instance = instances
                .values()
                .find(|instance| instance.name == "delete-race")
                .expect("starting placeholder should be visible");
            (instance.id, instance.rpc_port, instance.p2p_port)
        };
        delete_instance_inner(&state, id)
            .await
            .expect("delete should remove starting placeholder");
        fs::write(&resume, b"resume").expect("resume provisioner");

        let create_result = create_task.await.expect("create task should not panic");
        let Err((status, Json(error))) = create_result else {
            panic!("create should abort after concurrent delete");
        };
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(error.code, "CREATION_ABORTED");
        assert!(!state.instances.read().await.contains_key(&id));
        let ports = state.allocated_ports.read().await;
        assert!(!ports.contains(&rpc_port));
        assert!(!ports.contains(&p2p_port));
    }

    #[test]
    fn parse_height_marker_accepts_plain_integer() {
        assert_eq!(parse_height_marker("12345\n").unwrap(), 12345);
    }

    #[test]
    fn parse_height_marker_accepts_json_height() {
        assert_eq!(parse_height_marker(r#"{"height":12345}"#).unwrap(), 12345);
    }

    #[test]
    fn parse_rpc_block_count_value_reports_context_for_non_numeric_heights() {
        let source_err = parse_rpc_block_count_value("not-a-height\n", "Source node")
            .expect_err("source height should reject non-numeric output");
        assert!(source_err
            .to_string()
            .contains("Source node getblockcount returned non-numeric value"));

        let shadow_err = parse_rpc_block_count_value("{}", "Shadow fork")
            .expect_err("shadow height should reject non-numeric output");
        assert!(shadow_err
            .to_string()
            .contains("Shadow fork getblockcount returned non-numeric value"));
    }

    #[test]
    fn partial_prepared_volume_state_requires_core_resource_names() {
        let missing_service = anyhow::anyhow!(
            "provisioner failed\nPARTIAL_STATE_JSON={{\"namespace\":\"shadowfork\",\"pod_name\":\"pod\",\"pvc_name\":\"pvc\"}}"
        );
        assert!(parse_partial_prepared_volume_state(&missing_service).is_none());

        let missing_namespace = anyhow::anyhow!(
            "provisioner failed\nPARTIAL_STATE_JSON={{\"service_name\":\"svc\",\"pod_name\":\"pod\",\"pvc_name\":\"pvc\"}}"
        );
        assert!(parse_partial_prepared_volume_state(&missing_namespace).is_none());
    }

    #[test]
    fn requested_fork_height_prefers_live_source_over_stale_marker() {
        assert_eq!(requested_fork_height_error(150, Some(100), Some(200)), None);
    }

    #[test]
    fn requested_fork_height_uses_marker_when_source_unavailable() {
        let (code, message) =
            requested_fork_height_error(150, Some(100), None).expect("marker guard should reject");

        assert_eq!(code, "FORK_HEIGHT_AHEAD_OF_SOURCE_MARKER");
        assert!(message.contains("height marker 100"));
    }

    #[test]
    fn write_source_height_marker_is_monotonic() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let marker_path = tempdir.path().join("source-height.marker");
        let config = Config {
            bind_addr: default_bind_addr(),
            dogecoind_path: PathBuf::from("/usr/local/bin/dogecoind"),
            dogecoin_cli_path: PathBuf::from("/usr/local/bin/dogecoin-cli"),
            data_root: tempdir.path().join("instances"),
            testnet_rpc: RpcConfig {
                host: "127.0.0.1".to_string(),
                port: 44555,
                user: "user".to_string(),
                password: "pass".to_string(),
            },
            port_range: default_port_range(),
            skip_port_bind_for_tests: false,
            fail_persist_instance_metadata_for_tests: false,
            max_instances: default_max_instances(),
            instance_backend: InstanceBackend::LocalCopy,
            max_concurrent_creates: default_max_concurrent_creates(),
            default_use_reflinks: default_use_reflinks(),
            instance_dbcache_mb: default_instance_dbcache_mb(),
            instance_maxmempool_mb: default_instance_maxmempool_mb(),
            instance_rpc_workqueue: default_instance_rpc_workqueue(),
            instance_rpc_threads: default_instance_rpc_threads(),
            prepared_volume: PreparedVolumeConfig::default(),
            source_height_marker: Some(marker_path.clone()),
            source_flush_before_copy: default_source_flush_before_copy(),
            source_flush_timeout_secs: default_source_flush_timeout_secs(),
            warm_pool_size: default_warm_pool_size(),
            stale_instance_warning_age_secs: default_stale_instance_warning_age_secs(),
            gc_default_min_age_secs: default_gc_default_min_age_secs(),
            gc_default_limit: default_gc_default_limit(),
            recovery_auto_cleanup_stale: default_recovery_auto_cleanup_stale(),
            api_key: None,
            source_datadir: tempdir.path().join("source"),
            network: default_network(),
        };

        write_source_height_marker(&config, 200).expect("write 200");
        write_source_height_marker(&config, 100).expect("write 100");

        let marker = fs::read_to_string(marker_path).expect("read marker");
        assert_eq!(marker.trim(), "200");
    }

    #[test]
    fn normalized_requested_fork_height_treats_zero_as_auto_detect() {
        assert_eq!(normalized_requested_fork_height(Some(0)), None);
        assert_eq!(normalized_requested_fork_height(Some(42)), Some(42));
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

    #[test]
    fn visible_name_exists_ignores_warm_instances_and_supports_exclusion() {
        let warm_id = Uuid::new_v4();
        let live_id = Uuid::new_v4();
        let mut instances = HashMap::new();

        instances.insert(
            warm_id,
            ShadowInstance {
                id: warm_id,
                name: format!("{}candidate", WARM_INSTANCE_PREFIX),
                backend: InstanceBackend::LocalCopy,
                requested_backend: InstanceBackend::LocalCopy,
                backend_fallback_reason: None,
                requested_fork_height: None,
                fork_height: 123,
                rpc_port: 18443,
                p2p_port: 18444,
                rpc_host: None,
                datadir: PathBuf::from("/tmp/warm"),
                rpc_user: "shadow".to_string(),
                rpc_password: "shadow".to_string(),
                pid: None,
                prepared_volume: None,
                created_at: SystemTime::UNIX_EPOCH,
                status: InstanceStatus::Warm,
            },
        );
        instances.insert(
            live_id,
            ShadowInstance {
                id: live_id,
                name: "claimed".to_string(),
                backend: InstanceBackend::LocalCopy,
                requested_backend: InstanceBackend::LocalCopy,
                backend_fallback_reason: None,
                requested_fork_height: Some(123),
                fork_height: 123,
                rpc_port: 18445,
                p2p_port: 18446,
                rpc_host: None,
                datadir: PathBuf::from("/tmp/live"),
                rpc_user: "shadow".to_string(),
                rpc_password: "shadow".to_string(),
                pid: None,
                prepared_volume: None,
                created_at: SystemTime::UNIX_EPOCH,
                status: InstanceStatus::Running,
            },
        );

        assert!(!visible_name_exists(&instances, "__warm-candidate", None));
        assert!(visible_name_exists(&instances, "claimed", None));
        assert!(!visible_name_exists(&instances, "claimed", Some(live_id)));
    }
}
