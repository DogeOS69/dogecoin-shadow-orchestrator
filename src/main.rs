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

mod block_builder;

use std::collections::{BTreeSet, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::net::{IpAddr, SocketAddr};
use std::os::unix::process::CommandExt;
use std::path::{Path as FsPath, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime};

use axum::{
    body::Bytes,
    extract::{Path, Query, Request, State},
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
use tokio::io::{AsyncReadExt, AsyncWriteExt};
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

    /// Default timeout for per-fork dogecoind startup during create, in seconds.
    /// Request body `startup_timeout_secs` overrides this for slow bootstrap paths.
    #[serde(default = "default_instance_startup_timeout_secs")]
    pub instance_startup_timeout_secs: u64,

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

    /// API key required in the `X-API-Key` header. Startup refuses an empty key,
    /// and refuses a missing key unless `allow_unauthenticated` is set with a
    /// loopback bind address.
    pub api_key: Option<String>,

    /// Explicit opt-out of API authentication (`ALLOW_UNAUTHENTICATED=true`).
    /// Only accepted when `bind_addr` is a loopback address.
    #[serde(default)]
    pub allow_unauthenticated: bool,

    /// Which Dogecoin RPC methods `POST /v1/shadowforks/{id}/rpc` forwards.
    #[serde(default)]
    pub rpc_proxy: RpcProxyPolicy,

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
    #[serde(default = "default_prepared_volume_max_forward_blocks")]
    pub max_forward_blocks: u64,
}

const PREPARED_VOLUME_PLACEHOLDER_IMAGE: &str = "docker.io/dogeos69/dogecoin:1.14.9";
const PREPARED_CREATE_UNCERTAIN: &str = "PREPARED_CREATE_UNCERTAIN";
const PREPARED_FORWARD_DELTA_TOO_LARGE: &str = "PREPARED_FORWARD_DELTA_TOO_LARGE";
const DEFAULT_PREPARED_VOLUME_MAX_FORWARD_BLOCKS: u64 = 10_000;
const AUDIT_DIR_NAME: &str = "audit";
const AUDIT_FILE_NAME: &str = "shadowfork-events.jsonl";
const MAX_AUDIT_TAIL_BYTES: usize = 16 * 1024 * 1024;
static AUDIT_APPEND_LOCK: Mutex<()> = Mutex::new(());
const PREPARED_VOLUME_STATE_FILE: &str = "prepared-volume-state.json";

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
            max_forward_blocks: default_prepared_volume_max_forward_blocks(),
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
        .and_then(|v| v.trim().parse().ok())
        .filter(|v| *v > 0)
}

fn default_prepared_volume_max_forward_blocks() -> u64 {
    match std::env::var("PREPARED_VOLUME_MAX_FORWARD_BLOCKS") {
        Ok(value) => match value.trim().parse::<u64>() {
            Ok(parsed) => parsed,
            Err(e) => {
                warn!(
                    "Invalid PREPARED_VOLUME_MAX_FORWARD_BLOCKS value {:?}; using default {}: {}",
                    value, DEFAULT_PREPARED_VOLUME_MAX_FORWARD_BLOCKS, e
                );
                DEFAULT_PREPARED_VOLUME_MAX_FORWARD_BLOCKS
            }
        },
        Err(_) => DEFAULT_PREPARED_VOLUME_MAX_FORWARD_BLOCKS,
    }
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

fn default_instance_startup_timeout_secs() -> u64 {
    std::env::var("INSTANCE_STARTUP_TIMEOUT_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|v| *v > 0)
        .unwrap_or(1800)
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

fn prepared_forward_delta_error(
    requested_height: u64,
    prepared_base_height: u64,
    max_forward_blocks: u64,
    source_height: Option<u64>,
) -> Option<(&'static str, String)> {
    let delta = requested_height.saturating_sub(prepared_base_height);
    if delta <= max_forward_blocks {
        return None;
    }

    let source_height_msg = source_height
        .map(|height| height.to_string())
        .unwrap_or_else(|| "unknown".to_string());
    Some((
        PREPARED_FORWARD_DELTA_TOO_LARGE,
        format!(
            "Requested fork_height {} is {} blocks above prepared snapshot base height {}, which exceeds PREPARED_VOLUME_MAX_FORWARD_BLOCKS={}. Current source height: {}. Rebuild the prepared snapshot closer to the requested height or raise the limit explicitly.",
            requested_height, delta, prepared_base_height, max_forward_blocks, source_height_msg
        ),
    ))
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

/// Sort key for `blkNNNNN.dat` / `revNNNNN.dat`: the file number, with any
/// non-numeric name after all numbered files.
fn block_file_sort_key(name: &str) -> (u64, String) {
    let number = name
        .get(3..)
        .and_then(|rest| rest.strip_suffix(".dat"))
        .and_then(|digits| digits.parse::<u64>().ok())
        .unwrap_or(u64::MAX);
    (number, name.to_string())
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
    // Symlink targets must be absolute: a relative source path would resolve
    // against the destination directory.
    let src = &fs::canonicalize(src)?;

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

    // Numeric order: the newest (appendable) file must sort last even past
    // blk99999.dat.
    blk_files.sort_by_key(|name| block_file_sort_key(name));
    rev_files.sort_by_key(|name| block_file_sort_key(name));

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

/// The source node's base datadir (`-datadir`): the chain data itself for main,
/// its parent for test (`testnet3`) and regtest (`regtest`).
fn source_base_datadir(source_datadir: &FsPath, network: &str) -> Option<PathBuf> {
    match network {
        "main" => Some(source_datadir.to_path_buf()),
        "test" | "regtest" => source_datadir.parent().map(FsPath::to_path_buf),
        _ => None,
    }
}

/// Block-index snapshot root of the source node, resolved the way dogecoind
/// resolves it for `-datadir=<base>`: the first existing `shadow-snapshots`
/// directory in the base datadir or its parent, else `<base>/shadow-snapshots`.
/// Instances read `<root>/<network>/blockindex.dat` in place (read-only, at
/// startup only), so it is shared rather than copied per instance.
fn source_snapshot_root(source_datadir: &FsPath, network: &str) -> Option<PathBuf> {
    let base = source_base_datadir(source_datadir, network)?;
    let candidates = [
        Some(base.join("shadow-snapshots")),
        base.parent().map(|parent| parent.join("shadow-snapshots")),
    ];
    Some(
        candidates
            .into_iter()
            .flatten()
            .find(|candidate| candidate.is_dir())
            .unwrap_or_else(|| base.join("shadow-snapshots")),
    )
}

/// Snapshot format dogecoind `shadowfork-snapshot-v3` reads.
const SNAPSHOT_FORMAT_VERSION: u32 = 3;
const SNAPSHOT_MAGIC: &[u8; 8] = b"sfblkidx";

#[derive(Debug, PartialEq, Eq)]
enum SnapshotFileStatus {
    /// Header says format 3. Integrity and freshness are checked by dogecoind.
    Compatible,
    Missing,
    /// Readable but not a format-3 snapshot (`None`: not a snapshot at all).
    WrongFormat(Option<u32>),
    Unreadable(String),
}

/// Header compatibility check of a snapshot file (magic + format version). It
/// does not establish integrity or freshness: dogecoind checks those and falls
/// back to the normal block-index load when they don't hold.
fn snapshot_file_status(path: &FsPath) -> SnapshotFileStatus {
    let mut file = match File::open(path) {
        Ok(file) => file,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return SnapshotFileStatus::Missing,
        Err(e) => return SnapshotFileStatus::Unreadable(e.to_string()),
    };
    let mut header = [0u8; 12];
    if let Err(e) = file.read_exact(&mut header) {
        return if e.kind() == io::ErrorKind::UnexpectedEof {
            SnapshotFileStatus::WrongFormat(None)
        } else {
            SnapshotFileStatus::Unreadable(e.to_string())
        };
    }
    if &header[..8] != SNAPSHOT_MAGIC {
        return SnapshotFileStatus::WrongFormat(None);
    }
    let version = u32::from_le_bytes([header[8], header[9], header[10], header[11]]);
    if version == SNAPSHOT_FORMAT_VERSION {
        SnapshotFileStatus::Compatible
    } else {
        SnapshotFileStatus::WrongFormat(Some(version))
    }
}

/// Source snapshot file for this config, if the network has one.
fn source_snapshot_file(config: &Config) -> Option<PathBuf> {
    source_snapshot_root(&config.source_datadir, &config.network)
        .map(|root| root.join(&config.network).join("blockindex.dat"))
}

/// One log line per create saying whether the fork can start from the snapshot.
fn log_source_snapshot_status(config: &Config, instance_id: Uuid, use_snapshot: bool) {
    if !use_snapshot {
        info!(
            "Block-index snapshot disabled for instance {} by request",
            instance_id
        );
        return;
    }
    let Some(path) = source_snapshot_file(config) else {
        return;
    };
    let hint =
        "build one with `shadow-orchestrator build-snapshot` while the source node is stopped; \
                until then dogecoind uses the normal (slower) block-index load";
    match snapshot_file_status(&path) {
        SnapshotFileStatus::Compatible => info!(
            "Instance {} will load its block index with the snapshot {}",
            instance_id,
            path.display()
        ),
        SnapshotFileStatus::Missing => warn!(
            "No block-index snapshot at {} for instance {}; {}",
            path.display(),
            instance_id,
            hint
        ),
        SnapshotFileStatus::WrongFormat(version) => warn!(
            "Block-index snapshot {} is not format {} (found {:?}) and will be ignored for instance {}; {}",
            path.display(),
            SNAPSHOT_FORMAT_VERSION,
            version,
            instance_id,
            hint
        ),
        SnapshotFileStatus::Unreadable(e) => warn!(
            "Cannot read block-index snapshot {} for instance {}: {}; dogecoind will use the normal block-index load",
            path.display(),
            instance_id,
            e
        ),
    }
}

/// Arguments of `shadow-orchestrator build-snapshot`: only `--conf <path>`. No
/// pass-through: dogecoind takes the last occurrence of an option, so extra
/// arguments could silently change the datadir, network, root or mode.
fn parse_build_snapshot_args(args: &[String]) -> Result<Option<PathBuf>, String> {
    match args {
        [] => Ok(None),
        [flag, path] if flag == "--conf" && !path.is_empty() => Ok(Some(PathBuf::from(path))),
        _ => Err(
            "usage: shadow-orchestrator build-snapshot [--conf <source dogecoin.conf>]\n\
             Reads DOGECOIND_PATH, SOURCE_DATADIR and NETWORK from the environment. \
             The source node must be stopped."
                .to_string(),
        ),
    }
}

/// dogecoind arguments that build the source snapshot into `root`. Every
/// network selector is pinned so a conf file can't switch the chain.
fn build_snapshot_argv(
    base_datadir: &FsPath,
    network: &str,
    root: &FsPath,
    conf: Option<&FsPath>,
) -> Vec<String> {
    let mut argv = vec![format!("-datadir={}", base_datadir.display())];
    if let Some(conf) = conf {
        argv.push(format!("-conf={}", conf.display()));
    }
    argv.extend([
        "-shadowfork=0".to_string(),
        format!("-testnet={}", u8::from(network == "test")),
        format!("-regtest={}", u8::from(network == "regtest")),
        // Instances run with txindex=1; dogecoind refuses a changed txindex setting.
        "-txindex=1".to_string(),
        "-daemon=0".to_string(),
        "-server=0".to_string(),
        "-listen=0".to_string(),
        "-printtoconsole=1".to_string(),
        format!("-shadowforksnapshotroot={}", root.display()),
        "-buildshadowforksnapshot=1".to_string(),
    ]);
    argv
}

/// Build (or refresh) the source node's block-index snapshot with
/// `dogecoind -buildshadowforksnapshot`. The source node must be stopped:
/// dogecoind takes the datadir lock and refuses while the node runs. This never
/// stops or signals any process.
fn build_source_snapshot(
    dogecoind: &FsPath,
    source_datadir: &FsPath,
    network: &str,
    conf: Option<&FsPath>,
) -> anyhow::Result<PathBuf> {
    use std::os::unix::fs::MetadataExt;

    let base = source_base_datadir(source_datadir, network).ok_or_else(|| {
        anyhow::anyhow!(
            "NETWORK must be main, test or regtest (got {:?}) and SOURCE_DATADIR must have a parent",
            network
        )
    })?;
    let capabilities = ensure_dogecoind_capabilities(dogecoind)?;
    if !capabilities.snapshot_v3 {
        anyhow::bail!(
            "{} does not advertise {}; build dogecoind from DogeOS69/dogecoin feat/shadow \
             (with the v3 snapshot) and --enable-shadowfork",
            dogecoind.display(),
            SNAPSHOT_CAPABILITY
        );
    }
    let root = source_snapshot_root(source_datadir, network)
        .ok_or_else(|| anyhow::anyhow!("no snapshot root for network {}", network))?;
    fs::create_dir_all(&root)
        .map_err(|e| anyhow::anyhow!("cannot create {}: {}", root.display(), e))?;
    let output_path = root.join(network).join("blockindex.dat");

    // dogecoind replaces the file by renaming a unique temp file over it, so a
    // successful build always leaves a new inode. Holding the old file open
    // keeps its inode from being reused meanwhile.
    let previous = File::open(&output_path).ok();
    let previous_identity = previous
        .as_ref()
        .and_then(|file| file.metadata().ok())
        .map(|meta| (meta.dev(), meta.ino()));

    let argv = build_snapshot_argv(&base, network, &root, conf);
    info!("Running {} {}", dogecoind.display(), argv.join(" "));
    let output = std::process::Command::new(dogecoind)
        .args(&argv)
        .stdin(Stdio::null())
        .output()
        .map_err(|e| anyhow::anyhow!("cannot run {}: {}", dogecoind.display(), e))?;
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    for line in text.lines() {
        info!("dogecoind: {}", line);
    }
    if !output.status.success() {
        if text.contains("Cannot obtain a lock") {
            anyhow::bail!(
                "the source datadir {} is locked: the source node is running (or another process \
                 uses the datadir). Stop it first; this command never stops it",
                base.display()
            );
        }
        let tail: Vec<&str> = text.lines().rev().take(15).collect();
        anyhow::bail!(
            "dogecoind -buildshadowforksnapshot failed ({}):\n{}",
            output.status,
            tail.into_iter().rev().collect::<Vec<_>>().join("\n")
        );
    }

    let new_identity = fs::metadata(&output_path)
        .map(|meta| (meta.dev(), meta.ino()))
        .map_err(|e| {
            anyhow::anyhow!(
                "dogecoind exited without writing {}: {}",
                output_path.display(),
                e
            )
        })?;
    drop(previous);
    if previous_identity == Some(new_identity) {
        anyhow::bail!(
            "dogecoind exited successfully but {} was not replaced",
            output_path.display()
        );
    }
    match snapshot_file_status(&output_path) {
        SnapshotFileStatus::Compatible => Ok(output_path),
        status => anyhow::bail!(
            "{} is not a format {} snapshot after the build: {:?}",
            output_path.display(),
            SNAPSHOT_FORMAT_VERSION,
            status
        ),
    }
}

/// `shadow-orchestrator build-snapshot [--conf <path>]`: an explicit admin step,
/// run while the source node is stopped.
fn run_build_snapshot_command(args: &[String]) -> anyhow::Result<()> {
    let conf = parse_build_snapshot_args(args).map_err(anyhow::Error::msg)?;
    let dogecoind = PathBuf::from(
        std::env::var("DOGECOIND_PATH")
            .unwrap_or_else(|_| "/opt/dogecoin/bin/dogecoind".to_string()),
    );
    let source_datadir = PathBuf::from(
        std::env::var("SOURCE_DATADIR")
            .map_err(|_| anyhow::anyhow!("SOURCE_DATADIR is required"))?,
    );
    let network = default_network();
    let path = build_source_snapshot(&dogecoind, &source_datadir, &network, conf.as_deref())?;
    let size = fs::metadata(&path).map(|meta| meta.len()).unwrap_or(0);
    info!(
        "Block-index snapshot written: {} ({} bytes). Instances created from now on use it; \
         restart the source node.",
        path.display(),
        size
    );
    Ok(())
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
    pub requested_fork_height: Option<u64>,
    pub fork_height: u64,
    pub rpc_port: u16,
    pub p2p_port: u16,
    pub rpc_host: Option<String>,
    pub datadir: PathBuf,
    pub rpc_user: String,
    pub rpc_password: String,
    pub pid: Option<ChildPid>,
    pub prepared_volume: Option<PreparedVolumeInstanceState>,
    pub health_degraded: bool,
    pub runtime_actual_height: Option<u64>,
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
    #[serde(default)]
    health_degraded: bool,
    #[serde(default)]
    runtime_actual_height: Option<u64>,
}

impl From<&ShadowInstance> for InstanceMetadata {
    fn from(inst: &ShadowInstance) -> Self {
        Self {
            version: 1,
            id: inst.id,
            name: inst.name.clone(),
            backend: inst.backend,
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
            health_degraded: inst.health_degraded,
            runtime_actual_height: inst.runtime_actual_height,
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
            health_degraded: self.health_degraded,
            runtime_actual_height: self.runtime_actual_height,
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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requested_fork_height: Option<u64>,
    pub fork_height: u64,
    #[serde(skip_serializing_if = "is_false")]
    pub health_degraded: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub actual_height: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prepared_base_height: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub forward_imported_blocks: Option<u64>,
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

fn is_false(value: &bool) -> bool {
    !*value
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
        let clamped_to_prepared_base = matches!(
            (
                inst.backend,
                inst.requested_fork_height,
                prepared_base_height
            ),
            (InstanceBackend::PreparedVolume, Some(requested), Some(base))
                if requested > 0 && base > requested && inst.fork_height == base
        );
        let forward_imported_blocks = match (
            inst.backend,
            inst.requested_fork_height,
            prepared_base_height,
        ) {
            (InstanceBackend::PreparedVolume, Some(requested), Some(base))
                if requested > base && inst.fork_height >= requested =>
            {
                Some(requested - base)
            }
            _ => None,
        };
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
            requested_fork_height: inst.requested_fork_height,
            fork_height: inst.fork_height,
            health_degraded: inst.health_degraded,
            actual_height: inst.runtime_actual_height,
            prepared_base_height,
            forward_imported_blocks,
            clamped_to_prepared_base,
            rpc_port: inst.rpc_port,
            p2p_port: inst.p2p_port,
            rpc_url: rpc_http_url(
                inst.rpc_host.as_deref().unwrap_or("127.0.0.1"),
                inst.rpc_port,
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
    /// The caller requested this fork height. Local-copy instances roll back
    /// exactly; prepared-volume instances may clamp upward to the prepared base.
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
    suppress_ibd_logs: bool,
    skip_versionbits_warnings: bool,
    startup_cut: bool,
}

impl Default for ForkFeatures {
    fn default() -> Self {
        Self {
            source_flush: true,
            // dogecoind (capability `shadowfork-snapshot-v3`) uses the snapshot only as
            // a load-order hint, with or without a startup cut; a missing or stale file
            // only slows startup down. Spawns turn it off for binaries without v3.
            use_snapshot: true,
            defer_chainstate_flush: true,
            fast_block_index_candidates: true,
            instant_mining: true,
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
                // Removed from the fork (redundant); accepted so existing clients keep working.
                "skip_rewind" => warn!("disabled feature 'skip_rewind' is deprecated and ignored"),
                "suppress_ibd_logs" => features.suppress_ibd_logs = false,
                "skip_versionbits_warnings" => features.skip_versionbits_warnings = false,
                "startup_cut" => features.startup_cut = false,
                other => {
                    return Err(format!(
                        "Unknown disabled feature '{}'. Supported values: source_flush, snapshot, defer_chainstate_flush, fast_block_index_candidates, instant_mining, suppress_ibd_logs, skip_versionbits_warnings, startup_cut",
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

    fn chain_lock(&self, id: Uuid) -> Arc<tokio::sync::Mutex<()>> {
        self.chain_locks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(id)
            .or_default()
            .clone()
    }

    fn forget_chain_lock(&self, id: Uuid) {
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

fn counts_towards_instance_limit(instance: &ShadowInstance) -> bool {
    matches!(
        instance.status,
        InstanceStatus::Starting | InstanceStatus::Running | InstanceStatus::Warm
    )
}

// =============================================================================
// Core Implementation Functions
// =============================================================================

/// Whether a credential survives a round trip through dogecoin.conf syntax:
/// '#' starts a comment, a line break would add keys, and the parser trims
/// surrounding whitespace.
fn cli_credential_is_representable(value: &str) -> bool {
    !value.contains(['#', '\n', '\r', '\0']) && value.trim() == value
}

/// Write dogecoin-cli RPC credentials to a private (0600) temp conf file so the
/// password never appears on the dogecoin-cli command line (`/proc/<pid>/cmdline`
/// is world-readable). Returns the file (deleted on drop) and the `-datadir`/`-conf`
/// arguments that point dogecoin-cli at it. dogecoin-cli requires `-datadir` to
/// exist and reads an absolute `-conf` path as is.
fn cli_credentials_file(
    user: &str,
    password: &str,
) -> anyhow::Result<(tempfile::NamedTempFile, Vec<String>)> {
    if [user, password]
        .iter()
        .any(|value| !cli_credential_is_representable(value))
    {
        anyhow::bail!(
            "RPC credentials must not contain '#', line breaks, NUL bytes or leading/trailing whitespace"
        );
    }
    let mut file = tempfile::Builder::new()
        .prefix("shadow-orchestrator-cli-")
        .suffix(".conf")
        .tempfile()?;
    write!(file, "rpcuser={}\nrpcpassword={}\n", user, password)?;
    file.flush()?;
    let path = file.path().to_path_buf();
    let dir = path
        .parent()
        .ok_or_else(|| anyhow::anyhow!("temp conf {} has no parent", path.display()))?;
    let args = vec![
        format!("-datadir={}", dir.display()),
        format!("-conf={}", path.display()),
    ];
    Ok((file, args))
}

/// Execute dogecoin-cli with the given connection arguments, method, and params
async fn run_cli(
    cli_path: &PathBuf,
    connection_args: &[String],
    credentials: (&str, &str),
    method: &str,
    params: &[&str],
) -> anyhow::Result<String> {
    run_cli_with_timeout(
        cli_path,
        connection_args,
        credentials,
        method,
        params,
        Duration::from_secs(30),
    )
    .await
}

/// Execute dogecoin-cli with a configurable timeout. `credentials` (user,
/// password) are passed through a private conf file, never on argv.
async fn run_cli_with_timeout(
    cli_path: &PathBuf,
    connection_args: &[String],
    credentials: (&str, &str),
    method: &str,
    params: &[&str],
    timeout: Duration,
) -> anyhow::Result<String> {
    let (_credentials_file, credential_args) = cli_credentials_file(credentials.0, credentials.1)?;
    let mut cmd = TokioCommand::new(cli_path);
    for arg in credential_args.iter().chain(connection_args) {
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

/// Connection arguments for an instance. Credentials are not included: they go
/// through `cli_credentials_file`.
fn instance_cli_args(instance: &ShadowInstance, timeout: Option<Duration>) -> Vec<String> {
    let mut args = vec![format!("-rpcport={}", instance.rpc_port)];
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
    run_cli_with_timeout(
        &config.dogecoin_cli_path,
        &args,
        (&instance.rpc_user, &instance.rpc_password),
        method,
        params,
        timeout,
    )
    .await
}

/// Shell out to dogecoin-cli for an instance-specific RPC call
async fn call_rpc(
    config: &Config,
    instance: &ShadowInstance,
    method: &str,
    params: &[&str],
) -> anyhow::Result<String> {
    let args = instance_cli_args(instance, None);
    run_cli(
        &config.dogecoin_cli_path,
        &args,
        (&instance.rpc_user, &instance.rpc_password),
        method,
        params,
    )
    .await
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
        format!("-rpcclienttimeout={}", timeout.as_secs().max(1)),
    ];
    run_cli_with_timeout(
        &config.dogecoin_cli_path,
        &args,
        (&config.testnet_rpc.user, &config.testnet_rpc.password),
        method,
        params,
        timeout,
    )
    .await
}

#[derive(Debug, Clone)]
struct JsonRpcEndpoint {
    url: String,
    user: String,
    password: String,
}

fn source_json_rpc_endpoint(config: &Config) -> JsonRpcEndpoint {
    JsonRpcEndpoint {
        url: rpc_http_url(&config.testnet_rpc.host, config.testnet_rpc.port),
        user: config.testnet_rpc.user.clone(),
        password: config.testnet_rpc.password.clone(),
    }
}

fn rpc_http_url(host: &str, port: u16) -> String {
    format!("http://{}:{}", rpc_url_host(host), port)
}

fn rpc_url_host(host: &str) -> String {
    let host = host.trim();
    if host.starts_with('[') && host.ends_with(']') {
        return host.to_string();
    }
    match host.parse::<IpAddr>() {
        Ok(IpAddr::V6(_)) => format!("[{}]", host),
        _ => host.to_string(),
    }
}

#[derive(Debug, Deserialize)]
struct JsonRpcBatchResponse {
    id: u64,
    result: Option<String>,
    error: Option<serde_json::Value>,
}

async fn fetch_source_block_hashes(
    config: &Config,
    start_height: u64,
    end_height: u64,
    timeout: Duration,
) -> Result<Vec<String>, (String, &'static str)> {
    if start_height > end_height {
        return Ok(Vec::new());
    }

    let client = reqwest::Client::builder()
        .timeout(timeout)
        .build()
        .map_err(|e| {
            (
                format!("Failed to create source block-hash HTTP client: {}", e),
                "BOOTSTRAP_FAILED",
            )
        })?;
    let endpoint = source_json_rpc_endpoint(config);
    let total = (end_height - start_height + 1) as usize;
    let mut hashes = Vec::with_capacity(total);
    let batch_size = 10_000_u64;
    let mut height = start_height;

    while height <= end_height {
        let count = (end_height - height + 1).min(batch_size);
        let batch: Vec<_> = (0..count)
            .map(|offset| {
                json!({
                    "jsonrpc": "1.0",
                    "id": offset,
                    "method": "getblockhash",
                    "params": [height + offset],
                })
            })
            .collect();
        let response = client
            .post(&endpoint.url)
            .basic_auth(&endpoint.user, Some(&endpoint.password))
            .json(&batch)
            .send()
            .await
            .map_err(|e| {
                (
                    format!(
                        "Source node unreachable while fetching block hashes {}..{}: {}",
                        height,
                        height + count - 1,
                        e
                    ),
                    "BOOTSTRAP_FAILED",
                )
            })?;
        let status = response.status();
        let text = response.text().await.map_err(|e| {
            (
                format!("Failed to read source block-hash batch response: {}", e),
                "BOOTSTRAP_FAILED",
            )
        })?;
        if !status.is_success() {
            return Err((
                format!(
                    "Source block-hash batch {}..{} failed with HTTP {}: {}",
                    height,
                    height + count - 1,
                    status,
                    text
                ),
                "BOOTSTRAP_FAILED",
            ));
        }

        let mut results: Vec<Option<String>> = vec![None; count as usize];
        let replies: Vec<JsonRpcBatchResponse> = serde_json::from_str(&text).map_err(|e| {
            (
                format!("Failed to parse source block-hash batch response: {}", e),
                "BOOTSTRAP_FAILED",
            )
        })?;
        for reply in replies {
            if reply.id >= count {
                return Err((
                    format!(
                        "Source block-hash batch returned unexpected id {} for range {}..{}",
                        reply.id,
                        height,
                        height + count - 1
                    ),
                    "BOOTSTRAP_FAILED",
                ));
            }
            if let Some(error) = reply.error {
                return Err((
                    format!(
                        "Source getblockhash failed at height {}: {}",
                        height + reply.id,
                        error
                    ),
                    "BOOTSTRAP_FAILED",
                ));
            }
            let hash = reply.result.ok_or_else(|| {
                (
                    format!(
                        "Source getblockhash returned no result at height {}",
                        height + reply.id
                    ),
                    "BOOTSTRAP_FAILED",
                )
            })?;
            results[reply.id as usize] = Some(hash);
        }
        for (offset, hash) in results.into_iter().enumerate() {
            hashes.push(hash.ok_or_else(|| {
                (
                    format!(
                        "Source getblockhash missing response at height {}",
                        height + offset as u64
                    ),
                    "BOOTSTRAP_FAILED",
                )
            })?);
        }

        height += count;
    }

    Ok(hashes)
}

fn block_header_hash_hex(header: &[u8]) -> String {
    let header: &[u8; 80] = header
        .try_into()
        .expect("Dogecoin block header hash requires exactly 80 bytes");
    block_builder::dogecoin_block_header_hash_hex(header)
}

#[derive(Debug, Clone)]
struct ForwardBlockLocation {
    path: PathBuf,
    offset: u64,
    record_len: u64,
}

#[derive(Debug)]
enum ForwardBlockFileScanResult {
    Complete(u64),
    Exhausted {
        found_count: usize,
        scanned_records: usize,
        budget: usize,
    },
}

const FORWARD_BLOCK_FILE_SCAN_BUDGET_EXTRA: usize = 50_000;
const FORWARD_BLOCK_FILE_SCAN_BUDGET_FACTOR: usize = 3;
const FORWARD_SOURCE_RAW_BLOCK_BATCH_SIZE: usize = 500;

const DOGECOIN_MAINNET_BLOCK_MAGIC: [u8; 4] = [0xc0, 0xc0, 0xc0, 0xc0];
const DOGECOIN_TESTNET_BLOCK_MAGIC: [u8; 4] = [0xfc, 0xc1, 0xb7, 0xdc];

fn block_magic_for_network(network: &str) -> Result<[u8; 4], (String, &'static str)> {
    match network {
        "main" => Ok(DOGECOIN_MAINNET_BLOCK_MAGIC),
        "test" => Ok(DOGECOIN_TESTNET_BLOCK_MAGIC),
        other => Err((
            format!(
                "forward loadblock import supports only NETWORK=test or NETWORK=main, got '{}'",
                other
            ),
            "INTERNAL_ERROR",
        )),
    }
}

fn forward_block_file_scan_record_budget(hash_count: usize) -> usize {
    hash_count
        .saturating_mul(FORWARD_BLOCK_FILE_SCAN_BUDGET_FACTOR)
        .saturating_add(FORWARD_BLOCK_FILE_SCAN_BUDGET_EXTRA)
        .max(hash_count)
}

fn write_forward_loadblock_file_from_source_blocks_with_budget(
    blocks_dir: PathBuf,
    hashes: Vec<String>,
    output_path: PathBuf,
    block_magic: [u8; 4],
    scan_record_budget: Option<usize>,
) -> anyhow::Result<ForwardBlockFileScanResult> {
    if hashes.is_empty() {
        anyhow::bail!("forward loadblock hash list is empty");
    }
    if !blocks_dir.is_dir() {
        anyhow::bail!(
            "source blocks directory does not exist: {}",
            blocks_dir.display()
        );
    }
    if let Some(parent) = output_path.parent() {
        fs::create_dir_all(parent)?;
    }

    let wanted: HashMap<String, usize> = hashes
        .iter()
        .enumerate()
        .map(|(idx, hash)| (hash.to_ascii_lowercase(), idx))
        .collect();
    let mut block_files = fs::read_dir(&blocks_dir)?
        .filter_map(|entry| entry.ok())
        .filter_map(|entry| {
            let path = entry.path();
            let name = path.file_name()?.to_str()?;
            if name.starts_with("blk") && name.ends_with(".dat") {
                Some(path)
            } else {
                None
            }
        })
        .collect::<Vec<_>>();
    block_files.sort_by_key(|path| {
        block_file_sort_key(
            path.file_name()
                .and_then(|n| n.to_str())
                .unwrap_or_default(),
        )
    });

    let tmp_path = output_path.with_extension("dat.tmp");
    let mut locations: Vec<Option<ForwardBlockLocation>> = vec![None; hashes.len()];
    let mut found_count = 0_usize;
    let mut matching_magic_records = 0_usize;

    for path in block_files.iter().rev() {
        let mut file = File::open(path)?;
        let file_len = file.metadata()?.len();
        loop {
            let offset = file.stream_position()?;
            let mut prefix = [0_u8; 8];
            match file.read_exact(&mut prefix) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break,
                Err(e) => return Err(e.into()),
            }

            if prefix.iter().all(|byte| *byte == 0) {
                break;
            }

            if prefix[..4] != block_magic {
                file.seek(SeekFrom::Start(offset + 1))?;
                continue;
            }

            let size = u32::from_le_bytes([prefix[4], prefix[5], prefix[6], prefix[7]]) as usize;
            if !(80..=128 * 1024 * 1024).contains(&size) {
                anyhow::bail!(
                    "source block file {} has invalid block record size {} at offset {}",
                    path.display(),
                    size,
                    offset
                );
            }
            matching_magic_records += 1;

            // Only the 80-byte header is needed to identify the block; skip
            // the rest of the record instead of reading it into memory.
            let record_end = offset + prefix.len() as u64 + size as u64;
            if record_end > file_len {
                break;
            }
            let mut header = [0_u8; 80];
            file.read_exact(&mut header)?;
            file.seek(SeekFrom::Start(record_end))?;

            let hash = block_header_hash_hex(&header);
            if let Some(index) = wanted.get(&hash).copied() {
                if locations[index].is_none() {
                    locations[index] = Some(ForwardBlockLocation {
                        path: path.clone(),
                        offset,
                        record_len: prefix.len() as u64 + size as u64,
                    });
                    found_count += 1;
                    if found_count == hashes.len() {
                        break;
                    }
                }
            }
            if let Some(budget) = scan_record_budget {
                if matching_magic_records >= budget {
                    return Ok(ForwardBlockFileScanResult::Exhausted {
                        found_count,
                        scanned_records: matching_magic_records,
                        budget,
                    });
                }
            }
        }
        if found_count == hashes.len() {
            break;
        }
    }

    let missing_index = locations.iter().position(Option::is_none);
    if let Some(index) = missing_index {
        let _ = fs::remove_file(&tmp_path);
        if matching_magic_records == 0 {
            anyhow::bail!(
                "source block files did not contain any records with expected network magic {}; check NETWORK and SOURCE_DATADIR",
                hex::encode(block_magic)
            );
        }
        anyhow::bail!(
            "source block files did not contain full forward range: found {}/{} blocks, first missing hash {}",
            found_count,
            hashes.len(),
            hashes[index]
        );
    }

    let mut output = File::create(&tmp_path)?;
    let mut bytes_written = 0_u64;
    let mut input_cache: Option<(PathBuf, File)> = None;

    for location in locations.into_iter().flatten() {
        let input = match input_cache.as_mut() {
            Some((cached_path, file)) if *cached_path == location.path => file,
            _ => {
                input_cache = Some((location.path.clone(), File::open(&location.path)?));
                &mut input_cache.as_mut().expect("input cache initialized").1
            }
        };
        input.seek(SeekFrom::Start(location.offset))?;
        let mut limited = input.take(location.record_len);
        let copied = io::copy(&mut limited, &mut output)?;
        if copied != location.record_len {
            let _ = fs::remove_file(&tmp_path);
            anyhow::bail!(
                "short read while writing forward loadblock file from {} at offset {}: copied {} of {} bytes",
                location.path.display(),
                location.offset,
                copied,
                location.record_len
            );
        }
        bytes_written += copied;
    }

    output.flush()?;
    drop(output);
    fs::rename(&tmp_path, &output_path)?;
    Ok(ForwardBlockFileScanResult::Complete(bytes_written))
}

#[cfg(test)]
fn write_forward_loadblock_file_from_source_blocks(
    blocks_dir: PathBuf,
    hashes: Vec<String>,
    output_path: PathBuf,
    block_magic: [u8; 4],
) -> anyhow::Result<u64> {
    match write_forward_loadblock_file_from_source_blocks_with_budget(
        blocks_dir,
        hashes,
        output_path,
        block_magic,
        None,
    )? {
        ForwardBlockFileScanResult::Complete(bytes) => Ok(bytes),
        ForwardBlockFileScanResult::Exhausted { .. } => {
            unreachable!("unbounded forward block-file scan cannot exhaust")
        }
    }
}

async fn write_forward_loadblock_file_from_source_rpc(
    config: &Config,
    hashes: &[String],
    output_path: PathBuf,
    block_magic: [u8; 4],
    timeout: Duration,
) -> Result<u64, (String, &'static str)> {
    if hashes.is_empty() {
        return Err((
            "forward loadblock hash list is empty".to_string(),
            "BOOTSTRAP_FAILED",
        ));
    }
    if let Some(parent) = output_path.parent() {
        tokio::fs::create_dir_all(parent).await.map_err(|e| {
            (
                format!(
                    "Failed to create forward loadblock output directory {}: {}",
                    parent.display(),
                    e
                ),
                "BOOTSTRAP_FAILED",
            )
        })?;
    }

    let client = reqwest::Client::builder()
        .timeout(timeout)
        .build()
        .map_err(|e| {
            (
                format!("Failed to create source raw-block HTTP client: {}", e),
                "BOOTSTRAP_FAILED",
            )
        })?;
    let endpoint = source_json_rpc_endpoint(config);
    let tmp_path = output_path.with_extension("dat.tmp");
    let result = async {
        let mut output = tokio::fs::File::create(&tmp_path).await.map_err(|e| {
            (
                format!(
                    "Failed to create forward loadblock temp file {}: {}",
                    tmp_path.display(),
                    e
                ),
                "BOOTSTRAP_FAILED",
            )
        })?;
        let mut bytes_written = 0_u64;

        for (chunk_index, chunk) in hashes
            .chunks(FORWARD_SOURCE_RAW_BLOCK_BATCH_SIZE)
            .enumerate()
        {
            let batch: Vec<_> = chunk
                .iter()
                .enumerate()
                .map(|(offset, hash)| {
                    json!({
                        "jsonrpc": "1.0",
                        "id": offset,
                        "method": "getblock",
                        "params": [hash, 0],
                    })
                })
                .collect();
            let response = client
                .post(&endpoint.url)
                .basic_auth(&endpoint.user, Some(&endpoint.password))
                .json(&batch)
                .send()
                .await
                .map_err(|e| {
                    (
                        format!(
                            "Source node unreachable while fetching raw block batch {}: {}",
                            chunk_index + 1,
                            e
                        ),
                        "BOOTSTRAP_FAILED",
                    )
                })?;
            let status = response.status();
            let text = response.text().await.map_err(|e| {
                (
                    format!("Failed to read source raw-block batch response: {}", e),
                    "BOOTSTRAP_FAILED",
                )
            })?;
            if !status.is_success() {
                return Err((
                    format!(
                        "Source raw-block batch {} failed with HTTP {}: {}",
                        chunk_index + 1,
                        status,
                        text
                    ),
                    "BOOTSTRAP_FAILED",
                ));
            }

            let mut results: Vec<Option<String>> = vec![None; chunk.len()];
            let replies: Vec<JsonRpcBatchResponse> = serde_json::from_str(&text).map_err(|e| {
                (
                    format!("Failed to parse source raw-block batch response: {}", e),
                    "BOOTSTRAP_FAILED",
                )
            })?;
            for reply in replies {
                if reply.id >= chunk.len() as u64 {
                    return Err((
                        format!(
                            "Source raw-block batch returned unexpected id {} for batch {}",
                            reply.id,
                            chunk_index + 1
                        ),
                        "BOOTSTRAP_FAILED",
                    ));
                }
                if let Some(error) = reply.error {
                    return Err((
                        format!(
                            "Source getblock failed for hash {}: {}",
                            chunk[reply.id as usize], error
                        ),
                        "BOOTSTRAP_FAILED",
                    ));
                }
                let block_hex = reply.result.ok_or_else(|| {
                    (
                        format!(
                            "Source getblock returned no result for hash {}",
                            chunk[reply.id as usize]
                        ),
                        "BOOTSTRAP_FAILED",
                    )
                })?;
                results[reply.id as usize] = Some(block_hex);
            }

            for (offset, block_hex) in results.into_iter().enumerate() {
                let expected_hash = &chunk[offset];
                let block_hex = block_hex.ok_or_else(|| {
                    (
                        format!(
                            "Source getblock missing response for hash {}",
                            expected_hash
                        ),
                        "BOOTSTRAP_FAILED",
                    )
                })?;
                let block = hex::decode(block_hex.trim()).map_err(|e| {
                    (
                        format!(
                            "Source getblock returned non-hex block for hash {}: {}",
                            expected_hash, e
                        ),
                        "BOOTSTRAP_FAILED",
                    )
                })?;
                if block.len() < 80 {
                    return Err((
                        format!(
                            "Source getblock returned too-short block for hash {}: {} bytes",
                            expected_hash,
                            block.len()
                        ),
                        "BOOTSTRAP_FAILED",
                    ));
                }
                let actual_hash = block_header_hash_hex(&block[..80]);
                if actual_hash != expected_hash.to_ascii_lowercase() {
                    return Err((
                        format!(
                            "Source getblock hash mismatch: expected {}, got {}",
                            expected_hash, actual_hash
                        ),
                        "BOOTSTRAP_FAILED",
                    ));
                }

                let block_len = u32::try_from(block.len()).map_err(|_| {
                    (
                        format!(
                            "Source getblock returned oversized block for hash {}: {} bytes",
                            expected_hash,
                            block.len()
                        ),
                        "BOOTSTRAP_FAILED",
                    )
                })?;
                output.write_all(&block_magic).await.map_err(|e| {
                    (
                        format!("Failed to write forward loadblock magic: {}", e),
                        "BOOTSTRAP_FAILED",
                    )
                })?;
                output
                    .write_all(&block_len.to_le_bytes())
                    .await
                    .map_err(|e| {
                        (
                            format!("Failed to write forward loadblock size: {}", e),
                            "BOOTSTRAP_FAILED",
                        )
                    })?;
                output.write_all(&block).await.map_err(|e| {
                    (
                        format!("Failed to write forward loadblock block bytes: {}", e),
                        "BOOTSTRAP_FAILED",
                    )
                })?;
                bytes_written += 8 + u64::from(block_len);
            }
        }

        output.flush().await.map_err(|e| {
            (
                format!("Failed to flush forward loadblock file: {}", e),
                "BOOTSTRAP_FAILED",
            )
        })?;
        drop(output);
        tokio::fs::rename(&tmp_path, &output_path)
            .await
            .map_err(|e| {
                (
                    format!(
                        "Failed to publish forward loadblock file {}: {}",
                        output_path.display(),
                        e
                    ),
                    "BOOTSTRAP_FAILED",
                )
            })?;
        Ok(bytes_written)
    }
    .await;

    if result.is_err() {
        let _ = tokio::fs::remove_file(&tmp_path).await;
    }
    result
}

async fn build_forward_loadblock_file_with_scan_budget(
    config: &Config,
    start_height: u64,
    end_height: u64,
    output_path: PathBuf,
    timeout: Duration,
    scan_record_budget: Option<usize>,
) -> Result<u64, (String, &'static str)> {
    let hashes = fetch_source_block_hashes(config, start_height, end_height, timeout).await?;
    let blocks_dir = config.source_datadir.join("blocks");
    let block_magic = block_magic_for_network(&config.network)?;
    let scan_hashes = hashes.clone();
    let scan_output_path = output_path.clone();
    let scan_result = tokio::task::spawn_blocking(move || {
        write_forward_loadblock_file_from_source_blocks_with_budget(
            blocks_dir,
            scan_hashes,
            scan_output_path,
            block_magic,
            scan_record_budget,
        )
    })
    .await
    .map_err(|e| {
        (
            format!("Forward loadblock file builder task failed: {}", e),
            "BOOTSTRAP_FAILED",
        )
    })?
    .map_err(|e| {
        (
            format!("Failed to build forward loadblock file: {}", e),
            "BOOTSTRAP_FAILED",
        )
    })?;

    match scan_result {
        ForwardBlockFileScanResult::Complete(bytes) => Ok(bytes),
        ForwardBlockFileScanResult::Exhausted {
            found_count,
            scanned_records,
            budget,
        } => {
            warn!(
                "Forward block-file scan exhausted after {} records (budget {}, found {}/{}); falling back to source RPC raw block fetch",
                scanned_records,
                budget,
                found_count,
                hashes.len()
            );
            write_forward_loadblock_file_from_source_rpc(
                config,
                &hashes,
                output_path,
                block_magic,
                timeout,
            )
            .await
        }
    }
}

async fn build_forward_loadblock_file(
    config: &Config,
    start_height: u64,
    end_height: u64,
    output_path: PathBuf,
    timeout: Duration,
) -> Result<u64, (String, &'static str)> {
    let hash_count = if end_height >= start_height {
        (end_height - start_height + 1) as usize
    } else {
        0
    };
    build_forward_loadblock_file_with_scan_budget(
        config,
        start_height,
        end_height,
        output_path,
        timeout,
        Some(forward_block_file_scan_record_budget(hash_count)),
    )
    .await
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
/// First line of every dogecoin.conf written for the `-shadowfork -shadowforkheight`
/// binaries (fork capability `shadowfork-cut-v1`). Datadirs without it were made for
/// the older binaries and cannot be restarted safely: see `legacy_conf_refusal`.
const CONF_SCHEMA_V2_MARKER: &str = "# shadow-orchestrator-config-version=2";

/// Capability tokens the dogecoind binary must advertise in `-version`.
const REQUIRED_DOGECOIND_CAPABILITIES: [&str; 2] = ["shadowfork-flags-v2", "shadowfork-cut-v1"];

/// Write `path` so a crash leaves either the old or the new content: temp file in
/// the same directory, fsync, rename, fsync the directory.
/// Create (or truncate) a file readable only by the orchestrator user (0600).
/// Used for files that hold RPC credentials (dogecoin.conf, instance.json).
fn private_file_create(path: &std::path::Path) -> std::io::Result<std::fs::File> {
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
    let file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(path)?;
    // `mode` only applies on creation; tighten a pre-existing file too.
    file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    Ok(file)
}

fn write_file_atomically(path: &std::path::Path, content: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    let dir = path.parent().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "path has no parent directory",
        )
    })?;
    let file_name = path.file_name().ok_or_else(|| {
        std::io::Error::new(std::io::ErrorKind::InvalidInput, "path has no file name")
    })?;
    // Unique per call, so concurrent writers of the same file never share
    // (and truncate) one temp file.
    static TMP_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let mut tmp_name = file_name.to_os_string();
    tmp_name.push(format!(
        ".tmp.{}.{}",
        std::process::id(),
        TMP_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    let tmp_path = dir.join(tmp_name);
    let result = (|| {
        {
            let mut file = private_file_create(&tmp_path)?;
            file.write_all(content)?;
            file.sync_all()?;
        }
        std::fs::rename(&tmp_path, path)?;
        std::fs::File::open(dir)?.sync_all()
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&tmp_path);
    }
    result
}

/// Why an existing local-copy datadir must not be started, or None if its
/// dogecoin.conf was written for the current binaries. Fails closed: a missing or
/// unreadable conf is refused too.
fn legacy_conf_refusal(datadir: &std::path::Path) -> Option<String> {
    let conf_path = datadir.join("dogecoin.conf");
    match std::fs::read_to_string(&conf_path) {
        Ok(conf) if conf.lines().any(|line| line.trim() == CONF_SCHEMA_V2_MARKER) => None,
        Ok(_) => Some(format!(
            "instance datadir {} was created by an older shadow-orchestrator for the older dogecoind \
             shadow fork flags and cannot be restarted safely; delete and recreate the instance",
            datadir.display()
        )),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Some(format!(
            "instance datadir {} has no dogecoin.conf; delete and recreate the instance",
            datadir.display()
        )),
        Err(e) => Some(format!(
            "cannot read {}: {}; refusing to start the instance",
            conf_path.display(),
            e
        )),
    }
}

/// Capability token of dogecoind builds that read block-index snapshot format 3
/// (eager load with the snapshot as a hint; safe with a startup cut). Optional:
/// without it instances start with the snapshot off.
const SNAPSHOT_CAPABILITY: &str = "shadowfork-snapshot-v3";

/// Tokens on the `Shadow fork capabilities:` line(s) of `dogecoind -version`.
fn advertised_dogecoind_capabilities(version_output: &str) -> Vec<&str> {
    version_output
        .lines()
        .filter_map(|line| line.trim().strip_prefix("Shadow fork capabilities:"))
        .flat_map(|rest| rest.split_whitespace())
        .collect()
}

/// Missing capability tokens in `dogecoind -version` output (empty = compatible).
fn missing_dogecoind_capabilities(version_output: &str) -> Vec<&'static str> {
    let advertised = advertised_dogecoind_capabilities(version_output);
    REQUIRED_DOGECOIND_CAPABILITIES
        .iter()
        .copied()
        .filter(|token| !advertised.contains(token))
        .collect()
}

/// Optional dogecoind features found by `ensure_dogecoind_capabilities`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DogecoindCapabilities {
    snapshot_v3: bool,
}

/// Check that `dogecoind` supports the shadow fork flags and startup-cut
/// semantics this orchestrator writes, and report its optional features. Runs
/// `dogecoind -version` every time (a few ms; spawns are rare), so replacing the
/// binary at the same path takes effect at the next spawn.
fn ensure_dogecoind_capabilities(
    dogecoind: &std::path::Path,
) -> anyhow::Result<DogecoindCapabilities> {
    let output = std::process::Command::new(dogecoind)
        .arg("-version")
        .output()
        .map_err(|e| anyhow::anyhow!("cannot run {} -version: {}", dogecoind.display(), e))?;
    let text = String::from_utf8_lossy(&output.stdout);
    let missing = missing_dogecoind_capabilities(&text);
    if !missing.is_empty() {
        anyhow::bail!(
            "{} does not advertise shadow fork capabilities {:?}; use a dogecoind built from \
             DogeOS69/dogecoin feat/shadow with --enable-shadowfork",
            dogecoind.display(),
            missing
        );
    }
    Ok(DogecoindCapabilities {
        snapshot_v3: advertised_dogecoind_capabilities(&text).contains(&SNAPSHOT_CAPABILITY),
    })
}

/// Snapshot arguments for a local instance. They are decided at spawn, not in
/// dogecoin.conf, so they follow the binary and config in use now; dogecoind
/// gives command-line arguments precedence over the conf.
/// - Binary without v3: `-shadowforkusesnapshot=0`, whatever the conf says (an
///   older binary must not get the old snapshot path, which is unsafe with a cut).
/// - Binary with v3: the source node's snapshot root, read in place.
fn snapshot_spawn_args(config: &Config, capabilities: DogecoindCapabilities) -> Vec<String> {
    if !capabilities.snapshot_v3 {
        return vec!["-shadowforkusesnapshot=0".to_string()];
    }
    source_snapshot_root(&config.source_datadir, &config.network)
        .map(|root| vec![format!("-shadowforksnapshotroot={}", root.display())])
        .unwrap_or_default()
}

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

    // Omitted height = fork at the loaded source tip (no startup cut).
    let fork_height_line = if instance.fork_height > 0 {
        format!("shadowforkheight={}\n", instance.fork_height)
    } else {
        String::new()
    };
    let conf_content = format!(
        "{marker}\n\
         # Shadow fork configuration (auto-generated)\n\
         shadowfork=1\n\
         {fork_height_line}\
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
        marker = CONF_SCHEMA_V2_MARKER,
        fork_height_line = fork_height_line,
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
    write_file_atomically(&conf_path, conf_content.as_bytes())?;
    info!("Written config to {}", conf_path.display());

    Ok(())
}

/// Spawn a dogecoind process and store its PID
fn spawn_dogecoind(config: &Config, instance: &mut ShadowInstance) -> anyhow::Result<()> {
    let capabilities = ensure_dogecoind_capabilities(&config.dogecoind_path)?;
    if !capabilities.snapshot_v3 {
        warn!(
            "{} does not advertise {}; starting instance {} without the block-index snapshot",
            config.dogecoind_path.display(),
            SNAPSHOT_CAPABILITY,
            instance.id
        );
    }
    let mut cmd = Command::new(&config.dogecoind_path);
    cmd.arg(format!("-datadir={}", instance.datadir.display()));
    cmd.arg("-daemon=0");
    cmd.arg("-maxconnections=0");
    cmd.args(snapshot_spawn_args(config, capabilities));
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

    let pid = spawn_tracked_child(&mut cmd)?;
    instance.pid = Some(pid);
    info!("Spawned dogecoind with PID {}", pid);

    Ok(())
}

/// A dogecoind child this process spawned. The generation tells two children
/// apart when the kernel hands a reaped child's pid number to a later one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChildPid {
    pub pid: u32,
    generation: u64,
}

impl std::fmt::Display for ChildPid {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.pid)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChildState {
    Running,
    Exited,
}

/// Live (not yet reaped) children: pid -> generation. Reaping and signalling
/// both hold this lock for the whole syscall and only act on a handle whose
/// generation matches, so nothing is ever signalled after it was reaped, even
/// through a stale clone of a `ShadowInstance`. The syscalls never block.
static LIVE_CHILDREN: Mutex<Option<HashMap<u32, u64>>> = Mutex::new(None);
static NEXT_CHILD_GENERATION: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

fn live_children() -> std::sync::MutexGuard<'static, Option<HashMap<u32, u64>>> {
    LIVE_CHILDREN.lock().unwrap_or_else(|e| e.into_inner())
}

/// Spawn `cmd` and register the child. The std `Child` handle is dropped; the
/// child is reaped only through `reap_child`.
fn spawn_tracked_child(cmd: &mut Command) -> io::Result<ChildPid> {
    let mut children = live_children();
    let child = cmd.spawn()?;
    let handle = ChildPid {
        pid: child.id(),
        generation: NEXT_CHILD_GENERATION.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
    };
    children
        .get_or_insert_with(HashMap::new)
        .insert(handle.pid, handle.generation);
    Ok(handle)
}

fn is_current_child(children: &Option<HashMap<u32, u64>>, handle: ChildPid) -> bool {
    children
        .as_ref()
        .and_then(|map| map.get(&handle.pid))
        .is_some_and(|generation| *generation == handle.generation)
}

/// Reap `handle` if it has exited (non-blocking). A handle that is no longer
/// registered was already reaped and reports `Exited`.
fn reap_child(handle: ChildPid) -> ChildState {
    let mut children = live_children();
    if !is_current_child(&children, handle) {
        return ChildState::Exited;
    }
    let nix_pid = Pid::from_raw(handle.pid as i32);
    loop {
        match waitpid(nix_pid, Some(WaitPidFlag::WNOHANG)) {
            Ok(nix::sys::wait::WaitStatus::StillAlive) => return ChildState::Running,
            Err(nix::errno::Errno::EINTR) => continue,
            Ok(_) | Err(nix::errno::Errno::ECHILD) => {
                if let Some(map) = children.as_mut() {
                    map.remove(&handle.pid);
                }
                return ChildState::Exited;
            }
            Err(e) => {
                warn!(
                    "waitpid({}) failed: {}; treating the child as running",
                    handle, e
                );
                return ChildState::Running;
            }
        }
    }
}

/// Send `sig` to `handle` if it is still a live child. Returns whether a
/// signal was sent.
fn signal_child(handle: ChildPid, sig: Signal) -> bool {
    let children = live_children();
    if !is_current_child(&children, handle) {
        return false;
    }
    signal::kill(Pid::from_raw(handle.pid as i32), sig).is_ok()
}

/// Poll `reap_child` until the child exits or `timeout` passes.
async fn wait_child_exit(handle: ChildPid, timeout: Duration) -> ChildState {
    let deadline = Instant::now() + timeout;
    loop {
        if reap_child(handle) == ChildState::Exited {
            return ChildState::Exited;
        }
        if Instant::now() >= deadline {
            return ChildState::Running;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Run blocking filesystem work off the async worker threads.
async fn run_blocking<T, F>(f: F) -> io::Result<T>
where
    F: FnOnce() -> io::Result<T> + Send + 'static,
    T: Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| io::Error::other(format!("blocking task failed: {}", e)))?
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

        // Verify the dogecoind process is still alive (and reap it if not: a
        // zombie still answers kill(pid, 0)).
        if let Some(pid) = instance.pid {
            if reap_child(pid) == ChildState::Exited {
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
    stop_instance_process_within(
        config,
        instance,
        Duration::from_secs(10),
        Duration::from_secs(10),
    )
    .await
}

/// Ask dogecoind to stop over RPC and wait up to `graceful` (RPC included) for
/// it to exit; then SIGKILL and wait up to `kill_wait`. Returns an error, with
/// `instance.pid` kept, if the child is still running after that.
async fn stop_instance_process_within(
    config: &Config,
    instance: &mut ShadowInstance,
    graceful: Duration,
    kill_wait: Duration,
) -> anyhow::Result<()> {
    let Some(pid) = instance.pid else {
        return Ok(());
    };
    let start = Instant::now();

    if reap_child(pid) == ChildState::Running {
        let rpc_timeout = graceful.min(Duration::from_secs(5));
        let _ = tokio::time::timeout(
            rpc_timeout,
            call_rpc_with_timeout(config, instance, "stop", &[], rpc_timeout),
        )
        .await;
    }
    let remaining = graceful.saturating_sub(start.elapsed());
    if wait_child_exit(pid, remaining).await == ChildState::Exited {
        info!("Process {} exited gracefully", pid);
        instance.pid = None;
        return Ok(());
    }

    warn!("Force killing dogecoind PID {}", pid);
    signal_child(pid, Signal::SIGKILL);
    if wait_child_exit(pid, kill_wait).await == ChildState::Exited {
        instance.pid = None;
        return Ok(());
    }
    anyhow::bail!(
        "dogecoind PID {} is still running {:?} after SIGKILL",
        pid,
        kill_wait
    )
}

/// Kill a failed instance's process, then remove its datadir and release its
/// ports. If the process does not exit within `CLEANUP_KILL_WAIT`, the datadir
/// and ports stay reserved and a background task finishes the cleanup once the
/// child has been reaped, so neither is reused while dogecoind may still use it.
async fn cleanup_instance(state: &Arc<AppState>, inst: ShadowInstance) {
    cleanup_instance_within(
        state,
        inst,
        Signal::SIGKILL,
        CLEANUP_KILL_WAIT,
        Duration::from_secs(5),
    )
    .await
}

const CLEANUP_KILL_WAIT: Duration = Duration::from_secs(10);

async fn cleanup_instance_within(
    state: &Arc<AppState>,
    inst: ShadowInstance,
    kill_signal: Signal,
    kill_wait: Duration,
    retry_interval: Duration,
) {
    let exited = match inst.pid {
        Some(pid) => {
            signal_child(pid, kill_signal);
            wait_child_exit(pid, kill_wait).await == ChildState::Exited
        }
        None => true,
    };
    if exited {
        finish_instance_cleanup(state, &inst).await;
        return;
    }
    let pid = inst.pid.expect("pid checked above");
    error!(
        "dogecoind PID {} for instance {} did not exit after SIGKILL; keeping its datadir and ports until it does",
        pid, inst.id
    );
    let state = state.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(retry_interval).await;
            if reap_child(pid) == ChildState::Exited {
                info!(
                    "dogecoind PID {} for instance {} exited; finishing cleanup",
                    pid, inst.id
                );
                finish_instance_cleanup(&state, &inst).await;
                return;
            }
        }
    });
}

async fn finish_instance_cleanup(state: &Arc<AppState>, inst: &ShadowInstance) {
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
            inst.id,
            e
        );
    }
    state.release_ports(inst.rpc_port, inst.p2p_port).await;
}

fn persist_instance_metadata(inst: &ShadowInstance) -> anyhow::Result<()> {
    std::fs::create_dir_all(&inst.datadir)?;
    let metadata = InstanceMetadata::from(inst);
    let bytes = serde_json::to_vec_pretty(&metadata)?;
    write_file_atomically(&inst.datadir.join("instance.json"), &bytes)?;
    Ok(())
}

fn audit_log_path(config: &Config) -> PathBuf {
    config.data_root.join(AUDIT_DIR_NAME).join(AUDIT_FILE_NAME)
}

fn unix_timestamp_millis() -> u128 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|duration| duration.as_millis())
        .unwrap_or(0)
}

fn prepared_volume_audit_json(prepared: &PreparedVolumeInstanceState) -> serde_json::Value {
    json!({
        "namespace": prepared.namespace,
        "service_name": prepared.service_name,
        "pod_name": prepared.pod_name,
        "pvc_name": prepared.pvc_name,
        "pv_name": prepared.pv_name,
        "volume_id": prepared.volume_id,
        "availability_zone": prepared.availability_zone,
        "resource_scope": prepared.resource_scope,
        "base_height": prepared.base_height,
    })
}

fn instance_audit_json(instance: &ShadowInstance) -> serde_json::Value {
    json!({
        "id": instance.id,
        "name": instance.name,
        "backend": instance.backend,
        "requested_fork_height": instance.requested_fork_height,
        "fork_height": instance.fork_height,
        "rpc_port": instance.rpc_port,
        "p2p_port": instance.p2p_port,
        "rpc_host": instance.rpc_host,
        "status": instance.status,
        "prepared_volume": instance
            .prepared_volume
            .as_ref()
            .map(prepared_volume_audit_json),
    })
}

fn append_audit_event(config: &Config, mut event: serde_json::Value) {
    if let Some(object) = event.as_object_mut() {
        object.insert("ts_ms".to_string(), json!(unix_timestamp_millis()));
    }

    let path = audit_log_path(config);
    let result = (|| -> anyhow::Result<()> {
        let mut record = serde_json::to_vec(&event)?;
        record.push(b'\n');
        // Serialize the whole append, not the serializer's individual writes.
        let _guard = AUDIT_APPEND_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let mut file = OpenOptions::new().create(true).append(true).open(&path)?;
        file.write_all(&record)?;
        Ok(())
    })();

    if let Err(error) = result {
        warn!(
            "Failed to append shadowfork audit event to {}: {}",
            path.display(),
            error
        );
    }
}

fn redacted_provisioner_args(args: &[String]) -> Vec<String> {
    let mut redacted = Vec::with_capacity(args.len());
    let mut redact_next = false;
    for arg in args {
        if redact_next {
            redacted.push("<redacted>".to_string());
            redact_next = false;
            continue;
        }
        redacted.push(arg.clone());
        if arg == "--rpc-password" {
            redact_next = true;
        }
    }
    redacted
}

fn prepared_volume_state_file_path(instance: &ShadowInstance) -> PathBuf {
    instance.datadir.join(PREPARED_VOLUME_STATE_FILE)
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

fn read_prepared_volume_state_file(
    instance: &ShadowInstance,
) -> Option<PreparedVolumeInstanceState> {
    let path = prepared_volume_state_file_path(instance);
    let raw = fs::read_to_string(path).ok()?;
    serde_json::from_str::<PreparedVolumePartialState>(&raw)
        .ok()
        .and_then(PreparedVolumePartialState::into_state)
}

fn refresh_prepared_volume_state_from_file(instance: &mut ShadowInstance) -> bool {
    if let Some(state) = read_prepared_volume_state_file(instance) {
        assign_prepared_volume_state(instance, state);
        true
    } else {
        false
    }
}

/// Environment variable through which the provisioner receives the instance RPC
/// password (kept off its command line, which any local user can read).
const PROVISIONER_RPC_PASSWORD_ENV: &str = "PREPARED_VOLUME_RPC_PASSWORD";

async fn run_provisioner_command(
    provisioner: &PathBuf,
    args: &[String],
    rpc_password: Option<&str>,
    timeout: Duration,
) -> anyhow::Result<String> {
    let output = tokio::time::timeout(timeout, async {
        let mut cmd = TokioCommand::new(provisioner);
        cmd.args(args);
        match rpc_password {
            Some(password) => cmd.env(PROVISIONER_RPC_PASSWORD_ENV, password),
            None => cmd.env_remove(PROVISIONER_RPC_PASSWORD_ENV),
        };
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

fn chain_subdir_for_network(network: &str) -> Result<&'static str, (String, &'static str)> {
    match network {
        "test" => Ok("testnet3"),
        "main" => Ok(""),
        other => Err((
            format!(
                "prepared_volume backend supports only NETWORK=test or NETWORK=main, got '{}'",
                other
            ),
            "INTERNAL_ERROR",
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
        availability_zone: (!availability_zone.is_empty()).then(|| availability_zone.to_string()),
        resource_scope: Some(config.prepared_volume.resource_scope.clone()),
        base_height: None,
    }
}

struct PreparedVolumeCreateOptions<'a> {
    snapshot_id: &'a str,
    availability_zone: &'a str,
    chain_subdir: &'a str,
    forward_loadblock_path: Option<&'a FsPath>,
    state_file_path: &'a FsPath,
    expected_base_height: Option<u64>,
}

fn prepared_volume_create_args(
    config: &Config,
    instance: &ShadowInstance,
    features: ForkFeatures,
    options: PreparedVolumeCreateOptions<'_>,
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
        options.snapshot_id.to_string(),
        "--availability-zone".to_string(),
        options.availability_zone.to_string(),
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
        options.chain_subdir.to_string(),
        "--state-file".to_string(),
        options.state_file_path.display().to_string(),
    ];
    if let Some(path) = options.forward_loadblock_path {
        args.extend([
            "--forward-loadblock-path".to_string(),
            path.display().to_string(),
        ]);
    }
    if let Some(height) = options.expected_base_height {
        args.extend(["--expected-base-height".to_string(), height.to_string()]);
    }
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
        serde_json::from_str::<PreparedVolumePartialState>(json)
            .ok()
            .and_then(PreparedVolumePartialState::into_state)
    })
}

fn assign_prepared_volume_state(instance: &mut ShadowInstance, state: PreparedVolumeInstanceState) {
    instance.rpc_host = Some(format!(
        "{}.{}.svc.cluster.local",
        state.service_name, state.namespace
    ));
    instance.prepared_volume = Some(state);
}

fn prepared_volume_runtime_start_height(
    current_height: u64,
    requested_height: Option<u64>,
    prepared_base_height: Option<u64>,
) -> u64 {
    let Some(base) = prepared_base_height.filter(|base| *base > 0) else {
        return current_height;
    };

    match requested_height {
        Some(requested) if requested == base => requested,
        Some(_) | None => base,
    }
}

fn should_keep_prepared_volume_after_cleanup_success(
    code: &str,
    instance: &ShadowInstance,
) -> bool {
    code == PREPARED_CREATE_UNCERTAIN && instance.prepared_volume.is_some()
}

async fn cleanup_prepared_volume_instance(
    config: &Config,
    instance: &ShadowInstance,
) -> anyhow::Result<()> {
    let mut cleanup_instance = instance.clone();
    let refreshed_from_state_file = refresh_prepared_volume_state_from_file(&mut cleanup_instance);
    let args = prepared_volume_delete_args(config, &cleanup_instance);

    append_audit_event(
        config,
        json!({
            "event": "prepared_cleanup_started",
            "instance": instance_audit_json(&cleanup_instance),
            "state_file_refreshed": refreshed_from_state_file,
            "provisioner": config.prepared_volume.provisioner,
            "args": redacted_provisioner_args(&args),
        }),
    );

    let result = run_provisioner_command(
        &config.prepared_volume.provisioner,
        &args,
        None,
        Duration::from_secs(900),
    )
    .await;
    match &result {
        Ok(_) => append_audit_event(
            config,
            json!({
                "event": "prepared_cleanup_succeeded",
                "instance": instance_audit_json(&cleanup_instance),
                "state_file_refreshed": refreshed_from_state_file,
            }),
        ),
        Err(error) => append_audit_event(
            config,
            json!({
                "event": "prepared_cleanup_failed",
                "instance": instance_audit_json(&cleanup_instance),
                "state_file_refreshed": refreshed_from_state_file,
                "error": error.to_string(),
            }),
        ),
    }
    result.map(|_| ())
}

fn prepared_volume_delete_args(config: &Config, instance: &ShadowInstance) -> Vec<String> {
    let fallback;
    let prepared = if let Some(prepared) = instance.prepared_volume.as_ref() {
        prepared
    } else {
        let availability_zone = config
            .prepared_volume
            .availability_zone
            .as_deref()
            .unwrap_or_default();
        fallback = prepared_volume_fallback_state(config, instance, availability_zone);
        &fallback
    };
    let mut args = vec![
        "delete".to_string(),
        "--namespace".to_string(),
        prepared.namespace.clone(),
        "--instance-id".to_string(),
        instance.id.to_string(),
        "--service-name".to_string(),
        prepared.service_name.clone(),
        "--pod-name".to_string(),
        prepared.pod_name.clone(),
        "--pvc-name".to_string(),
        prepared.pvc_name.clone(),
    ];
    if let Some(pv_name) = &prepared.pv_name {
        args.extend(["--pv-name".to_string(), pv_name.clone()]);
    }
    if let Some(volume_id) = &prepared.volume_id {
        args.extend(["--volume-id".to_string(), volume_id.clone()]);
    }
    if let Some(availability_zone) = prepared
        .availability_zone
        .as_ref()
        .or(config.prepared_volume.availability_zone.as_ref())
    {
        args.extend(["--availability-zone".to_string(), availability_zone.clone()]);
    }
    if let Some(resource_scope) = &prepared.resource_scope {
        args.extend(["--resource-scope".to_string(), resource_scope.clone()]);
    } else {
        args.push("--legacy-unscoped-volume".to_string());
    }
    args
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

async fn advance_prepared_instance_to_requested_height(
    config: &Config,
    instance: &ShadowInstance,
    current_height: u64,
    requested_height: u64,
    load_timeout: Duration,
    features: ForkFeatures,
) -> Result<u64, (String, &'static str)> {
    if current_height < requested_height {
        flush_source_before_copy_if_enabled(config, features, instance.id, Instant::now()).await;
    }
    advance_prepared_instance_to_requested_height_loadblock(
        config,
        instance,
        current_height,
        requested_height,
        load_timeout,
    )
    .await
}

async fn read_exact_or_eof(file: &mut tokio::fs::File, buf: &mut [u8]) -> io::Result<bool> {
    let mut filled = 0usize;
    while filled < buf.len() {
        let bytes_read = file.read(&mut buf[filled..]).await?;
        if bytes_read == 0 {
            if filled == 0 {
                return Ok(false);
            }
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "partial record",
            ));
        }
        filled += bytes_read;
    }
    Ok(true)
}

async fn submit_forward_loadblock_file_to_instance(
    config: &Config,
    instance: &ShadowInstance,
    local_path: &FsPath,
    request_timeout: Duration,
) -> Result<usize, (String, &'static str)> {
    let mut file = tokio::fs::File::open(local_path).await.map_err(|e| {
        (
            format!(
                "Failed to open forward loadblock file {}: {}",
                local_path.display(),
                e
            ),
            "BOOTSTRAP_FAILED",
        )
    })?;
    let magic = block_magic_for_network(&config.network)?;
    let per_block_timeout = request_timeout.min(Duration::from_secs(600));
    let client = reqwest::Client::builder()
        .timeout(per_block_timeout)
        .pool_idle_timeout(Duration::from_secs(60))
        .pool_max_idle_per_host(0)
        .build()
        .map_err(|e| {
            (
                format!(
                    "Failed to create prepared forward submitblock HTTP client: {}",
                    e
                ),
                "BOOTSTRAP_FAILED",
            )
        })?;
    let mut offset = 0u64;
    let mut submitted = 0usize;

    loop {
        let mut prefix = [0_u8; 8];
        let has_record = read_exact_or_eof(&mut file, &mut prefix)
            .await
            .map_err(|e| {
                (
                    format!(
                        "Forward loadblock file {} is truncated at byte {}: {}",
                        local_path.display(),
                        offset,
                        e
                    ),
                    "BOOTSTRAP_FAILED",
                )
            })?;
        if !has_record {
            break;
        }

        if prefix[0..4] != magic {
            return Err((
                format!(
                    "Forward loadblock file {} has unexpected network magic at byte {}",
                    local_path.display(),
                    offset
                ),
                "BOOTSTRAP_FAILED",
            ));
        }
        let block_len = u32::from_le_bytes([prefix[4], prefix[5], prefix[6], prefix[7]]) as usize;
        if !(80..=128 * 1024 * 1024).contains(&block_len) {
            return Err((
                format!(
                    "Forward loadblock file {} has invalid block record size {} at byte {}",
                    local_path.display(),
                    block_len,
                    offset
                ),
                "BOOTSTRAP_FAILED",
            ));
        }
        offset += 8;

        let mut block = vec![0_u8; block_len];
        let has_block = read_exact_or_eof(&mut file, &mut block)
            .await
            .map_err(|e| {
                (
                    format!(
                        "Forward loadblock file {} block record {} is truncated: {}",
                        local_path.display(),
                        submitted + 1,
                        e
                    ),
                    "BOOTSTRAP_FAILED",
                )
            })?;
        if !has_block {
            return Err((
                format!(
                    "Forward loadblock file {} block record {} is truncated",
                    local_path.display(),
                    submitted + 1
                ),
                "BOOTSTRAP_FAILED",
            ));
        }
        offset += block_len as u64;

        let block_hex = hex::encode(&block);
        #[cfg(test)]
        let submit_result = if instance
            .rpc_host
            .as_deref()
            .is_some_and(|host| !matches!(host, "127.0.0.1" | "localhost" | "::1"))
        {
            let cli_result = call_rpc_with_timeout(
                config,
                instance,
                "submitblock",
                &[block_hex.as_str()],
                per_block_timeout,
            )
            .await
            .map_err(|cli_error| {
                (
                    format!(
                        "Prepared forward submitblock test CLI fallback failed for record {} from {}: {}",
                        submitted + 1,
                        local_path.display(),
                        cli_error
                    ),
                    "BOOTSTRAP_FAILED",
                )
            })?;
            serde_json::Value::String(cli_result)
        } else {
            json_rpc_call(&client, instance, "submitblock", &[json!(block_hex)])
                .await
                .map_err(|e| {
                    (
                        format!(
                            "Prepared forward submitblock failed for record {} from {}: {}",
                            submitted + 1,
                            local_path.display(),
                            e
                        ),
                        "BOOTSTRAP_FAILED",
                    )
                })?
        };
        #[cfg(not(test))]
        let submit_result = json_rpc_call(&client, instance, "submitblock", &[json!(block_hex)])
            .await
            .map_err(|e| {
                (
                    format!(
                        "Prepared forward submitblock failed for record {} from {}: {}",
                        submitted + 1,
                        local_path.display(),
                        e
                    ),
                    "BOOTSTRAP_FAILED",
                )
            })?;
        let submit_result = match submit_result {
            serde_json::Value::Null => String::new(),
            serde_json::Value::String(value) => value,
            other => other.to_string(),
        };
        let submit_result = submit_result.trim();
        if !submit_result.is_empty() && !submit_result.starts_with("duplicate") {
            return Err((
                format!(
                    "Prepared forward submitblock rejected record {} from {}: {}",
                    submitted + 1,
                    local_path.display(),
                    submit_result
                ),
                "BOOTSTRAP_FAILED",
            ));
        }
        submitted += 1;
        if submitted == 1 || submitted.rem_euclid(1000) == 0 {
            info!(
                "Prepared-volume forward submitblock fallback progress: instance={} submitted={} file={}",
                instance.id,
                submitted,
                local_path.display()
            );
        }
    }

    Ok(submitted)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PreparedHashVerificationErrorKind {
    ShadowRpc,
    SourceRpc,
    Mismatch,
}

#[derive(Debug)]
struct PreparedHashVerificationError {
    message: String,
    code: &'static str,
    kind: PreparedHashVerificationErrorKind,
}

impl PreparedHashVerificationError {
    fn new(message: String, code: &'static str, kind: PreparedHashVerificationErrorKind) -> Self {
        Self {
            message,
            code,
            kind,
        }
    }

    fn into_tuple(self) -> (String, &'static str) {
        (self.message, self.code)
    }
}

async fn verify_prepared_shadow_hash_matches_source_detail(
    config: &Config,
    instance: &ShadowInstance,
    height: u64,
    context: &str,
) -> Result<(), PreparedHashVerificationError> {
    let height_str = height.to_string();
    let shadow_hash = call_rpc(config, instance, "getblockhash", &[&height_str])
        .await
        .map_err(|e| {
            PreparedHashVerificationError::new(
                format!(
                    "Failed to get prepared shadow block hash at height {} for {}: {}",
                    height, context, e
                ),
                "BOOTSTRAP_FAILED",
                PreparedHashVerificationErrorKind::ShadowRpc,
            )
        })?;
    let source_hash = query_testnet_rpc(config, "getblockhash", &[&height_str])
        .await
        .map_err(|e| {
            PreparedHashVerificationError::new(
                format!(
                    "Source node error getting block hash at height {} for {}: {}",
                    height, context, e
                ),
                "BOOTSTRAP_FAILED",
                PreparedHashVerificationErrorKind::SourceRpc,
            )
        })?;
    if shadow_hash.trim() != source_hash.trim() {
        return Err(PreparedHashVerificationError::new(
            format!(
                "Prepared-volume {} hash mismatch at height {}: shadow={} source={}",
                context,
                height,
                shadow_hash.trim(),
                source_hash.trim()
            ),
            "BOOTSTRAP_FAILED",
            PreparedHashVerificationErrorKind::Mismatch,
        ));
    }
    Ok(())
}

async fn verify_prepared_shadow_hash_matches_source(
    config: &Config,
    instance: &ShadowInstance,
    height: u64,
    context: &str,
) -> Result<(), (String, &'static str)> {
    verify_prepared_shadow_hash_matches_source_detail(config, instance, height, context)
        .await
        .map_err(PreparedHashVerificationError::into_tuple)
}

async fn prepared_blockchaininfo_state(
    config: &Config,
    instance: &ShadowInstance,
    context: &str,
) -> Result<(u64, bool), (String, &'static str)> {
    let info = call_rpc(config, instance, "getblockchaininfo", &[])
        .await
        .map_err(|e| {
            (
                format!(
                    "Failed to get prepared getblockchaininfo for {}: {}",
                    context, e
                ),
                "BOOTSTRAP_FAILED",
            )
        })?;
    let value = serde_json::from_str::<serde_json::Value>(&info).map_err(|e| {
        (
            format!(
                "Failed to parse prepared getblockchaininfo for {}: {}",
                context, e
            ),
            "BOOTSTRAP_FAILED",
        )
    })?;
    let blocks = value
        .get("blocks")
        .and_then(|blocks| blocks.as_u64())
        .ok_or_else(|| {
            (
                format!(
                    "Prepared getblockchaininfo for {} did not contain numeric blocks: {}",
                    context,
                    info.trim()
                ),
                "BOOTSTRAP_FAILED",
            )
        })?;
    let initial_block_download = value
        .get("initialblockdownload")
        .and_then(|ibd| ibd.as_bool())
        .unwrap_or(false);
    Ok((blocks, initial_block_download))
}

async fn verify_prepared_blockchaininfo_height(
    config: &Config,
    instance: &ShadowInstance,
    expected_height: u64,
    context: &str,
    timeout: Duration,
) -> Result<(), (String, &'static str)> {
    let start = Instant::now();
    let mut delay = Duration::from_millis(200);

    loop {
        let (blocks, initial_block_download) =
            match prepared_blockchaininfo_state(config, instance, context).await {
                Ok(state) => state,
                Err((message, code)) => {
                    if start.elapsed() >= timeout {
                        return Err((message, code));
                    }
                    tokio::time::sleep(delay).await;
                    delay = std::cmp::min(delay * 2, Duration::from_secs(2));
                    continue;
                }
            };
        if blocks == expected_height && !initial_block_download {
            return Ok(());
        }

        if blocks > expected_height || (blocks != expected_height && !initial_block_download) {
            return Err((
                format!(
                    "Prepared getblockchaininfo.blocks for {} is {}, expected {}",
                    context, blocks, expected_height
                ),
                "BOOTSTRAP_FAILED",
            ));
        }

        let wait_reason = if initial_block_download {
            format!(
                "Prepared getblockchaininfo for {} still reports initialblockdownload=true at height {}, expected {}",
                context, blocks, expected_height
            )
        } else {
            format!(
                "Prepared getblockchaininfo.blocks for {} is {}, expected {}",
                context, blocks, expected_height
            )
        };

        if start.elapsed() >= timeout {
            return Err((wait_reason, "BOOTSTRAP_FAILED"));
        }
        tokio::time::sleep(delay).await;
        delay = std::cmp::min(delay * 2, Duration::from_secs(2));
    }
}

async fn wait_for_prepared_block_data(
    config: &Config,
    instance: &ShadowInstance,
    height: u64,
    context: &str,
    timeout: Duration,
) -> Result<String, (String, &'static str)> {
    let start = Instant::now();
    let mut delay = Duration::from_millis(500);
    let height_arg = height.to_string();

    loop {
        let wait_reason = match call_rpc_with_timeout(
            config,
            instance,
            "getblockhash",
            &[height_arg.as_str()],
            Duration::from_secs(10),
        )
        .await
        {
            Ok(hash) => {
                let hash = hash.trim().to_string();
                match call_rpc_with_timeout(
                    config,
                    instance,
                    "getblock",
                    &[hash.as_str(), "false"],
                    Duration::from_secs(10),
                )
                .await
                {
                    Ok(block_hex) if !block_hex.trim().is_empty() => return Ok(hash),
                    Ok(_) => format!(
                        "Prepared getblock returned empty data for {} at height {}",
                        context, height
                    ),
                    Err(e) => format!(
                        "Prepared block {} for {} is not loaded yet: {}",
                        hash, context, e
                    ),
                }
            }
            Err(e) => format!(
                "Prepared getblockhash for {} at height {} is not available yet: {}",
                context, height, e
            ),
        };

        if start.elapsed() >= timeout {
            return Err((wait_reason, "RPC_TIMEOUT"));
        }
        tokio::time::sleep(delay).await;
        delay = std::cmp::min(delay * 2, Duration::from_secs(2));
    }
}

async fn activate_prepared_startup_loadblock_import(
    config: &Config,
    instance: &ShadowInstance,
    requested_height: u64,
    timeout: Duration,
) -> Result<(), (String, &'static str)> {
    let start = Instant::now();
    let target_hash = wait_for_prepared_block_data(
        config,
        instance,
        requested_height,
        "prepared-volume startup forward loadblock",
        timeout,
    )
    .await?;

    let remaining = timeout
        .checked_sub(start.elapsed())
        .filter(|duration| !duration.is_zero())
        .unwrap_or_else(|| Duration::from_secs(1));
    info!(
        "Activating prepared-volume startup loadblock import: instance={} requested_height={} target_hash={} timeout_s={}",
        instance.id,
        requested_height,
        target_hash,
        remaining.as_secs()
    );
    call_rpc_with_timeout(
        config,
        instance,
        "preciousblock",
        &[target_hash.as_str()],
        remaining,
    )
    .await
    .map_err(|e| {
        (
            format!(
                "Failed to activate prepared startup loadblock target {} at height {}: {}",
                target_hash, requested_height, e
            ),
            "BOOTSTRAP_FAILED",
        )
    })?;

    let remaining = timeout
        .checked_sub(start.elapsed())
        .filter(|duration| !duration.is_zero())
        .unwrap_or_else(|| Duration::from_secs(1));
    verify_prepared_blockchaininfo_height(
        config,
        instance,
        requested_height,
        "prepared-volume startup forward loadblock activation",
        remaining,
    )
    .await?;
    verify_prepared_shadow_hash_matches_source(
        config,
        instance,
        requested_height,
        "startup forward loadblock activation tip",
    )
    .await
}

async fn advance_prepared_instance_to_requested_height_loadblock(
    config: &Config,
    instance: &ShadowInstance,
    current_height: u64,
    requested_height: u64,
    load_timeout: Duration,
) -> Result<u64, (String, &'static str)> {
    if current_height >= requested_height {
        return Ok(current_height);
    }

    let source_height_str = query_testnet_rpc(config, "getblockcount", &[])
        .await
        .map_err(|e| {
            (
                format!(
                    "Source node unreachable while advancing prepared fork: {}",
                    e
                ),
                "BOOTSTRAP_FAILED",
            )
        })?;
    let source_height = source_height_str.trim().parse::<u64>().map_err(|e| {
        (
            format!(
                "Failed to parse source RPC height '{}': {}",
                source_height_str.trim(),
                e
            ),
            "BOOTSTRAP_FAILED",
        )
    })?;
    if source_height < current_height {
        return Err((
            format!(
                "Source height {} is behind prepared shadow height {}",
                source_height, current_height
            ),
            "BOOTSTRAP_FAILED",
        ));
    }
    if source_height < requested_height {
        return Err((
            format!(
                "Requested fork_height {} is ahead of source RPC height {}. Retry with a height <= {}.",
                requested_height, source_height, source_height
            ),
            "FORK_HEIGHT_AHEAD_OF_SOURCE",
        ));
    }
    if let Some((code, error)) = prepared_forward_delta_error(
        requested_height,
        current_height,
        config.prepared_volume.max_forward_blocks,
        Some(source_height),
    ) {
        return Err((error, code));
    }

    let current_height_str = current_height.to_string();
    let shadow_hash = call_rpc(config, instance, "getblockhash", &[&current_height_str])
        .await
        .map_err(|e| {
            (
                format!(
                    "Failed to get prepared shadow block hash at height {}: {}",
                    current_height, e
                ),
                "BOOTSTRAP_FAILED",
            )
        })?;
    let source_hash = query_testnet_rpc(config, "getblockhash", &[&current_height_str])
        .await
        .map_err(|e| {
            (
                format!(
                    "Source node error getting block hash at height {}: {}",
                    current_height, e
                ),
                "BOOTSTRAP_FAILED",
            )
        })?;
    if shadow_hash.trim() != source_hash.trim() {
        return Err((
            format!(
                "Prepared shadow chain diverged from source at height {}: shadow={} source={}",
                current_height,
                shadow_hash.trim(),
                source_hash.trim()
            ),
            "BOOTSTRAP_FAILED",
        ));
    }

    let advance_start = Instant::now();
    let total_blocks = requested_height - current_height;
    let local_forward_path = instance.datadir.join(format!(
        "forward-{}-{}.dat",
        current_height + 1,
        requested_height
    ));
    info!(
        "Prepared-volume forward loadblock import started: instance={} current_height={} requested_height={} blocks={}",
        instance.id,
        current_height,
        requested_height,
        total_blocks
    );

    let build_start = Instant::now();
    let bytes = build_forward_loadblock_file(
        config,
        current_height + 1,
        requested_height,
        local_forward_path.clone(),
        load_timeout,
    )
    .await?;
    info!(
        "Prepared-volume forward loadblock file built: instance={} path={} bytes={} elapsed_s={:.1}",
        instance.id,
        local_forward_path.display(),
        bytes,
        build_start.elapsed().as_secs_f64()
    );

    let submit_timeout = load_timeout
        .checked_sub(advance_start.elapsed())
        .filter(|remaining| !remaining.is_zero());
    let import_result = if let Some(submit_timeout) = submit_timeout {
        match tokio::time::timeout(submit_timeout, async {
            let submitted = submit_forward_loadblock_file_to_instance(
                config,
                instance,
                &local_forward_path,
                submit_timeout,
            )
            .await?;
            info!(
                "Prepared-volume forward submitblock fallback complete: instance={} submitted_blocks={} elapsed_s={:.1}",
                instance.id,
                submitted,
                advance_start.elapsed().as_secs_f64()
            );

            let new_height_str = call_rpc(config, instance, "getblockcount", &[])
                .await
                .map_err(|e| {
                    (
                        format!(
                            "Failed to get prepared block count after forward loadblock import: {}",
                            e
                        ),
                        "BOOTSTRAP_FAILED",
                    )
                })?;
            let new_height = new_height_str.trim().parse::<u64>().map_err(|e| {
                (
                    format!(
                        "Failed to parse prepared forward-import height '{}': {}",
                        new_height_str.trim(),
                        e
                    ),
                    "BOOTSTRAP_FAILED",
                )
            })?;
            if new_height != requested_height {
                return Err((
                    format!(
                        "Prepared-volume forward loadblock import ended at height {}, expected requested fork_height {}",
                        new_height, requested_height
                    ),
                    "BOOTSTRAP_FAILED",
                ));
            }

            verify_prepared_shadow_hash_matches_source(
                config,
                instance,
                requested_height,
                "forward import tip",
            )
            .await?;
            Ok(new_height)
        })
        .await
        {
            Ok(result) => result,
            Err(_) => Err((
                format!(
                    "Prepared-volume forward submitblock import timed out after {:?}",
                    submit_timeout
                ),
                "RPC_TIMEOUT",
            )),
        }
    } else {
        Err((
            format!(
                "Prepared-volume forward submitblock import had no remaining timeout budget from {:?}",
                load_timeout
            ),
            "RPC_TIMEOUT",
        ))
    };
    match tokio::fs::remove_file(&local_forward_path).await {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => warn!(
            "Failed to remove local forward loadblock file {}: {}",
            local_forward_path.display(),
            e
        ),
    }
    let new_height = import_result?;

    info!(
        "Prepared-volume forward loadblock import complete: instance={} height {} -> {} elapsed_s={:.1}",
        instance.id,
        current_height,
        new_height,
        advance_start.elapsed().as_secs_f64()
    );
    Ok(new_height)
}

async fn setup_instance_prepared_volume(
    state: Option<&Arc<AppState>>,
    config: &Config,
    instance: &mut ShadowInstance,
    datadir: &PathBuf,
    fork_height_mode: ForkHeightMode,
    startup_timeout: Duration,
    features: ForkFeatures,
) -> Result<u64, (String, &'static str)> {
    let setup_start = Instant::now();
    let requested_height = match fork_height_mode {
        ForkHeightMode::Requested => instance
            .requested_fork_height
            .or_else(|| normalized_requested_fork_height(Some(instance.fork_height))),
        ForkHeightMode::AutoDetect => None,
    };
    let snapshot_id = config.prepared_volume.snapshot_id.clone().ok_or_else(|| {
        (
            "PREPARED_VOLUME_SNAPSHOT_ID is required for prepared_volume backend".to_string(),
            "INTERNAL_ERROR",
        )
    })?;
    let availability_zone = config
        .prepared_volume
        .availability_zone
        .clone()
        .ok_or_else(|| {
            (
                "PREPARED_VOLUME_AVAILABILITY_ZONE is required for prepared_volume backend"
                    .to_string(),
                "INTERNAL_ERROR",
            )
        })?;
    let chain_subdir = chain_subdir_for_network(&config.network)?;

    std::fs::create_dir_all(datadir)
        .map_err(|e| (format!("Failed to create datadir: {}", e), "INTERNAL_ERROR"))?;
    generate_config(instance, config, features).map_err(|e| {
        (
            format!("Failed to generate local debug config: {}", e),
            "INTERNAL_ERROR",
        )
    })?;
    let fallback_state = prepared_volume_fallback_state(config, instance, &availability_zone);
    assign_prepared_volume_state(instance, fallback_state);
    if let Some(state) = state {
        {
            let mut instances = state.instances.write().await;
            if let Some(tracked) = instances.get_mut(&instance.id) {
                tracked.rpc_host = instance.rpc_host.clone();
                tracked.rpc_user = instance.rpc_user.clone();
                tracked.rpc_password = instance.rpc_password.clone();
                tracked.prepared_volume = instance.prepared_volume.clone();
                tracked.status = instance.status;
            } else {
                return Err((
                    "Instance was deleted before prepared-volume provisioning".to_string(),
                    "CREATION_ABORTED",
                ));
            }
        }
        if let Err(e) = persist_instance_metadata(instance) {
            return Err((
                format!(
                    "Failed to persist prepared-volume intent metadata for instance {} before provisioning resources: {}",
                    instance.id, e
                ),
                "INTERNAL_ERROR",
            ));
        }
        append_audit_event(
            config,
            json!({
                "event": "prepared_create_intent_persisted",
                "instance": instance_audit_json(instance),
                "state_file": prepared_volume_state_file_path(instance),
            }),
        );
    }

    let startup_forward_base_height = match (requested_height, config.prepared_volume.base_height) {
        (Some(requested), Some(base)) if base > 0 && requested > base => Some(base),
        _ => None,
    };
    let startup_forward_loadblock_path = if let (Some(requested), Some(base)) =
        (requested_height, startup_forward_base_height)
    {
        let source_height_str = query_testnet_rpc(config, "getblockcount", &[])
            .await
            .map_err(|e| {
                (
                    format!(
                        "Source node unreachable while preparing forward loadblock file: {}",
                        e
                    ),
                    "BOOTSTRAP_FAILED",
                )
            })?;
        let source_height = source_height_str.trim().parse::<u64>().map_err(|e| {
            (
                format!(
                    "Failed to parse source RPC height '{}': {}",
                    source_height_str.trim(),
                    e
                ),
                "BOOTSTRAP_FAILED",
            )
        })?;
        if source_height < requested {
            return Err((
                    format!(
                        "Requested fork_height {} is ahead of source RPC height {}. Retry with a height <= {}.",
                        requested, source_height, source_height
                    ),
                    "FORK_HEIGHT_AHEAD_OF_SOURCE",
                ));
        }
        if let Some((code, error)) = prepared_forward_delta_error(
            requested,
            base,
            config.prepared_volume.max_forward_blocks,
            Some(source_height),
        ) {
            return Err((error, code));
        }

        flush_source_before_copy_if_enabled(config, features, instance.id, setup_start).await;

        let local_forward_path =
            datadir.join(format!("startup-forward-{}-{}.dat", base + 1, requested));
        let build_start = Instant::now();
        let bytes = build_forward_loadblock_file(
            config,
            base + 1,
            requested,
            local_forward_path.clone(),
            startup_timeout,
        )
        .await?;
        info!(
            "Prepared-volume startup forward loadblock file built: instance={} path={} bytes={} elapsed_s={:.1}",
            instance.id,
            local_forward_path.display(),
            bytes,
            build_start.elapsed().as_secs_f64()
        );
        Some(local_forward_path)
    } else {
        None
    };

    let args = prepared_volume_create_args(
        config,
        instance,
        features,
        PreparedVolumeCreateOptions {
            snapshot_id: &snapshot_id,
            availability_zone: &availability_zone,
            chain_subdir,
            forward_loadblock_path: startup_forward_loadblock_path.as_deref(),
            state_file_path: &prepared_volume_state_file_path(instance),
            expected_base_height: startup_forward_base_height,
        },
    );

    info!(
        "Prepared-volume create started: instance={} fork_height={} image={}",
        instance.id, instance.fork_height, config.prepared_volume.image
    );
    append_audit_event(
        config,
        json!({
            "event": "prepared_provisioner_create_started",
            "instance": instance_audit_json(instance),
            "provisioner": config.prepared_volume.provisioner,
            "args": redacted_provisioner_args(&args),
        }),
    );
    let provisioner_result = run_provisioner_command(
        &config.prepared_volume.provisioner,
        &args,
        Some(&instance.rpc_password),
        Duration::from_secs(1800),
    )
    .await;
    if let Some(path) = &startup_forward_loadblock_path {
        match tokio::fs::remove_file(path).await {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => warn!(
                "Failed to remove local startup forward loadblock file {}: {}",
                path.display(),
                e
            ),
        }
    }
    let stdout = match provisioner_result {
        Ok(stdout) => stdout,
        Err(e) => {
            let partial_state = parse_partial_prepared_volume_state(&e)
                .or_else(|| read_prepared_volume_state_file(instance))
                .unwrap_or_else(|| {
                    prepared_volume_fallback_state(config, instance, &availability_zone)
                });
            let code = if partial_state.volume_id.is_some() {
                "BOOTSTRAP_FAILED"
            } else {
                PREPARED_CREATE_UNCERTAIN
            };
            assign_prepared_volume_state(instance, partial_state);
            append_audit_event(
                config,
                json!({
                    "event": "prepared_provisioner_create_failed",
                    "instance": instance_audit_json(instance),
                    "code": code,
                    "error": e.to_string(),
                }),
            );
            return Err((format!("Prepared-volume provision failed: {}", e), code));
        }
    };

    let created: PreparedVolumeCreateResponse = match serde_json::from_str(&stdout) {
        Ok(created) => created,
        Err(e) => {
            let fallback = read_prepared_volume_state_file(instance).unwrap_or_else(|| {
                prepared_volume_fallback_state(config, instance, &availability_zone)
            });
            assign_prepared_volume_state(instance, fallback);
            append_audit_event(
                config,
                json!({
                    "event": "prepared_provisioner_create_parse_failed",
                    "instance": instance_audit_json(instance),
                    "error": e.to_string(),
                }),
            );
            return Err((
                format!("failed to parse provisioner JSON output: {}", e),
                "BOOTSTRAP_FAILED",
            ));
        }
    };
    if let Some(expected_base_height) = startup_forward_base_height {
        if created.base_height != Some(expected_base_height) {
            let fallback = PreparedVolumeInstanceState {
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
            assign_prepared_volume_state(instance, fallback);
            cleanup_prepared_volume_instance_after_create_failure(
                config,
                instance,
                "prepared-base-height-mismatch",
            )
            .await;
            return Err((
                format!(
                    "Prepared-volume snapshot base height {:?} did not match configured PREPARED_VOLUME_BASE_HEIGHT={}; refusing to import prebuilt forward range",
                    instance
                        .prepared_volume
                        .as_ref()
                        .and_then(|prepared| prepared.base_height),
                    expected_base_height
                ),
                "PREPARED_BASE_HEIGHT_MISMATCH",
            ));
        }
    }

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
    let runtime_start_height =
        prepared_volume_runtime_start_height(instance.fork_height, requested_height, base_height);

    instance.rpc_host = Some(created.rpc_host.clone());
    instance.prepared_volume = Some(prepared_state);
    append_audit_event(
        config,
        json!({
            "event": "prepared_provisioner_create_succeeded",
            "instance": instance_audit_json(instance),
        }),
    );

    if let Some(state) = state {
        let mut instances = state.instances.write().await;
        if let Some(tracked) = instances.get_mut(&instance.id) {
            tracked.requested_fork_height = instance.requested_fork_height;
            tracked.fork_height = runtime_start_height;
            tracked.rpc_host = instance.rpc_host.clone();
            tracked.rpc_user = instance.rpc_user.clone();
            tracked.rpc_password = instance.rpc_password.clone();
            tracked.prepared_volume = instance.prepared_volume.clone();
            tracked.status = instance.status;
        } else {
            return Err((
                "Instance was deleted during prepared-volume provisioning".to_string(),
                "CREATION_ABORTED",
            ));
        }
        drop(instances);

        let mut metadata_instance = instance.clone();
        metadata_instance.fork_height = runtime_start_height;
        metadata_instance.status = InstanceStatus::Starting;
        if let Err(e) = persist_instance_metadata(&metadata_instance) {
            return Err((
                format!(
                    "Failed to persist prepared-volume metadata for instance {} after provisioning resources: {}",
                    instance.id, e
                ),
                "BOOTSTRAP_FAILED",
            ));
        }
    }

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
        return Err((
            "Prepared-volume auto-height requires shadowfork-base.json to contain a nonzero height; pass fork_height explicitly or rebuild the prepared snapshot with height metadata.".to_string(),
            "PREPARED_BASE_HEIGHT_MISSING",
        ));
    }

    if let Err(e) = wait_for_rpc(config, instance, startup_timeout).await {
        cleanup_prepared_volume_instance_after_create_failure(config, instance, "rpc-timeout")
            .await;
        return Err((
            format!("dogecoind RPC did not become responsive: {}", e),
            "RPC_TIMEOUT",
        ));
    }

    let mut height = None;
    if let Some(requested) = requested_height {
        if startup_forward_loadblock_path.is_some() {
            let startup_import_timeout = startup_timeout;
            info!(
                "Waiting for prepared-volume startup loadblock import activation: instance={} requested_height={} timeout_s={}",
                instance.id,
                requested,
                startup_import_timeout.as_secs()
            );
            match activate_prepared_startup_loadblock_import(
                config,
                instance,
                requested,
                startup_import_timeout,
            )
            .await
            {
                Ok(()) => {
                    height = Some(requested);
                    info!(
                        "Prepared-volume startup loadblock import activated requested height: instance={} height={}",
                        instance.id, requested
                    );
                }
                Err(err) => {
                    cleanup_prepared_volume_instance_after_create_failure(
                        config,
                        instance,
                        "startup-forward-loadblock-activation-failed",
                    )
                    .await;
                    return Err(err);
                }
            }
        }
    }

    let mut height = match height {
        Some(height) => height,
        None => {
            let height_str = call_rpc(config, instance, "getblockcount", &[])
                .await
                .map_err(|e| {
                    (
                        format!("Failed to query block count: {}", e),
                        "BOOTSTRAP_FAILED",
                    )
                })?;
            height_str.trim().parse::<u64>().map_err(|e| {
                (
                    format!(
                        "Failed to parse prepared block count '{}': {}",
                        height_str.trim(),
                        e
                    ),
                    "BOOTSTRAP_FAILED",
                )
            })?
        }
    };
    if height == 0 {
        cleanup_prepared_volume_instance_after_create_failure(config, instance, "height-zero")
            .await;
        return Err((
            "Prepared-volume started but reported height 0".to_string(),
            "BOOTSTRAP_FAILED",
        ));
    }

    if let Some(requested) = requested_height {
        if height < requested {
            match advance_prepared_instance_to_requested_height(
                config,
                instance,
                height,
                requested,
                startup_timeout,
                features,
            )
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
        if height > requested {
            let clamped_to_prepared_base = base_height
                .map(|base| base > requested && height == base)
                .unwrap_or(false);
            if clamped_to_prepared_base {
                info!(
                    "Prepared-volume clamped requested fork_height {} to prepared base height {} for instance {}",
                    requested, height, instance.id
                );
                instance.fork_height = height;
                generate_config(instance, config, features).map_err(|e| {
                    (
                        format!(
                            "Failed to refresh local debug config after prepared-volume clamp: {}",
                            e
                        ),
                        "INTERNAL_ERROR",
                    )
                })?;
            } else {
                cleanup_prepared_volume_instance_after_create_failure(
                    config,
                    instance,
                    "height-mismatch",
                )
                .await;
                return Err((
                    format!(
                        "Prepared-volume node reported height {} for requested fork_height {} and prepared base height {:?}. Expected the requested height or a clamp to the prepared base.",
                        height, requested, base_height
                    ),
                    "ROLLBACK_FAILED",
                ));
            }
        }
    }

    if fork_height_mode == ForkHeightMode::AutoDetect {
        instance.fork_height = height;
        generate_config(instance, config, features).map_err(|e| {
            (
                format!("Failed to refresh local debug config: {}", e),
                "INTERNAL_ERROR",
            )
        })?;
    }
    instance.fork_height = height;

    if startup_forward_base_height.is_some() {
        verify_prepared_shadow_hash_matches_source(
            config,
            instance,
            height,
            "prepared-volume create",
        )
        .await?;
    }
    verify_prepared_blockchaininfo_height(
        config,
        instance,
        height,
        "prepared-volume create",
        startup_timeout,
    )
    .await?;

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
    startup_timeout: Duration,
    features: ForkFeatures,
) -> Result<u64, (String, &'static str)> {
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
    std::fs::create_dir_all(datadir)
        .map_err(|e| (format!("Failed to create datadir: {}", e), "INTERNAL_ERROR"))?;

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
        (
            format!("Failed to generate config: {}", e),
            "INTERNAL_ERROR",
        )
    })?;

    // Bootstrap: copy source chain data so the node starts with canonical blocks.
    // The shadowfork node looks for data under <datadir>/shadowfork/ because
    // CBaseShadowForkParams::strDataDir = "shadowfork".
    let shadow_datadir = datadir.join("shadowfork");
    std::fs::create_dir_all(&shadow_datadir).map_err(|e| {
        (
            format!("Failed to create shadow datadir: {}", e),
            "INTERNAL_ERROR",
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
    let blocks_dst = shadow_datadir.join("blocks");
    run_blocking(move || bootstrap_blocks(&source_blocks, &blocks_dst, use_reflinks))
        .await
        .map_err(|e| {
            (
                format!("Failed to bootstrap blocks: {}", e),
                "BOOTSTRAP_FAILED",
            )
        })?;

    // chainstate is always copied (always modified by the node)
    let chainstate_src = config.source_datadir.join("chainstate");
    let chainstate_dst = shadow_datadir.join("chainstate");
    run_blocking(move || copy_dir_physical(&chainstate_src, &chainstate_dst))
        .await
        .map_err(|e| {
            (
                format!("Failed to copy chainstate: {}", e),
                "BOOTSTRAP_FAILED",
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
            return Err((
                format!("Failed to copy wallet state: {}", e),
                "BOOTSTRAP_FAILED",
            ));
        }
    }

    log_source_snapshot_status(config, instance.id, features.use_snapshot);
    info!(
        "Bootstrap data copied successfully: instance={} elapsed_s={:.1} total_s={:.1}",
        instance.id,
        bootstrap_start.elapsed().as_secs_f64(),
        setup_start.elapsed().as_secs_f64()
    );

    let spawn_start = Instant::now();
    spawn_dogecoind(config, instance)
        .map_err(|e| (format!("Failed to spawn dogecoind: {}", e), "SPAWN_FAILED"))?;
    info!(
        "Create phase dogecoind spawned: instance={} elapsed_s={:.1} total_s={:.1}",
        instance.id,
        spawn_start.elapsed().as_secs_f64(),
        setup_start.elapsed().as_secs_f64()
    );

    let rpc_start = Instant::now();
    wait_for_rpc(config, instance, startup_timeout)
        .await
        .map_err(|e| {
            error!("RPC wait failed for instance {}: {}", instance.id, e);
            (
                format!("dogecoind RPC did not become responsive: {}", e),
                "RPC_TIMEOUT",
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
        let ibd_timeout = startup_timeout;
        let mut last_log = Instant::now() - Duration::from_secs(30);
        loop {
            if ibd_start.elapsed() > ibd_timeout {
                return Err((
                    format!(
                        "Node did not finish initial block download within {:?}",
                        ibd_timeout
                    ),
                    "IBD_TIMEOUT",
                ));
            }
            match call_rpc(config, instance, "getblockchaininfo", &[]).await {
                Ok(info_str) => {
                    if let Ok(info_json) = serde_json::from_str::<serde_json::Value>(&info_str) {
                        let chain = info_json["chain"].as_str().unwrap_or("");
                        if chain != "shadowfork" {
                            error!("Node started in wrong chain mode: {}", chain);
                            return Err((
                                format!("Node started in '{}' mode instead of 'shadowfork'", chain),
                                "WRONG_CHAIN_MODE",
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
            (
                format!("Failed to query block count: {}", e),
                "BOOTSTRAP_FAILED",
            )
        })?;
    let bootstrap_height: u64 = height_str.trim().parse().unwrap_or(0);
    if bootstrap_height == 0 {
        return Err((
            "Bootstrap failed: node at height 0 despite copied data".to_string(),
            "BOOTSTRAP_FAILED",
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
        return Err((
            format!(
                "Requested fork_height {} is ahead of bootstrapped source datadir height {}. Retry with a height <= {} or after the source datadir catches up.",
                instance.fork_height, bootstrap_height, bootstrap_height
            ),
            "FORK_HEIGHT_AHEAD_OF_BOOTSTRAP",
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
                (
                    format!(
                        "Failed to get block hash at height {} for rollback of {} blocks after {:.1}s: {}",
                        target_height,
                        rollback_count,
                        rollback_start.elapsed().as_secs_f64(),
                        e
                    ),
                    "ROLLBACK_FAILED",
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
        .map_err(|e| (format!("invalidateblock failed: {}", e), "ROLLBACK_FAILED"))?;

        // Verify the rollback
        let new_height_str = call_rpc(config, instance, "getblockcount", &[])
            .await
            .map_err(|e| {
                (
                    format!("Failed to verify rollback: {}", e),
                    "ROLLBACK_FAILED",
                )
            })?;
        let new_height: u64 = new_height_str.trim().parse().unwrap_or(0);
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
            return Err((
                format!(
                    "Rollback verification failed: expected height {}, got {}",
                    instance.fork_height, new_height
                ),
                "ROLLBACK_FAILED",
            ));
        }
    }

    if fork_height_mode == ForkHeightMode::AutoDetect {
        let startup_hint = instance.fork_height;
        instance.fork_height = bootstrap_height;
        generate_config(instance, config, features).map_err(|e| {
            (
                format!("Failed to regenerate config: {}", e),
                "INTERNAL_ERROR",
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
                (
                    format!("Failed to stop dogecoind for restart: {}", e),
                    "RESTART_FAILED",
                )
            })?;

            spawn_dogecoind(config, instance).map_err(|e| {
                (
                    format!("Failed to restart dogecoind: {}", e),
                    "SPAWN_FAILED",
                )
            })?;

            wait_for_rpc(config, instance, startup_timeout)
                .await
                .map_err(|e| {
                    error!(
                        "RPC wait failed after restart for instance {}: {}",
                        instance.id, e
                    );
                    (
                        format!(
                            "dogecoind RPC did not become responsive after restart: {}",
                            e
                        ),
                        "RPC_TIMEOUT",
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
            (
                format!("Failed to regenerate config: {}", e),
                "INTERNAL_ERROR",
            )
        })?;

        stop_instance_process(config, instance).await.map_err(|e| {
            (
                format!("Failed to stop dogecoind for restart: {}", e),
                "RESTART_FAILED",
            )
        })?;

        spawn_dogecoind(config, instance).map_err(|e| {
            (
                format!("Failed to restart dogecoind: {}", e),
                "SPAWN_FAILED",
            )
        })?;

        wait_for_rpc(config, instance, startup_timeout)
            .await
            .map_err(|e| {
                error!(
                    "RPC wait failed after restart for instance {}: {}",
                    instance.id, e
                );
                (
                    format!(
                        "dogecoind RPC did not become responsive after restart: {}",
                        e
                    ),
                    "RPC_TIMEOUT",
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

    /// Optional timeout, in seconds, for dogecoind startup during create.
    /// This covers RPC readiness and IBD completion. If omitted,
    /// INSTANCE_STARTUP_TIMEOUT_SECS controls behavior.
    pub startup_timeout_secs: Option<u64>,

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

// -----------------------------------------------------------------------------
// Request bounds
// -----------------------------------------------------------------------------

/// Longest accepted instance name. Names reach AWS tags, Kubernetes object
/// names (after sanitizing) and log lines, so they are kept short and plain.
const MAX_INSTANCE_NAME_LEN: usize = 63;
/// Upper bound for a per-request `startup_timeout_secs` (6 hours). A create
/// holds a create-semaphore permit for this long at most.
const MAX_STARTUP_TIMEOUT_SECS: u64 = 6 * 60 * 60;
/// Most entries in a create request's `disabled_features`.
const MAX_DISABLED_FEATURES: usize = 32;
/// Most blocks one `POST /mine` may generate.
const MAX_MINE_BLOCKS: u32 = 1_000;
/// Deepest rollback one `POST /reorg` may perform (each block is re-mined).
const MAX_REORG_DEPTH: u64 = 1_000;
/// Most transactions one `POST /reorg` may add, and txids it may drop.
const MAX_REORG_ADD_TXS: usize = 1_000;
const MAX_REORG_DROP_TXIDS: usize = 10_000;
/// Most outputs one `POST /send` may create (each needs a validateaddress RPC).
const MAX_SEND_OUTPUTS: usize = 1_000;
/// OP_CHECKMULTISIG accepts at most 20 keys, so at most 20 signatures.
const MAX_MULTISIG_SIGNATURES: usize = 20;
/// Consensus limit for a pushed redeem script (MAX_SCRIPT_ELEMENT_SIZE).
const MAX_REDEEM_SCRIPT_BYTES: usize = 520;
/// Request bodies larger than this are refused with 413 (axum's default,
/// set explicitly so the limit is visible and tested).
const MAX_REQUEST_BODY_BYTES: usize = 2 * 1024 * 1024;

fn bad_request(code: &str, error: impl Into<String>) -> (StatusCode, Json<ErrorResponse>) {
    (
        StatusCode::BAD_REQUEST,
        Json(ErrorResponse {
            error: error.into(),
            code: code.to_string(),
        }),
    )
}

/// Instance names: 1-63 characters from `[A-Za-z0-9._-]`, starting with a
/// letter or digit. This keeps names safe to place in AWS tags, Kubernetes
/// manifests and shell arguments, and rules out the internal `__warm-` prefix.
fn validate_instance_name(name: &str) -> Result<(), String> {
    if name.is_empty() || name.len() > MAX_INSTANCE_NAME_LEN {
        return Err(format!(
            "name must be 1-{} characters long",
            MAX_INSTANCE_NAME_LEN
        ));
    }
    if !name.as_bytes()[0].is_ascii_alphanumeric() {
        return Err("name must start with a letter or digit".to_string());
    }
    if let Some(bad) = name
        .chars()
        .find(|c| !(c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-')))
    {
        return Err(format!(
            "name contains {:?}; allowed characters are A-Z, a-z, 0-9, '.', '_' and '-'",
            bad
        ));
    }
    Ok(())
}

fn create_startup_timeout(
    config: &Config,
    requested_secs: Option<u64>,
) -> Result<Duration, (StatusCode, Json<ErrorResponse>)> {
    let secs = requested_secs.unwrap_or(config.instance_startup_timeout_secs);
    if secs == 0 {
        return Err(bad_request(
            "INVALID_STARTUP_TIMEOUT",
            "startup_timeout_secs must be greater than 0",
        ));
    }
    if requested_secs.is_some() && secs > MAX_STARTUP_TIMEOUT_SECS {
        return Err(bad_request(
            "INVALID_STARTUP_TIMEOUT",
            format!(
                "startup_timeout_secs must be at most {}",
                MAX_STARTUP_TIMEOUT_SECS
            ),
        ));
    }
    Ok(Duration::from_secs(secs))
}

fn validate_mine_count(count: u32) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
    if count == 0 || count > MAX_MINE_BLOCKS {
        return Err(bad_request(
            "INVALID_COUNT",
            format!("count must be between 1 and {}", MAX_MINE_BLOCKS),
        ));
    }
    Ok(())
}

/// Bounds a reorg request that does not need chain state (list sizes).
fn validate_reorg_request_sizes(req: &ReorgRequest) -> Result<(), String> {
    if req.add_txs.len() > MAX_REORG_ADD_TXS {
        return Err(format!(
            "add_txs may hold at most {} entries",
            MAX_REORG_ADD_TXS
        ));
    }
    if req.drop_txids.len() > MAX_REORG_DROP_TXIDS {
        return Err(format!(
            "drop_txids may hold at most {} entries",
            MAX_REORG_DROP_TXIDS
        ));
    }
    Ok(())
}

/// Bounds a sentinel send request before any RPC is made.
fn validate_sentinel_send_bounds(req: &SentinelSendRequest) -> Result<(), JsonError> {
    let unlock_bounds = sentinel_unlock_bounds(req);
    unlock_bounds.map_err(unlock_err)?;
    if req.outputs.len() > MAX_SEND_OUTPUTS {
        return Err(json_err(
            StatusCode::BAD_REQUEST,
            "TOO_MANY_OUTPUTS",
            format!("outputs may hold at most {} entries", MAX_SEND_OUTPUTS),
        ));
    }
    Ok(())
}

fn sentinel_unlock_bounds(req: &SentinelSendRequest) -> Result<(), String> {
    if let UnlockParams::Multisig { m } | UnlockParams::P2SHMultisig { m, .. } = &req.unlock {
        if !(1..=MAX_MULTISIG_SIGNATURES).contains(m) {
            return Err(format!(
                "m must be between 1 and {}",
                MAX_MULTISIG_SIGNATURES
            ));
        }
    }
    if let UnlockParams::P2SHP2PKH { redeem_script, .. }
    | UnlockParams::P2SHMultisig { redeem_script, .. } = &req.unlock
    {
        if redeem_script.len() > MAX_REDEEM_SCRIPT_BYTES * 2 {
            return Err(format!(
                "redeem_script must be at most {} bytes",
                MAX_REDEEM_SCRIPT_BYTES
            ));
        }
    }
    Ok(())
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

#[derive(Debug, Deserialize)]
pub struct AuditQuery {
    pub limit: Option<usize>,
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

fn instance_write_unavailable(inst: &ShadowInstance) -> Option<(StatusCode, &'static str, String)> {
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
async fn lock_instance_for_chain_op(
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

fn rpc_method_allowed_while_degraded(method: &str) -> bool {
    matches!(
        method,
        "getbestblockhash"
            | "getblock"
            | "getblockchaininfo"
            | "getblockcount"
            | "getblockhash"
            | "getchaintips"
            | "getconnectioncount"
            | "getdifficulty"
            | "getmempoolinfo"
            | "getmininginfo"
            | "getnetworkinfo"
            | "getpeerinfo"
            | "getrawmempool"
            | "getrawtransaction"
            | "gettxout"
            | "gettxoutsetinfo"
            | "validateaddress"
            | "decoderawtransaction"
            | "decodescript"
    )
}

// -----------------------------------------------------------------------------
// RPC proxy method policy
// -----------------------------------------------------------------------------

/// Methods `POST /v1/shadowforks/{id}/rpc` forwards by default. Everything else
/// is refused unless listed in `RPC_PROXY_EXTRA_METHODS` (or
/// `RPC_PROXY_ALLOW_ALL_METHODS=true`). The list covers every method dogeos-core
/// sends through the proxy, the degraded-mode read-only set, and a few more
/// read-only/pure methods. Wallet key export, file-writing, node-lifecycle,
/// peer-management and chain-rewinding methods are deliberately absent.
const DEFAULT_RPC_PROXY_METHODS: &[&str] = &[
    // Called by dogeos-core through the proxy.
    "fundrawtransaction",
    "generatetoaddress",
    "getbestblockhash",
    "getblock",
    "getblockchaininfo",
    "getblockcount",
    "getblockhash",
    "getblockheader",
    "getmempoolentry",
    "getmempoolinfo",
    "getnetworkinfo",
    "getnewaddress",
    "getrawmempool",
    "getrawtransaction",
    "gettxout",
    "importaddress",
    "listreceivedbyaddress",
    "listsinceblock",
    "listunspent",
    "sendrawtransaction",
    "signrawtransaction",
    "validateaddress",
    // Read-only methods also allowed while an instance is degraded.
    "decoderawtransaction",
    "decodescript",
    "getchaintips",
    "getconnectioncount",
    "getdifficulty",
    "getmininginfo",
    "getpeerinfo",
    "gettxoutsetinfo",
    // Other read-only or pure methods.
    "createrawtransaction",
    "estimatefee",
    "estimatesmartfee",
    "getbalance",
    "getinfo",
    "gettransaction",
    "getwalletinfo",
    "listtransactions",
];

/// Same bound as `POST /mine`.
const MAX_PROXY_GENERATE_BLOCKS: u64 = MAX_MINE_BLOCKS as u64;

/// Which methods the RPC proxy forwards (see `DEFAULT_RPC_PROXY_METHODS`).
#[derive(Debug, Clone, Default, Deserialize)]
pub struct RpcProxyPolicy {
    /// `RPC_PROXY_ALLOW_ALL_METHODS=true`: forward every method without
    /// method or parameter checks (the pre-allowlist behavior).
    #[serde(default)]
    pub allow_all_methods: bool,
    /// `RPC_PROXY_EXTRA_METHODS=a,b`: methods allowed on top of the defaults.
    #[serde(default)]
    pub extra_methods: BTreeSet<String>,
}

#[derive(Debug, PartialEq, Eq)]
enum RpcProxyDenial {
    MethodNotAllowed,
    InvalidParams(String),
}

impl RpcProxyPolicy {
    fn from_env() -> anyhow::Result<Self> {
        Ok(Self {
            allow_all_methods: env_bool("RPC_PROXY_ALLOW_ALL_METHODS"),
            extra_methods: parse_rpc_method_list(
                &std::env::var("RPC_PROXY_EXTRA_METHODS").unwrap_or_default(),
            )?,
        })
    }

    fn describe(&self) -> String {
        if self.allow_all_methods {
            "ALL (RPC_PROXY_ALLOW_ALL_METHODS=true)".to_string()
        } else if self.extra_methods.is_empty() {
            format!("{} default methods", DEFAULT_RPC_PROXY_METHODS.len())
        } else {
            format!(
                "{} default methods + extra: {}",
                DEFAULT_RPC_PROXY_METHODS.len(),
                self.extra_methods
                    .iter()
                    .map(String::as_str)
                    .collect::<Vec<_>>()
                    .join(",")
            )
        }
    }

    fn method_allowed(&self, method: &str) -> bool {
        self.allow_all_methods
            || DEFAULT_RPC_PROXY_METHODS.contains(&method)
            || self.extra_methods.contains(method)
    }

    /// Method and parameter checks for one JSON-RPC request.
    fn check(&self, method: &str, params: &serde_json::Value) -> Result<(), RpcProxyDenial> {
        if self.allow_all_methods {
            return Ok(());
        }
        if !self.method_allowed(method) {
            return Err(RpcProxyDenial::MethodNotAllowed);
        }
        rpc_proxy_param_bounds(method, params).map_err(RpcProxyDenial::InvalidParams)
    }
}

/// Parse a comma-separated list of RPC method names. Names are lowercase
/// `[a-z0-9_]` like dogecoind's (its dispatch is case-sensitive).
fn parse_rpc_method_list(raw: &str) -> anyhow::Result<BTreeSet<String>> {
    let mut methods = BTreeSet::new();
    for name in raw
        .split(',')
        .map(str::trim)
        .filter(|name| !name.is_empty())
    {
        if !name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        {
            anyhow::bail!(
                "RPC_PROXY_EXTRA_METHODS: invalid method name {:?} (expected lowercase letters, digits, '_')",
                name
            );
        }
        methods.insert(name.to_string());
    }
    Ok(methods)
}

/// Positional (`[..]`) or named (`{..}`) JSON-RPC parameter. `null`/missing
/// params count as an empty list.
fn rpc_param<'a>(
    params: &'a serde_json::Value,
    index: usize,
    name: &str,
) -> Option<&'a serde_json::Value> {
    match params {
        serde_json::Value::Array(values) => values.get(index),
        serde_json::Value::Object(map) => map.get(name),
        _ => None,
    }
    .filter(|value| !value.is_null())
}

/// Parameter bounds for allowed methods that could otherwise exhaust the
/// instance: `generatetoaddress` gets the `/mine` block limit, and
/// `importaddress` must not trigger a wallet rescan (dogecoind's default).
fn rpc_proxy_param_bounds(method: &str, params: &serde_json::Value) -> Result<(), String> {
    if !matches!(
        params,
        serde_json::Value::Array(_) | serde_json::Value::Object(_) | serde_json::Value::Null
    ) {
        return Err("params must be an array or an object".to_string());
    }
    match method {
        "generatetoaddress" => match rpc_param(params, 0, "nblocks").and_then(|v| v.as_u64()) {
            Some(n) if (1..=MAX_PROXY_GENERATE_BLOCKS).contains(&n) => Ok(()),
            _ => Err(format!(
                "generatetoaddress nblocks must be an integer between 1 and {} through the shadow orchestrator RPC proxy",
                MAX_PROXY_GENERATE_BLOCKS
            )),
        },
        "importaddress" => match rpc_param(params, 2, "rescan") {
            Some(serde_json::Value::Bool(false)) => Ok(()),
            _ => Err(
                "importaddress must pass rescan=false through the shadow orchestrator RPC proxy"
                    .to_string(),
            ),
        },
        _ => Ok(()),
    }
}

/// JSON-RPC error reply shaped like dogecoind's own, so JSON-RPC clients treat a
/// refused method exactly like an unknown one (HTTP 404, code -32601,
/// "Method not found").
fn rpc_proxy_denial_response(id: serde_json::Value, denial: &RpcProxyDenial) -> Response {
    let (status, code, message) = match denial {
        RpcProxyDenial::MethodNotAllowed => (
            StatusCode::NOT_FOUND,
            -32601,
            "Method not found (refused by the shadow orchestrator RPC proxy; operators can allow it with RPC_PROXY_EXTRA_METHODS)".to_string(),
        ),
        RpcProxyDenial::InvalidParams(message) => (StatusCode::BAD_REQUEST, -8, message.clone()),
    };
    (
        status,
        Json(json!({
            "result": null,
            "error": {"code": code, "message": message},
            "id": id,
        })),
    )
        .into_response()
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

    validate_instance_name(&req.name).map_err(|error| bad_request("INVALID_NAME", error))?;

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
    if disabled_features.len() > MAX_DISABLED_FEATURES {
        return Err(bad_request(
            "TOO_MANY_DISABLED_FEATURES",
            format!(
                "disabled_features may hold at most {} entries",
                MAX_DISABLED_FEATURES
            ),
        ));
    }
    let fork_features = ForkFeatures::from_disabled(disabled_features).map_err(|error| {
        (
            StatusCode::BAD_REQUEST,
            Json(ErrorResponse {
                error,
                code: "UNKNOWN_DISABLED_FEATURE".to_string(),
            }),
        )
    })?;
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

        if state.config.instance_backend == InstanceBackend::PreparedVolume {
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
                        return Err((
                            StatusCode::BAD_REQUEST,
                            Json(ErrorResponse {
                                error,
                                code: code.to_string(),
                            }),
                        ));
                    }
                }
            }
        }
    }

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
        "Create request accepted: instance={} name={} fork_height={} use_reflinks={} startup_timeout_s={} disabled_features={:?}",
        id,
        req.name,
        fork_height,
        use_reflinks,
        startup_timeout.as_secs(),
        disabled_features
    );

    let instance = ShadowInstance {
        id,
        name: req.name.clone(),
        backend: state.config.instance_backend,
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
        health_degraded: false,
        runtime_actual_height: None,
        created_at: SystemTime::now(),
        status: InstanceStatus::Starting,
    };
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
    let setup_result = match state.config.instance_backend {
        InstanceBackend::LocalCopy => {
            setup_instance(
                &state.config,
                &mut local_instance,
                &datadir,
                use_reflinks,
                fork_height_mode,
                startup_timeout,
                fork_features,
            )
            .await
        }
        InstanceBackend::PreparedVolume => {
            setup_instance_prepared_volume(
                Some(&state),
                &state.config,
                &mut local_instance,
                &datadir,
                fork_height_mode,
                startup_timeout,
                fork_features,
            )
            .await
        }
    };
    let _bootstrap_height = match setup_result {
        Ok(h) => h,
        Err((msg, code)) => {
            if local_instance.backend == InstanceBackend::PreparedVolume {
                let cleanup_result =
                    cleanup_prepared_volume_instance(&state.config, &local_instance).await;
                let keep_for_retry = cleanup_result.is_err()
                    || should_keep_prepared_volume_after_cleanup_success(code, &local_instance);
                if keep_for_retry && local_instance.prepared_volume.is_some() {
                    let cleanup_error = cleanup_result.as_ref().err().map(|e| e.to_string());
                    if let Some(error) = &cleanup_error {
                        warn!(
                            "Prepared-volume cleanup failed for instance {}: {}",
                            local_instance.id, error
                        );
                    } else {
                        warn!(
                            "Prepared-volume cleanup completed for uncertain create failure {}; keeping instance {} for delayed DELETE/GC retry",
                            code, local_instance.id
                        );
                    }
                    local_instance.status = InstanceStatus::Failed;
                    if let Err(persist_err) = persist_instance_metadata(&local_instance) {
                        warn!(
                            "Failed to persist cleanup retry metadata for instance {}: {}",
                            local_instance.id, persist_err
                        );
                    }
                    let mut instances = state.instances.write().await;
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
                                "Create failed with {}; prepared-volume cleanup was attempted and instance {} was kept for delayed DELETE/GC retry",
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
                } else if let Err(e) = cleanup_result {
                    warn!(
                        "Prepared-volume cleanup failed for instance {} before any retry metadata was available: {}",
                        local_instance.id, e
                    );
                }
            }
            state.instances.write().await.remove(&id);
            cleanup_instance(&state, local_instance.clone()).await;
            state.prepared_health_failures.write().await.remove(&id);
            let status = match code {
                "FORK_HEIGHT_AHEAD_OF_BOOTSTRAP"
                | "FORK_HEIGHT_AHEAD_OF_SOURCE"
                | "PREPARED_BASE_HEIGHT_MISSING"
                | PREPARED_FORWARD_DELTA_TOO_LARGE => StatusCode::BAD_REQUEST,
                _ => StatusCode::INTERNAL_SERVER_ERROR,
            };
            warn!(
                "Create request failed: instance={} name={} code={} status={} total_s={:.1}",
                id,
                req.name,
                code,
                status.as_u16(),
                create_start.elapsed().as_secs_f64()
            );
            append_audit_event(
                &state.config,
                json!({
                    "event": "create_failed",
                    "instance_id": id,
                    "name": req.name,
                    "code": code,
                    "status": status.as_u16(),
                    "error": msg,
                    "total_s": create_start.elapsed().as_secs_f64(),
                }),
            );
            return Err((
                status,
                Json(ErrorResponse {
                    error: msg,
                    code: code.to_string(),
                }),
            ));
        }
    };

    local_instance.status = InstanceStatus::Running;
    if let Err(e) = persist_instance_metadata(&local_instance) {
        warn!(
            "Failed to persist instance metadata for {} ({}): {}",
            local_instance.name, local_instance.id, e
        );
    }
    let info = {
        let mut instances = state.instances.write().await;
        // Check entry still exists (concurrent DELETE may have removed it)
        if !instances.contains_key(&id) {
            drop(instances);
            if local_instance.backend == InstanceBackend::PreparedVolume {
                if let Err(e) =
                    cleanup_prepared_volume_instance(&state.config, &local_instance).await
                {
                    warn!(
                        "Prepared-volume cleanup failed for instance {} after aborted creation: {}",
                        local_instance.id, e
                    );
                }
            }
            cleanup_instance(&state, local_instance.clone()).await;
            return Err((
                StatusCode::CONFLICT,
                Json(ErrorResponse {
                    error: "Instance was deleted during creation".to_string(),
                    code: "CREATION_ABORTED".to_string(),
                }),
            ));
        }
        instances.insert(id, local_instance.clone());
        InstanceInfo::from_config(&local_instance, &state.config)
    };

    info!(
        "Created shadow fork instance: {} ({}) total_s={:.1}",
        info.name,
        info.id,
        create_start.elapsed().as_secs_f64()
    );
    append_audit_event(
        &state.config,
        json!({
            "event": "create_succeeded",
            "instance": instance_audit_json(&local_instance),
            "total_s": create_start.elapsed().as_secs_f64(),
        }),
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

fn read_recent_audit_events(path: &FsPath, limit: usize) -> io::Result<Vec<serde_json::Value>> {
    let mut file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    let mut cursor = file.metadata()?.len();
    let mut chunks = Vec::new();
    let mut newline_count = 0;
    let mut required_newlines = limit.saturating_add(1);
    let mut total = 0;
    // Read from the end so the request cost depends on the requested tail.
    // One extra newline lets us discard a partial first record/UTF-8 sequence.
    while cursor > 0 && newline_count < required_newlines {
        let size = cursor.min(8192) as usize;
        if total + size > MAX_AUDIT_TAIL_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "requested audit tail exceeds 16 MiB read budget",
            ));
        }
        cursor -= size as u64;
        file.seek(SeekFrom::Start(cursor))?;
        let mut chunk = vec![0; size];
        file.read_exact(&mut chunk)?;
        if chunks.is_empty() && chunk.last() != Some(&b'\n') {
            required_newlines = limit;
        }
        newline_count += chunk.iter().filter(|byte| **byte == b'\n').count();
        total += size;
        chunks.push(chunk);
    }
    let bytes: Vec<u8> = chunks.into_iter().rev().flatten().collect();
    let start = if cursor > 0 {
        bytes
            .iter()
            .position(|byte| *byte == b'\n')
            .map(|index| index + 1)
            .unwrap_or(bytes.len())
    } else {
        0
    };
    let raw = String::from_utf8_lossy(&bytes[start..]);
    let mut events: Vec<serde_json::Value> = raw
        .lines()
        .rev()
        .take(limit)
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect();
    events.reverse();
    Ok(events)
}

async fn list_audit_events(
    State(state): State<Arc<AppState>>,
    Query(query): Query<AuditQuery>,
) -> Result<Json<serde_json::Value>, JsonError> {
    let limit = query.limit.unwrap_or(100).clamp(1, 1000);
    let path = audit_log_path(&state.config);
    let read_path = path.clone();
    let events =
        match tokio::task::spawn_blocking(move || read_recent_audit_events(&read_path, limit))
            .await
            .map_err(|error| {
                json_err(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "AUDIT_READ_FAILED",
                    error.to_string(),
                )
            })? {
            Ok(events) => events,
            Err(e) => {
                return Err(json_err(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "AUDIT_READ_FAILED",
                    format!("failed to read audit log {}: {}", path.display(), e),
                ));
            }
        };

    Ok(Json(json!({
        "events": events,
        "limit": limit,
        "path": path,
    })))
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
    let _chain_guard = state.chain_lock(id).lock_owned().await;
    let mut instance = {
        let mut instances = state.instances.write().await;
        instances.remove(&id).ok_or_else(not_found)?
    };
    append_audit_event(
        &state.config,
        json!({
            "event": "delete_requested",
            "instance": instance_audit_json(&instance),
        }),
    );

    if instance.backend == InstanceBackend::PreparedVolume {
        if let Err(e) = cleanup_prepared_volume_instance(&state.config, &instance).await {
            warn!("Prepared-volume cleanup failed for instance {}: {}", id, e);
            {
                let mut instances = state.instances.write().await;
                instances.insert(id, instance);
            }
            append_audit_event(
                &state.config,
                json!({
                    "event": "delete_failed",
                    "instance_id": id,
                    "code": "CLEANUP_FAILED",
                    "error": e.to_string(),
                }),
            );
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
                let mut instances = state.instances.write().await;
                instances.insert(id, instance);
            }
            append_audit_event(
                &state.config,
                json!({
                    "event": "delete_failed",
                    "instance_id": id,
                    "code": "CLEANUP_FAILED",
                    "error": e.to_string(),
                }),
            );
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
        let datadir = instance.datadir.clone();
        if let Err(e) = run_blocking(move || std::fs::remove_dir_all(datadir)).await {
            warn!(
                "Failed to remove datadir {}: {}",
                instance.datadir.display(),
                e
            );
            {
                let mut instances = state.instances.write().await;
                instances.insert(id, instance);
            }
            append_audit_event(
                &state.config,
                json!({
                    "event": "delete_failed",
                    "instance_id": id,
                    "code": "CLEANUP_FAILED",
                    "error": e.to_string(),
                }),
            );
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
    // succeeded. Failed cleanup reinserts the instance so DELETE/GC can retry.
    state
        .release_ports(instance.rpc_port, instance.p2p_port)
        .await;
    state.prepared_health_failures.write().await.remove(&id);
    state.prepared_forward_resumes.write().await.remove(&id);
    state.forget_chain_lock(id);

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
        if let Some(reason) = legacy_conf_refusal(&inst.datadir) {
            return Err((
                StatusCode::CONFLICT,
                Json(ErrorResponse {
                    error: reason,
                    code: "LEGACY_INSTANCE".to_string(),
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

    if let Err(e) = spawn_dogecoind(&state.config, &mut instance) {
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
    validate_mine_count(req.count)?;
    let (_chain_guard, instance) =
        lock_instance_for_chain_op(&state, id)
            .await
            .map_err(|(status, code, error)| {
                (
                    status,
                    Json(ErrorResponse {
                        error,
                        code: code.to_string(),
                    }),
                )
            })?;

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
    let (_chain_guard, instance) =
        lock_instance_for_chain_op(&state, id)
            .await
            .map_err(|(status, code, error)| {
                (
                    status,
                    Json(ErrorResponse {
                        error,
                        code: code.to_string(),
                    }),
                )
            })?;

    // Get current shadow node height
    let current_height: u64 = call_rpc(&state.config, &instance, "getblockcount", &[])
        .await
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ErrorResponse {
                    error: format!("Failed to get block count: {}", e),
                    code: "RPC_ERROR".to_string(),
                }),
            )
        })?
        .trim()
        .parse()
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ErrorResponse {
                    error: format!("Invalid block count from instance: {}", e),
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
        Ok(h) => h.trim().parse().unwrap_or(0),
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
    let new_height: u64 = call_rpc(&state.config, &instance, "getblockcount", &[])
        .await
        .map(|h| h.trim().parse().unwrap_or(current_height))
        .unwrap_or(current_height);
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
    validate_reorg_request_sizes(&req)
        .map_err(|e| json_err(StatusCode::BAD_REQUEST, "INVALID_REQUEST", e))?;

    let (_chain_guard, instance) = lock_instance_for_chain_op(&state, id)
        .await
        .map_err(|(status, code, error)| json_err(status, code, error))?;
    let http = &state.http_client;
    let rpc_err = |e: RpcError| json_err(StatusCode::BAD_GATEWAY, "RPC_ERROR", e.message);
    let parse_err = |what: &str| json_err(StatusCode::INTERNAL_SERVER_ERROR, "PARSE_ERROR", what);

    // Get current height
    let current_height: u64 = json_rpc_call(http, &instance, "getblockcount", &[])
        .await
        .map_err(rpc_err)?
        .as_u64()
        .ok_or_else(|| parse_err("invalid height"))?;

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

    if current_height - req.to_height > MAX_REORG_DEPTH {
        return Err(json_err(
            StatusCode::BAD_REQUEST,
            "REORG_TOO_DEEP",
            format!(
                "reorg depth {} exceeds the limit of {} blocks",
                current_height - req.to_height,
                MAX_REORG_DEPTH
            ),
        ));
    }

    let blocks_to_remine = current_height - req.to_height;

    // Everything that can be checked without changing the chain is checked
    // before invalidateblock, so a bad request leaves the chain untouched.
    validate_reorg_add_txs(&req.add_txs, blocks_to_remine)
        .map_err(|(code, message)| json_err(StatusCode::BAD_REQUEST, code, message))?;

    let mining_address = match &req.mining_address {
        Some(addr) => addr.clone(),
        None => json_rpc_call(http, &instance, "getnewaddress", &[])
            .await
            .map_err(|e| {
                json_err(
                    StatusCode::BAD_GATEWAY,
                    "RPC_ERROR",
                    format!("getnewaddress failed: {}", e.message),
                )
            })?
            .as_str()
            .ok_or_else(|| parse_err("invalid address"))?
            .to_string(),
    };
    let script_pubkey = resolve_address_script(http, &instance, &mining_address).await?;

    let original_tip: String = json_rpc_call(http, &instance, "getbestblockhash", &[])
        .await
        .map_err(rpc_err)?
        .as_str()
        .ok_or_else(|| parse_err("invalid hash"))?
        .to_string();
    let invalidate_height = req.to_height + 1;
    let invalidate_hash: String = json_rpc_call(
        http,
        &instance,
        "getblockhash",
        &[serde_json::json!(invalidate_height)],
    )
    .await
    .map_err(rpc_err)?
    .as_str()
    .ok_or_else(|| parse_err("invalid hash"))?
    .to_string();

    // From the moment invalidateblock is sent the chain may have changed, so
    // every failure (including a lost invalidateblock response) goes through
    // restore_after_failed_reorg.
    let result = remine_after_invalidate(
        http,
        &instance,
        &req,
        &invalidate_hash,
        blocks_to_remine,
        &script_pubkey,
    )
    .await;
    match result {
        Ok(response) => Ok(Json(response)),
        Err(err) => {
            Err(
                restore_after_failed_reorg(http, &instance, &invalidate_hash, &original_tip, err)
                    .await,
            )
        }
    }
}

/// Checks on `add_txs` that need no chain state: the target block exists and
/// the transaction is structurally complete.
fn validate_reorg_add_txs(
    add_txs: &[AddTxRequest],
    blocks_to_remine: u64,
) -> Result<(), (&'static str, String)> {
    for (i, add) in add_txs.iter().enumerate() {
        if u64::try_from(add.block_offset).map_or(true, |offset| offset >= blocks_to_remine) {
            return Err((
                "INVALID_BLOCK_OFFSET",
                format!(
                    "add_txs[{}].block_offset {} must be between 0 and {}",
                    i,
                    add.block_offset,
                    blocks_to_remine.saturating_sub(1)
                ),
            ));
        }
        block_builder::parse_raw_tx(&add.raw_tx)
            .map_err(|e| ("INVALID_TX", format!("add_txs[{}]: {}", i, e)))?;
    }
    Ok(())
}

async fn remine_after_invalidate(
    http: &reqwest::Client,
    instance: &ShadowInstance,
    req: &ReorgRequest,
    invalidate_hash: &str,
    blocks_to_remine: u64,
    script_pubkey: &[u8],
) -> Result<ReorgResponse, JsonError> {
    use crate::block_builder::BlockBuilder;

    let rpc_err = |e: RpcError| json_err(StatusCode::BAD_GATEWAY, "RPC_ERROR", e.message);

    json_rpc_call(
        http,
        instance,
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
        invalidate_hash,
        req.to_height + 1,
        req.to_height
    );

    // Build drop set
    let drop_set: std::collections::HashSet<String> = req.drop_txids.iter().cloned().collect();

    // Group added txs by block offset (offsets were validated up front)
    let mut add_by_offset: std::collections::HashMap<u64, Vec<&AddTxRequest>> =
        std::collections::HashMap::new();
    for add_req in &req.add_txs {
        add_by_offset
            .entry(add_req.block_offset as u64)
            .or_default()
            .push(add_req);
    }

    // Re-mine blocks
    let mut remined_blocks = Vec::new();
    let mut all_dropped_txids = Vec::new();
    let mut all_added_txids = Vec::new();

    for block_idx in 0..blocks_to_remine {
        // Get block template
        let template: serde_json::Value =
            json_rpc_call(http, instance, "getblocktemplate", &[serde_json::json!({})])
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

        builder.set_script_pubkey(script_pubkey.to_vec());

        // Handle drop_all or selective dropping
        if req.drop_all {
            all_dropped_txids.extend(builder.drop_all_txs());
        } else {
            // Remove dropped txids
            for txid in &drop_set {
                let removed = builder.remove_tx(txid);
                all_dropped_txids.extend(removed);
            }
        }

        // Add new transactions for this block
        if let Some(add_reqs) = add_by_offset.get(&block_idx) {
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

        // Build: scrypt proof of work is CPU work, so keep it off the async workers.
        let build_err =
            |e: String| json_err(StatusCode::INTERNAL_SERVER_ERROR, "BLOCK_BUILD_ERROR", e);
        let (block_hex, block_hash) = tokio::task::spawn_blocking(move || builder.build())
            .await
            .map_err(|e| build_err(e.to_string()))?
            .map_err(|e| build_err(e.to_string()))?;

        // Submit block
        let submit_result: serde_json::Value = json_rpc_call(
            http,
            instance,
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
        let new_height: u64 = json_rpc_call(http, instance, "getblockcount", &[])
            .await
            .map_err(rpc_err)?
            .as_u64()
            .unwrap_or(0);

        let expected_height = req.to_height + 1 + block_idx;
        if new_height != expected_height {
            return Err(json_err(
                StatusCode::INTERNAL_SERVER_ERROR,
                "BLOCK_NOT_ACCEPTED",
                format!("Expected height {} but got {}", expected_height, new_height),
            ));
        }

        // Get tx count from the block we just submitted
        let block_info: serde_json::Value = json_rpc_call(
            http,
            instance,
            "getblock",
            &[serde_json::json!(block_hash.clone()), serde_json::json!(1)],
        )
        .await
        .map_err(rpc_err)?;

        let tx_count = block_info["tx"].as_array().map(Vec::len).ok_or_else(|| {
            json_err(
                StatusCode::INTERNAL_SERVER_ERROR,
                "PARSE_ERROR",
                "getblock response has no tx list",
            )
        })?;

        info!(
            "Re-mined block {} at height {} with {} txs",
            block_hash, expected_height, tx_count
        );
        remined_blocks.push(ReminedBlock {
            height: expected_height,
            hash: block_hash,
            tx_count,
        });
    }

    // Deduplicate dropped txids
    all_dropped_txids.sort();
    all_dropped_txids.dedup();

    Ok(ReorgResponse {
        rolled_back_blocks: blocks_to_remine,
        remined_blocks,
        dropped_txids: all_dropped_txids,
        added_txids: all_added_txids,
    })
}

/// Best-effort rollback after a reorg failed once invalidateblock was sent:
/// reconsider the invalidated block (the original chain has more work than any
/// partial replacement, so the node switches back) and say in the error message
/// whether the original tip is active again.
async fn restore_after_failed_reorg(
    http: &reqwest::Client,
    instance: &ShadowInstance,
    invalidate_hash: &str,
    original_tip: &str,
    mut err: JsonError,
) -> JsonError {
    let reconsider = json_rpc_call(
        http,
        instance,
        "reconsiderblock",
        &[serde_json::json!(invalidate_hash)],
    )
    .await;
    let tip = json_rpc_call(http, instance, "getbestblockhash", &[]).await;
    let suffix = match (&reconsider, &tip) {
        (_, Ok(tip)) if tip.as_str() == Some(original_tip) => {
            "; original chain restored".to_string()
        }
        (Err(e), _) => format!(
            "; WARNING: original chain not restored (reconsiderblock failed: {})",
            e.message
        ),
        (Ok(_), Ok(tip)) => format!(
            "; WARNING: original chain not verified restored (tip is {}, was {})",
            tip, original_tip
        ),
        (Ok(_), Err(e)) => format!(
            "; WARNING: original chain not verified restored (getbestblockhash failed: {})",
            e.message
        ),
    };
    warn!(
        "Reorg on instance {} failed after invalidateblock{}",
        instance.id, suffix
    );
    if let Some(message) = err.1 .0.get_mut("message") {
        let text = format!("{}{}", message.as_str().unwrap_or_default(), suffix);
        *message = serde_json::Value::String(text);
    }
    err
}

// =============================================================================
// API Key Middleware
// =============================================================================

/// Startup checks that must pass before the server touches any instance.
/// Returns warnings to log. Pure apart from reading `config`, so it is unit-tested.
fn validate_startup_config(config: &Config) -> anyhow::Result<Vec<String>> {
    let mut warnings = Vec::new();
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
    if config.testnet_rpc.password.is_empty() {
        anyhow::bail!(
            "TESTNET_RPC_PASS is required: set it to the source node's rpcpassword (there is no default)"
        );
    }
    for (name, value) in [
        ("TESTNET_RPC_USER", &config.testnet_rpc.user),
        ("TESTNET_RPC_PASS", &config.testnet_rpc.password),
    ] {
        if !cli_credential_is_representable(value) {
            anyhow::bail!(
                "{} must not contain '#', line breaks, NUL bytes or leading/trailing whitespace (dogecoin-cli reads it from a dogecoin.conf-style file)",
                name
            );
        }
    }
    warnings.extend(validate_api_auth(
        &config.bind_addr,
        config.api_key.as_deref(),
        config.allow_unauthenticated,
    )?);
    if config.rpc_proxy.allow_all_methods {
        warnings.push(
            "RPC_PROXY_ALLOW_ALL_METHODS=true: the RPC proxy forwards every method, including wallet key export (dumpprivkey/dumpwallet), file writes (backupwallet) and stop"
                .to_string(),
        );
    }
    Ok(warnings)
}

/// Decide whether the API may start with the given auth settings.
/// - `API_KEY` set: it must not be empty or whitespace.
/// - `API_KEY` unset: refused unless `ALLOW_UNAUTHENTICATED=true` and the bind
///   address is loopback.
fn validate_api_auth(
    bind_addr: &str,
    api_key: Option<&str>,
    allow_unauthenticated: bool,
) -> anyhow::Result<Vec<String>> {
    match api_key {
        Some(key) if key.trim().is_empty() => {
            anyhow::bail!("API_KEY is set but empty; set a non-empty key (e.g. `openssl rand -hex 32`)")
        }
        Some(_) if allow_unauthenticated => Ok(vec![
            "ALLOW_UNAUTHENTICATED=true is ignored because API_KEY is set".to_string(),
        ]),
        Some(_) => Ok(Vec::new()),
        None if !allow_unauthenticated => anyhow::bail!(
            "API_KEY is required. Set API_KEY, or for local development only set ALLOW_UNAUTHENTICATED=true with a loopback LISTEN_ADDR"
        ),
        None => {
            let loopback = bind_addr
                .parse::<SocketAddr>()
                .map(|addr| addr.ip().is_loopback())
                .unwrap_or(false);
            if !loopback {
                anyhow::bail!(
                    "ALLOW_UNAUTHENTICATED=true requires a loopback LISTEN_ADDR (127.0.0.1 or [::1]), got {}; set API_KEY instead",
                    bind_addr
                );
            }
            Ok(vec![format!(
                "API authentication is DISABLED (ALLOW_UNAUTHENTICATED=true on {})",
                bind_addr
            )])
        }
    }
}

/// Constant-time API key check. Both sides are hashed first so neither the
/// comparison time nor an early length mismatch reveals the key.
fn api_key_matches(provided: &str, expected: &str) -> bool {
    use sha2::{Digest, Sha256};
    if expected.is_empty() {
        return false;
    }
    let provided = Sha256::digest(provided.as_bytes());
    let expected = Sha256::digest(expected.as_bytes());
    let diff = provided
        .iter()
        .zip(expected.iter())
        .fold(0u8, |acc, (a, b)| acc | (a ^ b));
    std::hint::black_box(diff) == 0
}

/// `POST /v1/shadowforks/{id}/rpc` is the only route that also accepts the key
/// as `?api_key=`: dogeos-core builds its Dogecoin RPC URL as
/// `<api>/v1/shadowforks/{id}/rpc?api_key=<key>` because its RPC clients cannot
/// add custom headers. Deprecated: query strings end up in access logs.
fn is_rpc_proxy_path(path: &str) -> bool {
    let segments: Vec<&str> = path.split('/').collect();
    matches!(segments.as_slice(), ["", "v1", "shadowforks", id, "rpc"] if !id.is_empty())
}

fn query_api_key(query: Option<&str>) -> Option<&str> {
    query?
        .split('&')
        .find_map(|pair| pair.strip_prefix("api_key="))
}

fn request_api_key(req: &Request) -> Option<&str> {
    if let Some(header) = req.headers().get("x-api-key") {
        return header.to_str().ok();
    }
    if is_rpc_proxy_path(req.uri().path()) {
        return query_api_key(req.uri().query());
    }
    None
}

async fn check_api_key(
    State(state): State<Arc<AppState>>,
    req: Request,
    next: Next,
) -> axum::response::Response {
    let authorized = match state.config.api_key.as_deref() {
        Some(expected) => request_api_key(&req).is_some_and(|key| api_key_matches(key, expected)),
        // Only reachable after validate_api_auth accepted the loopback opt-out.
        None => state.config.allow_unauthenticated,
    };
    if !authorized {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "invalid api key"})),
        )
            .into_response();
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
    let url = rpc_http_url(
        instance.rpc_host.as_deref().unwrap_or("127.0.0.1"),
        instance.rpc_port,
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
    // Clone the instance and release the map guard before the upstream call:
    // holding it across I/O blocks every writer (create/delete/gc/health).
    let instance = {
        let instances = state.instances.read().await;
        instances
            .get(&id)
            .ok_or_else(|| json_err(StatusCode::NOT_FOUND, "NOT_FOUND", "instance not found"))?
            .clone()
    };
    let instance = &instance;

    if instance.status != InstanceStatus::Running {
        return Err(json_err(
            StatusCode::BAD_REQUEST,
            "NOT_RUNNING",
            "instance is not running",
        ));
    }

    let rpc_body = normalize_rpc_proxy_request(&body)
        .map_err(|e| json_err(StatusCode::BAD_REQUEST, "INVALID_RPC_REQUEST", e))?;
    let method = rpc_body
        .get("method")
        .and_then(|value| value.as_str())
        .unwrap_or_default();
    let params = rpc_body.get("params").unwrap_or(&serde_json::Value::Null);
    if let Err(denial) = state.config.rpc_proxy.check(method, params) {
        warn!(
            instance_id = %id,
            method = %method,
            denial = ?denial,
            "RPC proxy refused request"
        );
        let request_id = rpc_body
            .get("id")
            .cloned()
            .unwrap_or(serde_json::Value::Null);
        return Ok(rpc_proxy_denial_response(request_id, &denial));
    }
    if instance.health_degraded && !rpc_method_allowed_while_degraded(method) {
        let (_, code, error) = instance_write_unavailable(instance).expect("degraded instance");
        return Err(json_err(StatusCode::CONFLICT, code, error));
    }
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
/// Rejects values that do not fit in i64 satoshis and values with non-zero
/// digits beyond 8 decimals instead of truncating them.
fn parse_value_to_satoshis(value: &serde_json::Value) -> Result<i64, String> {
    let s = match value {
        serde_json::Value::Number(n) => n.to_string(),
        _ => return Err("value is not a number".into()),
    };
    if s.contains('e') || s.contains('E') {
        return Err(format!("scientific notation not supported: {}", s));
    }
    let (negative, digits) = match s.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, s.as_str()),
    };
    let (whole_str, frac_str) = digits.split_once('.').unwrap_or((digits, ""));
    let all_digits = |part: &str| part.bytes().all(|b| b.is_ascii_digit());
    if whole_str.is_empty() || !all_digits(whole_str) || !all_digits(frac_str) {
        return Err(format!("invalid amount: {}", s));
    }
    let (frac_kept, frac_extra) = frac_str.split_at(frac_str.len().min(8));
    if frac_extra.bytes().any(|b| b != b'0') {
        return Err(format!("more than 8 decimal places: {}", s));
    }
    let overflow = || format!("amount out of range: {}", s);
    let whole: i64 = whole_str.parse().map_err(|_| overflow())?;
    let frac: i64 = format!("{:0<8}", frac_kept)
        .parse()
        .map_err(|_| overflow())?;
    let magnitude = whole
        .checked_mul(100_000_000)
        .and_then(|v| v.checked_add(frac))
        .ok_or_else(overflow)?;
    Ok(if negative { -magnitude } else { magnitude })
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

/// Resolve an address to its scriptPubKey with `validateaddress` (works
/// without a wallet and exists in Dogecoin Core 1.14, unlike `getaddressinfo`).
async fn resolve_address_script(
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

/// Sum of satoshi amounts; an overflow is a client error, not a wraparound
/// that could slip past the funds check.
fn checked_amount_sum(a: i64, b: i64) -> Result<i64, JsonError> {
    a.checked_add(b).ok_or_else(|| {
        json_err(
            StatusCode::BAD_REQUEST,
            "INSUFFICIENT_FUNDS",
            "amount overflow: outputs plus fee exceed the satoshi range",
        )
    })
}

async fn sentinel_send(
    State(state): State<Arc<AppState>>,
    Path(id): Path<Uuid>,
    Json(req): Json<SentinelSendRequest>,
) -> Result<Json<SentinelSendResponse>, JsonError> {
    validate_sentinel_send_bounds(&req)?;
    // Clone the instance and release the map guard before any RPC: holding the
    // read guard across upstream I/O blocks every writer (create/delete/gc/health).
    let instance = {
        let instances = state.instances.read().await;
        let inst = instances
            .get(&id)
            .ok_or_else(|| json_err(StatusCode::NOT_FOUND, "NOT_FOUND", "instance not found"))?;
        if let Some((status, code, error)) = instance_write_unavailable(inst) {
            return Err(json_err(status, code, error));
        }
        inst.clone()
    };
    let instance = &instance;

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

    if utxo_value_sat < 0 {
        return Err(json_err(
            StatusCode::INTERNAL_SERVER_ERROR,
            "PARSE_ERROR",
            format!("negative UTXO value {}", utxo_value_sat),
        ));
    }

    // Validate fee
    if req.fee_sat < 0 {
        return Err(unlock_err("fee_sat must be >= 0"));
    }

    // Build outputs — either multi-output mode or single-output mode.
    let output_scripts: Vec<(i64, Vec<u8>)> = if !req.outputs.is_empty() {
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
            let script = resolve_address_script(&state.http_client, instance, &out.address).await?;
            total_out = checked_amount_sum(total_out, out.amount_sat)?;
            pairs.push((out.amount_sat, script));
        }
        if checked_amount_sum(total_out, req.fee_sat)? > utxo_value_sat {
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
                let script =
                    resolve_address_script(&state.http_client, instance, change_addr).await?;
                pairs.push((change_sat, script));
            }
        }
        pairs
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
        if output_sat <= 0 || checked_amount_sum(output_sat, req.fee_sat)? > utxo_value_sat {
            return Err(json_err(
                StatusCode::BAD_REQUEST,
                "INSUFFICIENT_FUNDS",
                format!(
                    "output({}) + fee({}) > utxo({})",
                    output_sat, req.fee_sat, utxo_value_sat
                ),
            ));
        }
        let dest_script =
            resolve_address_script(&state.http_client, instance, &req.to_address).await?;
        let mut pairs = vec![(output_sat, dest_script)];

        // Optional change for single-output
        let change_sat = utxo_value_sat - output_sat - req.fee_sat;
        if let Some(change_addr) = &req.change_address {
            if change_sat > 0 {
                let script =
                    resolve_address_script(&state.http_client, instance, change_addr).await?;
                pairs.push((change_sat, script));
            }
        }
        pairs
    };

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PreparedVolumeHeightCheck {
    Skip,
    RunningOnly,
    RunningAndStarting,
}

#[derive(Debug, Clone, Copy)]
struct PreparedVolumeRuntimeStatus {
    status: InstanceStatus,
    #[allow(dead_code)]
    actual_height: Option<u64>,
    selected_fork_height: Option<u64>,
    forward_import_target: Option<u64>,
    health_failure: bool,
}

impl PreparedVolumeRuntimeStatus {
    fn new(status: InstanceStatus) -> Self {
        Self {
            status,
            actual_height: None,
            selected_fork_height: None,
            forward_import_target: None,
            health_failure: false,
        }
    }

    fn with_height(status: InstanceStatus, actual_height: u64) -> Self {
        Self {
            status,
            actual_height: Some(actual_height),
            selected_fork_height: None,
            forward_import_target: None,
            health_failure: false,
        }
    }

    fn with_selected_height(
        status: InstanceStatus,
        actual_height: u64,
        selected_fork_height: u64,
    ) -> Self {
        Self {
            status,
            actual_height: Some(actual_height),
            selected_fork_height: Some(selected_fork_height),
            forward_import_target: None,
            health_failure: false,
        }
    }

    fn with_forward_import(actual_height: u64, requested_height: u64) -> Self {
        Self {
            status: InstanceStatus::Starting,
            actual_height: Some(actual_height),
            selected_fork_height: None,
            forward_import_target: Some(requested_height),
            health_failure: false,
        }
    }

    fn running_health_failure(actual_height: Option<u64>) -> Self {
        Self {
            status: InstanceStatus::Running,
            actual_height,
            selected_fork_height: None,
            forward_import_target: None,
            health_failure: true,
        }
    }
}

fn apply_prepared_volume_runtime_status(
    instance: &mut ShadowInstance,
    runtime_status: PreparedVolumeRuntimeStatus,
) -> Option<u64> {
    if runtime_status.health_failure {
        if let Some(actual_height) = runtime_status.actual_height {
            instance.health_degraded = true;
            instance.runtime_actual_height = Some(actual_height);
        }
    } else {
        let status_only_running_observation = runtime_status.status == InstanceStatus::Running
            && runtime_status.actual_height.is_none()
            && runtime_status.selected_fork_height.is_none();
        if !status_only_running_observation {
            instance.health_degraded = false;
            instance.runtime_actual_height = None;
        }
    }
    if let Some(selected_height) = runtime_status.selected_fork_height {
        instance.fork_height = selected_height;
    }
    instance.status = runtime_status.status;
    runtime_status.forward_import_target
}

fn prepared_expected_recovery_height(instance: &ShadowInstance) -> Option<u64> {
    let prepared_base = instance
        .prepared_volume
        .as_ref()
        .and_then(|prepared| prepared.base_height)
        .filter(|height| *height > 0);
    let requested = instance
        .requested_fork_height
        .or_else(|| normalized_requested_fork_height(Some(instance.fork_height)));

    match (requested, prepared_base) {
        (Some(requested), Some(base)) if requested < base => Some(base),
        (Some(requested), _) => Some(requested),
        (None, Some(base)) => Some(base),
        (None, None) => normalized_requested_fork_height(Some(instance.fork_height)),
    }
}

fn prepared_recovery_forward_target(
    instance: &ShadowInstance,
    actual_height: u64,
    expected_height: u64,
) -> Option<u64> {
    if instance.backend != InstanceBackend::PreparedVolume
        || instance.status != InstanceStatus::Starting
        || actual_height == 0
    {
        return None;
    }

    let requested = instance.requested_fork_height?;
    if requested == 0 || requested != expected_height || actual_height >= requested {
        return None;
    }

    if let Some(base) = instance
        .prepared_volume
        .as_ref()
        .and_then(|prepared| prepared.base_height)
        .filter(|height| *height > 0)
    {
        if requested <= base || actual_height < base {
            return None;
        }
    }

    Some(requested)
}

fn prepared_height_requires_source_hash(instance: &ShadowInstance, selected_height: u64) -> bool {
    instance
        .prepared_volume
        .as_ref()
        .and_then(|prepared| prepared.base_height)
        .filter(|height| *height > 0)
        .map(|base_height| selected_height > base_height)
        .unwrap_or(true)
}

fn prepared_runtime_status_for_height(
    instance: &ShadowInstance,
    actual_height: u64,
) -> Option<PreparedVolumeRuntimeStatus> {
    let expected_height = prepared_expected_recovery_height(instance)?;
    if actual_height >= expected_height {
        return Some(PreparedVolumeRuntimeStatus::with_selected_height(
            InstanceStatus::Running,
            actual_height,
            expected_height,
        ));
    }

    if let Some(requested_height) =
        prepared_recovery_forward_target(instance, actual_height, expected_height)
    {
        info!(
            "Prepared-volume instance {} pod is running at height {}, below requested height {}; keeping Starting so forward import can resume",
            instance.id, actual_height, requested_height
        );
        return Some(PreparedVolumeRuntimeStatus::with_forward_import(
            actual_height,
            requested_height,
        ));
    }

    if instance.status == InstanceStatus::Running {
        warn!(
            "Prepared-volume instance {} pod reported height {}, below expected height {}; keeping Running and treating this as a transient height check",
            instance.id, actual_height, expected_height
        );
        return Some(PreparedVolumeRuntimeStatus::running_health_failure(Some(
            actual_height,
        )));
    }

    if instance.status == InstanceStatus::Starting {
        warn!(
            "Prepared-volume instance {} pod is running at height {}, below expected creation height {}; keeping Starting until startup timeout budget is exhausted",
            instance.id, actual_height, expected_height
        );
        return Some(PreparedVolumeRuntimeStatus::with_height(
            InstanceStatus::Starting,
            actual_height,
        ));
    }

    warn!(
        "Prepared-volume instance {} pod is running at height {}, below expected creation height {}; marking Failed",
        instance.id, actual_height, expected_height
    );
    Some(PreparedVolumeRuntimeStatus::with_height(
        InstanceStatus::Failed,
        actual_height,
    ))
}

async fn prepared_runtime_status_from_height(
    config: &Config,
    instance: &ShadowInstance,
) -> anyhow::Result<Option<PreparedVolumeRuntimeStatus>> {
    if prepared_expected_recovery_height(instance).is_none() {
        return Ok(None);
    };

    let height = call_rpc_with_timeout(
        config,
        instance,
        "getblockcount",
        &[],
        Duration::from_secs(10),
    )
    .await?;
    let actual_height = height
        .trim()
        .parse::<u64>()
        .map_err(|e| anyhow::anyhow!("invalid block count {:?}: {}", height, e))?;

    Ok(prepared_runtime_status_for_height(instance, actual_height))
}

async fn verify_prepared_runtime_running_hash(
    config: &Config,
    instance: &ShadowInstance,
    runtime_status: PreparedVolumeRuntimeStatus,
) -> PreparedVolumeRuntimeStatus {
    if runtime_status.status != InstanceStatus::Running {
        return runtime_status;
    }
    let Some(selected_height) = runtime_status
        .selected_fork_height
        .or_else(|| prepared_expected_recovery_height(instance))
    else {
        return runtime_status;
    };

    if let Err(error) = verify_prepared_shadow_hash_matches_source_detail(
        config,
        instance,
        selected_height,
        "prepared-volume runtime health",
    )
    .await
    {
        warn!(
            "Prepared-volume runtime tip hash verification failed for instance {} at height {} (code={}): {}",
            instance.id, selected_height, error.code, error.message
        );
        let source_rpc_failure_is_inconclusive = error.kind
            == PreparedHashVerificationErrorKind::SourceRpc
            && (instance.status == InstanceStatus::Running
                || !prepared_height_requires_source_hash(instance, selected_height));
        if source_rpc_failure_is_inconclusive {
            if instance.health_degraded {
                return PreparedVolumeRuntimeStatus::running_health_failure(
                    instance
                        .runtime_actual_height
                        .or(runtime_status.actual_height)
                        .or(Some(selected_height)),
                );
            }
            return runtime_status;
        }
        if instance.status == InstanceStatus::Running {
            return PreparedVolumeRuntimeStatus::running_health_failure(Some(selected_height));
        }
        return PreparedVolumeRuntimeStatus::with_height(InstanceStatus::Failed, selected_height);
    }

    runtime_status
}

async fn recoverable_prepared_volume_status(
    config: &Config,
    instance: &ShadowInstance,
    height_check: PreparedVolumeHeightCheck,
) -> anyhow::Result<Option<PreparedVolumeRuntimeStatus>> {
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
            "Running" => {
                let validate_height = match instance.status {
                    InstanceStatus::Starting => {
                        height_check == PreparedVolumeHeightCheck::RunningAndStarting
                    }
                    _ => height_check != PreparedVolumeHeightCheck::Skip,
                };
                if validate_height {
                    match prepared_runtime_status_from_height(config, instance).await {
                        Ok(Some(runtime_status)) => {
                            let runtime_status = verify_prepared_runtime_running_hash(
                                config,
                                instance,
                                runtime_status,
                            )
                            .await;
                            return Ok(Some(runtime_status));
                        }
                        Ok(None) => {}
                        Err(e) => {
                            warn!(
                                "Prepared-volume runtime height check failed for instance {}; keeping Kubernetes-derived status: {}",
                                instance.id, e
                            );
                            if instance.status == InstanceStatus::Running {
                                return Ok(Some(
                                    PreparedVolumeRuntimeStatus::running_health_failure(None),
                                ));
                            }
                        }
                    }
                }
                if instance.status == InstanceStatus::Starting {
                    return Ok(Some(PreparedVolumeRuntimeStatus::new(
                        InstanceStatus::Starting,
                    )));
                }
                return Ok(Some(PreparedVolumeRuntimeStatus::new(
                    InstanceStatus::Running,
                )));
            }
            "Pending" => {
                return Ok(Some(PreparedVolumeRuntimeStatus::new(
                    InstanceStatus::Starting,
                )));
            }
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
        return Ok(Some(PreparedVolumeRuntimeStatus::new(
            InstanceStatus::Failed,
        )));
    }

    Ok(None)
}

async fn update_prepared_forward_resume_status(
    state: &Arc<AppState>,
    instance_id: Uuid,
    status: InstanceStatus,
    height: Option<u64>,
) {
    let to_persist = {
        let mut instances = state.instances.write().await;
        let Some(inst) = instances.get_mut(&instance_id) else {
            return;
        };
        let verified_resume_can_promote_failed = inst.status == InstanceStatus::Failed
            && status == InstanceStatus::Running
            && height.is_some();
        if inst.status != InstanceStatus::Starting && !verified_resume_can_promote_failed {
            info!(
                "Prepared-volume forward resume for instance {} skipped status update because status is now {:?}",
                instance_id, inst.status
            );
            return;
        }
        if let Some(height) = height {
            inst.fork_height = height;
        }
        inst.health_degraded = false;
        inst.runtime_actual_height = None;
        inst.status = status;
        Some(inst.clone())
    };

    if let Some(instance) = to_persist {
        if let Err(e) = persist_instance_metadata(&instance) {
            warn!(
                "Failed to persist prepared-volume forward resume metadata for instance {}: {}",
                instance_id, e
            );
        }
    }
}

async fn resume_prepared_forward_import(
    state: Arc<AppState>,
    instance_id: Uuid,
    requested_height: u64,
) {
    let instance = {
        let instances = state.instances.read().await;
        let Some(instance) = instances.get(&instance_id).cloned() else {
            return;
        };
        if instance.backend != InstanceBackend::PreparedVolume
            || instance.status != InstanceStatus::Starting
            || instance.requested_fork_height != Some(requested_height)
            || instance.prepared_volume.is_none()
        {
            info!(
                "Prepared-volume forward resume for instance {} skipped because instance no longer needs requested height {}",
                instance_id, requested_height
            );
            return;
        }
        instance
    };

    info!(
        "Prepared-volume forward resume started: instance={} requested_height={}",
        instance_id, requested_height
    );

    let current_height_str = match call_rpc_with_timeout(
        &state.config,
        &instance,
        "getblockcount",
        &[],
        Duration::from_secs(30),
    )
    .await
    {
        Ok(height) => height,
        Err(e) => {
            warn!(
                "Prepared-volume forward resume failed to query height for instance {}: {}",
                instance_id, e
            );
            update_prepared_forward_resume_status(
                &state,
                instance_id,
                InstanceStatus::Failed,
                None,
            )
            .await;
            return;
        }
    };
    let current_height = match current_height_str.trim().parse::<u64>() {
        Ok(height) => height,
        Err(e) => {
            warn!(
                "Prepared-volume forward resume failed to parse height {:?} for instance {}: {}",
                current_height_str.trim(),
                instance_id,
                e
            );
            update_prepared_forward_resume_status(
                &state,
                instance_id,
                InstanceStatus::Failed,
                None,
            )
            .await;
            return;
        }
    };

    if current_height >= requested_height {
        if let Err((message, code)) = verify_prepared_shadow_hash_matches_source(
            &state.config,
            &instance,
            requested_height,
            "forward resume fast-path",
        )
        .await
        {
            warn!(
                "Prepared-volume forward resume fast-path verification failed: instance={} code={} error={}",
                instance_id, code, message
            );
            update_prepared_forward_resume_status(
                &state,
                instance_id,
                InstanceStatus::Failed,
                None,
            )
            .await;
            return;
        }
        if let Err((message, code)) = verify_prepared_blockchaininfo_height(
            &state.config,
            &instance,
            requested_height,
            "forward resume fast-path",
            Duration::from_secs(state.config.instance_startup_timeout_secs),
        )
        .await
        {
            warn!(
                "Prepared-volume forward resume fast-path blockchaininfo verification failed: instance={} code={} error={}",
                instance_id, code, message
            );
            update_prepared_forward_resume_status(
                &state,
                instance_id,
                InstanceStatus::Failed,
                None,
            )
            .await;
            return;
        }
        info!(
            "Prepared-volume forward resume complete without import: instance={} height={} requested_height={}",
            instance_id, current_height, requested_height
        );
        update_prepared_forward_resume_status(
            &state,
            instance_id,
            InstanceStatus::Running,
            Some(current_height),
        )
        .await;
        return;
    }

    match advance_prepared_instance_to_requested_height(
        &state.config,
        &instance,
        current_height,
        requested_height,
        Duration::from_secs(state.config.instance_startup_timeout_secs),
        ForkFeatures::default(),
    )
    .await
    {
        Ok(height) => {
            if let Err((message, code)) = verify_prepared_blockchaininfo_height(
                &state.config,
                &instance,
                height,
                "forward resume",
                Duration::from_secs(state.config.instance_startup_timeout_secs),
            )
            .await
            {
                warn!(
                    "Prepared-volume forward resume blockchaininfo verification failed: instance={} code={} error={}",
                    instance_id, code, message
                );
                update_prepared_forward_resume_status(
                    &state,
                    instance_id,
                    InstanceStatus::Failed,
                    Some(current_height),
                )
                .await;
                return;
            }
            info!(
                "Prepared-volume forward resume complete: instance={} height={} requested_height={}",
                instance_id, height, requested_height
            );
            update_prepared_forward_resume_status(
                &state,
                instance_id,
                InstanceStatus::Running,
                Some(height),
            )
            .await;
        }
        Err((message, code)) => {
            warn!(
                "Prepared-volume forward resume failed: instance={} code={} error={}",
                instance_id, code, message
            );
            update_prepared_forward_resume_status(
                &state,
                instance_id,
                InstanceStatus::Failed,
                Some(current_height),
            )
            .await;
        }
    }
}

async fn try_spawn_prepared_forward_resume(
    state: Arc<AppState>,
    instance_id: Uuid,
    requested_height: u64,
) {
    let permit = match state.create_semaphore.clone().try_acquire_owned() {
        Ok(permit) => permit,
        Err(_) => {
            warn!(
                "Prepared-volume forward resume deferred for instance {} because another create/resume is in progress",
                instance_id
            );
            return;
        }
    };

    {
        let mut resumes = state.prepared_forward_resumes.write().await;
        if !resumes.insert(instance_id) {
            warn!(
                "Prepared-volume forward resume already in progress for instance {}",
                instance_id
            );
            return;
        }
    }

    tokio::spawn(async move {
        let supervise_state = state.clone();
        let handle = tokio::spawn(async move {
            let _permit = permit;
            resume_prepared_forward_import(state, instance_id, requested_height).await;
        });
        if let Err(e) = handle.await {
            error!(
                "Prepared-volume forward resume task panicked or was cancelled: instance={} error={}",
                instance_id, e
            );
            update_prepared_forward_resume_status(
                &supervise_state,
                instance_id,
                InstanceStatus::Failed,
                None,
            )
            .await;
        }
        supervise_state
            .prepared_forward_resumes
            .write()
            .await
            .remove(&instance_id);
    });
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

// =============================================================================
// Server Setup
// =============================================================================

fn build_router(state: Arc<AppState>) -> Router {
    let api_routes = Router::new()
        .route("/v1/audit", get(list_audit_events))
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
        .layer(axum::extract::DefaultBodyLimit::max(MAX_REQUEST_BODY_BYTES))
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

    #[test]
    fn concurrent_audit_events_remain_complete_jsonl_records() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path().into());
        let barrier = std::sync::Barrier::new(8);
        std::thread::scope(|scope| {
            for writer in 0..8 {
                let config = &config;
                let barrier = &barrier;
                scope.spawn(move || {
                    barrier.wait();
                    for sequence in 0..50 {
                        append_audit_event(
                            config,
                            json!({"event":"concurrent", "writer":writer,
                            "sequence":sequence, "payload":"test".repeat(100)}),
                        );
                    }
                });
            }
        });
        let raw = fs::read_to_string(audit_log_path(&config)).unwrap();
        let mut seen = HashSet::new();
        for line in raw.lines() {
            let event: serde_json::Value = serde_json::from_str(line).expect("whole JSONL record");
            assert!(event["ts_ms"].is_number());
            assert!(seen.insert((
                event["writer"].as_u64().unwrap(),
                event["sequence"].as_u64().unwrap()
            )));
        }
        assert_eq!(seen.len(), 400);
    }

    #[test]
    fn audit_tail_reads_recent_records_without_loading_old_history() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("events.jsonl");
        assert!(read_recent_audit_events(&path, 1).unwrap().is_empty());
        let mut file = File::create(&path).unwrap();
        // A sparse, invalid historical prefix larger than the read budget must
        // not affect a small request for complete, valid recent records.
        file.write_all(&[0xff]).unwrap();
        file.set_len((MAX_AUDIT_TAIL_BYTES + 8192) as u64).unwrap();
        file.seek(SeekFrom::End(0)).unwrap();
        file.write_all(
            "\n{\"sequence\":1}\n{\"sequence\":2,\"name\":\"🐕\"}\n{\"sequence\":3}".as_bytes(),
        )
        .unwrap();
        assert_eq!(
            read_recent_audit_events(&path, 2).unwrap(),
            vec![json!({"sequence":2,"name":"🐕"}), json!({"sequence":3})]
        );
        file.write_all(b"\npartial-record").unwrap();
        assert_eq!(
            read_recent_audit_events(&path, 2).unwrap(),
            vec![json!({"sequence":3})]
        );
        file.set_len((MAX_AUDIT_TAIL_BYTES + 8192) as u64).unwrap();
        file.seek(SeekFrom::End(0)).unwrap();
        file.write_all(b"\n{\"sequence\":4}").unwrap();
        assert_eq!(
            read_recent_audit_events(&path, 1).unwrap(),
            vec![json!({"sequence":4})]
        );
    }

    #[test]
    fn audit_tail_rejects_oversized_record_with_bounded_read_budget() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("events.jsonl");
        File::create(&path)
            .unwrap()
            .set_len((MAX_AUDIT_TAIL_BYTES + 8192) as u64)
            .unwrap();
        assert_eq!(
            read_recent_audit_events(&path, 1).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }

    #[tokio::test]
    async fn audit_endpoint_requires_api_key_and_caps_result_count() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = test_config(dir.path().into());
        config.api_key = Some("audit-test-key".into());
        append_audit_event(&config, json!({"event":"test"}));
        let state = Arc::new(AppState::new(config));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, build_router(state)).await.unwrap();
        });
        let client = reqwest::Client::new();
        let url = format!("http://{address}/v1/audit?limit=9999");
        assert_eq!(
            client.get(&url).send().await.unwrap().status(),
            StatusCode::UNAUTHORIZED
        );
        let response = client
            .get(&url)
            .header("X-API-Key", "audit-test-key")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body: serde_json::Value = response.json().await.unwrap();
        assert_eq!(body["limit"], 1000);
        assert_eq!(body["events"].as_array().unwrap().len(), 1);
        server.abort();
    }
    use std::os::unix::fs::PermissionsExt;
    use std::sync::atomic::{AtomicUsize, Ordering};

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
            instance_startup_timeout_secs: default_instance_startup_timeout_secs(),
            warm_pool_size: default_warm_pool_size(),
            stale_instance_warning_age_secs: 60,
            gc_default_min_age_secs: 120,
            gc_default_limit: 10,
            recovery_auto_cleanup_stale: false,
            api_key: None,
            allow_unauthenticated: true,
            rpc_proxy: RpcProxyPolicy::default(),
            source_datadir: PathBuf::from("/tmp/source"),
            network: "test".to_string(),
        }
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
            health_degraded: false,
            runtime_actual_height: None,
            created_at,
            status: InstanceStatus::Running,
        }
    }

    fn arg_value<'a>(args: &'a [String], flag: &str) -> Option<&'a str> {
        args.iter()
            .position(|arg| arg == flag)
            .and_then(|idx| args.get(idx + 1))
            .map(String::as_str)
    }

    fn arg_value_strs<'a>(args: &'a [&str], flag: &str) -> Option<&'a str> {
        args.iter()
            .position(|arg| *arg == flag)
            .and_then(|idx| args.get(idx + 1))
            .copied()
    }

    fn write_executable(path: &std::path::Path, contents: &str) {
        fs::write(path, contents).expect("write executable");
        let mut permissions = fs::metadata(path).expect("metadata").permissions();
        permissions.set_mode(0o755);
        fs::set_permissions(path, permissions).expect("chmod executable");
    }

    fn fake_blk_record(seed: u8) -> (String, Vec<u8>) {
        let mut block = vec![0_u8; 96];
        for (idx, byte) in block.iter_mut().take(80).enumerate() {
            *byte = seed.wrapping_add(idx as u8);
        }
        let hash = block_header_hash_hex(&block[..80]);
        let mut record = DOGECOIN_TESTNET_BLOCK_MAGIC.to_vec();
        record.extend_from_slice(&(block.len() as u32).to_le_bytes());
        record.extend_from_slice(&block);
        (hash, record)
    }

    #[test]
    fn block_magic_for_network_uses_supported_dogecoin_networks() {
        assert_eq!(
            block_magic_for_network("test").expect("test magic"),
            DOGECOIN_TESTNET_BLOCK_MAGIC
        );
        assert_eq!(
            block_magic_for_network("main").expect("main magic"),
            DOGECOIN_MAINNET_BLOCK_MAGIC
        );
        assert!(block_magic_for_network("regtest").is_err());
    }

    #[test]
    fn rpc_http_url_brackets_ipv6_literals() {
        assert_eq!(rpc_http_url("127.0.0.1", 22555), "http://127.0.0.1:22555");
        assert_eq!(rpc_http_url("localhost", 22555), "http://localhost:22555");
        assert_eq!(rpc_http_url("::1", 22555), "http://[::1]:22555");
        assert_eq!(rpc_http_url("[::1]", 22555), "http://[::1]:22555");
    }

    fn write_fake_loadblock_cli(
        path: &std::path::Path,
        state_dir: &std::path::Path,
        source_height: u64,
        remote_dir: &std::path::Path,
        loadblock_height: u64,
        diverge_height: Option<u64>,
    ) {
        let diverge_height = diverge_height
            .map(|height| height.to_string())
            .unwrap_or_default();
        write_executable(
            path,
            &format!(
                r#"#!/usr/bin/env bash
set -euo pipefail
height_file="{state_dir}/shadow-height"
blockchaininfo_height_file="{state_dir}/blockchaininfo-height"
blockchaininfo_ibd_file="{state_dir}/blockchaininfo-ibd-countdown"
remote_dir="{remote_dir}"
loadblock_height="{loadblock_height}"
diverge_height="{diverge_height}"
method=""
params=()
is_shadow=0
for arg in "$@"; do
  if [[ "$arg" == -rpcpassword=* || "$arg" == -rpcuser=* ]]; then
    echo "RPC credentials must not be passed on argv" >&2
    exit 99
  fi
  # Credentials arrive in a -conf file: instances use rpcuser=shadow,
  # test_config's source node uses rpcuser=user.
  if [[ "$arg" == -conf=* ]] && grep -qx 'rpcuser=shadow' "${{arg#-conf=}}"; then
    is_shadow=1
    continue
  fi
  if [[ "$arg" == -* ]]; then
    continue
  fi
  if [[ -z "$method" ]]; then
    method="$arg"
  else
    params+=("$arg")
  fi
done

case "$method" in
  getblockchaininfo)
    if [[ -s "$blockchaininfo_height_file" ]]; then
      height="$(cat "$blockchaininfo_height_file")"
    else
      height="$(cat "$height_file")"
    fi
    ibd=false
    if [[ -s "$blockchaininfo_ibd_file" ]]; then
      countdown="$(cat "$blockchaininfo_ibd_file")"
      if [[ "$countdown" =~ ^[0-9]+$ && "$countdown" != "0" ]]; then
        ibd=true
        printf '%s' "$((countdown - 1))" >"$blockchaininfo_ibd_file"
      fi
    fi
    printf '{{"chain":"shadowfork","blocks":%s,"headers":%s,"initialblockdownload":%s}}\n' "$height" "$height" "$ibd"
    ;;
  getblockcount)
    if [[ "$is_shadow" == "1" ]]; then
      cat "$height_file"
      printf '\n'
    else
      printf '{source_height}\n'
    fi
    ;;
  getblockhash)
    if [[ "$is_shadow" == "1" && -n "$diverge_height" && "${{params[0]}}" == "$diverge_height" ]]; then
      printf 'shadow-hash-%s\n' "${{params[0]}}"
    else
      printf 'hash-%s\n' "${{params[0]}}"
    fi
    ;;
  getblock)
    block_height="${{params[0]#hash-}}"
    block_height="${{block_height#shadow-hash-}}"
    if [[ "$block_height" =~ ^[0-9]+$ && "$block_height" -le "$loadblock_height" ]]; then
      printf 'block-%s\n' "$block_height"
    else
      printf 'block data for %s not loaded\n' "${{params[0]}}" >&2
      exit 1
    fi
    ;;
  loadblockfile)
    if [[ ! -s "$remote_dir/shadowfork-forward.dat" ]]; then
      printf 'missing forward loadblock file\n' >&2
      exit 1
    fi
    printf '%s' "$loadblock_height" >"$height_file"
    printf '{{"height":%s}}\n' "$loadblock_height"
    ;;
  submitblock)
    height="$(cat "$height_file")"
    next_height=$((height + 1))
    if (( next_height <= loadblock_height )); then
      printf '%s' "$next_height" >"$height_file"
    fi
    printf '\n'
    ;;
  preciousblock)
    printf '%s' "$loadblock_height" >"$height_file"
    printf '\n'
    ;;
  stop)
    printf '\n'
    ;;
  *)
    printf '{{}}\n'
    ;;
esac
"#,
                state_dir = state_dir.display(),
                remote_dir = remote_dir.display(),
                source_height = source_height,
                diverge_height = diverge_height,
                loadblock_height = loadblock_height
            ),
        );
    }

    fn write_fake_source_unavailable_cli(path: &std::path::Path, state_dir: &std::path::Path) {
        write_executable(
            path,
            &format!(
                r#"#!/usr/bin/env bash
set -euo pipefail
height_file="{state_dir}/shadow-height"
method=""
params=()
is_shadow=0
for arg in "$@"; do
  if [[ "$arg" == -rpcpassword=* || "$arg" == -rpcuser=* ]]; then
    echo "RPC credentials must not be passed on argv" >&2
    exit 99
  fi
  # Credentials arrive in a -conf file: instances use rpcuser=shadow,
  # test_config's source node uses rpcuser=user.
  if [[ "$arg" == -conf=* ]] && grep -qx 'rpcuser=shadow' "${{arg#-conf=}}"; then
    is_shadow=1
    continue
  fi
  if [[ "$arg" == -* ]]; then
    continue
  fi
  if [[ -z "$method" ]]; then
    method="$arg"
  else
    params+=("$arg")
  fi
done

case "$method" in
  getblockcount)
    cat "$height_file"
    printf '\n'
    ;;
  getblockchaininfo)
    height="$(cat "$height_file")"
    printf '{{"chain":"shadowfork","blocks":%s,"headers":%s,"initialblockdownload":false}}\n' "$height" "$height"
    ;;
  getblockhash)
    if [[ "$is_shadow" == "1" ]]; then
      printf 'hash-%s\n' "${{params[0]}}"
    else
      printf 'source unavailable\n' >&2
      exit 1
    fi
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

    fn write_fake_kubectl(path: &std::path::Path, remote_dir: &std::path::Path) {
        write_executable(
            path,
            &format!(
                r#"#!/usr/bin/env bash
set -euo pipefail
remote_dir="{remote_dir}"
if [[ "${{3:-}}" == "cp" ]]; then
  cp "${{4}}" "$remote_dir/shadowfork-forward.dat.tmp"
  exit 0
fi
if [[ "${{3:-}}" == "exec" && "${{8:-}}" == "mv" ]]; then
  mv "$remote_dir/shadowfork-forward.dat.tmp" "$remote_dir/shadowfork-forward.dat"
  exit 0
fi
printf 'unexpected kubectl invocation:' >&2
printf ' %q' "$@" >&2
printf '\n' >&2
exit 64
"#,
                remote_dir = remote_dir.display(),
            ),
        );
    }

    fn kubectl_env_lock() -> &'static tokio::sync::Mutex<()> {
        static LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
        LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
    }

    struct KubectlEnvGuard {
        _guard: tokio::sync::MutexGuard<'static, ()>,
        previous: Option<std::ffi::OsString>,
    }

    impl Drop for KubectlEnvGuard {
        fn drop(&mut self) {
            if let Some(previous) = &self.previous {
                std::env::set_var("KUBECTL_PATH", previous);
            } else {
                std::env::remove_var("KUBECTL_PATH");
            }
        }
    }

    async fn install_fake_kubectl(path: &std::path::Path) -> KubectlEnvGuard {
        let guard = kubectl_env_lock().lock().await;
        let previous = std::env::var_os("KUBECTL_PATH");
        std::env::set_var("KUBECTL_PATH", path);
        KubectlEnvGuard {
            _guard: guard,
            previous,
        }
    }

    async fn spawn_fake_source_hash_server(
        hashes_by_height: HashMap<u64, String>,
    ) -> (u16, tokio::task::JoinHandle<()>) {
        spawn_fake_source_rpc_server(hashes_by_height, HashMap::new()).await
    }

    async fn spawn_fake_source_rpc_server(
        hashes_by_height: HashMap<u64, String>,
        blocks_by_hash: HashMap<String, String>,
    ) -> (u16, tokio::task::JoinHandle<()>) {
        struct FakeSourceRpcState {
            hashes_by_height: HashMap<u64, String>,
            blocks_by_hash: HashMap<String, String>,
        }

        async fn handler(
            axum::extract::State(state): axum::extract::State<Arc<FakeSourceRpcState>>,
            axum::Json(batch): axum::Json<Vec<serde_json::Value>>,
        ) -> axum::Json<Vec<serde_json::Value>> {
            let replies = batch
                .into_iter()
                .map(|request| {
                    let id = request
                        .get("id")
                        .and_then(|value| value.as_u64())
                        .unwrap_or(0);
                    let method = request
                        .get("method")
                        .and_then(|value| value.as_str())
                        .unwrap_or_default();
                    match method {
                        "getblockhash" => {
                            let height = request
                                .get("params")
                                .and_then(|params| params.get(0))
                                .and_then(|value| value.as_u64())
                                .unwrap_or(0);
                            match state.hashes_by_height.get(&height) {
                                Some(hash) => json!({
                                    "jsonrpc": "1.0",
                                    "id": id,
                                    "result": hash,
                                    "error": null,
                                }),
                                None => json!({
                                    "jsonrpc": "1.0",
                                    "id": id,
                                    "result": null,
                                    "error": {"code": -8, "message": "height not found"},
                                }),
                            }
                        }
                        "getblock" => {
                            let hash = request
                                .get("params")
                                .and_then(|params| params.get(0))
                                .and_then(|value| value.as_str())
                                .unwrap_or_default()
                                .to_ascii_lowercase();
                            match state.blocks_by_hash.get(&hash) {
                                Some(block_hex) => json!({
                                    "jsonrpc": "1.0",
                                    "id": id,
                                    "result": block_hex,
                                    "error": null,
                                }),
                                None => json!({
                                    "jsonrpc": "1.0",
                                    "id": id,
                                    "result": null,
                                    "error": {"code": -5, "message": "block not found"},
                                }),
                            }
                        }
                        _ => json!({
                            "jsonrpc": "1.0",
                            "id": id,
                            "result": null,
                            "error": {"code": -32601, "message": "method not found"},
                        }),
                    }
                })
                .collect::<Vec<_>>();
            axum::Json(replies)
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fake source RPC");
        let port = listener.local_addr().expect("local addr").port();
        let app = Router::new()
            .route("/", axum::routing::post(handler))
            .with_state(Arc::new(FakeSourceRpcState {
                hashes_by_height,
                blocks_by_hash,
            }));
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (port, handle)
    }

    async fn spawn_bad_source_hash_id_server(bad_id: u64) -> (u16, tokio::task::JoinHandle<()>) {
        async fn handler(
            axum::extract::State(bad_id): axum::extract::State<u64>,
        ) -> axum::Json<Vec<serde_json::Value>> {
            axum::Json(vec![json!({
                "jsonrpc": "1.0",
                "id": bad_id,
                "result": "bad-hash",
                "error": null,
            })])
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind bad source RPC");
        let port = listener.local_addr().expect("local addr").port();
        let app = Router::new()
            .route("/", axum::routing::post(handler))
            .with_state(bad_id);
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (port, handle)
    }

    async fn spawn_fake_submitblock_server(
        submitted: Arc<AtomicUsize>,
    ) -> (u16, tokio::task::JoinHandle<()>) {
        async fn handler(
            axum::extract::State(submitted): axum::extract::State<Arc<AtomicUsize>>,
            body: axum::body::Bytes,
        ) -> axum::Json<serde_json::Value> {
            let request: serde_json::Value = serde_json::from_slice(&body).expect("JSON-RPC body");
            assert_eq!(
                request.get("method").and_then(|value| value.as_str()),
                Some("submitblock")
            );
            assert!(
                request
                    .get("params")
                    .and_then(|params| params.get(0))
                    .and_then(|value| value.as_str())
                    .is_some_and(|block_hex| !block_hex.is_empty()),
                "submitblock must receive block hex in JSON params"
            );
            submitted.fetch_add(1, Ordering::SeqCst);
            axum::Json(json!({
                "jsonrpc": "1.0",
                "id": request.get("id").cloned().unwrap_or(json!("proxy")),
                "result": null,
                "error": null,
            }))
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fake submitblock RPC");
        let port = listener.local_addr().expect("local addr").port();
        let app = Router::new()
            .route("/", axum::routing::post(handler))
            .with_state(submitted);
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (port, handle)
    }

    async fn configure_loadblock_forward_test_io(
        config: &mut Config,
        root: &std::path::Path,
        state_dir: &std::path::Path,
        source_height: u64,
        loadblock_height: u64,
        start_height: u64,
        end_height: u64,
    ) -> (KubectlEnvGuard, tokio::task::JoinHandle<()>) {
        configure_loadblock_forward_test_io_with_divergence(
            config,
            root,
            state_dir,
            source_height,
            loadblock_height,
            start_height..=end_height,
            None,
        )
        .await
    }

    async fn configure_loadblock_forward_test_io_with_divergence(
        config: &mut Config,
        root: &std::path::Path,
        state_dir: &std::path::Path,
        source_height: u64,
        loadblock_height: u64,
        block_range: std::ops::RangeInclusive<u64>,
        diverge_height: Option<u64>,
    ) -> (KubectlEnvGuard, tokio::task::JoinHandle<()>) {
        let source_datadir = root.join("source");
        let blocks_dir = source_datadir.join("blocks");
        fs::create_dir_all(&blocks_dir).expect("source blocks dir");

        let mut hashes_by_height = HashMap::new();
        let mut blk = Vec::new();
        for (idx, height) in block_range.enumerate() {
            let (hash, record) = fake_blk_record((idx + 1) as u8);
            hashes_by_height.insert(height, hash);
            blk.extend_from_slice(&record);
        }
        fs::write(blocks_dir.join("blk00000.dat"), blk).expect("write source blk");

        let (source_port, source_server) = spawn_fake_source_hash_server(hashes_by_height).await;
        config.testnet_rpc.host = "127.0.0.1".to_string();
        config.testnet_rpc.port = source_port;
        config.source_datadir = source_datadir;

        let remote_dir = root.join("remote");
        fs::create_dir_all(&remote_dir).expect("remote dir");

        let fake_cli = root.join("dogecoin-cli");
        write_fake_loadblock_cli(
            &fake_cli,
            state_dir,
            source_height,
            &remote_dir,
            loadblock_height,
            diverge_height,
        );
        config.dogecoin_cli_path = fake_cli;

        let fake_kubectl = root.join("kubectl");
        write_fake_kubectl(&fake_kubectl, &remote_dir);
        let kubectl_guard = install_fake_kubectl(&fake_kubectl).await;

        (kubectl_guard, source_server)
    }

    fn recovered_prepared_instance(
        id: Uuid,
        name: &str,
        datadir: PathBuf,
        fork_height: u64,
        requested_height: u64,
        status: InstanceStatus,
    ) -> ShadowInstance {
        let mut instance = test_instance(id, name, datadir, SystemTime::now());
        instance.backend = InstanceBackend::PreparedVolume;
        instance.requested_fork_height = Some(requested_height);
        instance.fork_height = fork_height;
        instance.status = status;
        instance.rpc_host = Some("svc.shadowfork.svc.cluster.local".to_string());
        instance.prepared_volume = Some(PreparedVolumeInstanceState {
            namespace: "shadowfork".to_string(),
            service_name: "svc".to_string(),
            pod_name: "pod".to_string(),
            pvc_name: "pvc".to_string(),
            pv_name: Some("pv".to_string()),
            volume_id: Some("vol-test".to_string()),
            availability_zone: Some("us-east-1f".to_string()),
            resource_scope: Some("scope-a".to_string()),
            base_height: Some(fork_height),
        });
        instance
    }

    #[tokio::test]
    async fn fetch_source_block_hashes_preserves_order_across_batches() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let start_height = 50_u64;
        let end_height = 10_050_u64;
        let hashes_by_height = (start_height..=end_height)
            .map(|height| (height, format!("hash-{}", height)))
            .collect::<HashMap<_, _>>();
        let (source_port, source_server) = spawn_fake_source_hash_server(hashes_by_height).await;

        let mut config = test_config(tempdir.path().join("instances"));
        config.testnet_rpc.host = "127.0.0.1".to_string();
        config.testnet_rpc.port = source_port;

        let hashes =
            fetch_source_block_hashes(&config, start_height, end_height, Duration::from_secs(10))
                .await
                .expect("hash range");
        source_server.abort();

        assert_eq!(hashes.len(), (end_height - start_height + 1) as usize);
        assert_eq!(hashes.first().map(String::as_str), Some("hash-50"));
        assert_eq!(hashes.last().map(String::as_str), Some("hash-10050"));
        for (offset, hash) in hashes.iter().enumerate() {
            assert_eq!(hash, &format!("hash-{}", start_height + offset as u64));
        }
    }

    #[tokio::test]
    async fn fetch_source_block_hashes_rejects_out_of_range_batch_id() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let (source_port, source_server) = spawn_bad_source_hash_id_server(1).await;

        let mut config = test_config(tempdir.path().join("instances"));
        config.testnet_rpc.host = "127.0.0.1".to_string();
        config.testnet_rpc.port = source_port;

        let (message, code) = fetch_source_block_hashes(&config, 200, 200, Duration::from_secs(10))
            .await
            .expect_err("bad batch id should fail");
        source_server.abort();

        assert_eq!(code, "BOOTSTRAP_FAILED");
        assert!(message.contains("unexpected id 1 for range 200..200"));
    }

    #[tokio::test]
    async fn forward_loadblock_builder_falls_back_to_source_rpc_when_scan_budget_exhausts() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let source_datadir = tempdir.path().join("source");
        let blocks_dir = source_datadir.join("blocks");
        fs::create_dir_all(&blocks_dir).expect("blocks dir");
        let output_path = tempdir.path().join("forward.dat");

        let (target_hash, target_record) = fake_blk_record(1);
        let (_newer_hash, newer_record) = fake_blk_record(2);
        fs::write(blocks_dir.join("blk00000.dat"), target_record.clone()).expect("write target");
        fs::write(blocks_dir.join("blk99999.dat"), newer_record).expect("write newer");

        let hashes_by_height = HashMap::from([(201_u64, target_hash.clone())]);
        let blocks_by_hash =
            HashMap::from([(target_hash.clone(), hex::encode(&target_record[8..]))]);
        let (source_port, source_server) =
            spawn_fake_source_rpc_server(hashes_by_height, blocks_by_hash).await;

        let mut config = test_config(tempdir.path().join("instances"));
        config.source_datadir = source_datadir;
        config.testnet_rpc.host = "127.0.0.1".to_string();
        config.testnet_rpc.port = source_port;

        let bytes_written = build_forward_loadblock_file_with_scan_budget(
            &config,
            201,
            201,
            output_path.clone(),
            Duration::from_secs(10),
            Some(1),
        )
        .await
        .expect("fallback should build forward file");
        source_server.abort();

        assert_eq!(bytes_written, target_record.len() as u64);
        assert_eq!(fs::read(output_path).expect("read output"), target_record);
    }

    #[tokio::test]
    async fn forward_loadblock_submit_fallback_streams_records_over_http() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let forward_path = tempdir.path().join("forward.dat");
        let (_, first_record) = fake_blk_record(1);
        let (_, second_record) = fake_blk_record(2);
        fs::write(
            &forward_path,
            [first_record.as_slice(), second_record.as_slice()].concat(),
        )
        .expect("write forward file");

        let submitted = Arc::new(AtomicUsize::new(0));
        let (rpc_port, submit_server) = spawn_fake_submitblock_server(submitted.clone()).await;
        let config = test_config(tempdir.path().join("instances"));
        let mut instance = test_instance(
            Uuid::new_v4(),
            "http-submit",
            tempdir.path().join("shadow"),
            SystemTime::now(),
        );
        instance.rpc_host = Some("127.0.0.1".to_string());
        instance.rpc_port = rpc_port;

        let count = submit_forward_loadblock_file_to_instance(
            &config,
            &instance,
            &forward_path,
            Duration::from_secs(30),
        )
        .await
        .expect("submit forward file");
        submit_server.abort();

        assert_eq!(count, 2);
        assert_eq!(submitted.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn forward_loadblock_builder_writes_requested_blocks_in_height_order() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let blocks_dir = tempdir.path().join("blocks");
        fs::create_dir_all(&blocks_dir).expect("blocks dir");
        let output_path = tempdir.path().join("forward.dat");

        let records: Vec<(String, Vec<u8>)> = (0..6).map(fake_blk_record).collect();
        let blk0 = [
            records[0].1.as_slice(),
            records[1].1.as_slice(),
            records[2].1.as_slice(),
        ]
        .concat();
        let blk1 = [
            records[3].1.as_slice(),
            records[4].1.as_slice(),
            records[5].1.as_slice(),
        ]
        .concat();
        fs::write(blocks_dir.join("blk00000.dat"), blk0).expect("write blk0");
        fs::write(blocks_dir.join("blk00001.dat"), blk1).expect("write blk1");

        let hashes = records[1..=4]
            .iter()
            .map(|(hash, _)| hash.clone())
            .collect::<Vec<_>>();
        let bytes_written = write_forward_loadblock_file_from_source_blocks(
            blocks_dir,
            hashes,
            output_path.clone(),
            DOGECOIN_TESTNET_BLOCK_MAGIC,
        )
        .expect("range file should build");

        let expected = records[1..=4]
            .iter()
            .flat_map(|(_, record)| record.clone())
            .collect::<Vec<_>>();
        assert_eq!(bytes_written, expected.len() as u64);
        assert_eq!(fs::read(output_path).expect("read output"), expected);
    }

    #[test]
    fn forward_loadblock_builder_skips_payloads_and_stops_at_a_truncated_record() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let blocks_dir = tempdir.path().join("blocks");
        fs::create_dir_all(&blocks_dir).expect("blocks dir");
        let output_path = tempdir.path().join("forward.dat");

        // The newest file (scanned first) ends with a record that declares
        // 100 MiB but whose payload is cut short (a block still being written);
        // the wanted block is in the older file.
        let (hash, record) = fake_blk_record(1);
        let (_, other) = fake_blk_record(2);
        let (_, partial) = fake_blk_record(3);
        let mut partial = partial[..8 + 80].to_vec();
        partial[4..8].copy_from_slice(&(100u32 * 1024 * 1024).to_le_bytes());
        fs::write(blocks_dir.join("blk00000.dat"), &record).expect("write blk0");
        fs::write(blocks_dir.join("blk00001.dat"), [other, partial].concat()).expect("write blk1");

        let bytes_written = write_forward_loadblock_file_from_source_blocks(
            blocks_dir,
            vec![hash],
            output_path.clone(),
            DOGECOIN_TESTNET_BLOCK_MAGIC,
        )
        .expect("range file should build");
        assert_eq!(bytes_written, record.len() as u64);
        assert_eq!(fs::read(output_path).expect("read output"), record);
    }

    #[test]
    fn forward_loadblock_builder_fails_closed_when_hash_is_missing() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let blocks_dir = tempdir.path().join("blocks");
        fs::create_dir_all(&blocks_dir).expect("blocks dir");
        let output_path = tempdir.path().join("forward.dat");

        let (present_hash, present_record) = fake_blk_record(1);
        fs::write(blocks_dir.join("blk00000.dat"), present_record).expect("write blk");

        let err = write_forward_loadblock_file_from_source_blocks(
            blocks_dir,
            vec![present_hash, "00".repeat(32)],
            output_path.clone(),
            DOGECOIN_TESTNET_BLOCK_MAGIC,
        )
        .expect_err("missing hash should fail");

        assert!(err
            .to_string()
            .contains("source block files did not contain full forward range"));
        assert!(!output_path.exists());
        assert!(!output_path.with_extension("dat.tmp").exists());
    }

    #[test]
    fn forward_loadblock_builder_rejects_wrong_network_magic() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let blocks_dir = tempdir.path().join("blocks");
        fs::create_dir_all(&blocks_dir).expect("blocks dir");
        let output_path = tempdir.path().join("forward.dat");

        let (hash, mut record) = fake_blk_record(1);
        record[..4].copy_from_slice(&[0xfa, 0xbf, 0xb5, 0xda]);
        fs::write(blocks_dir.join("blk00000.dat"), record).expect("write wrong magic blk");

        let err = write_forward_loadblock_file_from_source_blocks(
            blocks_dir,
            vec![hash],
            output_path.clone(),
            DOGECOIN_TESTNET_BLOCK_MAGIC,
        )
        .expect_err("wrong network magic should fail");

        assert!(err
            .to_string()
            .contains("did not contain any records with expected network magic"));
        assert!(!output_path.exists());
        assert!(!output_path.with_extension("dat.tmp").exists());
    }

    #[test]
    fn forward_loadblock_builder_rejects_empty_hash_list() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let blocks_dir = tempdir.path().join("blocks");
        fs::create_dir_all(&blocks_dir).expect("blocks dir");
        let output_path = tempdir.path().join("forward.dat");

        let err = write_forward_loadblock_file_from_source_blocks(
            blocks_dir,
            vec![],
            output_path.clone(),
            DOGECOIN_TESTNET_BLOCK_MAGIC,
        )
        .expect_err("empty hash list should fail");

        assert!(err
            .to_string()
            .contains("forward loadblock hash list is empty"));
        assert!(!output_path.exists());
        assert!(!output_path.with_extension("dat.tmp").exists());
    }

    #[test]
    fn forward_loadblock_builder_rejects_missing_blocks_directory() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let blocks_dir = tempdir.path().join("missing-blocks");
        let output_path = tempdir.path().join("forward.dat");

        let err = write_forward_loadblock_file_from_source_blocks(
            blocks_dir,
            vec!["00".repeat(32)],
            output_path.clone(),
            DOGECOIN_TESTNET_BLOCK_MAGIC,
        )
        .expect_err("missing blocks dir should fail");

        assert!(err
            .to_string()
            .contains("source blocks directory does not exist"));
        assert!(!output_path.exists());
        assert!(!output_path.with_extension("dat.tmp").exists());
    }

    #[test]
    fn forward_loadblock_builder_rejects_invalid_record_size() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let blocks_dir = tempdir.path().join("blocks");
        fs::create_dir_all(&blocks_dir).expect("blocks dir");
        let output_path = tempdir.path().join("forward.dat");

        let (hash, _record) = fake_blk_record(1);
        let mut bad_record = DOGECOIN_TESTNET_BLOCK_MAGIC.to_vec();
        bad_record.extend_from_slice(&1_u32.to_le_bytes());
        fs::write(blocks_dir.join("blk00000.dat"), bad_record).expect("write corrupt blk");

        let err = write_forward_loadblock_file_from_source_blocks(
            blocks_dir,
            vec![hash],
            output_path.clone(),
            DOGECOIN_TESTNET_BLOCK_MAGIC,
        )
        .expect_err("matching magic with invalid size should fail");

        assert!(err.to_string().contains("invalid block record size 1"));
        assert!(!output_path.exists());
        assert!(!output_path.with_extension("dat.tmp").exists());
    }

    #[test]
    fn forward_loadblock_builder_resyncs_after_non_magic_garbage() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let blocks_dir = tempdir.path().join("blocks");
        fs::create_dir_all(&blocks_dir).expect("blocks dir");
        let output_path = tempdir.path().join("forward.dat");

        let (first_hash, first_record) = fake_blk_record(1);
        let (second_hash, second_record) = fake_blk_record(2);
        let bad_record = b"not-a-block-record".to_vec();
        fs::write(
            blocks_dir.join("blk00000.dat"),
            [
                first_record.as_slice(),
                bad_record.as_slice(),
                second_record.as_slice(),
            ]
            .concat(),
        )
        .expect("write corrupt blk");

        let bytes_written = write_forward_loadblock_file_from_source_blocks(
            blocks_dir,
            vec![first_hash, second_hash],
            output_path.clone(),
            DOGECOIN_TESTNET_BLOCK_MAGIC,
        )
        .expect("invalid record should be skipped by resync");

        let expected = [first_record.as_slice(), second_record.as_slice()].concat();
        assert_eq!(bytes_written, expected.len() as u64);
        assert_eq!(fs::read(output_path).expect("read output"), expected);
    }

    #[test]
    fn forward_loadblock_builder_preserves_requested_order_when_files_scan_in_reverse() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let blocks_dir = tempdir.path().join("blocks");
        fs::create_dir_all(&blocks_dir).expect("blocks dir");
        let output_path = tempdir.path().join("forward.dat");

        let records: Vec<(String, Vec<u8>)> = (0..4).map(fake_blk_record).collect();
        fs::write(
            blocks_dir.join("blk00000.dat"),
            [records[2].1.as_slice(), records[3].1.as_slice()].concat(),
        )
        .expect("write lower blk");
        fs::write(
            blocks_dir.join("blk00001.dat"),
            [records[0].1.as_slice(), records[1].1.as_slice()].concat(),
        )
        .expect("write higher blk");

        let hashes = records
            .iter()
            .map(|(hash, _)| hash.clone())
            .collect::<Vec<_>>();
        let bytes_written = write_forward_loadblock_file_from_source_blocks(
            blocks_dir,
            hashes,
            output_path.clone(),
            DOGECOIN_TESTNET_BLOCK_MAGIC,
        )
        .expect("range file should build");

        let expected = records
            .iter()
            .flat_map(|(_, record)| record.clone())
            .collect::<Vec<_>>();
        assert_eq!(bytes_written, expected.len() as u64);
        assert_eq!(fs::read(output_path).expect("read output"), expected);
    }

    #[test]
    fn forward_loadblock_builder_writes_duplicate_hash_once() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let blocks_dir = tempdir.path().join("blocks");
        fs::create_dir_all(&blocks_dir).expect("blocks dir");
        let output_path = tempdir.path().join("forward.dat");

        let (hash, record) = fake_blk_record(1);
        fs::write(blocks_dir.join("blk00000.dat"), record.clone()).expect("write blk0");
        fs::write(blocks_dir.join("blk00001.dat"), record.clone()).expect("write blk1");

        let bytes_written = write_forward_loadblock_file_from_source_blocks(
            blocks_dir,
            vec![hash],
            output_path.clone(),
            DOGECOIN_TESTNET_BLOCK_MAGIC,
        )
        .expect("range file should build");

        assert_eq!(bytes_written, record.len() as u64);
        assert_eq!(fs::read(output_path).expect("read output"), record);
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
        // The snapshot is on by default now, so the opt-out is a real deviation
        // (and keeps the request off the warm pool, whose instances use it).
        assert!(features.has_disabled_features());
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
        state.instances.write().await.insert(id, instance);

        let err = delete_instance_inner(&state, id)
            .await
            .expect_err("cleanup failure should be returned");
        assert_eq!(err.1.code, "CLEANUP_FAILED");
        assert!(state.instances.read().await.contains_key(&id));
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

        let scoped_args = prepared_volume_delete_args(&config, &instance);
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
        let legacy_args = prepared_volume_delete_args(&config, &instance);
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
    fn prepared_volume_delete_args_fall_back_to_tag_scoped_cleanup() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let mut config = test_config(tempdir.path().join("instances"));
        config.prepared_volume.namespace = "shadowfork".to_string();
        config.prepared_volume.resource_scope = "scope-a".to_string();
        config.prepared_volume.availability_zone = Some("us-east-1f".to_string());
        let id = Uuid::parse_str("12345678-90ab-cdef-1234-567890abcdef").expect("uuid");
        let mut instance = test_instance(
            id,
            "orphan candidate",
            PathBuf::from("/tmp/prepared"),
            SystemTime::now(),
        );
        instance.backend = InstanceBackend::PreparedVolume;

        let args = prepared_volume_delete_args(&config, &instance);

        assert_eq!(args.first().map(String::as_str), Some("delete"));
        assert_eq!(arg_value(&args, "--namespace"), Some("shadowfork"));
        assert_eq!(
            arg_value(&args, "--instance-id"),
            Some("12345678-90ab-cdef-1234-567890abcdef")
        );
        assert_eq!(
            arg_value(&args, "--service-name"),
            Some("sf-12345678-orphan-candidate-svc")
        );
        assert_eq!(
            arg_value(&args, "--pod-name"),
            Some("sf-12345678-orphan-candidate-pod")
        );
        assert_eq!(
            arg_value(&args, "--pvc-name"),
            Some("sf-12345678-orphan-candidate-pvc")
        );
        assert_eq!(
            arg_value(&args, "--pv-name"),
            Some("sf-12345678-orphan-candidate-pv")
        );
        assert_eq!(arg_value(&args, "--resource-scope"), Some("scope-a"));
        assert_eq!(arg_value(&args, "--availability-zone"), Some("us-east-1f"));
        assert_eq!(arg_value(&args, "--volume-id"), None);
        assert!(!args.iter().any(|arg| arg == "--legacy-unscoped-volume"));
    }

    #[tokio::test]
    async fn cleanup_prepared_volume_refreshes_state_file_before_delete() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let provisioner = tempdir.path().join("capture-delete.sh");
        let captured_args = tempdir.path().join("captured-args.txt");
        write_executable(
            &provisioner,
            &format!(
                r#"#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$@" >"{captured_args}"
"#,
                captured_args = captured_args.display(),
            ),
        );

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.prepared_volume.provisioner = provisioner;
        config.prepared_volume.namespace = "shadowfork".to_string();
        config.prepared_volume.resource_scope = "scope-a".to_string();
        config.prepared_volume.availability_zone = Some("us-east-1f".to_string());

        let id = Uuid::parse_str("12345678-90ab-cdef-1234-567890abcdef").expect("uuid");
        let datadir = tempdir.path().join("instances").join(id.to_string());
        fs::create_dir_all(&datadir).expect("datadir");
        let mut instance = test_instance(id, "state refresh", datadir.clone(), SystemTime::now());
        instance.backend = InstanceBackend::PreparedVolume;
        instance.prepared_volume = None;
        fs::write(
            prepared_volume_state_file_path(&instance),
            serde_json::json!({
                "namespace": "shadowfork",
                "service_name": "state-svc",
                "pod_name": "state-pod",
                "pvc_name": "state-pvc",
                "pv_name": "state-pv",
                "volume_id": "vol-from-state",
                "availability_zone": "us-east-1f",
                "resource_scope": "scope-a",
                "base_height": 123
            })
            .to_string(),
        )
        .expect("state file");

        cleanup_prepared_volume_instance(&config, &instance)
            .await
            .expect("cleanup");

        let captured = fs::read_to_string(captured_args).expect("captured args");
        let args: Vec<&str> = captured.lines().collect();
        assert_eq!(arg_value_strs(&args, "--service-name"), Some("state-svc"));
        assert_eq!(arg_value_strs(&args, "--pod-name"), Some("state-pod"));
        assert_eq!(arg_value_strs(&args, "--pvc-name"), Some("state-pvc"));
        assert_eq!(arg_value_strs(&args, "--pv-name"), Some("state-pv"));
        assert_eq!(arg_value_strs(&args, "--volume-id"), Some("vol-from-state"));
        assert_eq!(arg_value_strs(&args, "--resource-scope"), Some("scope-a"));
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
            PREPARED_CREATE_UNCERTAIN,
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
            PREPARED_CREATE_UNCERTAIN,
            &instance
        ));
        assert!(!should_keep_prepared_volume_after_cleanup_success(
            "BOOTSTRAP_FAILED",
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
            None,
            &config,
            &mut instance,
            &tempdir.path().join("instances").join(id.to_string()),
            ForkHeightMode::Requested,
            Duration::from_secs(config.instance_startup_timeout_secs),
            ForkFeatures::default(),
        )
        .await
        .expect_err("invalid provisioner JSON should fail");

        assert_eq!(err.1, "BOOTSTRAP_FAILED");
        let prepared = instance.prepared_volume.as_ref().expect("fallback state");
        assert_eq!(prepared.namespace, "shadowfork");
        assert_eq!(prepared.service_name, "sf-12345678-parse-failure-svc");
        assert_eq!(prepared.pvc_name, "sf-12345678-parse-failure-pvc");
        assert_eq!(prepared.volume_id, None);
        assert_eq!(prepared.resource_scope.as_deref(), Some("scope-a"));
        assert_eq!(prepared.availability_zone.as_deref(), Some("us-east-1f"));
    }

    #[tokio::test]
    async fn delete_local_copy_reinserts_instance_on_datadir_cleanup_failure() {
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
        assert!(state.instances.read().await.contains_key(&id));
        assert!(datadir_file.exists());
    }

    #[tokio::test]
    async fn delete_instance_clears_prepared_health_failure_counter() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state = Arc::new(AppState::new(test_config(tempdir.path().join("instances"))));
        let id = Uuid::new_v4();
        state.instances.write().await.insert(
            id,
            test_instance(id, "local", tempdir.path().join("local"), SystemTime::now()),
        );
        state.prepared_health_failures.write().await.insert(id, 2);

        delete_instance_inner(&state, id).await.expect("delete");

        assert!(!state
            .prepared_health_failures
            .read()
            .await
            .contains_key(&id));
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
        assert!(instances.contains_key(&prepared_id));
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
            instance_startup_timeout_secs: default_instance_startup_timeout_secs(),
            warm_pool_size: default_warm_pool_size(),
            stale_instance_warning_age_secs: default_stale_instance_warning_age_secs(),
            gc_default_min_age_secs: default_gc_default_min_age_secs(),
            gc_default_limit: default_gc_default_limit(),
            recovery_auto_cleanup_stale: default_recovery_auto_cleanup_stale(),
            api_key: None,
            allow_unauthenticated: true,
            rpc_proxy: RpcProxyPolicy::default(),
            source_datadir: tempdir.path().join("source"),
            network: "test".to_string(),
        };
        let instance = ShadowInstance {
            id: Uuid::nil(),
            name: "fork-a".to_string(),
            backend: InstanceBackend::PreparedVolume,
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
            health_degraded: false,
            runtime_actual_height: None,
            created_at: SystemTime::UNIX_EPOCH,
            status: InstanceStatus::Starting,
        };

        let args = prepared_volume_create_args(
            &config,
            &instance,
            ForkFeatures::default(),
            PreparedVolumeCreateOptions {
                snapshot_id: "snap-123",
                availability_zone: "us-west-2a",
                chain_subdir: "testnet3",
                forward_loadblock_path: Some(&tempdir.path().join("forward.dat")),
                state_file_path: &tempdir.path().join("prepared-state.json"),
                expected_base_height: Some(100),
            },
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
        // The password goes through PREPARED_VOLUME_RPC_PASSWORD, never argv.
        assert!(!args.iter().any(|arg| arg.contains("secret")));
        assert_eq!(arg_value(&args, "--rpc-password"), None);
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
        assert_eq!(arg_value(&args, "--skip-rewind"), None);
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
        assert_eq!(
            arg_value(&args, "--forward-loadblock-path"),
            Some(tempdir.path().join("forward.dat").to_str().unwrap())
        );
        assert_eq!(
            arg_value(&args, "--state-file"),
            Some(tempdir.path().join("prepared-state.json").to_str().unwrap())
        );
        assert_eq!(arg_value(&args, "--expected-base-height"), Some("100"));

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
            PreparedVolumeCreateOptions {
                snapshot_id: "snap-123",
                availability_zone: "us-west-2a",
                chain_subdir: "testnet3",
                forward_loadblock_path: None,
                state_file_path: &tempdir.path().join("prepared-state-default.json"),
                expected_base_height: None,
            },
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
        assert!(script.contains("starting at prepared base height"));
        assert!(script.contains("import source blocks forward"));
        assert!(script.contains("kubectl get volumeattachments"));
        assert!(script.contains("shadowfork-instance-id: \"${INSTANCE_ID}\""));
        assert!(script.contains("cleanup_all_resources"));
    }

    #[test]
    fn instance_info_reports_prepared_volume_clamp() {
        let mut instance = ShadowInstance {
            id: Uuid::new_v4(),
            name: "clamped-fork".to_string(),
            backend: InstanceBackend::PreparedVolume,
            requested_fork_height: Some(49_434_801),
            fork_height: 55_253_628,
            rpc_port: 18443,
            p2p_port: 18444,
            rpc_host: Some("clamped-fork.default.svc.cluster.local".to_string()),
            datadir: PathBuf::from("/tmp/clamped-fork"),
            rpc_user: "shadow".to_string(),
            rpc_password: "shadow".to_string(),
            pid: None,
            prepared_volume: Some(PreparedVolumeInstanceState {
                namespace: "default".to_string(),
                service_name: "sf-clamped-fork".to_string(),
                pod_name: "sf-clamped-fork".to_string(),
                pvc_name: "sf-clamped-fork".to_string(),
                pv_name: Some("sf-clamped-fork".to_string()),
                volume_id: Some("vol-123".to_string()),
                availability_zone: Some("us-east-1f".to_string()),
                resource_scope: Some("scope-a".to_string()),
                base_height: Some(55_253_628),
            }),
            health_degraded: false,
            runtime_actual_height: None,
            created_at: SystemTime::UNIX_EPOCH,
            status: InstanceStatus::Running,
        };

        let info = InstanceInfo::new(&instance, None, SystemTime::now());
        assert_eq!(info.requested_fork_height, Some(49_434_801));
        assert_eq!(info.fork_height, 55_253_628);
        assert_eq!(info.prepared_base_height, Some(55_253_628));
        assert_eq!(info.forward_imported_blocks, None);
        assert!(info.clamped_to_prepared_base);

        instance.requested_fork_height = Some(55_253_628);
        let exact_info = InstanceInfo::new(&instance, None, SystemTime::now());
        assert_eq!(exact_info.forward_imported_blocks, None);
        assert!(!exact_info.clamped_to_prepared_base);

        instance
            .prepared_volume
            .as_mut()
            .expect("prepared")
            .base_height = Some(55_253_600);
        instance.requested_fork_height = Some(55_253_628);
        instance.fork_height = 55_253_628;
        let forwarded_info = InstanceInfo::new(&instance, None, SystemTime::now());
        assert_eq!(forwarded_info.forward_imported_blocks, Some(28));
        assert!(!forwarded_info.clamped_to_prepared_base);

        instance.status = InstanceStatus::Starting;
        instance.requested_fork_height = Some(55_253_628);
        instance.fork_height = 55_253_610;
        let mid_import_info = InstanceInfo::new(&instance, None, SystemTime::now());
        assert_eq!(mid_import_info.forward_imported_blocks, None);
        assert!(!mid_import_info.clamped_to_prepared_base);

        instance.status = InstanceStatus::Running;
        instance.fork_height = 55_253_628;
        instance.backend = InstanceBackend::LocalCopy;
        instance.requested_fork_height = Some(49_434_801);
        let local_info = InstanceInfo::new(&instance, None, SystemTime::now());
        assert_eq!(local_info.forward_imported_blocks, None);
        assert!(!local_info.clamped_to_prepared_base);
    }

    #[test]
    fn instance_info_reports_degraded_actual_height_instead_of_stale_fork_height() {
        let mut instance = test_instance(
            Uuid::new_v4(),
            "degraded",
            PathBuf::from("/tmp/degraded"),
            SystemTime::now(),
        );
        instance.backend = InstanceBackend::PreparedVolume;
        instance.requested_fork_height = Some(203);
        instance.fork_height = 203;
        instance.health_degraded = true;
        instance.runtime_actual_height = Some(200);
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

        let info = InstanceInfo::new(&instance, None, SystemTime::now());

        assert_eq!(info.status, InstanceStatus::Running);
        assert!(info.health_degraded);
        assert_eq!(info.actual_height, Some(200));
        assert_eq!(info.fork_height, 203);
        assert_eq!(info.forward_imported_blocks, Some(3));
    }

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

    #[test]
    fn degraded_rpc_proxy_allows_read_only_diagnostics_only() {
        assert!(rpc_method_allowed_while_degraded("getblockchaininfo"));
        assert!(rpc_method_allowed_while_degraded("getblockcount"));
        assert!(rpc_method_allowed_while_degraded("getblockhash"));
        assert!(!rpc_method_allowed_while_degraded("getnewaddress"));
        assert!(!rpc_method_allowed_while_degraded("sendrawtransaction"));
        assert!(!rpc_method_allowed_while_degraded("generatetoaddress"));
    }

    #[test]
    fn prepared_forward_delta_guard_allows_small_delta_and_rejects_large_delta() {
        assert_eq!(prepared_forward_delta_error(190, 200, 10, Some(220)), None);
        assert_eq!(prepared_forward_delta_error(200, 200, 10, Some(220)), None);
        assert_eq!(prepared_forward_delta_error(205, 200, 10, Some(210)), None);
        assert_eq!(prepared_forward_delta_error(210, 200, 10, Some(220)), None);
        assert_eq!(prepared_forward_delta_error(200, 200, 0, Some(220)), None);

        let (code, message) =
            prepared_forward_delta_error(201, 200, 0, Some(220)).expect("zero cap rejects");
        assert_eq!(code, PREPARED_FORWARD_DELTA_TOO_LARGE);
        assert!(message.contains("1 blocks above prepared snapshot base height 200"));
        assert!(message.contains("PREPARED_VOLUME_MAX_FORWARD_BLOCKS=0"));

        let (code, message) =
            prepared_forward_delta_error(220, 200, 10, Some(250)).expect("large delta");
        assert_eq!(code, PREPARED_FORWARD_DELTA_TOO_LARGE);
        assert!(message.contains("Requested fork_height 220"));
        assert!(message.contains("20 blocks above prepared snapshot base height 200"));
        assert!(message.contains("PREPARED_VOLUME_MAX_FORWARD_BLOCKS=10"));
        assert!(message.contains("Current source height: 250"));

        let (code, message) =
            prepared_forward_delta_error(211, 200, 10, Some(220)).expect("one over cap");
        assert_eq!(code, PREPARED_FORWARD_DELTA_TOO_LARGE);
        assert!(message.contains("11 blocks above prepared snapshot base height 200"));
    }

    #[tokio::test]
    async fn prepared_forward_import_rejects_request_ahead_of_source() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");

        let fake_cli = tempdir.path().join("dogecoin-cli");
        let remote_dir = tempdir.path().join("remote");
        fs::create_dir_all(&remote_dir).expect("remote dir");
        write_fake_loadblock_cli(&fake_cli, &state_dir, 202, &remote_dir, 203, None);

        let mut config = test_config(tempdir.path().join("instances"));
        config.dogecoin_cli_path = fake_cli;
        config.prepared_volume.max_forward_blocks = 10;
        let instance = test_instance(
            Uuid::new_v4(),
            "source-ahead",
            tempdir.path().join("shadow"),
            SystemTime::now(),
        );

        let (message, code) = advance_prepared_instance_to_requested_height_loadblock(
            &config,
            &instance,
            200,
            203,
            Duration::from_secs(30),
        )
        .await
        .expect_err("requested height above source should fail");

        assert_eq!(code, "FORK_HEIGHT_AHEAD_OF_SOURCE");
        assert!(message.contains("Requested fork_height 203 is ahead of source RPC height 202"));
    }

    #[tokio::test]
    async fn prepared_forward_import_rejects_source_behind_prepared_height() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");

        let fake_cli = tempdir.path().join("dogecoin-cli");
        let remote_dir = tempdir.path().join("remote");
        fs::create_dir_all(&remote_dir).expect("remote dir");
        write_fake_loadblock_cli(&fake_cli, &state_dir, 199, &remote_dir, 203, None);

        let mut config = test_config(tempdir.path().join("instances"));
        config.dogecoin_cli_path = fake_cli;
        config.prepared_volume.max_forward_blocks = 10;
        let instance = test_instance(
            Uuid::new_v4(),
            "source-behind",
            tempdir.path().join("shadow"),
            SystemTime::now(),
        );

        let (message, code) = advance_prepared_instance_to_requested_height_loadblock(
            &config,
            &instance,
            200,
            203,
            Duration::from_secs(30),
        )
        .await
        .expect_err("source height behind prepared height should fail");

        assert_eq!(code, "BOOTSTRAP_FAILED");
        assert!(message.contains("Source height 199 is behind prepared shadow height 200"));
    }

    #[tokio::test]
    async fn prepared_forward_import_rejects_diverged_base_hash() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");

        let fake_cli = tempdir.path().join("dogecoin-cli");
        let remote_dir = tempdir.path().join("remote");
        fs::create_dir_all(&remote_dir).expect("remote dir");
        write_fake_loadblock_cli(&fake_cli, &state_dir, 203, &remote_dir, 203, Some(200));

        let mut config = test_config(tempdir.path().join("instances"));
        config.dogecoin_cli_path = fake_cli;
        config.prepared_volume.max_forward_blocks = 10;
        let instance = test_instance(
            Uuid::new_v4(),
            "diverged-base",
            tempdir.path().join("shadow"),
            SystemTime::now(),
        );

        let (message, code) = advance_prepared_instance_to_requested_height_loadblock(
            &config,
            &instance,
            200,
            203,
            Duration::from_secs(30),
        )
        .await
        .expect_err("diverged base hash should fail");

        assert_eq!(code, "BOOTSTRAP_FAILED");
        assert!(message.contains("Prepared shadow chain diverged from source at height 200"));
    }

    #[test]
    fn prepared_volume_runtime_start_height_uses_base_for_non_exact_requests() {
        assert_eq!(
            prepared_volume_runtime_start_height(0, None, Some(200)),
            200
        );
        assert_eq!(
            prepared_volume_runtime_start_height(199, Some(199), Some(200)),
            200
        );
        assert_eq!(
            prepared_volume_runtime_start_height(200, Some(200), Some(200)),
            200
        );
        assert_eq!(
            prepared_volume_runtime_start_height(203, Some(203), Some(200)),
            200
        );
        assert_eq!(
            prepared_volume_runtime_start_height(203, Some(203), None),
            203
        );
    }

    #[test]
    fn prepared_expected_recovery_height_matches_requested_or_clamped_base() {
        let mut instance = test_instance(
            Uuid::new_v4(),
            "prepared",
            PathBuf::from("/tmp/p"),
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
            base_height: Some(200),
        });

        instance.requested_fork_height = None;
        instance.fork_height = 0;
        assert_eq!(prepared_expected_recovery_height(&instance), Some(200));

        instance.requested_fork_height = Some(199);
        instance.fork_height = 199;
        assert_eq!(prepared_expected_recovery_height(&instance), Some(200));

        instance.requested_fork_height = Some(200);
        instance.fork_height = 200;
        assert_eq!(prepared_expected_recovery_height(&instance), Some(200));

        instance.requested_fork_height = Some(203);
        instance.fork_height = 200;
        assert_eq!(prepared_expected_recovery_height(&instance), Some(203));
    }

    #[test]
    fn recovered_prepared_metadata_preserves_forward_import_target_after_disk_reload() {
        let id = Uuid::new_v4();
        let original = recovered_prepared_instance(
            id,
            "disk-recovered-forward",
            PathBuf::from("/tmp/original"),
            200,
            203,
            InstanceStatus::Starting,
        );
        let raw = serde_json::to_string(&InstanceMetadata::from(&original)).expect("metadata json");
        let metadata: InstanceMetadata = serde_json::from_str(&raw).expect("parse metadata");
        let rebuilt = metadata
            .into_instance(PathBuf::from("/tmp/rebuilt"))
            .expect("rebuilt instance");

        assert_eq!(rebuilt.requested_fork_height, Some(203));
        assert_eq!(
            rebuilt
                .prepared_volume
                .as_ref()
                .and_then(|prepared| prepared.base_height),
            Some(200)
        );
        let runtime = prepared_runtime_status_for_height(&rebuilt, 200).expect("runtime status");
        assert_eq!(runtime.status, InstanceStatus::Starting);
        assert_eq!(runtime.forward_import_target, Some(203));
    }

    #[test]
    fn recovered_prepared_metadata_preserves_degraded_health_after_disk_reload() {
        let id = Uuid::new_v4();
        let mut original = recovered_prepared_instance(
            id,
            "disk-recovered-degraded",
            PathBuf::from("/tmp/original"),
            200,
            200,
            InstanceStatus::Running,
        );
        original.health_degraded = true;
        original.runtime_actual_height = Some(199);

        let raw = serde_json::to_string(&InstanceMetadata::from(&original)).expect("metadata json");
        let metadata: InstanceMetadata = serde_json::from_str(&raw).expect("parse metadata");
        let rebuilt = metadata
            .into_instance(PathBuf::from("/tmp/rebuilt"))
            .expect("rebuilt instance");

        assert!(rebuilt.health_degraded);
        assert_eq!(rebuilt.runtime_actual_height, Some(199));
        let (_, code, _) =
            instance_write_unavailable(&rebuilt).expect("degraded instance should block writes");
        assert_eq!(code, "INSTANCE_DEGRADED");
    }

    #[test]
    fn legacy_metadata_without_degraded_fields_recovers_healthy() {
        let id = Uuid::new_v4();
        let raw = serde_json::json!({
            "version": 1,
            "id": id,
            "name": "legacy",
            "backend": "prepared_volume",
            "requested_fork_height": 200,
            "fork_height": 200,
            "rpc_port": 32000,
            "p2p_port": 32001,
            "rpc_host": "sf.default.svc.cluster.local",
            "rpc_user": "shadow",
            "rpc_password": "pw",
            "created_at": 1,
            "status": "running",
            "prepared_volume": null
        })
        .to_string();

        let metadata: InstanceMetadata = serde_json::from_str(&raw).expect("parse metadata");
        let rebuilt = metadata
            .into_instance(PathBuf::from("/tmp/rebuilt"))
            .expect("rebuilt instance");

        assert!(!rebuilt.health_degraded);
        assert_eq!(rebuilt.runtime_actual_height, None);
    }

    #[test]
    fn prepared_runtime_status_requires_at_least_expected_height() {
        let mut instance = test_instance(
            Uuid::new_v4(),
            "prepared",
            PathBuf::from("/tmp/p"),
            SystemTime::now(),
        );
        instance.backend = InstanceBackend::PreparedVolume;
        instance.requested_fork_height = Some(203);
        instance.fork_height = 200;
        instance.status = InstanceStatus::Starting;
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

        let below_base = prepared_runtime_status_for_height(&instance, 199).expect("status");
        assert_eq!(below_base.status, InstanceStatus::Starting);
        assert_eq!(below_base.actual_height, Some(199));
        assert_eq!(below_base.forward_import_target, None);

        let below = prepared_runtime_status_for_height(&instance, 200).expect("status");
        assert_eq!(below.status, InstanceStatus::Starting);
        assert_eq!(below.actual_height, Some(200));
        assert_eq!(below.forward_import_target, Some(203));

        let exact = prepared_runtime_status_for_height(&instance, 203).expect("status");
        assert_eq!(exact.status, InstanceStatus::Running);
        assert_eq!(exact.actual_height, Some(203));
        assert_eq!(exact.selected_fork_height, Some(203));
        assert_eq!(exact.forward_import_target, None);

        let advanced = prepared_runtime_status_for_height(&instance, 205).expect("status");
        assert_eq!(advanced.status, InstanceStatus::Running);
        assert_eq!(advanced.actual_height, Some(205));
        assert_eq!(advanced.selected_fork_height, Some(203));
        assert_eq!(advanced.forward_import_target, None);

        instance.status = InstanceStatus::Running;
        let running_below = prepared_runtime_status_for_height(&instance, 200).expect("status");
        assert_eq!(running_below.status, InstanceStatus::Running);
        assert_eq!(running_below.actual_height, Some(200));
        assert_eq!(running_below.forward_import_target, None);
        assert!(running_below.health_failure);
    }

    #[test]
    fn prepared_runtime_status_application_preserves_reorg_floor() {
        let mut instance = test_instance(
            Uuid::new_v4(),
            "prepared",
            PathBuf::from("/tmp/p"),
            SystemTime::now(),
        );
        instance.backend = InstanceBackend::PreparedVolume;
        instance.requested_fork_height = Some(200);
        instance.fork_height = 200;
        instance.status = InstanceStatus::Running;

        let forward_target = apply_prepared_volume_runtime_status(
            &mut instance,
            PreparedVolumeRuntimeStatus::with_height(InstanceStatus::Running, 205),
        );

        assert_eq!(forward_target, None);
        assert_eq!(instance.status, InstanceStatus::Running);
        assert_eq!(instance.fork_height, 200);
    }

    #[test]
    fn prepared_runtime_status_application_updates_recovered_forward_height() {
        let mut instance = test_instance(
            Uuid::new_v4(),
            "prepared",
            PathBuf::from("/tmp/p"),
            SystemTime::now(),
        );
        instance.backend = InstanceBackend::PreparedVolume;
        instance.requested_fork_height = Some(203);
        instance.fork_height = 200;
        instance.status = InstanceStatus::Starting;

        let status = prepared_runtime_status_for_height(&instance, 203).expect("status");
        let forward_target = apply_prepared_volume_runtime_status(&mut instance, status);

        assert_eq!(forward_target, None);
        assert_eq!(instance.status, InstanceStatus::Running);
        assert_eq!(instance.fork_height, 203);
        assert!(!instance.health_degraded);
        assert_eq!(instance.runtime_actual_height, None);
    }

    #[test]
    fn prepared_runtime_status_application_degrades_only_known_wrong_height() {
        let mut instance = test_instance(
            Uuid::new_v4(),
            "prepared",
            PathBuf::from("/tmp/p"),
            SystemTime::now(),
        );
        instance.backend = InstanceBackend::PreparedVolume;
        instance.status = InstanceStatus::Running;

        apply_prepared_volume_runtime_status(
            &mut instance,
            PreparedVolumeRuntimeStatus::running_health_failure(None),
        );
        assert!(!instance.health_degraded);
        assert_eq!(instance.runtime_actual_height, None);

        apply_prepared_volume_runtime_status(
            &mut instance,
            PreparedVolumeRuntimeStatus::running_health_failure(Some(199)),
        );
        assert!(instance.health_degraded);
        assert_eq!(instance.runtime_actual_height, Some(199));
    }

    #[test]
    fn prepared_runtime_status_application_preserves_degraded_on_unvalidated_running() {
        let mut instance = test_instance(
            Uuid::new_v4(),
            "prepared",
            PathBuf::from("/tmp/p"),
            SystemTime::now(),
        );
        instance.backend = InstanceBackend::PreparedVolume;
        instance.status = InstanceStatus::Running;
        instance.health_degraded = true;
        instance.runtime_actual_height = Some(199);

        apply_prepared_volume_runtime_status(
            &mut instance,
            PreparedVolumeRuntimeStatus::new(InstanceStatus::Running),
        );

        assert_eq!(instance.status, InstanceStatus::Running);
        assert!(instance.health_degraded);
        assert_eq!(instance.runtime_actual_height, Some(199));

        apply_prepared_volume_runtime_status(
            &mut instance,
            PreparedVolumeRuntimeStatus::with_selected_height(InstanceStatus::Running, 200, 200),
        );

        assert_eq!(instance.status, InstanceStatus::Running);
        assert!(!instance.health_degraded);
        assert_eq!(instance.runtime_actual_height, None);
    }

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

    #[tokio::test]
    async fn verified_forward_resume_can_promote_failed_instance() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state = Arc::new(AppState::new(test_config(tempdir.path().join("instances"))));
        let id = Uuid::new_v4();
        let datadir = state.config.data_root.join(id.to_string());
        fs::create_dir_all(&datadir).expect("instance dir");
        let instance = recovered_prepared_instance(
            id,
            "failed-resume",
            datadir,
            200,
            203,
            InstanceStatus::Failed,
        );
        state.instances.write().await.insert(id, instance);

        update_prepared_forward_resume_status(&state, id, InstanceStatus::Running, Some(203)).await;

        let instance = state
            .instances
            .read()
            .await
            .get(&id)
            .cloned()
            .expect("instance");
        assert_eq!(instance.status, InstanceStatus::Running);
        assert_eq!(instance.fork_height, 203);

        let metadata =
            fs::read_to_string(instance.datadir.join("instance.json")).expect("persisted metadata");
        let metadata: InstanceMetadata = serde_json::from_str(&metadata).expect("metadata json");
        assert_eq!(metadata.status, InstanceStatus::Running);
        assert_eq!(metadata.fork_height, 203);
    }

    #[tokio::test]
    async fn runtime_running_hash_guard_fails_closed_on_recovery_and_degrades_running() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");
        let remote_dir = tempdir.path().join("remote");
        fs::create_dir_all(&remote_dir).expect("remote dir");

        let fake_cli = tempdir.path().join("dogecoin-cli");
        write_fake_loadblock_cli(&fake_cli, &state_dir, 205, &remote_dir, 200, Some(200));
        let mut config = test_config(tempdir.path().join("instances"));
        config.dogecoin_cli_path = fake_cli;

        let id = Uuid::new_v4();
        let mut instance = recovered_prepared_instance(
            id,
            "runtime-hash",
            tempdir.path().join("runtime-hash"),
            200,
            200,
            InstanceStatus::Starting,
        );

        let status = verify_prepared_runtime_running_hash(
            &config,
            &instance,
            PreparedVolumeRuntimeStatus::with_selected_height(InstanceStatus::Running, 200, 200),
        )
        .await;
        assert_eq!(status.status, InstanceStatus::Failed);
        assert_eq!(status.actual_height, Some(200));
        assert!(!status.health_failure);

        instance.status = InstanceStatus::Running;
        let status = verify_prepared_runtime_running_hash(
            &config,
            &instance,
            PreparedVolumeRuntimeStatus::with_selected_height(InstanceStatus::Running, 200, 200),
        )
        .await;
        assert_eq!(status.status, InstanceStatus::Running);
        assert_eq!(status.actual_height, Some(200));
        assert!(status.health_failure);
    }

    #[tokio::test]
    async fn runtime_running_hash_guard_treats_source_rpc_failure_as_inconclusive_for_running() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");

        let fake_cli = tempdir.path().join("dogecoin-cli");
        write_fake_source_unavailable_cli(&fake_cli, &state_dir);
        let mut config = test_config(tempdir.path().join("instances"));
        config.dogecoin_cli_path = fake_cli;

        let id = Uuid::new_v4();
        let mut instance = recovered_prepared_instance(
            id,
            "runtime-source-unavailable",
            tempdir.path().join("runtime-source-unavailable"),
            200,
            200,
            InstanceStatus::Starting,
        );

        let status = verify_prepared_runtime_running_hash(
            &config,
            &instance,
            PreparedVolumeRuntimeStatus::with_selected_height(InstanceStatus::Running, 200, 200),
        )
        .await;
        assert_eq!(status.status, InstanceStatus::Running);
        assert_eq!(status.actual_height, Some(200));
        assert!(!status.health_failure);

        instance.status = InstanceStatus::Running;
        let status = verify_prepared_runtime_running_hash(
            &config,
            &instance,
            PreparedVolumeRuntimeStatus::with_selected_height(InstanceStatus::Running, 200, 200),
        )
        .await;
        assert_eq!(status.status, InstanceStatus::Running);
        assert_eq!(status.actual_height, Some(200));
        assert!(!status.health_failure);

        instance.health_degraded = true;
        instance.runtime_actual_height = Some(199);
        let status = verify_prepared_runtime_running_hash(
            &config,
            &instance,
            PreparedVolumeRuntimeStatus::with_selected_height(InstanceStatus::Running, 200, 200),
        )
        .await;
        assert_eq!(status.status, InstanceStatus::Running);
        assert_eq!(status.actual_height, Some(199));
        assert!(status.health_failure);
    }

    #[tokio::test]
    async fn runtime_running_hash_guard_requires_source_hash_for_recovered_forward_import() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "203").expect("height");

        let fake_cli = tempdir.path().join("dogecoin-cli");
        write_fake_source_unavailable_cli(&fake_cli, &state_dir);
        let mut config = test_config(tempdir.path().join("instances"));
        config.dogecoin_cli_path = fake_cli;

        let id = Uuid::new_v4();
        let instance = recovered_prepared_instance(
            id,
            "runtime-forward-source-unavailable",
            tempdir.path().join("runtime-forward-source-unavailable"),
            200,
            203,
            InstanceStatus::Starting,
        );

        let status = verify_prepared_runtime_running_hash(
            &config,
            &instance,
            PreparedVolumeRuntimeStatus::with_selected_height(InstanceStatus::Running, 203, 203),
        )
        .await;
        assert_eq!(status.status, InstanceStatus::Failed);
        assert_eq!(status.actual_height, Some(203));
        assert!(!status.health_failure);
    }

    #[tokio::test]
    async fn prepared_blockchaininfo_height_waits_for_ibd_to_finish() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");
        fs::write(state_dir.join("blockchaininfo-ibd-countdown"), "2").expect("ibd countdown");

        let fake_cli = tempdir.path().join("dogecoin-cli");
        let remote_dir = tempdir.path().join("remote");
        fs::create_dir_all(&remote_dir).expect("remote dir");
        write_fake_loadblock_cli(&fake_cli, &state_dir, 205, &remote_dir, 200, None);
        let mut config = test_config(tempdir.path().join("instances"));
        config.dogecoin_cli_path = fake_cli;

        let instance = recovered_prepared_instance(
            Uuid::new_v4(),
            "ibd-poll",
            tempdir.path().join("ibd-poll"),
            200,
            200,
            InstanceStatus::Starting,
        );

        verify_prepared_blockchaininfo_height(
            &config,
            &instance,
            200,
            "ibd poll test",
            Duration::from_secs(5),
        )
        .await
        .expect("IBD polling should wait until the node reports ready");
        assert_eq!(
            fs::read_to_string(state_dir.join("blockchaininfo-ibd-countdown"))
                .expect("countdown")
                .trim(),
            "0"
        );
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

    #[tokio::test]
    async fn create_higher_prepared_request_forward_imports_from_base() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");

        let provisioner = tempdir.path().join("prepared-provisioner.sh");
        write_executable(
            &provisioner,
            r#"#!/usr/bin/env bash
set -euo pipefail
if [[ "${1:-}" == "create" ]]; then
  printf '%s\n' '{"namespace":"shadowfork","service_name":"svc","pod_name":"pod","pvc_name":"pvc","pv_name":"pv","volume_id":"vol-test","availability_zone":"us-east-1f","resource_scope":"scope-a","rpc_host":"svc.shadowfork.svc.cluster.local","base_height":200}'
  exit 0
elif [[ "${1:-}" == "delete" ]]; then
  exit 0
else
  exit 64
fi
"#,
        );
        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.prepared_volume.provisioner = provisioner;
        config.prepared_volume.namespace = "shadowfork".to_string();
        config.prepared_volume.resource_scope = "scope-a".to_string();
        config.prepared_volume.snapshot_id = Some("snap-123".to_string());
        config.prepared_volume.availability_zone = Some("us-east-1f".to_string());
        config.prepared_volume.image = "dogecoin:test".to_string();
        config.prepared_volume.base_height = Some(200);
        config.prepared_volume.max_forward_blocks = 10;
        let (_kubectl, _source_server) = configure_loadblock_forward_test_io(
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

        let response = create_instance(
            State(state.clone()),
            Json(CreateInstanceRequest {
                name: "forward-prepared".to_string(),
                fork_height: Some(203),
                use_reflinks: None,
                startup_timeout_secs: None,
                disabled_features: None,
            }),
        )
        .await
        .expect("higher requested height should forward import");

        let info = response.0.instance;
        assert_eq!(info.requested_fork_height, Some(203));
        assert_eq!(info.fork_height, 203);
        assert_eq!(info.prepared_base_height, Some(200));
        assert_eq!(info.forward_imported_blocks, Some(3));
        assert!(!info.clamped_to_prepared_base);
        assert_eq!(
            fs::read_to_string(state_dir.join("shadow-height"))
                .expect("read height")
                .trim(),
            "203"
        );
        let metadata_path = state
            .config
            .data_root
            .join(info.id.to_string())
            .join("instance.json");
        let metadata = fs::read_to_string(metadata_path).expect("persisted metadata");
        let metadata: InstanceMetadata = serde_json::from_str(&metadata).expect("metadata json");
        assert_eq!(metadata.requested_fork_height, Some(203));
        assert_eq!(
            metadata
                .prepared_volume
                .as_ref()
                .and_then(|prepared| prepared.base_height),
            Some(200)
        );
        assert_eq!(state.instances.read().await.len(), 1);
    }

    #[tokio::test]
    async fn create_lower_prepared_request_clamps_to_base() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");

        let provisioner = tempdir.path().join("prepared-provisioner.sh");
        write_executable(
            &provisioner,
            r#"#!/usr/bin/env bash
set -euo pipefail
if [[ "${1:-}" == "create" ]]; then
  printf '%s\n' '{"namespace":"shadowfork","service_name":"svc","pod_name":"pod","pvc_name":"pvc","pv_name":"pv","volume_id":"vol-test","availability_zone":"us-east-1f","resource_scope":"scope-a","rpc_host":"svc.shadowfork.svc.cluster.local","base_height":200}'
  exit 0
elif [[ "${1:-}" == "delete" ]]; then
  exit 0
else
  exit 64
fi
"#,
        );

        let fake_cli = tempdir.path().join("dogecoin-cli");
        let remote_dir = tempdir.path().join("remote");
        fs::create_dir_all(&remote_dir).expect("remote dir");
        write_fake_loadblock_cli(&fake_cli, &state_dir, 205, &remote_dir, 200, None);

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.dogecoin_cli_path = fake_cli;
        config.prepared_volume.provisioner = provisioner;
        config.prepared_volume.namespace = "shadowfork".to_string();
        config.prepared_volume.resource_scope = "scope-a".to_string();
        config.prepared_volume.snapshot_id = Some("snap-123".to_string());
        config.prepared_volume.availability_zone = Some("us-east-1f".to_string());
        config.prepared_volume.image = "dogecoin:test".to_string();
        config.prepared_volume.base_height = Some(200);
        config.prepared_volume.max_forward_blocks = 10;
        let state = Arc::new(AppState::new(config));

        let response = create_instance(
            State(state.clone()),
            Json(CreateInstanceRequest {
                name: "clamped-prepared".to_string(),
                fork_height: Some(199),
                use_reflinks: None,
                startup_timeout_secs: None,
                disabled_features: None,
            }),
        )
        .await
        .expect("below-base request should clamp to prepared base");

        let info = response.0.instance;
        assert_eq!(info.requested_fork_height, Some(199));
        assert_eq!(info.fork_height, 200);
        assert_eq!(info.prepared_base_height, Some(200));
        assert_eq!(info.forward_imported_blocks, None);
        assert!(info.clamped_to_prepared_base);
        let conf = fs::read_to_string(
            state
                .config
                .data_root
                .join(info.id.to_string())
                .join("dogecoin.conf"),
        )
        .expect("dogecoin.conf");
        assert!(conf.lines().any(|line| line == "shadowfork=1"));
        assert!(conf.lines().any(|line| line == "shadowforkheight=200"));
        assert!(
            !remote_dir.join("shadowfork-forward.dat").exists(),
            "below-base clamp must not run forward loadblock import"
        );
        assert_eq!(state.instances.read().await.len(), 1);
    }

    #[tokio::test]
    async fn create_clamped_prepared_request_skips_source_tip_verification() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");
        let cleanup_marker = tempdir.path().join("deleted");

        let provisioner = tempdir.path().join("prepared-provisioner.sh");
        write_executable(
            &provisioner,
            &format!(
                r#"#!/usr/bin/env bash
set -euo pipefail
if [[ "${{1:-}}" == "create" ]]; then
  printf '%s\n' '{{"namespace":"shadowfork","service_name":"svc","pod_name":"pod","pvc_name":"pvc","pv_name":"pv","volume_id":"vol-test","availability_zone":"us-east-1f","resource_scope":"scope-a","rpc_host":"svc.shadowfork.svc.cluster.local","base_height":200}}'
  exit 0
elif [[ "${{1:-}}" == "delete" ]]; then
  printf deleted >"{cleanup_marker}"
  exit 0
else
  exit 64
fi
"#,
                cleanup_marker = cleanup_marker.display(),
            ),
        );

        let fake_cli = tempdir.path().join("dogecoin-cli");
        let remote_dir = tempdir.path().join("remote");
        fs::create_dir_all(&remote_dir).expect("remote dir");
        write_fake_loadblock_cli(&fake_cli, &state_dir, 205, &remote_dir, 200, Some(200));

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.dogecoin_cli_path = fake_cli;
        config.prepared_volume.provisioner = provisioner;
        config.prepared_volume.namespace = "shadowfork".to_string();
        config.prepared_volume.resource_scope = "scope-a".to_string();
        config.prepared_volume.snapshot_id = Some("snap-123".to_string());
        config.prepared_volume.availability_zone = Some("us-east-1f".to_string());
        config.prepared_volume.image = "dogecoin:test".to_string();
        config.prepared_volume.base_height = Some(200);
        config.prepared_volume.max_forward_blocks = 10;
        let state = Arc::new(AppState::new(config));

        let response = create_instance(
            State(state.clone()),
            Json(CreateInstanceRequest {
                name: "clamped-tip-mismatch".to_string(),
                fork_height: Some(199),
                use_reflinks: None,
                startup_timeout_secs: None,
                disabled_features: None,
            }),
        )
        .await
        .expect("below-base clamp should not require source hash verification");

        let info = response.0.instance;
        assert_eq!(info.requested_fork_height, Some(199));
        assert_eq!(info.fork_height, 200);
        assert_eq!(info.prepared_base_height, Some(200));
        assert!(info.clamped_to_prepared_base);
        assert!(!cleanup_marker.exists());
        assert_eq!(state.instances.read().await.len(), 1);
        assert!(!remote_dir.join("shadowfork-forward.dat").exists());
    }

    #[tokio::test]
    async fn create_exact_prepared_request_succeeds_when_source_hash_unavailable() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");
        let cleanup_marker = tempdir.path().join("deleted");

        let provisioner = tempdir.path().join("prepared-provisioner.sh");
        write_executable(
            &provisioner,
            &format!(
                r#"#!/usr/bin/env bash
set -euo pipefail
if [[ "${{1:-}}" == "create" ]]; then
  printf '%s\n' '{{"namespace":"shadowfork","service_name":"svc","pod_name":"pod","pvc_name":"pvc","pv_name":"pv","volume_id":"vol-test","availability_zone":"us-east-1f","resource_scope":"scope-a","rpc_host":"svc.shadowfork.svc.cluster.local","base_height":200}}'
  exit 0
elif [[ "${{1:-}}" == "delete" ]]; then
  printf deleted >"{cleanup_marker}"
  exit 0
else
  exit 64
fi
"#,
                cleanup_marker = cleanup_marker.display(),
            ),
        );

        let fake_cli = tempdir.path().join("dogecoin-cli");
        write_fake_source_unavailable_cli(&fake_cli, &state_dir);

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.dogecoin_cli_path = fake_cli;
        config.prepared_volume.provisioner = provisioner;
        config.prepared_volume.namespace = "shadowfork".to_string();
        config.prepared_volume.resource_scope = "scope-a".to_string();
        config.prepared_volume.snapshot_id = Some("snap-123".to_string());
        config.prepared_volume.availability_zone = Some("us-east-1f".to_string());
        config.prepared_volume.image = "dogecoin:test".to_string();
        config.prepared_volume.base_height = Some(200);
        config.prepared_volume.max_forward_blocks = 10;
        let state = Arc::new(AppState::new(config));

        let response = create_instance(
            State(state.clone()),
            Json(CreateInstanceRequest {
                name: "exact-source-unavailable".to_string(),
                fork_height: Some(200),
                use_reflinks: None,
                startup_timeout_secs: None,
                disabled_features: None,
            }),
        )
        .await
        .expect("exact-base request should not require source hash verification");

        let info = response.0.instance;
        assert_eq!(info.requested_fork_height, Some(200));
        assert_eq!(info.fork_height, 200);
        assert_eq!(info.prepared_base_height, Some(200));
        assert_eq!(info.forward_imported_blocks, None);
        assert!(!info.clamped_to_prepared_base);
        assert!(!cleanup_marker.exists());
        assert_eq!(state.instances.read().await.len(), 1);
    }

    #[tokio::test]
    async fn create_prepared_request_rejects_unexpected_height_overshoot() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");
        let cleanup_marker = tempdir.path().join("deleted");

        let provisioner = tempdir.path().join("prepared-provisioner.sh");
        write_executable(
            &provisioner,
            &format!(
                r#"#!/usr/bin/env bash
set -euo pipefail
if [[ "${{1:-}}" == "create" ]]; then
  printf '%s\n' '{{"namespace":"shadowfork","service_name":"svc","pod_name":"pod","pvc_name":"pvc","pv_name":"pv","volume_id":"vol-test","availability_zone":"us-east-1f","resource_scope":"scope-a","rpc_host":"svc.shadowfork.svc.cluster.local","base_height":198}}'
  exit 0
elif [[ "${{1:-}}" == "delete" ]]; then
  printf deleted >"{cleanup_marker}"
  exit 0
else
  exit 64
fi
"#,
                cleanup_marker = cleanup_marker.display(),
            ),
        );

        let fake_cli = tempdir.path().join("dogecoin-cli");
        let remote_dir = tempdir.path().join("remote");
        fs::create_dir_all(&remote_dir).expect("remote dir");
        write_fake_loadblock_cli(&fake_cli, &state_dir, 205, &remote_dir, 200, None);

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.dogecoin_cli_path = fake_cli;
        config.prepared_volume.provisioner = provisioner;
        config.prepared_volume.namespace = "shadowfork".to_string();
        config.prepared_volume.resource_scope = "scope-a".to_string();
        config.prepared_volume.snapshot_id = Some("snap-123".to_string());
        config.prepared_volume.availability_zone = Some("us-east-1f".to_string());
        config.prepared_volume.image = "dogecoin:test".to_string();
        config.prepared_volume.base_height = None;
        config.prepared_volume.max_forward_blocks = 10;
        let state = Arc::new(AppState::new(config));

        let (status, Json(error)) = create_instance(
            State(state.clone()),
            Json(CreateInstanceRequest {
                name: "overshot-prepared".to_string(),
                fork_height: Some(199),
                use_reflinks: None,
                startup_timeout_secs: None,
                disabled_features: None,
            }),
        )
        .await
        .expect_err("unexpected overshoot should fail create");

        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(error.code, "ROLLBACK_FAILED");
        assert!(error.error.contains("node reported height 200"));
        assert!(cleanup_marker.exists());
        assert!(state.instances.read().await.is_empty());
    }

    #[tokio::test]
    async fn create_prepared_request_cleans_up_when_initial_metadata_persist_fails() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let data_root = tempdir.path().join("instances");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");
        let cleanup_marker = tempdir.path().join("deleted");

        let provisioner = tempdir.path().join("prepared-provisioner.sh");
        write_executable(
            &provisioner,
            &format!(
                r#"#!/usr/bin/env bash
set -euo pipefail
if [[ "${{1:-}}" == "create" ]]; then
  for dir in "{data_root}"/*; do
    [[ -d "$dir" ]] || continue
    # Replace the intent metadata file with a directory so the next
    # atomic rename onto instance.json fails.
    rm -f "$dir/instance.json"
    mkdir -p "$dir/instance.json"
  done
  printf '%s\n' '{{"namespace":"shadowfork","service_name":"svc","pod_name":"pod","pvc_name":"pvc","pv_name":"pv","volume_id":"vol-test","availability_zone":"us-east-1f","resource_scope":"scope-a","rpc_host":"svc.shadowfork.svc.cluster.local","base_height":200}}'
  exit 0
elif [[ "${{1:-}}" == "delete" ]]; then
  printf deleted >"{cleanup_marker}"
  exit 0
else
  exit 64
fi
"#,
                data_root = data_root.display(),
                cleanup_marker = cleanup_marker.display(),
            ),
        );

        let fake_cli = tempdir.path().join("dogecoin-cli");
        let remote_dir = tempdir.path().join("remote");
        fs::create_dir_all(&remote_dir).expect("remote dir");
        write_fake_loadblock_cli(&fake_cli, &state_dir, 205, &remote_dir, 200, None);

        let mut config = test_config(data_root);
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.dogecoin_cli_path = fake_cli;
        config.prepared_volume.provisioner = provisioner;
        config.prepared_volume.namespace = "shadowfork".to_string();
        config.prepared_volume.resource_scope = "scope-a".to_string();
        config.prepared_volume.snapshot_id = Some("snap-123".to_string());
        config.prepared_volume.availability_zone = Some("us-east-1f".to_string());
        config.prepared_volume.image = "dogecoin:test".to_string();
        config.prepared_volume.base_height = Some(200);
        config.prepared_volume.max_forward_blocks = 10;
        let state = Arc::new(AppState::new(config));

        let (status, Json(error)) = create_instance(
            State(state.clone()),
            Json(CreateInstanceRequest {
                name: "metadata-persist-fails".to_string(),
                fork_height: Some(200),
                use_reflinks: None,
                startup_timeout_secs: None,
                disabled_features: None,
            }),
        )
        .await
        .expect_err("metadata persist failure should fail create");

        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(error.code, "BOOTSTRAP_FAILED");
        assert!(error
            .error
            .contains("Failed to persist prepared-volume metadata"));
        assert!(cleanup_marker.exists());
        assert!(state.instances.read().await.is_empty());
    }

    #[tokio::test]
    async fn create_higher_prepared_request_cleans_up_when_forward_import_stalls() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");
        let cleanup_marker = tempdir.path().join("deleted");

        let provisioner = tempdir.path().join("prepared-provisioner.sh");
        write_executable(
            &provisioner,
            &format!(
                r#"#!/usr/bin/env bash
set -euo pipefail
if [[ "${{1:-}}" == "create" ]]; then
  printf '%s\n' '{{"namespace":"shadowfork","service_name":"svc","pod_name":"pod","pvc_name":"pvc","pv_name":"pv","volume_id":"vol-test","availability_zone":"us-east-1f","resource_scope":"scope-a","rpc_host":"svc.shadowfork.svc.cluster.local","base_height":200}}'
  exit 0
elif [[ "${{1:-}}" == "delete" ]]; then
  printf deleted >"{cleanup_marker}"
  exit 0
else
  exit 64
fi
"#,
                cleanup_marker = cleanup_marker.display(),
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
        config.prepared_volume.base_height = Some(200);
        config.prepared_volume.max_forward_blocks = 10;
        let (_kubectl, _source_server) = configure_loadblock_forward_test_io(
            &mut config,
            tempdir.path(),
            &state_dir,
            205,
            201,
            201,
            203,
        )
        .await;
        let state = Arc::new(AppState::new(config));

        let (status, Json(error)) = create_instance(
            State(state.clone()),
            Json(CreateInstanceRequest {
                name: "stalled-create-forward".to_string(),
                fork_height: Some(203),
                use_reflinks: None,
                startup_timeout_secs: Some(1),
                disabled_features: None,
            }),
        )
        .await
        .expect_err("stalled forward import should fail create");

        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(error.code, "RPC_TIMEOUT");
        assert!(error
            .error
            .contains("prepared-volume startup forward loadblock"));
        assert!(cleanup_marker.exists());
        assert!(state.instances.read().await.is_empty());
        assert_eq!(
            fs::read_to_string(state_dir.join("shadow-height"))
                .expect("read height")
                .trim(),
            "200"
        );
    }

    #[tokio::test]
    async fn create_higher_prepared_request_rejects_post_import_tip_mismatch() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");
        let cleanup_marker = tempdir.path().join("deleted");

        let provisioner = tempdir.path().join("prepared-provisioner.sh");
        write_executable(
            &provisioner,
            &format!(
                r#"#!/usr/bin/env bash
set -euo pipefail
if [[ "${{1:-}}" == "create" ]]; then
  printf '%s\n' '{{"namespace":"shadowfork","service_name":"svc","pod_name":"pod","pvc_name":"pvc","pv_name":"pv","volume_id":"vol-test","availability_zone":"us-east-1f","resource_scope":"scope-a","rpc_host":"svc.shadowfork.svc.cluster.local","base_height":200}}'
  exit 0
elif [[ "${{1:-}}" == "delete" ]]; then
  printf deleted >"{cleanup_marker}"
  exit 0
else
  exit 64
fi
"#,
                cleanup_marker = cleanup_marker.display(),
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
        config.prepared_volume.base_height = Some(200);
        config.prepared_volume.max_forward_blocks = 10;
        let (_kubectl, _source_server) = configure_loadblock_forward_test_io_with_divergence(
            &mut config,
            tempdir.path(),
            &state_dir,
            205,
            203,
            201..=203,
            Some(203),
        )
        .await;
        let state = Arc::new(AppState::new(config));

        let (status, Json(error)) = create_instance(
            State(state.clone()),
            Json(CreateInstanceRequest {
                name: "tip-mismatch-forward".to_string(),
                fork_height: Some(203),
                use_reflinks: None,
                startup_timeout_secs: None,
                disabled_features: None,
            }),
        )
        .await
        .expect_err("tip hash mismatch should fail create");

        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(error.code, "BOOTSTRAP_FAILED");
        assert!(error.error.contains("tip hash mismatch"));
        assert!(cleanup_marker.exists());
        assert!(state.instances.read().await.is_empty());
        assert_eq!(
            fs::read_to_string(state_dir.join("shadow-height"))
                .expect("read height")
                .trim(),
            "203"
        );
    }

    #[tokio::test]
    async fn create_higher_prepared_request_rejects_stale_blockchaininfo_height() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");
        fs::write(state_dir.join("blockchaininfo-height"), "200").expect("chaininfo height");
        let cleanup_marker = tempdir.path().join("deleted");

        let provisioner = tempdir.path().join("prepared-provisioner.sh");
        write_executable(
            &provisioner,
            &format!(
                r#"#!/usr/bin/env bash
set -euo pipefail
if [[ "${{1:-}}" == "create" ]]; then
  printf '%s\n' '{{"namespace":"shadowfork","service_name":"svc","pod_name":"pod","pvc_name":"pvc","pv_name":"pv","volume_id":"vol-test","availability_zone":"us-east-1f","resource_scope":"scope-a","rpc_host":"svc.shadowfork.svc.cluster.local","base_height":200}}'
  exit 0
elif [[ "${{1:-}}" == "delete" ]]; then
  printf deleted >"{cleanup_marker}"
  exit 0
else
  exit 64
fi
"#,
                cleanup_marker = cleanup_marker.display(),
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
        config.prepared_volume.base_height = Some(200);
        config.prepared_volume.max_forward_blocks = 10;
        let (_kubectl, _source_server) = configure_loadblock_forward_test_io(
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

        let (status, Json(error)) = create_instance(
            State(state.clone()),
            Json(CreateInstanceRequest {
                name: "stale-chaininfo-forward".to_string(),
                fork_height: Some(203),
                use_reflinks: None,
                startup_timeout_secs: None,
                disabled_features: None,
            }),
        )
        .await
        .expect_err("stale getblockchaininfo height should fail create");

        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(error.code, "BOOTSTRAP_FAILED");
        assert!(error
            .error
            .contains("getblockchaininfo.blocks for prepared-volume startup forward loadblock activation is 200"));
        assert!(cleanup_marker.exists());
        assert!(state.instances.read().await.is_empty());
        assert_eq!(
            fs::read_to_string(state_dir.join("shadow-height"))
                .expect("read height")
                .trim(),
            "203"
        );
    }

    #[tokio::test]
    async fn create_prepared_request_rejects_forward_delta_above_cap_before_provisioning() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");

        let fake_cli = tempdir.path().join("dogecoin-cli");
        let remote_dir = tempdir.path().join("remote");
        fs::create_dir_all(&remote_dir).expect("remote dir");
        write_fake_loadblock_cli(&fake_cli, &state_dir, 205, &remote_dir, 205, None);

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.dogecoin_cli_path = fake_cli;
        config.prepared_volume.base_height = Some(200);
        config.prepared_volume.max_forward_blocks = 2;
        let state = Arc::new(AppState::new(config));

        let (status, Json(error)) = create_instance(
            State(state.clone()),
            Json(CreateInstanceRequest {
                name: "too-far-prepared".to_string(),
                fork_height: Some(205),
                use_reflinks: None,
                startup_timeout_secs: None,
                disabled_features: None,
            }),
        )
        .await
        .expect_err("above-cap forward request should be rejected before provisioning");

        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(error.code, PREPARED_FORWARD_DELTA_TOO_LARGE);
        assert!(error
            .error
            .contains("5 blocks above prepared snapshot base height 200"));
        assert!(state.instances.read().await.is_empty());
    }

    #[tokio::test]
    async fn create_prepared_request_rejects_configured_base_mismatch_before_forward_import() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");
        let cleanup_marker = tempdir.path().join("deleted");

        let provisioner = tempdir.path().join("prepared-provisioner.sh");
        write_executable(
            &provisioner,
            &format!(
                r#"#!/usr/bin/env bash
set -euo pipefail
if [[ "${{1:-}}" == "create" ]]; then
  printf '%s\n' '{{"namespace":"shadowfork","service_name":"svc","pod_name":"pod","pvc_name":"pvc","pv_name":"pv","volume_id":"vol-test","availability_zone":"us-east-1f","resource_scope":"scope-a","rpc_host":"svc.shadowfork.svc.cluster.local","base_height":200}}'
  exit 0
elif [[ "${{1:-}}" == "delete" ]]; then
  printf deleted >"{cleanup_marker}"
  exit 0
else
  exit 64
fi
"#,
                cleanup_marker = cleanup_marker.display(),
            ),
        );
        let fake_cli = tempdir.path().join("dogecoin-cli");
        let remote_dir = tempdir.path().join("remote");
        fs::create_dir_all(&remote_dir).expect("remote dir");
        write_fake_loadblock_cli(&fake_cli, &state_dir, 208, &remote_dir, 208, None);

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.dogecoin_cli_path = fake_cli;
        config.prepared_volume.provisioner = provisioner;
        config.prepared_volume.namespace = "shadowfork".to_string();
        config.prepared_volume.resource_scope = "scope-a".to_string();
        config.prepared_volume.snapshot_id = Some("snap-123".to_string());
        config.prepared_volume.availability_zone = Some("us-east-1f".to_string());
        config.prepared_volume.image = "dogecoin:test".to_string();
        config.prepared_volume.base_height = Some(205);
        config.prepared_volume.max_forward_blocks = 5;
        let (_kubectl, _source_server) = configure_loadblock_forward_test_io(
            &mut config,
            tempdir.path(),
            &state_dir,
            208,
            208,
            206,
            208,
        )
        .await;
        let state = Arc::new(AppState::new(config));

        let (status, Json(error)) = create_instance(
            State(state.clone()),
            Json(CreateInstanceRequest {
                name: "provisioned-base-too-far".to_string(),
                fork_height: Some(208),
                use_reflinks: None,
                startup_timeout_secs: None,
                disabled_features: None,
            }),
        )
        .await
        .expect_err("setup should reject when configured base does not match snapshot metadata");

        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(error.code, "PREPARED_BASE_HEIGHT_MISMATCH");
        assert!(error
            .error
            .contains("did not match configured PREPARED_VOLUME_BASE_HEIGHT=205"));
        assert!(cleanup_marker.exists());
        assert!(state.instances.read().await.is_empty());
    }

    #[tokio::test]
    async fn recovered_higher_prepared_request_resumes_forward_import_from_base() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.prepared_volume.base_height = Some(200);
        config.prepared_volume.max_forward_blocks = 10;
        let (_kubectl, _source_server) = configure_loadblock_forward_test_io(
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

        let id = Uuid::new_v4();
        let mut instance = test_instance(
            id,
            "recovered-forward",
            state.config.data_root.join(id.to_string()),
            SystemTime::now(),
        );
        instance.backend = InstanceBackend::PreparedVolume;
        instance.requested_fork_height = Some(203);
        instance.fork_height = 200;
        instance.status = InstanceStatus::Starting;
        instance.rpc_host = Some("svc.shadowfork.svc.cluster.local".to_string());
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
        state.instances.write().await.insert(id, instance);

        resume_prepared_forward_import(state.clone(), id, 203).await;

        let instance = state
            .instances
            .read()
            .await
            .get(&id)
            .cloned()
            .expect("instance");
        assert_eq!(instance.status, InstanceStatus::Running);
        assert_eq!(instance.fork_height, 203);
        assert_eq!(
            fs::read_to_string(state_dir.join("shadow-height"))
                .expect("read height")
                .trim(),
            "203"
        );

        let metadata =
            fs::read_to_string(instance.datadir.join("instance.json")).expect("persisted metadata");
        let metadata: InstanceMetadata = serde_json::from_str(&metadata).expect("metadata json");
        assert_eq!(metadata.status, InstanceStatus::Running);
        assert_eq!(metadata.fork_height, 203);
    }

    #[tokio::test]
    async fn recovered_higher_prepared_request_rejects_post_import_tip_mismatch() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.prepared_volume.base_height = Some(200);
        config.prepared_volume.max_forward_blocks = 10;
        let (_kubectl, _source_server) = configure_loadblock_forward_test_io_with_divergence(
            &mut config,
            tempdir.path(),
            &state_dir,
            205,
            203,
            201..=203,
            Some(203),
        )
        .await;
        let state = Arc::new(AppState::new(config));

        let id = Uuid::new_v4();
        let instance = recovered_prepared_instance(
            id,
            "recovered-tip-mismatch",
            state.config.data_root.join(id.to_string()),
            200,
            203,
            InstanceStatus::Starting,
        );
        state.instances.write().await.insert(id, instance);

        resume_prepared_forward_import(state.clone(), id, 203).await;

        let instance = state
            .instances
            .read()
            .await
            .get(&id)
            .cloned()
            .expect("instance");
        assert_eq!(instance.status, InstanceStatus::Failed);
        assert_eq!(instance.fork_height, 200);
        assert_eq!(
            fs::read_to_string(state_dir.join("shadow-height"))
                .expect("read height")
                .trim(),
            "203"
        );

        let metadata =
            fs::read_to_string(instance.datadir.join("instance.json")).expect("persisted metadata");
        let metadata: InstanceMetadata = serde_json::from_str(&metadata).expect("metadata json");
        assert_eq!(metadata.status, InstanceStatus::Failed);
        assert_eq!(metadata.fork_height, 200);
    }

    #[tokio::test]
    async fn recovered_forward_import_fails_closed_when_source_is_behind() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.prepared_volume.base_height = Some(200);
        config.prepared_volume.max_forward_blocks = 10;
        let (_kubectl, _source_server) = configure_loadblock_forward_test_io(
            &mut config,
            tempdir.path(),
            &state_dir,
            199,
            203,
            201,
            203,
        )
        .await;
        let state = Arc::new(AppState::new(config));

        let id = Uuid::new_v4();
        let instance = recovered_prepared_instance(
            id,
            "source-behind-forward",
            state.config.data_root.join(id.to_string()),
            200,
            203,
            InstanceStatus::Starting,
        );
        state.instances.write().await.insert(id, instance);

        resume_prepared_forward_import(state.clone(), id, 203).await;

        let instance = state
            .instances
            .read()
            .await
            .get(&id)
            .cloned()
            .expect("instance");
        assert_eq!(instance.status, InstanceStatus::Failed);
        assert_eq!(instance.fork_height, 200);
        assert_eq!(
            fs::read_to_string(state_dir.join("shadow-height"))
                .expect("read height")
                .trim(),
            "200"
        );

        let metadata =
            fs::read_to_string(instance.datadir.join("instance.json")).expect("persisted metadata");
        let metadata: InstanceMetadata = serde_json::from_str(&metadata).expect("metadata json");
        assert_eq!(metadata.status, InstanceStatus::Failed);
        assert_eq!(metadata.fork_height, 200);
    }

    #[tokio::test]
    async fn recovered_forward_import_marks_running_when_already_at_requested_height() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        let remote_dir = tempdir.path().join("remote");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::create_dir_all(&remote_dir).expect("remote dir");
        fs::write(state_dir.join("shadow-height"), "203").expect("height");

        let fake_cli = tempdir.path().join("dogecoin-cli");
        write_fake_loadblock_cli(&fake_cli, &state_dir, 205, &remote_dir, 203, None);

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.dogecoin_cli_path = fake_cli;
        config.prepared_volume.base_height = Some(200);
        config.prepared_volume.max_forward_blocks = 10;
        let state = Arc::new(AppState::new(config));

        let id = Uuid::new_v4();
        let instance = recovered_prepared_instance(
            id,
            "already-forwarded",
            state.config.data_root.join(id.to_string()),
            200,
            203,
            InstanceStatus::Starting,
        );
        state.instances.write().await.insert(id, instance);

        resume_prepared_forward_import(state.clone(), id, 203).await;

        let instance = state
            .instances
            .read()
            .await
            .get(&id)
            .cloned()
            .expect("instance");
        assert_eq!(instance.status, InstanceStatus::Running);
        assert_eq!(instance.fork_height, 203);
        assert!(!remote_dir.join("shadowfork-forward.dat").exists());

        let metadata =
            fs::read_to_string(instance.datadir.join("instance.json")).expect("persisted metadata");
        let metadata: InstanceMetadata = serde_json::from_str(&metadata).expect("metadata json");
        assert_eq!(metadata.status, InstanceStatus::Running);
        assert_eq!(metadata.fork_height, 203);
    }

    #[tokio::test]
    async fn recovered_forward_import_fast_path_rejects_tip_mismatch() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        let remote_dir = tempdir.path().join("remote");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::create_dir_all(&remote_dir).expect("remote dir");
        fs::write(state_dir.join("shadow-height"), "203").expect("height");

        let fake_cli = tempdir.path().join("dogecoin-cli");
        write_fake_loadblock_cli(&fake_cli, &state_dir, 205, &remote_dir, 203, Some(203));

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.dogecoin_cli_path = fake_cli;
        config.prepared_volume.base_height = Some(200);
        config.prepared_volume.max_forward_blocks = 10;
        let state = Arc::new(AppState::new(config));

        let id = Uuid::new_v4();
        let instance = recovered_prepared_instance(
            id,
            "already-forwarded-mismatch",
            state.config.data_root.join(id.to_string()),
            200,
            203,
            InstanceStatus::Starting,
        );
        state.instances.write().await.insert(id, instance);

        resume_prepared_forward_import(state.clone(), id, 203).await;

        let instance = state
            .instances
            .read()
            .await
            .get(&id)
            .cloned()
            .expect("instance");
        assert_eq!(instance.status, InstanceStatus::Failed);
        assert_eq!(instance.fork_height, 200);
        assert!(!remote_dir.join("shadowfork-forward.dat").exists());

        let metadata =
            fs::read_to_string(instance.datadir.join("instance.json")).expect("persisted metadata");
        let metadata: InstanceMetadata = serde_json::from_str(&metadata).expect("metadata json");
        assert_eq!(metadata.status, InstanceStatus::Failed);
        assert_eq!(metadata.fork_height, 200);
    }

    #[tokio::test]
    async fn recovered_forward_import_fast_path_rejects_stale_blockchaininfo_height() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        let remote_dir = tempdir.path().join("remote");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::create_dir_all(&remote_dir).expect("remote dir");
        fs::write(state_dir.join("shadow-height"), "203").expect("height");
        fs::write(state_dir.join("blockchaininfo-height"), "200").expect("chaininfo height");

        let fake_cli = tempdir.path().join("dogecoin-cli");
        write_fake_loadblock_cli(&fake_cli, &state_dir, 205, &remote_dir, 203, None);

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.dogecoin_cli_path = fake_cli;
        config.prepared_volume.base_height = Some(200);
        config.prepared_volume.max_forward_blocks = 10;
        let state = Arc::new(AppState::new(config));

        let id = Uuid::new_v4();
        let instance = recovered_prepared_instance(
            id,
            "already-forwarded-stale-chaininfo",
            state.config.data_root.join(id.to_string()),
            200,
            203,
            InstanceStatus::Starting,
        );
        state.instances.write().await.insert(id, instance);

        resume_prepared_forward_import(state.clone(), id, 203).await;

        let instance = state
            .instances
            .read()
            .await
            .get(&id)
            .cloned()
            .expect("instance");
        assert_eq!(instance.status, InstanceStatus::Failed);
        assert_eq!(instance.fork_height, 200);
        assert!(!remote_dir.join("shadowfork-forward.dat").exists());

        let metadata =
            fs::read_to_string(instance.datadir.join("instance.json")).expect("persisted metadata");
        let metadata: InstanceMetadata = serde_json::from_str(&metadata).expect("metadata json");
        assert_eq!(metadata.status, InstanceStatus::Failed);
        assert_eq!(metadata.fork_height, 200);
    }

    #[tokio::test]
    async fn recovered_forward_import_fails_closed_when_import_stalls_below_request() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance_backend = InstanceBackend::PreparedVolume;
        config.prepared_volume.base_height = Some(200);
        config.prepared_volume.max_forward_blocks = 10;
        let (_kubectl, _source_server) = configure_loadblock_forward_test_io(
            &mut config,
            tempdir.path(),
            &state_dir,
            203,
            201,
            201,
            203,
        )
        .await;
        let state = Arc::new(AppState::new(config));

        let id = Uuid::new_v4();
        let mut instance = test_instance(
            id,
            "stalled-forward",
            state.config.data_root.join(id.to_string()),
            SystemTime::now(),
        );
        instance.backend = InstanceBackend::PreparedVolume;
        instance.requested_fork_height = Some(203);
        instance.fork_height = 200;
        instance.status = InstanceStatus::Starting;
        instance.rpc_host = Some("svc.shadowfork.svc.cluster.local".to_string());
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
        state.instances.write().await.insert(id, instance.clone());

        resume_prepared_forward_import(state.clone(), id, 203).await;

        let instance = state
            .instances
            .read()
            .await
            .get(&id)
            .cloned()
            .expect("instance");
        assert_eq!(instance.status, InstanceStatus::Failed);
        assert_eq!(instance.fork_height, 200);
        assert_eq!(
            fs::read_to_string(state_dir.join("shadow-height"))
                .expect("read height")
                .trim(),
            "201"
        );

        let metadata =
            fs::read_to_string(instance.datadir.join("instance.json")).expect("persisted metadata");
        let metadata: InstanceMetadata = serde_json::from_str(&metadata).expect("metadata json");
        assert_eq!(metadata.status, InstanceStatus::Failed);
        assert_eq!(metadata.fork_height, 200);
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
            instance_startup_timeout_secs: default_instance_startup_timeout_secs(),
            warm_pool_size: default_warm_pool_size(),
            stale_instance_warning_age_secs: default_stale_instance_warning_age_secs(),
            gc_default_min_age_secs: default_gc_default_min_age_secs(),
            gc_default_limit: default_gc_default_limit(),
            recovery_auto_cleanup_stale: default_recovery_auto_cleanup_stale(),
            api_key: None,
            allow_unauthenticated: true,
            rpc_proxy: RpcProxyPolicy::default(),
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
                health_degraded: false,
                runtime_actual_height: None,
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
                health_degraded: false,
                runtime_actual_height: None,
                created_at: SystemTime::UNIX_EPOCH,
                status: InstanceStatus::Running,
            },
        );

        assert!(!visible_name_exists(&instances, "__warm-candidate", None));
        assert!(visible_name_exists(&instances, "claimed", None));
        assert!(!visible_name_exists(&instances, "claimed", Some(live_id)));
    }

    #[test]
    fn fork_features_default_matches_fork_release_gate() {
        let features = ForkFeatures::default();
        assert!(
            features.use_snapshot,
            "v3 snapshot is on by default, with or without a fork height"
        );
        assert!(features.source_flush);
        assert!(features.defer_chainstate_flush);
        assert!(features.fast_block_index_candidates);
        assert!(features.instant_mining);
        assert!(features.suppress_ibd_logs);
        assert!(features.skip_versionbits_warnings);
        assert!(features.startup_cut);

        let deprecated = ForkFeatures::from_disabled(&["skip_rewind".to_string()])
            .expect("skip_rewind stays accepted");
        assert_eq!(deprecated, ForkFeatures::default());
        assert!(!deprecated.has_disabled_features());
    }

    #[test]
    fn generate_config_writes_current_shadow_fork_flags() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let config = test_config(tempdir.path().to_path_buf());
        let datadir = tempdir.path().join("instance");
        fs::create_dir_all(&datadir).expect("datadir");
        let mut instance =
            test_instance(Uuid::new_v4(), "conf", datadir.clone(), SystemTime::now());
        instance.fork_height = 150;

        generate_config(&mut instance, &config, ForkFeatures::default()).expect("config");
        let conf = fs::read_to_string(datadir.join("dogecoin.conf")).expect("conf");
        assert_eq!(conf.lines().next(), Some(CONF_SCHEMA_V2_MARKER));
        assert!(conf.lines().any(|line| line == "shadowfork=1"));
        assert!(conf.lines().any(|line| line == "shadowforkheight=150"));
        assert!(conf.lines().any(|line| line == "shadowforkusesnapshot=1"));
        assert!(!conf.contains("skiprewind"));
        assert_eq!(
            parse_conf_value(&conf, "shadowforkheight").as_deref(),
            Some("150")
        );
        assert!(legacy_conf_refusal(&datadir).is_none());
        assert!(!datadir.join("dogecoin.conf.tmp").exists());

        // Height 0 = fork at the loaded tip: no height line. Rewrites replace the file.
        instance.fork_height = 0;
        generate_config(&mut instance, &config, ForkFeatures::default()).expect("config");
        let conf = fs::read_to_string(datadir.join("dogecoin.conf")).expect("conf");
        assert!(conf.lines().any(|line| line == "shadowfork=1"));
        assert!(!conf.contains("shadowforkheight"));
        assert!(conf.lines().any(|line| line == "shadowforkusesnapshot=1"));
        assert!(legacy_conf_refusal(&datadir).is_none());

        // disabled_features: ["snapshot"] turns it off, with or without a height.
        let no_snapshot = ForkFeatures::from_disabled(&["snapshot".to_string()]).expect("features");
        for height in [0, 150] {
            instance.fork_height = height;
            generate_config(&mut instance, &config, no_snapshot).expect("config");
            let conf = fs::read_to_string(datadir.join("dogecoin.conf")).expect("conf");
            assert!(conf.lines().any(|line| line == "shadowforkusesnapshot=0"));
        }
    }

    #[test]
    fn legacy_conf_refusal_fails_closed() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let dir = tempdir.path();

        let missing = legacy_conf_refusal(dir).expect("missing conf is refused");
        assert!(missing.contains("no dogecoin.conf"), "{}", missing);

        fs::write(
            dir.join("dogecoin.conf"),
            "# Shadow fork configuration (auto-generated)\nshadowfork=200\nshadowforkskiprewind=1\n",
        )
        .expect("write legacy conf");
        let legacy = legacy_conf_refusal(dir).expect("legacy conf is refused");
        assert!(legacy.contains("older shadow-orchestrator"), "{}", legacy);
        assert!(legacy.contains("recreate"), "{}", legacy);

        fs::remove_file(dir.join("dogecoin.conf")).expect("remove");
        fs::create_dir(dir.join("dogecoin.conf")).expect("unreadable conf");
        let unreadable = legacy_conf_refusal(dir).expect("unreadable conf is refused");
        assert!(unreadable.contains("cannot read"), "{}", unreadable);
    }

    #[test]
    fn dogecoind_capability_parser_requires_both_tokens() {
        let both = "Dogecoin Core Daemon version v1.14.99\nShadow fork capabilities: shadowfork-flags-v2 shadowfork-cut-v1\n";
        assert!(missing_dogecoind_capabilities(both).is_empty());
        let extra = "Shadow fork capabilities: shadowfork-cut-v1 future-thing shadowfork-flags-v2";
        assert!(missing_dogecoind_capabilities(extra).is_empty());
        assert_eq!(
            missing_dogecoind_capabilities("Shadow fork capabilities: shadowfork-flags-v2\n"),
            vec!["shadowfork-cut-v1"]
        );
        assert_eq!(
            missing_dogecoind_capabilities("Dogecoin Core Daemon version v1.14.9\n"),
            vec!["shadowfork-flags-v2", "shadowfork-cut-v1"]
        );
        // A token must be a whole word on the capabilities line.
        assert_eq!(
            missing_dogecoind_capabilities(
                "Shadow fork capabilities: shadowfork-flags-v2 shadowfork-cut-v10"
            ),
            vec!["shadowfork-cut-v1"]
        );
    }

    #[test]
    fn ensure_dogecoind_capabilities_runs_the_binary() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let good = tempdir.path().join("good-dogecoind");
        write_executable(
            &good,
            "#!/bin/sh\necho 'Shadow fork capabilities: shadowfork-flags-v2 shadowfork-cut-v1'\n",
        );
        ensure_dogecoind_capabilities(&good).expect("compatible binary");

        let old = tempdir.path().join("old-dogecoind");
        write_executable(
            &old,
            "#!/bin/sh\necho 'Shadow fork capabilities: shadowfork-flags-v2'\n",
        );
        let err = ensure_dogecoind_capabilities(&old).expect_err("old binary refused");
        assert!(err.to_string().contains("shadowfork-cut-v1"), "{}", err);

        let absent = tempdir.path().join("absent-dogecoind");
        assert!(ensure_dogecoind_capabilities(&absent).is_err());
    }

    #[test]
    fn dogecoind_capabilities_report_snapshot_v3() {
        let text =
            |caps: &str| format!("Dogecoin Core Daemon\nShadow fork capabilities: {}\n", caps);
        let advertised = text("shadowfork-flags-v2 shadowfork-cut-v1 shadowfork-snapshot-v3");
        assert!(advertised_dogecoind_capabilities(&advertised).contains(&SNAPSHOT_CAPABILITY));
        for other in [
            "shadowfork-flags-v2 shadowfork-cut-v1",
            "shadowfork-flags-v2 shadowfork-cut-v1 shadowfork-snapshot-v30",
            "shadowfork-flags-v2 shadowfork-cut-v1 shadowfork-snapshot-v2",
        ] {
            assert!(
                !advertised_dogecoind_capabilities(&text(other)).contains(&SNAPSHOT_CAPABILITY),
                "{}",
                other
            );
        }
    }

    /// Replace a fake dogecoind at the same path, as an upgrade or downgrade in
    /// place would: the next check sees the new binary (no stale cache).
    #[test]
    fn dogecoind_capabilities_follow_binary_replaced_in_place() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let path = tempdir.path().join("dogecoind");
        let install = |caps: &str| {
            let staged = tempdir.path().join("dogecoind.new");
            write_executable(
                &staged,
                &format!("#!/bin/sh\necho 'Shadow fork capabilities: {}'\n", caps),
            );
            fs::rename(&staged, &path).expect("install");
        };
        let v3 = "shadowfork-flags-v2 shadowfork-cut-v1 shadowfork-snapshot-v3";
        let v2 = "shadowfork-flags-v2 shadowfork-cut-v1";

        install(v2);
        assert!(
            !ensure_dogecoind_capabilities(&path)
                .expect("caps")
                .snapshot_v3
        );
        install(v3);
        assert!(
            ensure_dogecoind_capabilities(&path)
                .expect("caps")
                .snapshot_v3
        );
        install(v2);
        assert!(
            !ensure_dogecoind_capabilities(&path)
                .expect("caps")
                .snapshot_v3
        );
        install("shadowfork-flags-v2");
        assert!(ensure_dogecoind_capabilities(&path).is_err());
    }

    #[test]
    fn snapshot_spawn_args_follow_binary_capability() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let mut config = test_config(tempdir.path().join("instances"));
        config.source_datadir = tempdir.path().join("source").join("testnet3");
        config.network = "test".to_string();

        assert_eq!(
            snapshot_spawn_args(&config, DogecoindCapabilities { snapshot_v3: false }),
            vec!["-shadowforkusesnapshot=0".to_string()]
        );
        assert_eq!(
            snapshot_spawn_args(&config, DogecoindCapabilities { snapshot_v3: true }),
            vec![format!(
                "-shadowforksnapshotroot={}",
                tempdir
                    .path()
                    .join("source")
                    .join("shadow-snapshots")
                    .display()
            )]
        );
        config.network = "bogus".to_string();
        assert!(
            snapshot_spawn_args(&config, DogecoindCapabilities { snapshot_v3: true }).is_empty()
        );
    }

    #[test]
    fn source_snapshot_root_mirrors_dogecoind_resolution() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let top = tempdir.path().join("top");
        let base = top.join("dogecoin-data");
        fs::create_dir_all(base.join("testnet3")).expect("dirs");

        // Nothing exists yet: <base>/shadow-snapshots.
        assert_eq!(
            source_snapshot_root(&base.join("testnet3"), "test"),
            Some(base.join("shadow-snapshots"))
        );
        assert_eq!(
            source_snapshot_root(&base.join("regtest"), "regtest"),
            Some(base.join("shadow-snapshots"))
        );
        assert_eq!(
            source_snapshot_root(&base, "main"),
            Some(base.join("shadow-snapshots"))
        );
        // Only the parent has one: shared by sibling datadirs.
        fs::create_dir_all(top.join("shadow-snapshots")).expect("parent root");
        assert_eq!(
            source_snapshot_root(&base.join("testnet3"), "test"),
            Some(top.join("shadow-snapshots"))
        );
        // The base datadir's own root wins.
        fs::create_dir_all(base.join("shadow-snapshots")).expect("base root");
        assert_eq!(
            source_snapshot_root(&base.join("testnet3"), "test"),
            Some(base.join("shadow-snapshots"))
        );
        assert_eq!(source_snapshot_root(&base, "bogus"), None);
    }

    #[test]
    fn snapshot_file_status_checks_the_header_only() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let path = tempdir.path().join("blockindex.dat");
        assert_eq!(snapshot_file_status(&path), SnapshotFileStatus::Missing);

        let header = |version: u32| {
            let mut bytes = b"sfblkidx".to_vec();
            bytes.extend_from_slice(&version.to_le_bytes());
            bytes.extend_from_slice(&[0u8; 64]);
            bytes
        };
        fs::write(&path, header(3)).expect("write");
        assert_eq!(snapshot_file_status(&path), SnapshotFileStatus::Compatible);
        fs::write(&path, header(2)).expect("write");
        assert_eq!(
            snapshot_file_status(&path),
            SnapshotFileStatus::WrongFormat(Some(2))
        );
        fs::write(&path, b"sfblk").expect("write");
        assert_eq!(
            snapshot_file_status(&path),
            SnapshotFileStatus::WrongFormat(None)
        );
        fs::write(&path, b"not a snapshot at all").expect("write");
        assert_eq!(
            snapshot_file_status(&path),
            SnapshotFileStatus::WrongFormat(None)
        );
    }

    #[test]
    fn build_snapshot_args_accept_only_conf() {
        let args = |list: &[&str]| list.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert_eq!(parse_build_snapshot_args(&[]), Ok(None));
        assert_eq!(
            parse_build_snapshot_args(&args(&["--conf", "/config/dogecoin.conf"])),
            Ok(Some(PathBuf::from("/config/dogecoin.conf")))
        );
        for bad in [
            &["--conf"][..],
            &["--conf", ""],
            &["--conf", "/a", "--conf", "/b"],
            &["-datadir=/elsewhere"],
            &["-buildshadowforksnapshot=0"],
            &["-nobuildshadowforksnapshot"],
            &["--shadowforksnapshotroot=/x"],
            &["-daemon=1"],
            &["--", "-testnet=0"],
        ] {
            assert!(parse_build_snapshot_args(&args(bad)).is_err(), "{:?}", bad);
        }
    }

    #[test]
    fn build_snapshot_argv_pins_network_and_mode() {
        let base = FsPath::new("/data");
        let root = FsPath::new("/data/shadow-snapshots");
        let argv = build_snapshot_argv(base, "test", root, Some(FsPath::new("/config/d.conf")));
        assert_eq!(argv[0], "-datadir=/data");
        assert_eq!(argv[1], "-conf=/config/d.conf");
        for expected in [
            "-shadowfork=0",
            "-testnet=1",
            "-regtest=0",
            "-txindex=1",
            "-daemon=0",
            "-server=0",
            "-listen=0",
            "-shadowforksnapshotroot=/data/shadow-snapshots",
            "-buildshadowforksnapshot=1",
        ] {
            assert!(
                argv.iter().any(|arg| arg == expected),
                "{} in {:?}",
                expected,
                argv
            );
        }
        let main = build_snapshot_argv(base, "main", root, None);
        assert!(main.iter().any(|arg| arg == "-testnet=0"));
        assert!(main.iter().any(|arg| arg == "-regtest=0"));
        assert!(!main.iter().any(|arg| arg.starts_with("-conf=")));
        let regtest = build_snapshot_argv(base, "regtest", root, None);
        assert!(regtest.iter().any(|arg| arg == "-testnet=0"));
        assert!(regtest.iter().any(|arg| arg == "-regtest=1"));
    }

    /// Fake dogecoind for build_source_snapshot: `-version` prints $CAPS; a build
    /// run does what $MODE says.
    #[test]
    fn build_source_snapshot_checks_exit_identity_and_format() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let base = tempdir.path().join("base");
        fs::create_dir_all(base.join("regtest")).expect("source");
        let fake = tempdir.path().join("dogecoind");
        let mode_file = tempdir.path().join("mode");
        let caps_file = tempdir.path().join("caps");
        write_executable(
            &fake,
            &format!(
                r#"#!/bin/sh
if [ "$1" = "-version" ]; then echo "Shadow fork capabilities: $(cat {caps})"; exit 0; fi
root=""
for arg in "$@"; do case "$arg" in -shadowforksnapshotroot=*) root="${{arg#*=}}";; esac; done
out="$root/regtest/blockindex.dat"
case "$(cat {mode})" in
  v3) mkdir -p "$root/regtest"; printf 'sfblkidx\003\000\000\000' > "$out.tmp"; mv "$out.tmp" "$out";;
  v2) mkdir -p "$root/regtest"; printf 'sfblkidx\002\000\000\000' > "$out.tmp"; mv "$out.tmp" "$out";;
  noop) ;;
  locked) echo "Error: Cannot obtain a lock on data directory $root. Dogecoin Core is probably already running."; exit 1;;
  denied) echo "Error: Permission denied"; exit 1;;
esac
"#,
                caps = caps_file.display(),
                mode = mode_file.display()
            ),
        );
        let set = |caps: &str, mode: &str| {
            fs::write(&caps_file, caps).expect("caps");
            fs::write(&mode_file, mode).expect("mode");
        };
        let v3_caps = "shadowfork-flags-v2 shadowfork-cut-v1 shadowfork-snapshot-v3";
        let source = base.join("regtest");
        let build = || build_source_snapshot(&fake, &source, "regtest", None);

        set("shadowfork-flags-v2 shadowfork-cut-v1", "v3");
        let err = build().expect_err("binary without v3 refused");
        assert!(err.to_string().contains(SNAPSHOT_CAPABILITY), "{}", err);

        set(v3_caps, "locked");
        let err = build().expect_err("running source refused");
        assert!(err.to_string().contains("never stops it"), "{}", err);

        set(v3_caps, "denied");
        let err = build().expect_err("other failure");
        assert!(err.to_string().contains("Permission denied"), "{}", err);
        assert!(!err.to_string().contains("never stops it"), "{}", err);

        set(v3_caps, "v3");
        let path = build().expect("first build");
        assert_eq!(path, base.join("shadow-snapshots/regtest/blockindex.dat"));
        // A rebuild replaces the file; an exit without a new file is an error even
        // though a valid v3 file is already there.
        build().expect("rebuild");
        set(v3_caps, "noop");
        let err = build().expect_err("existing file is not a fresh build");
        assert!(err.to_string().contains("not replaced"), "{}", err);
        set(v3_caps, "v2");
        let err = build().expect_err("wrong format");
        assert!(err.to_string().contains("not a format 3"), "{}", err);

        let err = build_source_snapshot(&fake, &source, "bogus", None).expect_err("network");
        assert!(err.to_string().contains("NETWORK"), "{}", err);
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

    /// Stops every dogecoind this test started (source node and instances),
    /// even when an assertion fails.
    struct E2eProcessGuard {
        data_roots: Vec<PathBuf>,
        source: Option<std::process::Child>,
    }

    impl Drop for E2eProcessGuard {
        fn drop(&mut self) {
            if let Some(child) = self.source.as_mut() {
                let _ = child.kill();
                let _ = child.wait();
            }
            let entries = self
                .data_roots
                .iter()
                .filter_map(|root| fs::read_dir(root).ok())
                .flat_map(|entries| entries.flatten());
            for entry in entries {
                let pid_file = entry.path().join("shadowfork").join("dogecoind.pid");
                if let Some(pid) = fs::read_to_string(&pid_file)
                    .ok()
                    .and_then(|raw| raw.trim().parse::<i32>().ok())
                {
                    let pid = nix::unistd::Pid::from_raw(pid);
                    let _ = signal::kill(pid, Signal::SIGTERM);
                    for _ in 0..100 {
                        if signal::kill(pid, None).is_err() {
                            break;
                        }
                        std::thread::sleep(Duration::from_millis(100));
                    }
                }
            }
        }
    }

    fn e2e_source_cli(cli: &FsPath, port: u16, args: &[&str]) -> Option<String> {
        let output = std::process::Command::new(cli)
            .arg("-regtest")
            .arg(format!("-rpcport={}", port))
            .arg("-rpcuser=e2e")
            .arg("-rpcpassword=e2e")
            .args(args)
            .output()
            .ok()?;
        output
            .status
            .success()
            .then(|| String::from_utf8_lossy(&output.stdout).trim().to_string())
    }

    async fn e2e_instance_rpc(
        state: &Arc<AppState>,
        id: Uuid,
        method: &str,
        params: &[&str],
    ) -> String {
        let instance = state.instances.read().await[&id].clone();
        call_rpc(&state.config, &instance, method, params)
            .await
            .unwrap_or_else(|e| panic!("{} on {}: {}", method, id, e))
            .trim()
            .to_string()
    }

    async fn e2e_stop_cleanly(state: &Arc<AppState>, id: Uuid) {
        let mut instance = state.instances.read().await[&id].clone();
        stop_instance_process(&state.config, &mut instance)
            .await
            .expect("clean stop");
        let mut instances = state.instances.write().await;
        let inst = instances.get_mut(&id).expect("instance");
        inst.pid = None;
        inst.status = InstanceStatus::Stopped;
    }

    /// Local-copy backend against a real dogecoind built from DogeOS69/dogecoin
    /// feat/shadow (--enable-shadowfork), on a regtest source chain (test-only:
    /// production config accepts only test/main). Run with
    /// `SHADOW_E2E_DOGECOIND=/path/to/src/dogecoind cargo test -- --ignored local_copy_real_binary`.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs SHADOW_E2E_DOGECOIND pointing at a feat/shadow dogecoind"]
    async fn local_copy_real_binary_e2e() {
        let dogecoind =
            PathBuf::from(std::env::var("SHADOW_E2E_DOGECOIND").expect("set SHADOW_E2E_DOGECOIND"));
        let cli = dogecoind.with_file_name("dogecoin-cli");
        assert!(cli.exists(), "dogecoin-cli next to {}", dogecoind.display());
        let tempdir = tempfile::tempdir().expect("tempdir");
        let data_root = tempdir.path().join("instances");
        fs::create_dir_all(&data_root).expect("data root");
        let base_port = 40000 + (std::process::id() % 1000) as u16 * 20;
        // Instances of a second orchestrator state whose dogecoind hides the v3 token.
        let no_v3_root = tempdir.path().join("instances-no-v3");
        fs::create_dir_all(&no_v3_root).expect("no-v3 data root");
        let mut guard = E2eProcessGuard {
            data_roots: vec![data_root.clone(), no_v3_root.clone()],
            source: None,
        };

        // Regtest source chain at height 120.
        let source_dir = tempdir.path().join("source");
        fs::create_dir_all(&source_dir).expect("source dir");
        let source_port = base_port;
        guard.source = Some(
            std::process::Command::new(&dogecoind)
                .arg("-regtest")
                .arg(format!("-datadir={}", source_dir.display()))
                .arg(format!("-rpcport={}", source_port))
                .arg(format!("-port={}", source_port + 1))
                .args([
                    "-rpcuser=e2e",
                    "-rpcpassword=e2e",
                    "-server",
                    "-listen=0",
                    "-txindex=1",
                    "-disablewallet=1",
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .expect("start source dogecoind"),
        );
        let mut ready = false;
        for _ in 0..300 {
            if e2e_source_cli(&cli, source_port, &["getblockcount"]).is_some() {
                ready = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        assert!(ready, "source node RPC");
        e2e_source_cli(
            &cli,
            source_port,
            &[
                "generatetoaddress",
                "120",
                "miEqpvcpEXKQ3vHP4EhvhVktgqkA8t1vMo",
            ],
        )
        .expect("mine source chain");
        let source_hash_100 =
            e2e_source_cli(&cli, source_port, &["getblockhash", "100"]).expect("hash 100");
        let source_tip = e2e_source_cli(&cli, source_port, &["getbestblockhash"]).expect("tip");
        // Source RPC through the orchestrator's own dogecoin-cli path, which
        // passes credentials in a private conf file instead of argv.
        let mut source_config = test_config(data_root.clone());
        source_config.dogecoin_cli_path = cli.clone();
        source_config.testnet_rpc = RpcConfig {
            host: "127.0.0.1".to_string(),
            port: source_port,
            user: "e2e".to_string(),
            password: "e2e".to_string(),
        };
        assert_eq!(
            query_testnet_rpc(&source_config, "getblockcount", &[])
                .await
                .expect("source RPC via conf-file credentials")
                .trim(),
            "120"
        );
        source_config.testnet_rpc.password = "wrong".to_string();
        assert!(query_testnet_rpc(&source_config, "getblockcount", &[])
            .await
            .is_err());
        // The snapshot build refuses while the source node runs, and leaves it running.
        let err = build_source_snapshot(&dogecoind, &source_dir.join("regtest"), "regtest", None)
            .expect_err("build refused while the source runs");
        assert!(err.to_string().contains("never stops it"), "{}", err);
        assert!(e2e_source_cli(&cli, source_port, &["getblockcount"]).is_some());
        e2e_source_cli(&cli, source_port, &["stop"]).expect("stop source");
        guard
            .source
            .as_mut()
            .expect("source")
            .wait()
            .expect("source exit");
        guard.source = None;

        // Build the snapshot with no RPC credentials, from a source started with
        // command-line-only settings, through a conf that tries to select another
        // network: the pinned network selectors win.
        let conflicting_conf = tempdir.path().join("conflicting.conf");
        fs::write(&conflicting_conf, "testnet=1\nregtest=0\ntxindex=0\n").expect("conf");
        let snapshot_path = build_source_snapshot(
            &dogecoind,
            &source_dir.join("regtest"),
            "regtest",
            Some(&conflicting_conf),
        )
        .expect("build snapshot from the stopped source");
        assert_eq!(
            snapshot_path,
            source_dir.join("shadow-snapshots/regtest/blockindex.dat")
        );
        assert_eq!(
            snapshot_file_status(&snapshot_path),
            SnapshotFileStatus::Compatible
        );
        const SNAPSHOT_LOADED: &str = "on the snapshot chain";
        const SNAPSHOT_FALLBACK: &str = "not using the block-index snapshot";
        let instance_log = |root: &FsPath, id: Uuid| {
            fs::read_to_string(
                root.join(id.to_string())
                    .join("shadowfork")
                    .join("debug.log"),
            )
            .expect("instance debug.log")
        };

        let mut config = test_config(data_root.clone());
        config.dogecoind_path = dogecoind.clone();
        config.dogecoin_cli_path = cli.clone();
        config.source_datadir = source_dir.join("regtest");
        config.network = "regtest".to_string();
        config.source_flush_before_copy = false;
        config.port_range = (base_port + 2, base_port + 13);
        config.api_key = Some("e2e-api-key".to_string());
        config.allow_unauthenticated = false;

        // Legacy instance next to the new ones: recovered as Failed, never spawned.
        let legacy_id = Uuid::new_v4();
        let legacy_dir = data_root.join(legacy_id.to_string());
        fs::create_dir_all(&legacy_dir).expect("legacy dir");
        fs::write(
            legacy_dir.join("dogecoin.conf"),
            format!(
                "# Shadow fork configuration (auto-generated)\nshadowfork=100\nrpcport={}\n",
                base_port + 9
            ),
        )
        .expect("legacy conf");

        let state = Arc::new(AppState::new(config.clone()));
        let create = |name: &str, fork_height: Option<u64>| CreateInstanceRequest {
            name: name.to_string(),
            fork_height,
            use_reflinks: None,
            startup_timeout_secs: None,
            disabled_features: None,
        };

        // Explicit height: the startup cut erases source blocks 101..120.
        let explicit = create_instance(
            State(state.clone()),
            Json(create("e2e-explicit", Some(100))),
        )
        .await
        .expect("create at height 100")
        .0
        .instance
        .id;
        assert_eq!(
            e2e_instance_rpc(&state, explicit, "getblockcount", &[]).await,
            "100"
        );
        assert_eq!(
            e2e_instance_rpc(&state, explicit, "getblockhash", &["100"]).await,
            source_hash_100
        );
        // The startup cut (not the invalidateblock fallback) produced height 100:
        // inherited blocks above it are erased, so there is no invalid side tip.
        let tips: serde_json::Value =
            serde_json::from_str(&e2e_instance_rpc(&state, explicit, "getchaintips", &[]).await)
                .expect("chaintips json");
        assert_eq!(tips.as_array().map(Vec::len), Some(1), "{}", tips);
        let explicit_log = data_root
            .join(explicit.to_string())
            .join("shadowfork")
            .join("debug.log");
        let log = fs::read_to_string(&explicit_log).expect("instance debug.log");
        assert!(
            log.contains("shadow fork cut to height 100 applied"),
            "cut not applied by dogecoind"
        );
        // Snapshot on by default, also with a startup cut: the first start loads
        // the index with it, cuts, and reloads with it.
        assert_eq!(log.matches(SNAPSHOT_LOADED).count(), 2, "{}", log);
        assert!(!log.contains(SNAPSHOT_FALLBACK), "{}", log);
        let mined = mine_blocks(
            State(state.clone()),
            Path(explicit),
            Json(MineBlocksRequest {
                count: 3,
                address: None,
            }),
        )
        .await
        .expect("mine 3")
        .0
        .block_hashes;
        assert_eq!(mined.len(), 3);
        assert_eq!(
            e2e_instance_rpc(&state, explicit, "getblockcount", &[]).await,
            "103"
        );

        // Reorg against the real node: re-mine 102..103 as empty blocks.
        let reorg = |request: serde_json::Value| {
            reorg_blocks(
                State(state.clone()),
                Path(explicit),
                Json(serde_json::from_value::<ReorgRequest>(request).unwrap()),
            )
        };
        let reorged = reorg(json!({"to_height": 101, "drop_all": true}))
            .await
            .expect("reorg")
            .0;
        assert_eq!(reorged.remined_blocks.len(), 2);
        for remined in &reorged.remined_blocks {
            let height = remined.height.to_string();
            assert_eq!(
                e2e_instance_rpc(&state, explicit, "getblockhash", &[&height]).await,
                remined.hash
            );
            assert_eq!(remined.tx_count, 1);
        }
        let reorg_tip = reorged.remined_blocks[1].hash.clone();
        assert_ne!(reorg_tip, mined[2]);
        assert_eq!(
            e2e_instance_rpc(&state, explicit, "getbestblockhash", &[]).await,
            reorg_tip
        );
        // Malformed transaction: refused before the chain changes.
        let err = reorg(json!({"to_height": 101, "add_txs": [{"raw_tx": "00"}]}))
            .await
            .expect_err("malformed tx");
        assert_eq!(err.1 .0["error"], "INVALID_TX");
        assert_eq!(
            e2e_instance_rpc(&state, explicit, "getbestblockhash", &[]).await,
            reorg_tip
        );
        // Well-formed but spends a missing output: the node rejects the block
        // and the reorg is rolled back to the previous tip.
        let unspendable = format!(
            "{}{}{}{}{}",
            "0100000001",             // version, 1 input
            "11".repeat(32),          // prevout txid (does not exist)
            "0000000000ffffffff",     // vout 0, empty scriptSig, sequence
            "0100000000000000000151", // 1 output: value 0, script OP_TRUE
            "00000000"                // locktime
        );
        let err = reorg(json!({"to_height": 101, "add_txs": [{"raw_tx": unspendable}]}))
            .await
            .expect_err("block with a missing input");
        assert_eq!(err.1 .0["error"], "BLOCK_REJECTED", "{}", err.1 .0);
        let message = err.1 .0["message"].as_str().unwrap();
        assert!(message.ends_with("original chain restored"), "{}", message);
        assert_eq!(
            e2e_instance_rpc(&state, explicit, "getbestblockhash", &[]).await,
            reorg_tip
        );

        // HTTP API with auth, RPC proxy policy and name validation, end to end.
        {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let api = format!("http://{}", listener.local_addr().unwrap());
            let router = build_router(state.clone());
            let server = tokio::spawn(async move {
                axum::serve(listener, router).await.unwrap();
            });
            let client = reqwest::Client::new();
            let (rpc_user, rpc_password) = {
                let instances = state.instances.read().await;
                (
                    instances[&explicit].rpc_user.clone(),
                    instances[&explicit].rpc_password.clone(),
                )
            };
            let proxy = |method: &str, params: serde_json::Value, key: &str| {
                client
                    .post(format!(
                        "{}/v1/shadowforks/{}/rpc?api_key={}",
                        api, explicit, key
                    ))
                    .basic_auth(&rpc_user, Some(&rpc_password))
                    .json(
                        &json!({"jsonrpc": "1.0", "id": "e2e", "method": method, "params": params}),
                    )
                    .send()
            };
            let response = proxy("getblockcount", json!([]), "e2e-api-key")
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                response.json::<serde_json::Value>().await.unwrap()["result"],
                103
            );
            assert_eq!(
                proxy("getblockcount", json!([]), "wrong")
                    .await
                    .unwrap()
                    .status(),
                StatusCode::UNAUTHORIZED
            );
            for method in ["stop", "dumpwallet", "backupwallet", "invalidateblock"] {
                let response = proxy(method, json!(["/tmp/x"]), "e2e-api-key")
                    .await
                    .unwrap();
                assert_eq!(response.status(), StatusCode::NOT_FOUND, "{}", method);
                let body: serde_json::Value = response.json().await.unwrap();
                assert_eq!(body["error"]["code"], -32601, "{}", method);
                assert_eq!(body["id"], "e2e");
            }
            let response = proxy("generatetoaddress", json!([1001, "x"]), "e2e-api-key")
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            // `stop` was refused, so the node still answers.
            assert_eq!(
                e2e_instance_rpc(&state, explicit, "getblockcount", &[]).await,
                "103"
            );
            let response = client
                .post(format!("{}/v1/shadowforks", api))
                .header("X-API-Key", "e2e-api-key")
                .json(&json!({"name": "bad name,}"}))
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            assert_eq!(
                response.json::<serde_json::Value>().await.unwrap()["code"],
                "INVALID_NAME"
            );
            assert_eq!(
                client
                    .get(format!("{}/v1/shadowforks", api))
                    .send()
                    .await
                    .unwrap()
                    .status(),
                StatusCode::UNAUTHORIZED
            );
            server.abort();
        }

        // Auto height: forks at the copied source tip.
        let auto = create_instance(State(state.clone()), Json(create("e2e-auto", None)))
            .await
            .expect("create at the source tip")
            .0
            .instance
            .id;
        assert_eq!(
            e2e_instance_rpc(&state, auto, "getblockcount", &[]).await,
            "120"
        );
        assert_eq!(
            e2e_instance_rpc(&state, auto, "getbestblockhash", &[]).await,
            source_tip
        );
        let auto_loads = instance_log(&data_root, auto)
            .matches(SNAPSHOT_LOADED)
            .count();
        assert!(auto_loads >= 1);
        let auto_mined = mine_blocks(
            State(state.clone()),
            Path(auto),
            Json(MineBlocksRequest {
                count: 2,
                address: None,
            }),
        )
        .await
        .expect("mine 2")
        .0
        .block_hashes;

        // Stop + start through the API keeps mined blocks.
        e2e_stop_cleanly(&state, auto).await;
        let _ = start_instance(State(state.clone()), Path(auto))
            .await
            .expect("start auto");
        assert_eq!(
            e2e_instance_rpc(&state, auto, "getblockcount", &[]).await,
            "122"
        );
        // The restart loaded with the snapshot again (a new log line), and kept
        // the two blocks the fork mined (not on the snapshot chain).
        assert_eq!(
            instance_log(&data_root, auto)
                .matches(SNAPSHOT_LOADED)
                .count(),
            auto_loads + 1
        );
        assert_eq!(
            e2e_instance_rpc(&state, auto, "getbestblockhash", &[]).await,
            auto_mined[1]
        );

        // Orchestrator restart: daemons stopped cleanly, fresh state, recovery,
        // auto-start. Chains, including mined blocks, are kept.
        e2e_stop_cleanly(&state, explicit).await;
        e2e_stop_cleanly(&state, auto).await;
        drop(state);
        let state = Arc::new(AppState::new(config.clone()));
        recover_instances_from_disk(&state).await;
        {
            let instances = state.instances.read().await;
            assert_eq!(instances[&explicit].status, InstanceStatus::Stopped);
            assert_eq!(instances[&auto].status, InstanceStatus::Stopped);
            assert_eq!(instances[&legacy_id].status, InstanceStatus::Failed);
        }
        auto_start_recovered_instances(state.clone()).await;
        {
            let instances = state.instances.read().await;
            assert_eq!(instances[&explicit].status, InstanceStatus::Running);
            assert_eq!(instances[&auto].status, InstanceStatus::Running);
            assert_eq!(instances[&legacy_id].status, InstanceStatus::Failed);
            assert!(instances[&legacy_id].pid.is_none());
        }
        assert_eq!(
            e2e_instance_rpc(&state, explicit, "getblockcount", &[]).await,
            "103"
        );
        assert_eq!(
            e2e_instance_rpc(&state, explicit, "getbestblockhash", &[]).await,
            reorg_tip
        );
        let log = fs::read_to_string(&explicit_log).expect("instance debug.log");
        assert_eq!(log.matches("starting ordinary shadow fork cut").count(), 1);
        // One more snapshot load: the restart's (no new cut).
        assert_eq!(log.matches(SNAPSHOT_LOADED).count(), 3, "{}", log);
        assert!(!log.contains(SNAPSHOT_FALLBACK), "{}", log);
        assert!(log.contains("already applied; keeping the active tip at height 103"));
        assert_eq!(
            e2e_instance_rpc(&state, explicit, "getblockhash", &["100"]).await,
            source_hash_100
        );
        assert_eq!(
            e2e_instance_rpc(&state, auto, "getbestblockhash", &[]).await,
            auto_mined[1]
        );
        let err = start_instance(State(state.clone()), Path(legacy_id))
            .await
            .expect_err("legacy start refused");
        assert_eq!(err.1 .0.code, "LEGACY_INSTANCE");

        // disabled_features: ["snapshot"]: the normal load, same chain.
        let mut opt_out_request = create("e2e-no-snapshot", Some(100));
        opt_out_request.disabled_features = Some(vec!["snapshot".to_string()]);
        let opt_out = create_instance(State(state.clone()), Json(opt_out_request))
            .await
            .expect("create with the snapshot disabled")
            .0
            .instance
            .id;
        assert_eq!(
            e2e_instance_rpc(&state, opt_out, "getblockhash", &["100"]).await,
            source_hash_100
        );
        assert_eq!(
            e2e_instance_rpc(&state, opt_out, "getblockcount", &[]).await,
            "100"
        );
        let log = instance_log(&data_root, opt_out);
        assert!(!log.contains(SNAPSHOT_LOADED), "{}", log);
        assert!(!log.contains(SNAPSHOT_FALLBACK), "{}", log);
        delete_instance(State(state.clone()), Path(opt_out))
            .await
            .expect("delete opt-out");

        // No snapshot file: dogecoind falls back to the normal load, same chain.
        let parked = snapshot_path.with_extension("parked");
        fs::rename(&snapshot_path, &parked).expect("park snapshot");
        let no_file = create_instance(
            State(state.clone()),
            Json(create("e2e-no-snapshot-file", Some(100))),
        )
        .await
        .expect("create without a snapshot file")
        .0
        .instance
        .id;
        fs::rename(&parked, &snapshot_path).expect("restore snapshot");
        assert_eq!(
            e2e_instance_rpc(&state, no_file, "getblockhash", &["100"]).await,
            source_hash_100
        );
        assert_eq!(
            e2e_instance_rpc(&state, no_file, "getblockcount", &[]).await,
            "100"
        );
        let log = instance_log(&data_root, no_file);
        assert!(log.contains(SNAPSHOT_FALLBACK), "{}", log);
        assert!(!log.contains(SNAPSHOT_LOADED), "{}", log);
        delete_instance(State(state.clone()), Path(no_file))
            .await
            .expect("delete no-file instance");

        e2e_stop_cleanly(&state, explicit).await;
        e2e_stop_cleanly(&state, auto).await;

        // A dogecoind without shadowfork-snapshot-v3: started with the snapshot
        // off on the command line, although its conf says shadowforkusesnapshot=1.
        let wrapper = tempdir.path().join("no-v3").join("dogecoind");
        fs::create_dir_all(wrapper.parent().unwrap()).expect("wrapper dir");
        write_executable(
            &wrapper,
            &format!(
                "#!/bin/sh\nif [ \"$1\" = -version ]; then {real} -version | sed 's/ shadowfork-snapshot-v3//'; exit 0; fi\nexec {real} \"$@\"\n",
                real = dogecoind.display()
            ),
        );
        let mut no_v3_config = config.clone();
        no_v3_config.data_root = no_v3_root.clone();
        no_v3_config.dogecoind_path = wrapper;
        no_v3_config.port_range = (base_port + 14, base_port + 19);
        let no_v3_state = Arc::new(AppState::new(no_v3_config));
        let no_v3 = create_instance(
            State(no_v3_state.clone()),
            Json(create("e2e-no-v3", Some(100))),
        )
        .await
        .expect("create with a binary without v3")
        .0
        .instance
        .id;
        assert_eq!(
            e2e_instance_rpc(&no_v3_state, no_v3, "getblockhash", &["100"]).await,
            source_hash_100
        );
        let conf = fs::read_to_string(no_v3_root.join(no_v3.to_string()).join("dogecoin.conf"))
            .expect("conf");
        assert!(conf.lines().any(|line| line == "shadowforkusesnapshot=1"));
        let log = instance_log(&no_v3_root, no_v3);
        assert!(!log.contains(SNAPSHOT_LOADED), "{}", log);
        assert!(!log.contains(SNAPSHOT_FALLBACK), "{}", log);
        e2e_stop_cleanly(&no_v3_state, no_v3).await;
        drop(guard);
    }

    /// Tests for the security hardening: proxy method policy, API auth, name
    /// validation, request bounds, credential handling and lock scope.
    mod security {
        use super::*;
        use tokio::sync::Notify;

        /// Every Dogecoin RPC method dogeos-core (origin/v0.3.0-develop) sends
        /// through the shadow-fork proxy. Removing one from the default list
        /// breaks a dogeos-core service pointed at a shadow fork.
        const DOGEOS_CORE_PROXY_METHODS: &[&str] = &[
            "fundrawtransaction",
            "generatetoaddress",
            "getbestblockhash",
            "getblock",
            "getblockchaininfo",
            "getblockcount",
            "getblockhash",
            "getblockheader",
            "getmempoolentry",
            "getmempoolinfo",
            "getnetworkinfo",
            "getnewaddress",
            "getrawmempool",
            "getrawtransaction",
            "gettxout",
            "importaddress",
            "listreceivedbyaddress",
            "listsinceblock",
            "listunspent",
            "sendrawtransaction",
            "signrawtransaction",
            "validateaddress",
        ];

        const DANGEROUS_METHODS: &[&str] = &[
            "stop",
            "dumpprivkey",
            "dumpwallet",
            "backupwallet",
            "importwallet",
            "importprivkey",
            "importmulti",
            "rescan",
            "encryptwallet",
            "walletpassphrase",
            "walletpassphrasechange",
            "walletlock",
            "addnode",
            "disconnectnode",
            "setban",
            "clearbanned",
            "setnetworkactive",
            "invalidateblock",
            "reconsiderblock",
            "preciousblock",
            "pruneblockchain",
            "submitblock",
            "generate",
            "setgenerate",
            "setmocktime",
            "signmessage",
            "sendtoaddress",
            "sendmany",
            "sendfrom",
            "move",
            "settxfee",
            "keypoolrefill",
            "abandontransaction",
            "prioritisetransaction",
            // Not a 1.14 method; dogeos-core expects "Method not found" and
            // falls back to signrawtransaction.
            "signrawtransactionwithwallet",
            // Case matters: dogecoind dispatch is case-sensitive.
            "Stop",
            "DUMPWALLET",
        ];

        fn default_policy() -> RpcProxyPolicy {
            RpcProxyPolicy::default()
        }

        #[test]
        fn default_proxy_policy_allows_every_dogeos_core_method() {
            let policy = default_policy();
            for method in DOGEOS_CORE_PROXY_METHODS {
                assert!(policy.method_allowed(method), "{} must be allowed", method);
            }
        }

        #[test]
        fn default_proxy_policy_refuses_dangerous_methods() {
            let policy = default_policy();
            for method in DANGEROUS_METHODS {
                assert!(!policy.method_allowed(method), "{} must be refused", method);
                assert_eq!(
                    policy.check(method, &json!([])),
                    Err(RpcProxyDenial::MethodNotAllowed)
                );
            }
        }

        #[test]
        fn degraded_methods_are_a_subset_of_the_default_policy() {
            let degraded = [
                "getbestblockhash",
                "getblock",
                "getblockchaininfo",
                "getblockcount",
                "getblockhash",
                "getchaintips",
                "getconnectioncount",
                "getdifficulty",
                "getmempoolinfo",
                "getmininginfo",
                "getnetworkinfo",
                "getpeerinfo",
                "getrawmempool",
                "getrawtransaction",
                "gettxout",
                "gettxoutsetinfo",
                "validateaddress",
                "decoderawtransaction",
                "decodescript",
            ];
            for method in degraded {
                assert!(rpc_method_allowed_while_degraded(method), "{}", method);
                assert!(DEFAULT_RPC_PROXY_METHODS.contains(&method), "{}", method);
            }
        }

        #[test]
        fn extra_and_allow_all_policies() {
            let extra = RpcProxyPolicy {
                allow_all_methods: false,
                extra_methods: parse_rpc_method_list(" invalidateblock, reconsiderblock ,,")
                    .unwrap(),
            };
            assert!(extra.method_allowed("invalidateblock"));
            assert!(extra.method_allowed("reconsiderblock"));
            assert!(!extra.method_allowed("dumpwallet"));
            // Parameter bounds still apply with extras.
            assert!(matches!(
                extra.check("generatetoaddress", &json!([1001, "addr"])),
                Err(RpcProxyDenial::InvalidParams(_))
            ));

            let all = RpcProxyPolicy {
                allow_all_methods: true,
                extra_methods: BTreeSet::new(),
            };
            assert_eq!(all.check("dumpwallet", &json!(["/tmp/x"])), Ok(()));
            assert_eq!(all.check("generatetoaddress", &json!([5000, "a"])), Ok(()));
            assert_eq!(all.check("importaddress", &json!(["a"])), Ok(()));

            assert!(parse_rpc_method_list("Stop").is_err());
            assert!(parse_rpc_method_list("stop;rm").is_err());
            assert!(parse_rpc_method_list("").unwrap().is_empty());
        }

        #[test]
        fn proxy_parameter_bounds() {
            let policy = default_policy();
            let invalid = |method: &str, params: serde_json::Value| {
                matches!(
                    policy.check(method, &params),
                    Err(RpcProxyDenial::InvalidParams(_))
                )
            };
            // generatetoaddress: nblocks 1..=1000, positional or named.
            assert_eq!(policy.check("generatetoaddress", &json!([1, "a"])), Ok(()));
            assert_eq!(
                policy.check("generatetoaddress", &json!([1000, "a"])),
                Ok(())
            );
            assert_eq!(
                policy.check("generatetoaddress", &json!({"nblocks": 10, "address": "a"})),
                Ok(())
            );
            assert!(invalid("generatetoaddress", json!([0, "a"])));
            assert!(invalid("generatetoaddress", json!([1001, "a"])));
            assert!(invalid("generatetoaddress", json!([-1, "a"])));
            assert!(invalid("generatetoaddress", json!(["10", "a"])));
            assert!(invalid("generatetoaddress", json!([1.5, "a"])));
            assert!(invalid("generatetoaddress", json!([])));
            assert!(invalid("generatetoaddress", serde_json::Value::Null));
            assert!(invalid("generatetoaddress", json!({"nblocks": 5000})));
            assert!(invalid("generatetoaddress", json!("10")));
            // importaddress: rescan must be an explicit false.
            assert_eq!(
                policy.check("importaddress", &json!(["a", "", false])),
                Ok(())
            );
            assert_eq!(
                policy.check("importaddress", &json!(["a", "", false, false])),
                Ok(())
            );
            assert_eq!(
                policy.check("importaddress", &json!({"address": "a", "rescan": false})),
                Ok(())
            );
            assert!(invalid("importaddress", json!(["a"])));
            assert!(invalid("importaddress", json!(["a", ""])));
            assert!(invalid("importaddress", json!(["a", "", true])));
            assert!(invalid("importaddress", json!(["a", "", null])));
            assert!(invalid("importaddress", json!(["a", "", "false"])));
            assert!(invalid("importaddress", json!(["a", "", 0])));
            // Other methods: any array/object/null params, nothing else.
            assert_eq!(
                policy.check("getblockcount", &serde_json::Value::Null),
                Ok(())
            );
            assert_eq!(policy.check("getblock", &json!({"blockhash": "x"})), Ok(()));
            assert!(invalid("getblockcount", json!(5)));
        }

        #[test]
        fn instance_names_accept_dogeos_core_names_and_reject_injection() {
            let long_harness_name = format!("e2e-{}-1a2b3c4d", "a-".repeat(19) + "b-");
            assert_eq!(long_harness_name.len(), 53);
            for name in [
                "e2e-ci-1a2b3c4d",
                "e2e-default-deadbeef",
                "e2e-my-run--0f0f0f0f",
                long_harness_name.as_str(),
                "fork-a",
                "e2e-explicit",
                "Fork_1.test",
                "a",
                &"x".repeat(MAX_INSTANCE_NAME_LEN),
            ] {
                assert!(validate_instance_name(name).is_ok(), "{:?}", name);
            }
            for name in [
                "",
                "__warm-abc",
                "-leading-dash",
                ".hidden",
                "a,b",
                "x},{Key=Owner,Value=evil",
                "a]b",
                "a b",
                "a\nb",
                "a\"b",
                "a$(id)",
                "a/b",
                "é",
                &"x".repeat(MAX_INSTANCE_NAME_LEN + 1),
            ] {
                assert!(validate_instance_name(name).is_err(), "{:?}", name);
            }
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

        #[test]
        fn api_auth_startup_matrix() {
            assert!(validate_api_auth("0.0.0.0:8080", Some("k"), false)
                .unwrap()
                .is_empty());
            assert_eq!(
                validate_api_auth("0.0.0.0:8080", Some("k"), true)
                    .unwrap()
                    .len(),
                1
            );
            assert!(validate_api_auth("127.0.0.1:8080", Some(""), false).is_err());
            assert!(validate_api_auth("127.0.0.1:8080", Some("  "), true).is_err());
            assert!(validate_api_auth("127.0.0.1:8080", None, false).is_err());
            assert!(validate_api_auth("0.0.0.0:8080", None, true).is_err());
            assert!(validate_api_auth("10.1.2.3:8080", None, true).is_err());
            assert!(validate_api_auth("[::]:8080", None, true).is_err());
            assert!(validate_api_auth("localhost:8080", None, true).is_err());
            assert!(validate_api_auth("127.0.0.1:8080", None, true).is_ok());
            assert!(validate_api_auth("127.0.0.2:8080", None, true).is_ok());
            assert!(validate_api_auth("[::1]:8080", None, true).is_ok());
        }

        #[test]
        fn startup_config_requires_source_password_and_auth() {
            let dir = tempfile::tempdir().unwrap();
            let mut config = test_config(dir.path().into());
            config.network = "test".into();
            config.allow_unauthenticated = false;
            config.api_key = Some("k".into());
            assert!(validate_startup_config(&config).unwrap().is_empty());

            let mut no_pass = config.clone();
            no_pass.testnet_rpc.password = String::new();
            let err = validate_startup_config(&no_pass).unwrap_err().to_string();
            assert!(err.contains("TESTNET_RPC_PASS"), "{}", err);

            for bad in [
                "a#b",
                "a\nrpcallowip=0.0.0.0/0",
                "a\rb",
                "a\0b",
                " pw",
                "pw ",
                "pw\t",
            ] {
                let mut bad_pass = config.clone();
                bad_pass.testnet_rpc.password = bad.into();
                assert!(validate_startup_config(&bad_pass).is_err(), "{:?}", bad);
                let mut bad_user = config.clone();
                bad_user.testnet_rpc.user = bad.into();
                assert!(validate_startup_config(&bad_user).is_err(), "{:?}", bad);
            }

            let mut no_key = config.clone();
            no_key.api_key = None;
            assert!(validate_startup_config(&no_key).is_err());

            let mut all = config.clone();
            all.rpc_proxy.allow_all_methods = true;
            assert_eq!(validate_startup_config(&all).unwrap().len(), 1);
        }

        #[test]
        fn api_key_comparison_and_transport() {
            assert!(api_key_matches("secret", "secret"));
            assert!(!api_key_matches("secret ", "secret"));
            assert!(!api_key_matches("", "secret"));
            assert!(!api_key_matches("", ""));
            assert!(!api_key_matches("secre", "secret"));

            let id = Uuid::new_v4();
            assert!(is_rpc_proxy_path(&format!("/v1/shadowforks/{}/rpc", id)));
            assert!(!is_rpc_proxy_path("/v1/shadowforks"));
            assert!(!is_rpc_proxy_path(&format!("/v1/shadowforks/{}/mine", id)));
            assert!(!is_rpc_proxy_path(&format!("/v1/shadowforks/{}/rpc/x", id)));
            assert!(!is_rpc_proxy_path("/v1/shadowforks//rpc"));
            assert_eq!(query_api_key(Some("a=1&api_key=k")), Some("k"));
            assert_eq!(query_api_key(Some("x_api_key=k")), None);
            assert_eq!(query_api_key(None), None);
        }

        #[test]
        fn request_bounds() {
            let dir = tempfile::tempdir().unwrap();
            let config = test_config(dir.path().into());
            assert!(validate_mine_count(0).is_err());
            assert!(validate_mine_count(1).is_ok());
            assert!(validate_mine_count(MAX_MINE_BLOCKS).is_ok());
            assert!(validate_mine_count(MAX_MINE_BLOCKS + 1).is_err());
            assert!(validate_mine_count(u32::MAX).is_err());

            assert!(create_startup_timeout(&config, Some(0)).is_err());
            assert!(create_startup_timeout(&config, Some(MAX_STARTUP_TIMEOUT_SECS)).is_ok());
            assert!(create_startup_timeout(&config, Some(MAX_STARTUP_TIMEOUT_SECS + 1)).is_err());
            assert!(create_startup_timeout(&config, Some(u64::MAX)).is_err());
            assert!(create_startup_timeout(&config, None).is_ok());

            let send = |unlock: serde_json::Value, outputs: usize| -> SentinelSendRequest {
                serde_json::from_value(json!({
                    "txid": "00".repeat(32),
                    "vout": 0,
                    "unlock": unlock,
                    "outputs": (0..outputs)
                        .map(|_| json!({"address": "a", "amount_sat": 1}))
                        .collect::<Vec<_>>(),
                }))
                .unwrap()
            };
            let rs = "51".repeat(MAX_REDEEM_SCRIPT_BYTES);
            assert!(
                validate_sentinel_send_bounds(&send(json!({"type": "multisig", "m": 20}), 0))
                    .is_ok()
            );
            assert!(
                validate_sentinel_send_bounds(&send(json!({"type": "multisig", "m": 0}), 0))
                    .is_err()
            );
            assert!(
                validate_sentinel_send_bounds(&send(json!({"type": "multisig", "m": 21}), 0))
                    .is_err()
            );
            assert!(validate_sentinel_send_bounds(&send(
                json!({"type": "multisig", "m": 500_000_000u64}),
                0
            ))
            .is_err());
            assert!(validate_sentinel_send_bounds(&send(
                json!({"type": "p2sh-multisig", "m": 2, "redeem_script": rs}),
                0
            ))
            .is_ok());
            assert!(validate_sentinel_send_bounds(&send(
                json!({"type": "p2sh-multisig", "m": 2, "redeem_script": format!("{}51", rs)}),
                0
            ))
            .is_err());
            assert!(validate_sentinel_send_bounds(&send(
                json!({"type": "p2pk"}),
                MAX_SEND_OUTPUTS
            ))
            .is_ok());
            let too_many =
                validate_sentinel_send_bounds(&send(json!({"type": "p2pk"}), MAX_SEND_OUTPUTS + 1))
                    .unwrap_err();
            assert_eq!(too_many.0, StatusCode::BAD_REQUEST);
            assert_eq!(too_many.1 .0["error"], "TOO_MANY_OUTPUTS");

            let reorg = |adds: usize, drops: usize| -> ReorgRequest {
                serde_json::from_value(json!({
                    "to_height": 1,
                    "add_txs": (0..adds).map(|_| json!({"raw_tx": "00"})).collect::<Vec<_>>(),
                    "drop_txids": (0..drops).map(|_| "00").collect::<Vec<_>>(),
                }))
                .unwrap()
            };
            assert!(
                validate_reorg_request_sizes(&reorg(MAX_REORG_ADD_TXS, MAX_REORG_DROP_TXIDS))
                    .is_ok()
            );
            assert!(validate_reorg_request_sizes(&reorg(MAX_REORG_ADD_TXS + 1, 0)).is_err());
            assert!(validate_reorg_request_sizes(&reorg(0, MAX_REORG_DROP_TXIDS + 1)).is_err());
        }

        #[test]
        fn cli_credentials_stay_off_argv_in_a_private_file() {
            let (file, args) = cli_credentials_file("shadow", "s3cret").unwrap();
            assert!(args.iter().all(|arg| !arg.contains("s3cret")));
            assert!(args.iter().any(|arg| arg.starts_with("-conf=/")));
            assert!(args.iter().any(|arg| arg.starts_with("-datadir=/")));
            let path = file.path().to_path_buf();
            let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
            assert_eq!(
                fs::read_to_string(&path).unwrap(),
                "rpcuser=shadow\nrpcpassword=s3cret\n"
            );
            drop(file);
            assert!(!path.exists(), "credentials file removed after the call");

            for bad in ["a#b", "a\nb", "a\rb", "a\0b", " pw", "pw "] {
                assert!(cli_credentials_file("shadow", bad).is_err());
                assert!(cli_credentials_file(bad, "pw").is_err());
            }

            let instance = test_instance(
                Uuid::new_v4(),
                "x",
                PathBuf::from("/tmp/x"),
                SystemTime::UNIX_EPOCH,
            );
            let args = instance_cli_args(&instance, Some(Duration::from_secs(5)));
            assert!(args.iter().all(|arg| !arg.contains("rpcpassword")
                && !arg.contains("rpcuser")
                && !arg.contains(&instance.rpc_password)));
        }

        #[test]
        fn private_files_are_owner_only() {
            let dir = tempfile::tempdir().unwrap();
            let conf = dir.path().join("dogecoin.conf");
            fs::write(&conf, "old").unwrap();
            fs::set_permissions(&conf, std::fs::Permissions::from_mode(0o644)).unwrap();
            write_file_atomically(&conf, b"rpcpassword=x\n").unwrap();
            assert_eq!(
                fs::metadata(&conf).unwrap().permissions().mode() & 0o777,
                0o600
            );

            let instance = test_instance(
                Uuid::new_v4(),
                "x",
                dir.path().join("inst"),
                SystemTime::UNIX_EPOCH,
            );
            persist_instance_metadata(&instance).unwrap();
            let meta = dir.path().join("inst").join("instance.json");
            assert_eq!(
                fs::metadata(&meta).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }

        // ---------------------------------------------------------------------
        // HTTP-level tests
        // ---------------------------------------------------------------------

        struct StubRpc {
            port: u16,
            requests: Arc<Mutex<Vec<serde_json::Value>>>,
            seen: Arc<Notify>,
            task: tokio::task::JoinHandle<()>,
        }

        /// JSON-RPC stub standing in for dogecoind. Records every request; when
        /// `hang` is set it never answers (to hold an upstream call open).
        async fn spawn_stub_rpc(hang: bool) -> StubRpc {
            spawn_stub_rpc_with(hang, HashMap::new()).await
        }

        /// `results` maps a method to its result; other methods return 42.
        async fn spawn_stub_rpc_with(
            hang: bool,
            results: HashMap<String, serde_json::Value>,
        ) -> StubRpc {
            #[derive(Clone)]
            struct Stub {
                requests: Arc<Mutex<Vec<serde_json::Value>>>,
                seen: Arc<Notify>,
                hang: bool,
                results: Arc<HashMap<String, serde_json::Value>>,
            }
            async fn handler(State(stub): State<Stub>, body: Bytes) -> Json<serde_json::Value> {
                let request: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
                stub.requests.lock().unwrap().push(request.clone());
                stub.seen.notify_one();
                if stub.hang {
                    std::future::pending::<()>().await;
                }
                let result = request["method"]
                    .as_str()
                    .and_then(|method| stub.results.get(method).cloned())
                    .unwrap_or(json!(42));
                Json(json!({"result": result, "error": null, "id": request["id"]}))
            }
            let requests = Arc::new(Mutex::new(Vec::new()));
            let seen = Arc::new(Notify::new());
            let app = Router::new().route("/", post(handler)).with_state(Stub {
                requests: requests.clone(),
                seen: seen.clone(),
                hang,
                results: Arc::new(results),
            });
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let task = tokio::spawn(async move {
                axum::serve(listener, app).await.unwrap();
            });
            StubRpc {
                port,
                requests,
                seen,
                task,
            }
        }

        async fn state_with_instance(
            config: Config,
            rpc_port: u16,
            degraded: bool,
        ) -> (Arc<AppState>, Uuid) {
            let state = Arc::new(AppState::new(config));
            let id = Uuid::new_v4();
            let mut instance = test_instance(
                id,
                "proxy-test",
                state.config.data_root.join(id.to_string()),
                SystemTime::now(),
            );
            instance.rpc_port = rpc_port;
            instance.rpc_host = Some("127.0.0.1".to_string());
            instance.health_degraded = degraded;
            state.instances.write().await.insert(id, instance);
            (state, id)
        }

        async fn serve_router(state: Arc<AppState>) -> (String, tokio::task::JoinHandle<()>) {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let task = tokio::spawn(async move {
                axum::serve(listener, build_router(state)).await.unwrap();
            });
            (format!("http://{}", address), task)
        }

        fn keyed_config(dir: &FsPath) -> Config {
            let mut config = test_config(dir.into());
            config.api_key = Some("router-test-key".into());
            config.allow_unauthenticated = false;
            config
        }

        #[tokio::test]
        async fn api_key_is_required_and_query_param_only_works_on_rpc() {
            let dir = tempfile::tempdir().unwrap();
            let stub = spawn_stub_rpc(false).await;
            let (state, id) = state_with_instance(keyed_config(dir.path()), stub.port, false).await;
            let (base, server) = serve_router(state).await;
            let client = reqwest::Client::new();
            let list = format!("{}/v1/shadowforks", base);
            let rpc = format!("{}/v1/shadowforks/{}/rpc", base, id);
            let body = json!({"jsonrpc": "1.0", "id": 1, "method": "getblockcount", "params": []});

            let status = |r: reqwest::Response| r.status();
            assert_eq!(
                status(client.get(&list).send().await.unwrap()),
                StatusCode::UNAUTHORIZED
            );
            assert_eq!(
                status(
                    client
                        .get(&list)
                        .header("X-API-Key", "wrong")
                        .send()
                        .await
                        .unwrap()
                ),
                StatusCode::UNAUTHORIZED
            );
            assert_eq!(
                status(
                    client
                        .get(&list)
                        .header("X-API-Key", "")
                        .send()
                        .await
                        .unwrap()
                ),
                StatusCode::UNAUTHORIZED
            );
            assert_eq!(
                status(
                    client
                        .get(&list)
                        .header("X-API-Key", "router-test-key")
                        .send()
                        .await
                        .unwrap()
                ),
                StatusCode::OK
            );
            // The query parameter is not accepted outside the RPC proxy.
            assert_eq!(
                status(
                    client
                        .get(format!("{}?api_key=router-test-key", list))
                        .send()
                        .await
                        .unwrap()
                ),
                StatusCode::UNAUTHORIZED
            );
            assert_eq!(
                status(
                    client
                        .post(format!(
                            "{}/v1/shadowforks/{}/mine?api_key=router-test-key",
                            base, id
                        ))
                        .json(&json!({"count": 1}))
                        .send()
                        .await
                        .unwrap()
                ),
                StatusCode::UNAUTHORIZED
            );
            // /health stays open for probes.
            assert_eq!(
                status(client.get(format!("{}/health", base)).send().await.unwrap()),
                StatusCode::OK
            );
            // RPC proxy: dogeos-core's `?api_key=` form keeps working; a wrong key does not.
            assert_eq!(
                status(
                    client
                        .post(format!("{}?api_key=wrong", rpc))
                        .json(&body)
                        .send()
                        .await
                        .unwrap()
                ),
                StatusCode::UNAUTHORIZED
            );
            let response = client
                .post(format!("{}?api_key=router-test-key", rpc))
                .basic_auth("shadow", Some("secret"))
                .json(&body)
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                response.json::<serde_json::Value>().await.unwrap()["result"],
                42
            );
            assert_eq!(
                status(
                    client
                        .post(&rpc)
                        .header("X-API-Key", "router-test-key")
                        .json(&body)
                        .send()
                        .await
                        .unwrap()
                ),
                StatusCode::OK
            );
            assert_eq!(stub.requests.lock().unwrap().len(), 2);
            // Bodies above the limit are refused.
            let big = vec![b' '; MAX_REQUEST_BODY_BYTES + 1024];
            assert_eq!(
                status(
                    client
                        .post(&list)
                        .header("X-API-Key", "router-test-key")
                        .header("Content-Type", "application/json")
                        .body(big)
                        .send()
                        .await
                        .unwrap()
                ),
                StatusCode::PAYLOAD_TOO_LARGE
            );
            server.abort();
            stub.task.abort();
        }

        #[tokio::test]
        async fn unauthenticated_mode_requires_explicit_opt_out() {
            let dir = tempfile::tempdir().unwrap();
            let mut config = test_config(dir.path().into());
            config.api_key = None;
            config.allow_unauthenticated = false;
            let (base, server) = serve_router(Arc::new(AppState::new(config.clone()))).await;
            let client = reqwest::Client::new();
            let list = format!("{}/v1/shadowforks", base);
            // Defense in depth: even if startup validation were skipped, no key
            // and no opt-out means every API request is refused.
            assert_eq!(
                client.get(&list).send().await.unwrap().status(),
                StatusCode::UNAUTHORIZED
            );
            server.abort();

            config.allow_unauthenticated = true;
            let (base, server) = serve_router(Arc::new(AppState::new(config))).await;
            assert_eq!(
                client
                    .get(format!("{}/v1/shadowforks", base))
                    .send()
                    .await
                    .unwrap()
                    .status(),
                StatusCode::OK
            );
            server.abort();
        }

        async fn proxy(
            client: &reqwest::Client,
            base: &str,
            id: Uuid,
            body: serde_json::Value,
        ) -> (StatusCode, serde_json::Value) {
            let response = client
                .post(format!("{}/v1/shadowforks/{}/rpc", base, id))
                .header("X-API-Key", "router-test-key")
                .json(&body)
                .send()
                .await
                .unwrap();
            let status = response.status();
            (status, response.json().await.unwrap())
        }

        #[tokio::test]
        async fn rpc_proxy_refuses_methods_like_dogecoind_and_never_forwards_them() {
            let dir = tempfile::tempdir().unwrap();
            let stub = spawn_stub_rpc(false).await;
            let (state, id) = state_with_instance(keyed_config(dir.path()), stub.port, false).await;
            let (base, server) = serve_router(state).await;
            let client = reqwest::Client::new();

            let (status, body) = proxy(
                &client,
                &base,
                id,
                json!({"jsonrpc": "1.0", "id": "a", "method": "getblockcount", "params": []}),
            )
            .await;
            assert_eq!(
                (status, body["result"].clone()),
                (StatusCode::OK, json!(42))
            );

            for method in [
                "dumpwallet",
                "dumpprivkey",
                "backupwallet",
                "stop",
                "invalidateblock",
                "signrawtransactionwithwallet",
            ] {
                let (status, body) = proxy(
                    &client,
                    &base,
                    id,
                    json!({"jsonrpc": "1.0", "id": "req-7", "method": method, "params": ["x"]}),
                )
                .await;
                assert_eq!(status, StatusCode::NOT_FOUND, "{}", method);
                assert_eq!(body["error"]["code"], -32601, "{}", method);
                assert!(body["error"]["message"]
                    .as_str()
                    .unwrap()
                    .starts_with("Method not found"));
                assert_eq!(body["id"], "req-7");
                assert!(body["result"].is_null());
            }
            // Legacy {method, params} shape gets the same treatment.
            let (status, body) = proxy(&client, &base, id, json!({"method": "stop"})).await;
            assert_eq!(status, StatusCode::NOT_FOUND);
            assert_eq!(body["id"], "proxy");

            // Parameter bounds: 400 / -8 with the id echoed.
            let (status, body) = proxy(
                &client,
                &base,
                id,
                json!({"jsonrpc": "1.0", "id": 9, "method": "generatetoaddress", "params": [5000, "addr"]}),
            )
            .await;
            assert_eq!(status, StatusCode::BAD_REQUEST);
            assert_eq!(body["error"]["code"], -8);
            assert_eq!(body["id"], 9);
            let (status, _) = proxy(
                &client,
                &base,
                id,
                json!({"jsonrpc": "1.0", "id": 10, "method": "importaddress", "params": ["addr", "", true]}),
            )
            .await;
            assert_eq!(status, StatusCode::BAD_REQUEST);
            let (status, _) = proxy(
                &client,
                &base,
                id,
                json!({"jsonrpc": "1.0", "id": 11, "method": "importaddress", "params": ["addr", "", false]}),
            )
            .await;
            assert_eq!(status, StatusCode::OK);

            let seen: Vec<String> = stub
                .requests
                .lock()
                .unwrap()
                .iter()
                .map(|r| r["method"].as_str().unwrap_or_default().to_string())
                .collect();
            assert_eq!(seen, vec!["getblockcount", "importaddress"]);
            server.abort();
            stub.task.abort();
        }

        #[tokio::test]
        async fn rpc_proxy_extra_and_allow_all_methods() {
            let dir = tempfile::tempdir().unwrap();
            let stub = spawn_stub_rpc(false).await;
            let mut config = keyed_config(dir.path());
            config.rpc_proxy.extra_methods = parse_rpc_method_list("invalidateblock").unwrap();
            let (state, id) = state_with_instance(config.clone(), stub.port, false).await;
            let (base, server) = serve_router(state).await;
            let client = reqwest::Client::new();
            let call = |method: &str, params: serde_json::Value| json!({"jsonrpc": "1.0", "id": 1, "method": method, "params": params});
            assert_eq!(
                proxy(&client, &base, id, call("invalidateblock", json!(["h"])))
                    .await
                    .0,
                StatusCode::OK
            );
            assert_eq!(
                proxy(&client, &base, id, call("dumpwallet", json!(["f"])))
                    .await
                    .0,
                StatusCode::NOT_FOUND
            );
            server.abort();

            config.rpc_proxy = RpcProxyPolicy {
                allow_all_methods: true,
                extra_methods: BTreeSet::new(),
            };
            let (state, id) = state_with_instance(config, stub.port, false).await;
            let (base, server) = serve_router(state).await;
            assert_eq!(
                proxy(&client, &base, id, call("dumpwallet", json!(["f"])))
                    .await
                    .0,
                StatusCode::OK
            );
            assert_eq!(
                proxy(
                    &client,
                    &base,
                    id,
                    call("generatetoaddress", json!([5000, "a"]))
                )
                .await
                .0,
                StatusCode::OK
            );
            server.abort();
            stub.task.abort();
        }

        #[tokio::test]
        async fn degraded_restrictions_apply_on_top_of_extra_and_allow_all() {
            let dir = tempfile::tempdir().unwrap();
            let stub = spawn_stub_rpc(false).await;
            for policy in [
                RpcProxyPolicy {
                    allow_all_methods: false,
                    extra_methods: parse_rpc_method_list("invalidateblock").unwrap(),
                },
                RpcProxyPolicy {
                    allow_all_methods: true,
                    extra_methods: BTreeSet::new(),
                },
            ] {
                let mut config = keyed_config(dir.path());
                config.rpc_proxy = policy;
                let (state, id) = state_with_instance(config, stub.port, true).await;
                let body = Bytes::from(
                    json!({"jsonrpc": "1.0", "id": 1, "method": "invalidateblock", "params": ["h"]})
                        .to_string(),
                );
                let err = rpc_proxy(State(state.clone()), Path(id), body)
                    .await
                    .expect_err("degraded instance");
                assert_eq!(err.0, StatusCode::CONFLICT);
                assert_eq!(err.1 .0["error"], "INSTANCE_DEGRADED");
                let read = Bytes::from(
                    json!({"jsonrpc": "1.0", "id": 1, "method": "getblockcount", "params": []})
                        .to_string(),
                );
                assert!(rpc_proxy(State(state), Path(id), read).await.is_ok());
            }
            assert_eq!(stub.requests.lock().unwrap().len(), 2);
            stub.task.abort();
        }

        /// Regression for BUG-3: a stuck upstream call must not hold the
        /// instance map lock (writers such as create/delete/gc would block).
        async fn assert_upstream_call_does_not_hold_instances_lock<F>(
            start: impl FnOnce(Arc<AppState>, Uuid) -> F,
        ) where
            F: std::future::Future + Send + 'static,
        {
            let dir = tempfile::tempdir().unwrap();
            let stub = spawn_stub_rpc(true).await;
            let (state, id) = state_with_instance(keyed_config(dir.path()), stub.port, false).await;
            let seen = stub.seen.notified();
            let handler = tokio::spawn({
                let fut = start(state.clone(), id);
                async move {
                    fut.await;
                }
            });
            tokio::time::timeout(Duration::from_secs(10), seen)
                .await
                .expect("handler reached the upstream RPC");
            let write = tokio::time::timeout(Duration::from_secs(1), state.instances.write()).await;
            assert!(
                write.is_ok(),
                "instances write lock blocked by an in-flight RPC"
            );
            drop(write);
            assert!(
                !handler.is_finished(),
                "upstream call should still be pending"
            );
            handler.abort();
            let _ = handler.await;
            stub.task.abort();
            let _ = stub.task.await;
        }

        #[tokio::test]
        async fn rpc_proxy_does_not_hold_instances_lock_during_upstream_call() {
            assert_upstream_call_does_not_hold_instances_lock(|state, id| async move {
                let body = Bytes::from(
                    json!({"jsonrpc": "1.0", "id": 1, "method": "getblockcount", "params": []})
                        .to_string(),
                );
                let _ = rpc_proxy(State(state), Path(id), body).await;
            })
            .await;
        }

        #[tokio::test]
        async fn sentinel_send_does_not_hold_instances_lock_during_upstream_call() {
            assert_upstream_call_does_not_hold_instances_lock(|state, id| async move {
                let req: SentinelSendRequest = serde_json::from_value(json!({
                    "txid": "11".repeat(32),
                    "vout": 0,
                    "to_address": "addr",
                    "unlock": {"type": "p2pk"},
                }))
                .unwrap();
                let _ = sentinel_send(State(state), Path(id), Json(req)).await;
            })
            .await;
        }

        #[tokio::test]
        async fn reorg_depth_is_bounded_before_any_chain_change() {
            let dir = tempfile::tempdir().unwrap();
            let stub = spawn_stub_rpc_with(
                false,
                HashMap::from([("getblockcount".to_string(), json!(2000))]),
            )
            .await;
            let (state, id) = state_with_instance(keyed_config(dir.path()), stub.port, false).await;
            let reorg = |to_height: u64| -> ReorgRequest {
                serde_json::from_value(json!({"to_height": to_height, "drop_all": true})).unwrap()
            };
            let methods = || -> Vec<String> {
                stub.requests
                    .lock()
                    .unwrap()
                    .drain(..)
                    .map(|r| r["method"].as_str().unwrap_or_default().to_string())
                    .collect()
            };

            // Depth 1001: refused right after reading the height.
            let err = reorg_blocks(State(state.clone()), Path(id), Json(reorg(999)))
                .await
                .expect_err("too deep");
            assert_eq!(err.0, StatusCode::BAD_REQUEST);
            assert_eq!(err.1 .0["error"], "REORG_TOO_DEEP");
            assert_eq!(methods(), vec!["getblockcount"]);

            // Depth 1000: passes the bound (the stub's fake address then fails
            // parsing, still before invalidateblock).
            let err = reorg_blocks(State(state.clone()), Path(id), Json(reorg(1000)))
                .await
                .expect_err("stub address is not a string");
            assert_ne!(err.1 .0["error"], "REORG_TOO_DEEP");
            let seen = methods();
            assert_eq!(seen[0], "getblockcount");
            assert!(seen.len() > 1, "{:?}", seen);
            assert!(!seen.iter().any(|m| m == "invalidateblock"));

            // Oversized lists are refused before any RPC.
            let too_many: ReorgRequest = serde_json::from_value(json!({
                "to_height": 1999,
                "drop_txids": vec!["00"; MAX_REORG_DROP_TXIDS + 1],
            }))
            .unwrap();
            let err = reorg_blocks(State(state), Path(id), Json(too_many))
                .await
                .expect_err("too many drop_txids");
            assert_eq!(err.0, StatusCode::BAD_REQUEST);
            assert!(methods().is_empty());
            stub.task.abort();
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
    }

    /// Regression tests for the correctness fixes (BUG-1/2/4/7/8/9 of the
    /// public-release review).
    mod correctness {
        use super::*;
        use tokio::sync::Notify;

        // ---------------------------------------------------------------
        // Stateful JSON-RPC mock of a shadow dogecoind for reorg tests.
        // ---------------------------------------------------------------

        #[derive(Default)]
        struct MockChain {
            /// Active chain, index = height, display-order hashes.
            blocks: Vec<String>,
            /// Blocks disconnected by invalidateblock (fork height, tail).
            invalidated: Option<(usize, Vec<String>)>,
            tx_counts: HashMap<String, usize>,
            methods: Vec<String>,
            /// Answer invalidateblock (after applying it) with a non-JSON body.
            lose_invalidate_response: bool,
            /// Reject every submitblock after this many accepted ones.
            reject_submit_after: Option<usize>,
            accepted_submits: usize,
            /// Hold getblocktemplate until notified (and announce it was reached).
            hold_template: Option<(Arc<Notify>, Arc<Notify>)>,
        }

        struct MockRpc {
            port: u16,
            chain: Arc<Mutex<MockChain>>,
            task: tokio::task::JoinHandle<()>,
        }

        fn original_hash(height: usize) -> String {
            format!("{:064x}", 0xabc000 + height)
        }

        async fn spawn_mock_chain(height: usize, chain: MockChain) -> MockRpc {
            let chain = Arc::new(Mutex::new(MockChain {
                blocks: (0..=height).map(original_hash).collect(),
                ..chain
            }));
            async fn handler(State(chain): State<Arc<Mutex<MockChain>>>, body: Bytes) -> Response {
                let request: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
                let method = request["method"].as_str().unwrap_or_default().to_string();
                let params = request["params"].clone();
                let hold = {
                    let mut chain = chain.lock().unwrap();
                    chain.methods.push(method.clone());
                    if method == "getblocktemplate" {
                        chain.hold_template.clone()
                    } else {
                        None
                    }
                };
                if let Some((reached, release)) = hold {
                    reached.notify_one();
                    release.notified().await;
                }
                let mut chain = chain.lock().unwrap();
                let ok = |result: serde_json::Value| {
                    Json(json!({"result": result, "error": null, "id": request["id"]}))
                        .into_response()
                };
                let rpc_error = |code: i64, message: &str| {
                    Json(json!({"result": null, "error": {"code": code, "message": message}}))
                        .into_response()
                };
                match method.as_str() {
                    "getblockcount" => ok(json!(chain.blocks.len() - 1)),
                    "getbestblockhash" => ok(json!(chain.blocks.last().unwrap())),
                    "getblockhash" => {
                        let height = params[0].as_u64().unwrap() as usize;
                        match chain.blocks.get(height) {
                            Some(hash) => ok(json!(hash)),
                            None => rpc_error(-8, "Block height out of range"),
                        }
                    }
                    "getnewaddress" => ok(json!("mockaddress")),
                    "validateaddress" => {
                        if params[0] == "bad" {
                            ok(json!({"isvalid": false}))
                        } else {
                            ok(json!({"isvalid": true, "scriptPubKey": "51"}))
                        }
                    }
                    "getaddressinfo" => rpc_error(-32601, "Method not found"),
                    "invalidateblock" => {
                        let hash = params[0].as_str().unwrap();
                        let height = chain.blocks.iter().position(|h| h == hash).unwrap();
                        let tail = chain.blocks.split_off(height);
                        chain.invalidated = Some((height, tail));
                        if chain.lose_invalidate_response {
                            "connection reset".into_response()
                        } else {
                            ok(json!(null))
                        }
                    }
                    "reconsiderblock" => {
                        if let Some((height, tail)) = chain.invalidated.take() {
                            // The original branch has more work than a partial
                            // replacement: switch back to it.
                            if tail.len() > chain.blocks.len() - height {
                                chain.blocks.truncate(height);
                                chain.blocks.extend(tail);
                            }
                        }
                        ok(json!(null))
                    }
                    "getblocktemplate" => ok(json!({
                        "version": 4,
                        "previousblockhash": chain.blocks.last().unwrap(),
                        "curtime": 1_700_000_000u64,
                        "bits": "207fffff",
                        "height": chain.blocks.len(),
                        "coinbasevalue": 1_000_000_000_000i64,
                        "transactions": [],
                        "sizelimit": 1_000_000,
                        "sigoplimit": 20_000
                    })),
                    "submitblock" => {
                        if chain
                            .reject_submit_after
                            .is_some_and(|limit| chain.accepted_submits >= limit)
                        {
                            return ok(json!("bad-txns-inputs-missingorspent"));
                        }
                        let block = hex::decode(params[0].as_str().unwrap()).unwrap();
                        let header: [u8; 80] = block[..80].try_into().unwrap();
                        let hash = block_builder::dogecoin_block_header_hash_hex(&header);
                        let tx_count = block[80] as usize;
                        chain.tx_counts.insert(hash.clone(), tx_count);
                        chain.blocks.push(hash);
                        chain.accepted_submits += 1;
                        ok(json!(null))
                    }
                    "getblock" => {
                        let hash = params[0].as_str().unwrap();
                        match chain.tx_counts.get(hash) {
                            Some(count) => ok(json!({
                                "hash": hash,
                                "tx": (0..*count).map(|i| format!("{:064x}", i)).collect::<Vec<_>>()
                            })),
                            None => rpc_error(-5, "Block not found"),
                        }
                    }
                    _ => rpc_error(-32601, "Method not found"),
                }
            }
            let app = Router::new()
                .route("/", post(handler))
                .with_state(chain.clone());
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let task = tokio::spawn(async move {
                axum::serve(listener, app).await.unwrap();
            });
            MockRpc { port, chain, task }
        }

        async fn state_for_mock(dir: &FsPath, rpc_port: u16) -> (Arc<AppState>, Uuid) {
            let mut config = test_config(dir.into());
            config.dogecoin_cli_path = PathBuf::from("/nonexistent/dogecoin-cli");
            let state = Arc::new(AppState::new(config));
            let id = Uuid::new_v4();
            let mut instance = test_instance(
                id,
                "reorg-test",
                dir.join(id.to_string()),
                SystemTime::now(),
            );
            instance.rpc_port = rpc_port;
            instance.rpc_host = Some("127.0.0.1".to_string());
            state.instances.write().await.insert(id, instance);
            (state, id)
        }

        fn reorg_request(value: serde_json::Value) -> ReorgRequest {
            serde_json::from_value(value).unwrap()
        }

        fn methods(mock: &MockRpc) -> Vec<String> {
            mock.chain.lock().unwrap().methods.clone()
        }

        fn tip(mock: &MockRpc) -> String {
            mock.chain.lock().unwrap().blocks.last().unwrap().clone()
        }

        #[tokio::test]
        async fn reorg_remines_and_reports_the_node_block_hashes() {
            let dir = tempfile::tempdir().unwrap();
            let mock = spawn_mock_chain(130, MockChain::default()).await;
            let (state, id) = state_for_mock(dir.path(), mock.port).await;

            let response = reorg_blocks(
                State(state),
                Path(id),
                Json(reorg_request(json!({"to_height": 128, "drop_all": true}))),
            )
            .await
            .expect("reorg")
            .0;

            let blocks = mock.chain.lock().unwrap().blocks.clone();
            assert_eq!(blocks.len(), 131);
            assert_eq!(response.rolled_back_blocks, 2);
            assert_eq!(response.remined_blocks.len(), 2);
            for (i, remined) in response.remined_blocks.iter().enumerate() {
                let height = 129 + i;
                assert_eq!(remined.height, height as u64);
                // The hash getblock accepted is the node's own id for the block.
                assert_eq!(remined.hash, blocks[height]);
                assert_ne!(remined.hash, original_hash(height));
                assert_eq!(remined.tx_count, 1);
            }
            let seen = methods(&mock);
            assert!(!seen.iter().any(|m| m == "getaddressinfo"), "{:?}", seen);
            assert_eq!(
                seen,
                vec![
                    "getblockcount",
                    "getnewaddress",
                    "validateaddress",
                    "getbestblockhash",
                    "getblockhash",
                    "invalidateblock",
                    "getblocktemplate",
                    "submitblock",
                    "getblockcount",
                    "getblock",
                    "getblocktemplate",
                    "submitblock",
                    "getblockcount",
                    "getblock",
                ]
            );
            mock.task.abort();
        }

        #[tokio::test]
        async fn reorg_rejects_bad_input_before_invalidating_anything() {
            let dir = tempfile::tempdir().unwrap();
            let mock = spawn_mock_chain(130, MockChain::default()).await;
            let (state, id) = state_for_mock(dir.path(), mock.port).await;
            let complete_tx = concat!(
                "0100000001",
                "0000000000000000000000000000000000000000000000000000000000000000",
                "ffffffff00ffffffff01000000000000000000",
                "00000000"
            );
            let cases = [
                (
                    json!({"to_height": 128, "add_txs": [{"raw_tx": "zz"}]}),
                    "INVALID_TX",
                ),
                (
                    // Truncated: locktime missing.
                    json!({"to_height": 128, "add_txs": [{"raw_tx": &complete_tx[..complete_tx.len() - 8]}]}),
                    "INVALID_TX",
                ),
                (
                    json!({"to_height": 128, "add_txs": [{"raw_tx": complete_tx, "block_offset": 2}]}),
                    "INVALID_BLOCK_OFFSET",
                ),
                (
                    json!({"to_height": 128, "add_txs": [{"raw_tx": complete_tx, "block_offset": -1}]}),
                    "INVALID_BLOCK_OFFSET",
                ),
                (
                    json!({"to_height": 128, "mining_address": "bad"}),
                    "INVALID_ADDRESS",
                ),
            ];
            let original_tip = tip(&mock);
            for (request, code) in cases {
                let err =
                    reorg_blocks(State(state.clone()), Path(id), Json(reorg_request(request)))
                        .await
                        .expect_err(code);
                assert_eq!(err.0, StatusCode::BAD_REQUEST, "{}", code);
                assert_eq!(err.1 .0["error"], code);
            }
            assert!(!methods(&mock).iter().any(|m| m == "invalidateblock"));
            assert_eq!(tip(&mock), original_tip);
            mock.task.abort();
        }

        #[tokio::test]
        async fn reorg_restores_the_chain_when_the_invalidate_response_is_lost() {
            let dir = tempfile::tempdir().unwrap();
            let mock = spawn_mock_chain(
                130,
                MockChain {
                    lose_invalidate_response: true,
                    ..MockChain::default()
                },
            )
            .await;
            let (state, id) = state_for_mock(dir.path(), mock.port).await;
            let original_tip = tip(&mock);

            let err = reorg_blocks(
                State(state),
                Path(id),
                Json(reorg_request(json!({"to_height": 128}))),
            )
            .await
            .expect_err("lost response");

            let message = err.1 .0["message"].as_str().unwrap().to_string();
            assert!(message.contains("invalidateblock failed"), "{}", message);
            assert!(message.ends_with("original chain restored"), "{}", message);
            let seen = methods(&mock);
            let invalidate = seen.iter().position(|m| m == "invalidateblock").unwrap();
            assert_eq!(seen[invalidate + 1], "reconsiderblock");
            // invalidateblock was not retried.
            assert_eq!(seen.iter().filter(|m| *m == "invalidateblock").count(), 1);
            assert_eq!(tip(&mock), original_tip);
            mock.task.abort();
        }

        #[tokio::test]
        async fn reorg_restores_the_chain_when_a_later_block_is_rejected() {
            let dir = tempfile::tempdir().unwrap();
            let mock = spawn_mock_chain(
                130,
                MockChain {
                    reject_submit_after: Some(1),
                    ..MockChain::default()
                },
            )
            .await;
            let (state, id) = state_for_mock(dir.path(), mock.port).await;
            let original_tip = tip(&mock);

            let err = reorg_blocks(
                State(state),
                Path(id),
                Json(reorg_request(json!({"to_height": 128}))),
            )
            .await
            .expect_err("second block rejected");

            assert_eq!(err.1 .0["error"], "BLOCK_REJECTED");
            let message = err.1 .0["message"].as_str().unwrap();
            assert!(message.ends_with("original chain restored"), "{}", message);
            let chain = mock.chain.lock().unwrap();
            assert_eq!(
                chain.accepted_submits, 1,
                "one replacement block was accepted"
            );
            assert!(chain.methods.iter().any(|m| m == "reconsiderblock"));
            drop(chain);
            assert_eq!(tip(&mock), original_tip);
            mock.task.abort();
        }

        #[test]
        fn reorg_add_tx_offsets_must_name_a_remined_block() {
            let tx = concat!(
                "0100000001",
                "0000000000000000000000000000000000000000000000000000000000000000",
                "ffffffff00ffffffff01000000000000000000",
                "00000000"
            );
            let add = |offset: i32| AddTxRequest {
                raw_tx: tx.to_string(),
                block_offset: offset,
            };
            assert!(validate_reorg_add_txs(&[add(0), add(2)], 3).is_ok());
            assert_eq!(
                validate_reorg_add_txs(&[add(3)], 3).unwrap_err().0,
                "INVALID_BLOCK_OFFSET"
            );
            assert_eq!(
                validate_reorg_add_txs(&[add(-1)], 3).unwrap_err().0,
                "INVALID_BLOCK_OFFSET"
            );
        }

        // ---------------------------------------------------------------
        // Per-instance chain lock.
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

        fn spawn_sh(script: &str) -> ChildPid {
            let mut cmd = Command::new("sh");
            cmd.args(["-c", script])
                .stdout(Stdio::null())
                .stderr(Stdio::null());
            spawn_tracked_child(&mut cmd).expect("spawn sh")
        }

        #[tokio::test]
        async fn exited_child_is_reaped_once_and_never_signalled_afterwards() {
            let child = spawn_sh("exit 3");
            assert_eq!(
                wait_child_exit(child, Duration::from_secs(10)).await,
                ChildState::Exited
            );
            // Reaped: the pid is no longer a zombie of ours.
            assert!(matches!(
                waitpid(Pid::from_raw(child.pid as i32), Some(WaitPidFlag::WNOHANG)),
                Err(nix::errno::Errno::ECHILD)
            ));
            assert!(!signal_child(child, Signal::SIGKILL));
            assert_eq!(reap_child(child), ChildState::Exited);
        }

        #[tokio::test]
        async fn stale_generation_cannot_signal_or_reap_a_newer_child() {
            let child = spawn_sh("sleep 30");
            let stale = ChildPid {
                pid: child.pid,
                generation: child.generation - 1,
            };
            assert!(!signal_child(stale, Signal::SIGKILL));
            assert_eq!(reap_child(stale), ChildState::Exited);
            assert_eq!(reap_child(child), ChildState::Running, "untouched");

            assert!(signal_child(child, Signal::SIGKILL));
            assert_eq!(
                wait_child_exit(child, Duration::from_secs(10)).await,
                ChildState::Exited
            );
        }

        #[tokio::test]
        async fn stop_kills_a_child_that_ignores_sigterm_and_rpc() {
            let dir = tempfile::tempdir().unwrap();
            let (state, id) = state_for_mock(dir.path(), 1).await;
            let mut instance = state.instances.read().await[&id].clone();
            let child = spawn_sh("trap '' TERM; while :; do sleep 0.05; done");
            instance.pid = Some(child);

            let started = Instant::now();
            stop_instance_process_within(
                &state.config,
                &mut instance,
                Duration::from_millis(300),
                Duration::from_secs(10),
            )
            .await
            .expect("killed");
            assert!(instance.pid.is_none());
            assert!(started.elapsed() < Duration::from_secs(10));
            assert_eq!(reap_child(child), ChildState::Exited);
        }

        #[tokio::test]
        async fn stop_and_a_concurrent_monitor_reap_the_child_exactly_once() {
            let dir = tempfile::tempdir().unwrap();
            let (state, id) = state_for_mock(dir.path(), 1).await;
            let mut instance = state.instances.read().await[&id].clone();
            let child = spawn_sh("sleep 0.2");
            instance.pid = Some(child);

            let monitor = tokio::spawn(async move {
                while reap_child(child) == ChildState::Running {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            });
            stop_instance_process_within(
                &state.config,
                &mut instance,
                Duration::from_secs(5),
                Duration::from_secs(5),
            )
            .await
            .expect("stopped");
            monitor.await.unwrap();
            assert!(instance.pid.is_none());
            assert!(!signal_child(child, Signal::SIGKILL));
        }

        #[tokio::test]
        async fn crashed_startup_fails_fast_and_cleanup_sends_no_stale_signal() {
            let dir = tempfile::tempdir().unwrap();
            let (state, id) = state_for_mock(dir.path(), 1).await;
            let mut instance = state.instances.read().await[&id].clone();
            fs::create_dir_all(&instance.datadir).unwrap();
            fs::write(instance.datadir.join("dogecoind.log"), "boom\n").unwrap();
            let (rpc_port, p2p_port) = state.allocate_ports().await.expect("ports");
            instance.rpc_port = rpc_port;
            instance.p2p_port = p2p_port;
            instance.pid = Some(spawn_sh("exit 1"));

            let started = Instant::now();
            let err = wait_for_rpc(&state.config, &instance, Duration::from_secs(120))
                .await
                .expect_err("child exited");
            assert!(err.to_string().contains("exited prematurely"), "{}", err);
            assert!(err.to_string().contains("boom"));
            assert!(started.elapsed() < Duration::from_secs(30));

            let child = instance.pid.unwrap();
            cleanup_instance(&state, instance.clone()).await;
            assert!(!signal_child(child, Signal::SIGKILL));
            assert!(!instance.datadir.exists());
            assert!(!state.allocated_ports.read().await.contains(&rpc_port));
        }

        #[tokio::test]
        async fn cleanup_keeps_datadir_and_ports_until_a_stuck_child_exits() {
            let dir = tempfile::tempdir().unwrap();
            let (state, id) = state_for_mock(dir.path(), 1).await;
            let mut instance = state.instances.read().await[&id].clone();
            fs::create_dir_all(&instance.datadir).unwrap();
            let (rpc_port, p2p_port) = state.allocate_ports().await.expect("ports");
            instance.rpc_port = rpc_port;
            instance.p2p_port = p2p_port;
            // Survives the cleanup signal (SIGTERM stands in for a SIGKILL that
            // has not taken effect yet). Wait until the trap is installed.
            let ready = dir.path().join("ready");
            let child = spawn_sh(&format!(
                "trap '' TERM; touch '{}'; while :; do sleep 0.05; done",
                ready.display()
            ));
            instance.pid = Some(child);
            let deadline = Instant::now() + Duration::from_secs(10);
            while !ready.exists() {
                assert!(Instant::now() < deadline, "child did not start");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }

            cleanup_instance_within(
                &state,
                instance.clone(),
                Signal::SIGTERM,
                Duration::from_millis(200),
                Duration::from_millis(20),
            )
            .await;
            assert!(
                instance.datadir.exists(),
                "datadir kept while the child lives"
            );
            assert!(state.allocated_ports.read().await.contains(&rpc_port));
            assert_eq!(reap_child(child), ChildState::Running);

            assert!(signal_child(child, Signal::SIGKILL));
            let deadline = Instant::now() + Duration::from_secs(10);
            while instance.datadir.exists()
                || state.allocated_ports.read().await.contains(&rpc_port)
            {
                assert!(Instant::now() < deadline, "deferred cleanup did not finish");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            assert!(!state.allocated_ports.read().await.contains(&p2p_port));
        }

        // ---------------------------------------------------------------
        // Amounts, files, block bootstrap.
        // ---------------------------------------------------------------

        #[test]
        fn satoshi_parser_keeps_sign_and_rejects_overflow_and_extra_precision() {
            let sat = |text: &str| parse_value_to_satoshis(&serde_json::from_str(text).unwrap());
            assert_eq!(sat("1.5"), Ok(150_000_000));
            assert_eq!(sat("0.00000001"), Ok(1));
            assert_eq!(sat("12"), Ok(1_200_000_000));
            assert_eq!(sat("-0.5"), Ok(-50_000_000));
            assert_eq!(sat("-2.25"), Ok(-225_000_000));
            assert!(sat("100000000000").is_err(), "overflows i64 satoshis");
            assert!(sat("0.123456789").is_err(), "9 decimals");
            assert!(sat("\"1\"").is_err());
        }

        #[test]
        fn amount_sums_reject_overflow() {
            assert_eq!(checked_amount_sum(1, 2).unwrap(), 3);
            let err = checked_amount_sum(i64::MAX, 1).unwrap_err();
            assert_eq!(err.0, StatusCode::BAD_REQUEST);
            assert_eq!(err.1 .0["error"], "INSUFFICIENT_FUNDS");
        }

        #[test]
        fn atomic_writes_do_not_share_a_temp_file() {
            let dir = tempfile::tempdir().unwrap();
            let target = dir.path().join("instance.json");
            // A stale fixed-name temp path (here a directory) used to break
            // every later write.
            fs::create_dir_all(dir.path().join("instance.json.tmp")).unwrap();
            write_file_atomically(&target, b"one").unwrap();
            std::thread::scope(|scope| {
                for i in 0..8 {
                    let target = &target;
                    scope.spawn(move || {
                        write_file_atomically(target, format!("writer-{}", i).as_bytes()).unwrap()
                    });
                }
            });
            assert!(fs::read_to_string(&target).unwrap().starts_with("writer-"));
            let leftovers: Vec<_> = fs::read_dir(dir.path())
                .unwrap()
                .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
                .filter(|name| name.starts_with("instance.json.tmp."))
                .collect();
            assert!(leftovers.is_empty(), "{:?}", leftovers);
        }

        #[test]
        fn bootstrap_blocks_uses_absolute_links_and_numeric_file_order() {
            let dir = tempfile::tempdir().unwrap();
            let src = dir.path().join("source").join("blocks");
            fs::create_dir_all(src.join("index")).unwrap();
            for name in [
                "blk00000.dat",
                "blk99999.dat",
                "blk100000.dat",
                "rev99999.dat",
                "rev100000.dat",
            ] {
                fs::write(src.join(name), name).unwrap();
            }
            let dst = dir.path().join("dst").join("blocks");

            // A relative source path, as a relative SOURCE_DATADIR produces.
            let cwd = std::env::current_dir().unwrap();
            let relative_src = pathdiff_relative(&src, &cwd);
            bootstrap_blocks(&relative_src, &dst, false).unwrap();

            for name in ["blk00000.dat", "blk99999.dat", "rev99999.dat"] {
                let path = dst.join(name);
                assert!(
                    fs::symlink_metadata(&path)
                        .unwrap()
                        .file_type()
                        .is_symlink(),
                    "{}",
                    name
                );
                assert!(fs::read_link(&path).unwrap().is_absolute(), "{}", name);
                assert_eq!(fs::read_to_string(&path).unwrap(), name, "link resolves");
            }
            // The newest file (highest number) is the writable physical copy.
            for name in ["blk100000.dat", "rev100000.dat"] {
                let meta = fs::symlink_metadata(dst.join(name)).unwrap();
                assert!(meta.file_type().is_file(), "{} must be a copy", name);
            }
        }

        /// `target` expressed relative to `base` (both absolute).
        fn pathdiff_relative(target: &FsPath, base: &FsPath) -> PathBuf {
            let target: Vec<_> = target.components().collect();
            let base: Vec<_> = base.components().collect();
            let common = target.iter().zip(&base).take_while(|(a, b)| a == b).count();
            let mut relative = PathBuf::new();
            for _ in common..base.len() {
                relative.push("..");
            }
            for component in &target[common..] {
                relative.push(component.as_os_str());
            }
            relative
        }

        #[test]
        fn block_files_sort_by_number() {
            let mut names = vec![
                "blk100000.dat",
                "blk99999.dat",
                "blk00001.dat",
                "blkfoo.dat",
            ];
            names.sort_by_key(|name| block_file_sort_key(name));
            assert_eq!(
                names,
                [
                    "blk00001.dat",
                    "blk99999.dat",
                    "blk100000.dat",
                    "blkfoo.dat"
                ]
            );
        }
    }
}
