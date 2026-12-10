//! Server configuration: the `Config` struct, environment-variable defaults and startup validation.

use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use tracing::{info, warn};

use crate::api::auth::validate_api_auth;
use crate::api::rpc_proxy::RpcProxyPolicy;
use crate::prepared_volume::provisioner::sanitize_k8s_name;
use crate::rpc::cli_credential_is_representable;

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

    /// Optional per-fork block-index scan thread cap (1..=64).
    #[serde(default)]
    pub shadowfork_scan_threads: Option<u8>,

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

    /// Temporary compatibility for RPC clients using `?api_key=`.
    #[serde(default = "default_allow_query_api_key")]
    pub allow_query_api_key: bool,

    /// Exact browser origins allowed by CORS; empty disables CORS.
    #[serde(default)]
    pub cors_allowed_origins: Vec<String>,
}

impl Config {
    /// Read the configuration from environment variables, with defaults.
    pub(crate) fn from_env() -> anyhow::Result<Self> {
        Ok(Config {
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
                user: std::env::var("TESTNET_RPC_USER")
                    .unwrap_or_else(|_| "shadowfork".to_string()),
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
            shadowfork_scan_threads: parse_scan_threads(
                std::env::var("SHADOWFORK_SCAN_THREADS").ok().as_deref(),
            )?,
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
                    .expect("SOURCE_DATADIR env var required (e.g., /var/lib/dogecoin/testnet3)"),
            ),
            network: default_network(),
            allow_query_api_key: query_api_key_enabled(
                std::env::var("ALLOW_QUERY_API_KEY").ok().as_deref(),
            )?,
            cors_allowed_origins: std::env::var("CORS_ALLOWED_ORIGINS")
                .unwrap_or_default()
                .split(',')
                .map(str::trim)
                .filter(|origin| !origin.is_empty())
                .map(str::to_owned)
                .collect(),
        })
    }

    /// Log the effective configuration at startup.
    pub(crate) fn log_summary(&self) {
        info!("  Bind address: {}", self.bind_addr);
        info!(
            "  API auth: {}",
            if self.api_key.is_some() {
                "X-API-Key required"
            } else {
                "DISABLED (ALLOW_UNAUTHENTICATED=true, loopback only)"
            }
        );
        info!("  RPC query API keys allowed: {}", self.allow_query_api_key);
        info!("  CORS allowed origins: {:?}", self.cors_allowed_origins);
        info!("  RPC proxy methods: {}", self.rpc_proxy.describe());
        info!("  Data root: {:?}", self.data_root);
        info!("  Source datadir: {:?}", self.source_datadir);
        info!(
            "  Testnet RPC: {}:{}",
            self.testnet_rpc.host, self.testnet_rpc.port
        );
        info!("  Port range: {:?}", self.port_range);
        info!("  Max instances: {}", self.max_instances);
        info!("  Instance backend: {:?}", self.instance_backend);
        info!("  Max concurrent creates: {}", self.max_concurrent_creates);
        info!("  Default use reflinks: {}", self.default_use_reflinks);
        info!("  Instance dbcache MiB: {}", self.instance_dbcache_mb);
        info!("  Instance maxmempool MiB: {}", self.instance_maxmempool_mb);
        info!(
            "  Instance RPC capacity: workqueue={}, threads={}",
            self.instance_rpc_workqueue, self.instance_rpc_threads
        );
        if self.instance_backend == InstanceBackend::PreparedVolume {
            info!(
            "  Prepared-volume: provisioner={} namespace={} resource_scope={} snapshot_id={:?} base_height={:?} max_forward_blocks={} image={}",
            self.prepared_volume.provisioner.display(),
            self.prepared_volume.namespace,
            self.prepared_volume.resource_scope,
            self.prepared_volume.snapshot_id,
            self.prepared_volume.base_height,
            self.prepared_volume.max_forward_blocks,
            self.prepared_volume.image
        );
            if self.prepared_volume.base_height.is_none() {
                warn!(
                "PREPARED_VOLUME_BASE_HEIGHT is unset; oversized above-base prepared-volume requests can only be rejected after provisioning reports its actual base height"
            );
            }
        }
        info!("  Source height marker: {:?}", self.source_height_marker);
        info!(
            "  Source flush before copy: {} (timeout_s={})",
            self.source_flush_before_copy, self.source_flush_timeout_secs
        );
        info!(
            "  Instance startup timeout seconds: {}",
            self.instance_startup_timeout_secs
        );
        info!("  Warm pool size: {}", self.warm_pool_size);
        info!(
            "  Stale warning age seconds: {}",
            self.stale_instance_warning_age_secs
        );
        info!(
            "  GC default minimum age seconds: {}",
            self.gc_default_min_age_secs
        );
        info!("  GC default limit: {}", self.gc_default_limit);
        info!(
            "  Recovery auto cleanup stale prepared-volume metadata: {}",
            self.recovery_auto_cleanup_stale
        );
    }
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
const DEFAULT_PREPARED_VOLUME_MAX_FORWARD_BLOCKS: u64 = 10_000;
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

pub(crate) fn default_bind_addr() -> String {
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

pub(crate) fn default_port_range() -> (u16, u16) {
    (32000, 32100)
}

pub(crate) fn default_max_instances() -> usize {
    std::env::var("MAX_INSTANCES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1)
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

pub(crate) fn default_max_concurrent_creates() -> usize {
    std::env::var("MAX_CONCURRENT_CREATES")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|v| *v > 0)
        .unwrap_or(1)
}

pub(crate) fn default_use_reflinks() -> bool {
    env_bool("DEFAULT_USE_REFLINKS")
}

pub(crate) fn env_bool(name: &str) -> bool {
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

pub(crate) fn default_instance_dbcache_mb() -> u64 {
    std::env::var("INSTANCE_DBCACHE_MB")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|v| *v > 0)
        .unwrap_or(50)
}

pub(crate) fn default_instance_maxmempool_mb() -> u64 {
    std::env::var("INSTANCE_MAXMEMPOOL_MB")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|v| *v > 0)
        .unwrap_or(50)
}

pub(crate) fn default_instance_rpc_workqueue() -> u64 {
    std::env::var("INSTANCE_RPC_WORKQUEUE")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|v| *v > 0)
        .unwrap_or(128)
}

pub(crate) fn default_instance_rpc_threads() -> u64 {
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
    std::env::var("PREPARED_VOLUME_NAMESPACE").unwrap_or_else(|_| "shadowfork".to_string())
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
        .unwrap_or(3000)
}

fn default_prepared_volume_throughput() -> u64 {
    std::env::var("PREPARED_VOLUME_THROUGHPUT")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|v| *v > 0)
        .unwrap_or(125)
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

pub(crate) fn default_source_flush_before_copy() -> bool {
    env_bool("SOURCE_FLUSH_BEFORE_COPY")
}

pub(crate) fn default_source_flush_timeout_secs() -> u64 {
    std::env::var("SOURCE_FLUSH_TIMEOUT_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|v| *v > 0)
        .unwrap_or(300)
}

pub(crate) fn default_instance_startup_timeout_secs() -> u64 {
    std::env::var("INSTANCE_STARTUP_TIMEOUT_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|v| *v > 0)
        .unwrap_or(1800)
}

pub(crate) fn default_warm_pool_size() -> usize {
    std::env::var("WARM_POOL_SIZE")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}

pub(crate) fn default_stale_instance_warning_age_secs() -> u64 {
    std::env::var("STALE_INSTANCE_WARNING_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|v| *v > 0)
        .unwrap_or(6 * 60 * 60)
}

pub(crate) fn default_gc_default_min_age_secs() -> u64 {
    std::env::var("GC_DEFAULT_MIN_AGE_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|v| *v > 0)
        .unwrap_or(24 * 60 * 60)
}

pub(crate) fn default_gc_default_limit() -> usize {
    std::env::var("GC_DEFAULT_LIMIT")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|v| *v > 0)
        .unwrap_or(10)
}

pub(crate) fn default_recovery_auto_cleanup_stale() -> bool {
    env_bool("RECOVERY_AUTO_CLEANUP_STALE")
}

fn default_allow_query_api_key() -> bool {
    false
}

fn query_api_key_enabled(value: Option<&str>) -> anyhow::Result<bool> {
    value
        .map(|value| {
            parse_bool_env(value.trim())
                .ok_or_else(|| anyhow::anyhow!("ALLOW_QUERY_API_KEY must be true or false"))
        })
        .transpose()
        .map(|value| value.unwrap_or_else(default_allow_query_api_key))
}

/// Only serialized HTTP(S) origins are accepted: no wildcard, credentials,
/// path, query or fragment. Validated before recovery or any resource creation.
pub(crate) fn cors_origins(config: &Config) -> anyhow::Result<Vec<axum::http::HeaderValue>> {
    config
        .cors_allowed_origins
        .iter()
        .map(|origin| {
            let url = reqwest::Url::parse(origin)?;
            anyhow::ensure!(
            matches!(url.scheme(), "http" | "https")
                && url.origin().ascii_serialization() == *origin,
            "CORS_ALLOWED_ORIGINS must contain exact HTTP(S) origins (e.g. https://app.example.com)"
        );
            Ok(origin.parse()?)
        })
        .collect()
}

pub(crate) fn default_network() -> String {
    std::env::var("NETWORK").unwrap_or_else(|_| "test".to_string())
}

fn parse_scan_threads(raw: Option<&str>) -> anyhow::Result<Option<u8>> {
    raw.map(|raw| {
        raw.parse::<u8>()
            .ok()
            .filter(|n| (1..=64).contains(n))
            .ok_or_else(|| {
                anyhow::anyhow!("SHADOWFORK_SCAN_THREADS must be an integer between 1 and 64")
            })
    })
    .transpose()
}

/// Startup checks that must pass before the server touches any instance.
/// Returns warnings to log. Pure apart from reading `config`, so it is unit-tested.
pub(crate) fn validate_startup_config(config: &Config) -> anyhow::Result<Vec<String>> {
    let mut warnings = Vec::new();
    cors_origins(config)?;
    if config
        .shadowfork_scan_threads
        .is_some_and(|n| !(1..=64).contains(&n))
    {
        anyhow::bail!("SHADOWFORK_SCAN_THREADS must be an integer between 1 and 64");
    }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::test_config;

    #[test]
    fn scan_threads_are_optional_and_bounded() {
        assert_eq!(parse_scan_threads(None).unwrap(), None);
        for n in ["1", "2", "8", "64"] {
            assert_eq!(
                parse_scan_threads(Some(n)).unwrap(),
                Some(n.parse().unwrap())
            );
        }
        for bad in ["", "0", "65", "256", "-1", "1.5", "two", "2\nshadowfork=0"] {
            assert!(parse_scan_threads(Some(bad)).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn query_api_key_flag_defaults_off_and_rejects_typos() {
        assert!(!query_api_key_enabled(None).unwrap());
        for value in ["true", "1", "yes", "on"] {
            assert!(query_api_key_enabled(Some(value)).unwrap());
        }
        for value in ["false", "0", "no", "off", " false "] {
            assert!(!query_api_key_enabled(Some(value)).unwrap());
        }
        for value in ["", "flase", "disabled"] {
            assert!(query_api_key_enabled(Some(value)).is_err());
        }
    }

    #[test]
    fn cors_rejects_wildcards_and_non_origin_urls() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = test_config(dir.path().into());
        for bad in [
            "*",
            "null",
            "https://example.com/",
            "https://example.com/path",
            "https://user:pass@example.com",
            "https://example.com?q=1",
            "https://example.com#fragment",
            "file:///tmp",
        ] {
            config.cors_allowed_origins = vec![bad.into()];
            assert!(cors_origins(&config).is_err(), "{bad}");
        }
        config.cors_allowed_origins =
            vec!["https://example.com".into(), "http://localhost:3000".into()];
        assert_eq!(cors_origins(&config).unwrap().len(), 2);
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
}
