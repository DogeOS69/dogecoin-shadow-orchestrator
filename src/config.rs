//! Server configuration: the `Config` struct, environment-variable defaults and startup validation.

use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use tracing::{info, warn};

use crate::api::auth::validate_api_auth;
use crate::api::rpc_proxy::RpcProxyPolicy;
use crate::prepared_volume::provisioner::sanitize_k8s_name;
use crate::rpc::cli_credential_is_representable;

/// Immutable startup snapshot; tests parse explicit maps without global env races.
struct Environment(std::collections::BTreeMap<std::ffi::OsString, std::ffi::OsString>);

impl Environment {
    fn capture() -> Self {
        Self(std::env::vars_os().collect())
    }
    fn optional(&self, name: &str) -> anyhow::Result<Option<String>> {
        self.0
            .get(std::ffi::OsStr::new(name))
            .map(|v| {
                v.to_str()
                    .map(str::to_owned)
                    .ok_or_else(|| anyhow::anyhow!("{} must contain valid Unicode", name))
            })
            .transpose()
    }
    fn string(&self, name: &str, default: String) -> anyhow::Result<String> {
        Ok(self.optional(name)?.unwrap_or(default))
    }
    fn required(&self, name: &str) -> anyhow::Result<String> {
        self.optional(name)?
            .ok_or_else(|| anyhow::anyhow!("{} env var required", name))
    }
    fn nonempty(&self, name: &str) -> anyhow::Result<Option<String>> {
        Ok(self.optional(name)?.filter(|v| !v.trim().is_empty()))
    }
    fn trimmed_nonempty(&self, name: &str) -> anyhow::Result<Option<String>> {
        Ok(self.nonempty(name)?.map(|v| v.trim().to_owned()))
    }
    fn boolean(&self, name: &str, default: bool) -> anyhow::Result<bool> {
        self.optional(name)?
            .map(|v| {
                parse_bool_env(&v).ok_or_else(|| {
                    anyhow::anyhow!("{} must be true/false, 1/0, yes/no or on/off", name)
                })
            })
            .transpose()
            .map(|v| v.unwrap_or(default))
    }
    fn number<T>(&self, name: &str, default: T, positive: bool, trim: bool) -> anyhow::Result<T>
    where
        T: std::str::FromStr + Default + PartialOrd,
    {
        self.optional(name)?
            .map(|v| {
                let raw = if trim { v.trim() } else { &v };
                raw.parse::<T>()
                    .ok()
                    .filter(|n| !positive || *n > T::default())
                    .ok_or_else(|| {
                        anyhow::anyhow!(
                            "{} must be {}integer within range",
                            name,
                            if positive {
                                "a positive "
                            } else {
                                "a nonnegative "
                            }
                        )
                    })
            })
            .transpose()
            .map(|v| v.unwrap_or(default))
    }
}

/// Server configuration
#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    #[serde(skip, default = "crate::rpc::rpc_http_client")]
    pub rpc_client: reqwest::Client,
    pub server: ServerConfig,
    pub source: SourceConfig,
    pub instance: InstanceConfig,
    pub maintenance: MaintenanceConfig,
    pub prepared_volume: PreparedVolumeConfig,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ServerConfig {
    /// HTTP server bind address
    #[serde(default = "default_bind_addr")]
    pub bind_addr: String,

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

    /// Temporary compatibility for RPC clients using `?api_key=`.
    #[serde(default = "default_allow_query_api_key")]
    pub allow_query_api_key: bool,

    /// Exact browser origins allowed by CORS; empty disables CORS.
    #[serde(default)]
    pub cors_allowed_origins: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SourceConfig {
    /// Testnet node RPC configuration
    pub testnet_rpc: RpcConfig,

    /// Path to source node's chain data directory (e.g., ~/.dogecoin/testnet3/).
    /// Must contain blocks/ (with blocks/index/) and chainstate/.
    /// The source node should be stopped when the orchestrator is started.
    pub source_datadir: PathBuf,

    /// Dogecoin network: "main", "test", or "regtest".
    /// Controls the `shadowforkchain` parameter in the generated dogecoind config.
    /// Must match the source chain data.
    #[serde(default = "default_network")]
    pub network: String,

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
}

#[derive(Debug, Clone, Deserialize)]
pub struct InstanceConfig {
    /// Path to dogecoind binary
    pub dogecoind_path: PathBuf,

    /// Legacy setting retained for environment compatibility; HTTP RPC ignores it.
    #[allow(dead_code)]
    pub dogecoin_cli_path: PathBuf,

    /// Base directory for shadow fork data directories
    #[serde(default = "default_data_root")]
    pub data_root: PathBuf,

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

    /// Default timeout for per-fork dogecoind startup during create, in seconds.
    /// Request body `startup_timeout_secs` overrides this for slow bootstrap paths.
    #[serde(default = "default_instance_startup_timeout_secs")]
    pub instance_startup_timeout_secs: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct MaintenanceConfig {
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
}

impl Config {
    /// Read the configuration from environment variables, with defaults.
    pub(crate) fn from_env() -> anyhow::Result<Self> {
        Self::from_environment(&Environment::capture())
    }

    fn from_environment(env: &Environment) -> anyhow::Result<Self> {
        let mut config = Self {
            rpc_client: crate::rpc::rpc_http_client(),
            server: ServerConfig {
                bind_addr: env.string("LISTEN_ADDR", default_bind_addr())?,
                api_key: env.optional("API_KEY")?,
                allow_unauthenticated: env.boolean("ALLOW_UNAUTHENTICATED", false)?,
                rpc_proxy: RpcProxyPolicy::from_values(
                    env.boolean("RPC_PROXY_ALLOW_ALL_METHODS", false)?,
                    &env.string("RPC_PROXY_EXTRA_METHODS", String::new())?,
                )?,
                allow_query_api_key: query_api_key_enabled(
                    env.optional("ALLOW_QUERY_API_KEY")?.as_deref(),
                )?,
                cors_allowed_origins: env
                    .string("CORS_ALLOWED_ORIGINS", String::new())?
                    .split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
                    .collect(),
            },
            source: SourceConfig {
                testnet_rpc: RpcConfig {
                    host: env.string("TESTNET_RPC_HOST", "127.0.0.1".into())?,
                    port: env.number("TESTNET_RPC_PORT", 44555_u16, false, false)?,
                    user: env.string("TESTNET_RPC_USER", "shadowfork".into())?,
                    password: env.string("TESTNET_RPC_PASS", String::new())?,
                },
                source_datadir: env.required("SOURCE_DATADIR")?.into(),
                network: env.string("NETWORK", default_network())?,
                source_height_marker: env.nonempty("SOURCE_HEIGHT_MARKER")?.map(PathBuf::from),
                source_flush_before_copy: env.boolean("SOURCE_FLUSH_BEFORE_COPY", false)?,
                source_flush_timeout_secs: env.number(
                    "SOURCE_FLUSH_TIMEOUT_SECS",
                    300,
                    true,
                    false,
                )?,
            },
            instance: InstanceConfig {
                dogecoind_path: env
                    .string("DOGECOIND_PATH", "/opt/dogecoin/bin/dogecoind".into())?
                    .into(),
                dogecoin_cli_path: env
                    .string("DOGECOIN_CLI_PATH", "/opt/dogecoin/bin/dogecoin-cli".into())?
                    .into(),
                data_root: env
                    .optional("INSTANCE_BASE_DIR")?
                    .map(PathBuf::from)
                    .unwrap_or_else(default_data_root),
                port_range: default_port_range(),
                max_instances: env.number("MAX_INSTANCES", 1, false, false)?,
                instance_backend: match env
                    .string("INSTANCE_BACKEND", "local_copy".into())?
                    .as_str()
                {
                    "local_copy" => InstanceBackend::LocalCopy,
                    "prepared_volume" => InstanceBackend::PreparedVolume,
                    _ => anyhow::bail!("INSTANCE_BACKEND must be local_copy or prepared_volume"),
                },
                max_concurrent_creates: env.number("MAX_CONCURRENT_CREATES", 1, true, false)?,
                default_use_reflinks: env.boolean("DEFAULT_USE_REFLINKS", false)?,
                instance_dbcache_mb: env.number("INSTANCE_DBCACHE_MB", 50, true, false)?,
                instance_maxmempool_mb: env.number("INSTANCE_MAXMEMPOOL_MB", 50, true, false)?,
                instance_rpc_workqueue: env.number("INSTANCE_RPC_WORKQUEUE", 128, true, false)?,
                instance_rpc_threads: env.number("INSTANCE_RPC_THREADS", 16, true, false)?,
                shadowfork_scan_threads: parse_scan_threads(
                    env.optional("SHADOWFORK_SCAN_THREADS")?.as_deref(),
                )?,
                instance_startup_timeout_secs: env.number(
                    "INSTANCE_STARTUP_TIMEOUT_SECS",
                    1800,
                    true,
                    false,
                )?,
            },
            maintenance: MaintenanceConfig {
                warm_pool_size: env.number("WARM_POOL_SIZE", 0, false, false)?,
                stale_instance_warning_age_secs: env.number(
                    "STALE_INSTANCE_WARNING_SECS",
                    21600,
                    true,
                    false,
                )?,
                gc_default_min_age_secs: env.number(
                    "GC_DEFAULT_MIN_AGE_SECS",
                    86400,
                    true,
                    false,
                )?,
                gc_default_limit: env.number("GC_DEFAULT_LIMIT", 10, true, false)?,
                recovery_auto_cleanup_stale: env.boolean("RECOVERY_AUTO_CLEANUP_STALE", false)?,
            },
            prepared_volume: PreparedVolumeConfig::default(),
        };
        let pv = &mut config.prepared_volume;
        pv.provisioner = env
            .optional("PREPARED_VOLUME_PROVISIONER")?
            .map(PathBuf::from)
            .unwrap_or_else(default_prepared_volume_provisioner);
        pv.namespace = env.string("PREPARED_VOLUME_NAMESPACE", pv.namespace.clone())?;
        pv.resource_scope = env
            .trimmed_nonempty("PREPARED_VOLUME_RESOURCE_SCOPE")?
            .or(env.trimmed_nonempty("SHADOWFORK_RESOURCE_SCOPE")?)
            .or(env.trimmed_nonempty("CLUSTER_NAME")?)
            .unwrap_or_else(|| sanitize_k8s_name(&format!("orchestrator-{}", pv.namespace)));
        pv.snapshot_id = env.nonempty("PREPARED_VOLUME_SNAPSHOT_ID")?;
        pv.availability_zone = env.nonempty("PREPARED_VOLUME_AVAILABILITY_ZONE")?;
        pv.storage_class = env.string("PREPARED_VOLUME_STORAGE_CLASS", pv.storage_class.clone())?;
        pv.node_name = env.nonempty("PREPARED_VOLUME_NODE_NAME")?;
        pv.image = env
            .optional("PREPARED_VOLUME_IMAGE")?
            .or(env.optional("DOGECOIN_IMAGE")?)
            .unwrap_or(pv.image.clone());
        pv.dogecoind_bin = env.string("PREPARED_VOLUME_DOGECOIND_BIN", pv.dogecoind_bin.clone())?;
        pv.volume_type = env.string("PREPARED_VOLUME_TYPE", pv.volume_type.clone())?;
        pv.iops = env.number("PREPARED_VOLUME_IOPS", 3000, true, false)?;
        pv.throughput = env.number("PREPARED_VOLUME_THROUGHPUT", 125, true, false)?;
        pv.skip_wallet_rescan = env.boolean("PREPARED_VOLUME_SKIP_WALLET_RESCAN", true)?;
        pv.memory_only_wallet = env.boolean("PREPARED_VOLUME_MEMORY_ONLY_WALLET", false)?;
        pv.trust_startup_cut = env.boolean("PREPARED_VOLUME_TRUST_STARTUP_CUT", false)?;
        pv.disable_wallet = env.boolean("PREPARED_VOLUME_DISABLE_WALLET", false)?;
        pv.wallet_file = env
            .nonempty("PREPARED_VOLUME_WALLET_FILE")?
            .unwrap_or(pv.wallet_file.clone());
        pv.wallet_keypool = env.number("PREPARED_VOLUME_WALLET_KEYPOOL", 1, false, false)?;
        pv.base_height = env
            .optional("PREPARED_VOLUME_BASE_HEIGHT")?
            .map(|_| env.number("PREPARED_VOLUME_BASE_HEIGHT", 1, true, true))
            .transpose()?;
        pv.max_forward_blocks = env.number(
            "PREPARED_VOLUME_MAX_FORWARD_BLOCKS",
            DEFAULT_PREPARED_VOLUME_MAX_FORWARD_BLOCKS,
            false,
            true,
        )?;
        config
            .server
            .bind_addr
            .parse::<std::net::SocketAddr>()
            .map_err(|_| anyhow::anyhow!("LISTEN_ADDR must be an IP address and port"))?;
        Ok(config)
    }

    /// Log the effective configuration at startup.
    pub(crate) fn log_summary(&self) {
        info!("  Bind address: {}", self.server.bind_addr);
        info!(
            "  API auth: {}",
            if self.server.api_key.is_some() {
                "X-API-Key required"
            } else {
                "DISABLED (ALLOW_UNAUTHENTICATED=true, loopback only)"
            }
        );
        info!(
            "  RPC query API keys allowed: {}",
            self.server.allow_query_api_key
        );
        info!(
            "  CORS allowed origins: {:?}",
            self.server.cors_allowed_origins
        );
        info!("  RPC proxy methods: {}", self.server.rpc_proxy.describe());
        info!("  Data root: {:?}", self.instance.data_root);
        info!("  Source datadir: {:?}", self.source.source_datadir);
        info!(
            "  Testnet RPC: {}:{}",
            self.source.testnet_rpc.host, self.source.testnet_rpc.port
        );
        info!("  Port range: {:?}", self.instance.port_range);
        info!("  Max instances: {}", self.instance.max_instances);
        info!("  Instance backend: {:?}", self.instance.instance_backend);
        info!(
            "  Max concurrent creates: {}",
            self.instance.max_concurrent_creates
        );
        info!(
            "  Default use reflinks: {}",
            self.instance.default_use_reflinks
        );
        info!(
            "  Instance dbcache MiB: {}",
            self.instance.instance_dbcache_mb
        );
        info!(
            "  Instance maxmempool MiB: {}",
            self.instance.instance_maxmempool_mb
        );
        info!(
            "  Instance RPC capacity: workqueue={}, threads={}",
            self.instance.instance_rpc_workqueue, self.instance.instance_rpc_threads
        );
        if self.instance.instance_backend == InstanceBackend::PreparedVolume {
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
        info!(
            "  Source height marker: {:?}",
            self.source.source_height_marker
        );
        info!(
            "  Source flush before copy: {} (timeout_s={})",
            self.source.source_flush_before_copy, self.source.source_flush_timeout_secs
        );
        info!(
            "  Instance startup timeout seconds: {}",
            self.instance.instance_startup_timeout_secs
        );
        info!("  Warm pool size: {}", self.maintenance.warm_pool_size);
        info!(
            "  Stale warning age seconds: {}",
            self.maintenance.stale_instance_warning_age_secs
        );
        info!(
            "  GC default minimum age seconds: {}",
            self.maintenance.gc_default_min_age_secs
        );
        info!("  GC default limit: {}", self.maintenance.gc_default_limit);
        info!(
            "  Recovery auto cleanup stale prepared-volume metadata: {}",
            self.maintenance.recovery_auto_cleanup_stale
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
    "127.0.0.1:8080".to_string()
}

fn default_data_root() -> PathBuf {
    dirs::data_local_dir()
        .unwrap_or_else(|| PathBuf::from("/tmp"))
        .join("shadow-orchestrator")
}

pub(crate) fn default_port_range() -> (u16, u16) {
    (32000, 32100)
}

pub(crate) fn default_max_instances() -> usize {
    1
}

fn default_instance_backend() -> InstanceBackend {
    InstanceBackend::LocalCopy
}

pub(crate) fn default_max_concurrent_creates() -> usize {
    1
}

pub(crate) fn default_use_reflinks() -> bool {
    false
}

fn parse_bool_env(value: &str) -> Option<bool> {
    match value.to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Some(true),
        "0" | "false" | "no" | "off" => Some(false),
        _ => None,
    }
}

pub(crate) fn default_instance_dbcache_mb() -> u64 {
    50
}

pub(crate) fn default_instance_maxmempool_mb() -> u64 {
    50
}

pub(crate) fn default_instance_rpc_workqueue() -> u64 {
    128
}

pub(crate) fn default_instance_rpc_threads() -> u64 {
    16
}

fn default_prepared_volume_provisioner() -> PathBuf {
    PathBuf::from("/opt/shadow-orchestrator/scripts/prepared_volume_instance.sh")
}

fn default_prepared_volume_namespace() -> String {
    "shadowfork".to_string()
}

fn default_prepared_volume_resource_scope() -> String {
    sanitize_k8s_name(&format!(
        "orchestrator-{}",
        default_prepared_volume_namespace()
    ))
}

fn default_prepared_volume_snapshot_id() -> Option<String> {
    None
}

fn default_prepared_volume_availability_zone() -> Option<String> {
    None
}

fn default_prepared_volume_storage_class() -> String {
    "gp3-xfs-retain".to_string()
}

fn default_prepared_volume_node_name() -> Option<String> {
    None
}

fn default_prepared_volume_image() -> String {
    PREPARED_VOLUME_PLACEHOLDER_IMAGE.to_string()
}

fn default_prepared_volume_dogecoind_bin() -> String {
    "/usr/local/bin/dogecoind".to_string()
}

fn default_prepared_volume_type() -> String {
    "gp3".to_string()
}

fn default_prepared_volume_iops() -> u64 {
    3000
}

fn default_prepared_volume_throughput() -> u64 {
    125
}

fn default_prepared_volume_disable_wallet() -> bool {
    false
}

fn default_prepared_volume_skip_wallet_rescan() -> bool {
    true
}

fn default_prepared_volume_memory_only_wallet() -> bool {
    false
}

fn default_prepared_volume_trust_startup_cut() -> bool {
    false
}

fn default_prepared_volume_wallet_file() -> String {
    "shadowfork-wallet.dat".to_string()
}

fn default_prepared_volume_wallet_keypool() -> u64 {
    1
}

fn default_prepared_volume_base_height() -> Option<u64> {
    None
}

fn default_prepared_volume_max_forward_blocks() -> u64 {
    DEFAULT_PREPARED_VOLUME_MAX_FORWARD_BLOCKS
}

fn default_source_height_marker() -> Option<PathBuf> {
    None
}

pub(crate) fn default_source_flush_before_copy() -> bool {
    false
}

pub(crate) fn default_source_flush_timeout_secs() -> u64 {
    300
}

pub(crate) fn default_instance_startup_timeout_secs() -> u64 {
    1800
}

pub(crate) fn default_warm_pool_size() -> usize {
    0
}

pub(crate) fn default_stale_instance_warning_age_secs() -> u64 {
    6 * 60 * 60
}

pub(crate) fn default_gc_default_min_age_secs() -> u64 {
    24 * 60 * 60
}

pub(crate) fn default_gc_default_limit() -> usize {
    10
}

pub(crate) fn default_recovery_auto_cleanup_stale() -> bool {
    false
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
        .server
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
    "test".to_string()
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
        .instance
        .shadowfork_scan_threads
        .is_some_and(|n| !(1..=64).contains(&n))
    {
        anyhow::bail!("SHADOWFORK_SCAN_THREADS must be an integer between 1 and 64");
    }
    if !matches!(config.source.network.as_str(), "test" | "main") {
        anyhow::bail!(
            "NETWORK={} is unsupported; Dogecoin shadowfork source chains must be 'test' or 'main'",
            config.source.network
        );
    }
    if config.instance.instance_backend == InstanceBackend::PreparedVolume
        && config.prepared_volume.image == PREPARED_VOLUME_PLACEHOLDER_IMAGE
    {
        anyhow::bail!(
            "INSTANCE_BACKEND=prepared_volume requires PREPARED_VOLUME_IMAGE or DOGECOIN_IMAGE to point at the reviewed Dogecoin shadowfork runtime image; refusing placeholder {}",
            PREPARED_VOLUME_PLACEHOLDER_IMAGE
        );
    }
    if config.instance.instance_backend == InstanceBackend::PreparedVolume
        && config.prepared_volume.resource_scope.trim().is_empty()
    {
        anyhow::bail!(
            "INSTANCE_BACKEND=prepared_volume requires a non-empty PREPARED_VOLUME_RESOURCE_SCOPE, SHADOWFORK_RESOURCE_SCOPE, or CLUSTER_NAME"
        );
    }
    if config.source.testnet_rpc.password.is_empty() {
        anyhow::bail!(
            "TESTNET_RPC_PASS is required: set it to the source node's rpcpassword (there is no default)"
        );
    }
    for (name, value) in [
        ("TESTNET_RPC_USER", &config.source.testnet_rpc.user),
        ("TESTNET_RPC_PASS", &config.source.testnet_rpc.password),
    ] {
        if !cli_credential_is_representable(value) {
            anyhow::bail!(
                "{} must not contain '#', line breaks, NUL bytes or leading/trailing whitespace (dogecoin-cli reads it from a dogecoin.conf-style file)",
                name
            );
        }
    }
    warnings.extend(validate_api_auth(
        &config.server.bind_addr,
        config.server.api_key.as_deref(),
        config.server.allow_unauthenticated,
    )?);
    if config.server.rpc_proxy.allow_all_methods {
        warnings.push(
            "RPC_PROXY_ALLOW_ALL_METHODS=true: the RPC proxy forwards every method, including wallet key export (dumpprivkey/dumpwallet), file writes (backupwallet) and stop"
                .to_string(),
        );
    }
    Ok(warnings)
}

/// The administrative snapshot command needs only source paths, not server auth.
pub(crate) struct SnapshotCommandConfig {
    pub dogecoind: PathBuf,
    pub source_datadir: PathBuf,
    pub network: String,
}

impl SnapshotCommandConfig {
    pub(crate) fn from_env() -> anyhow::Result<Self> {
        let env = Environment::capture();
        Ok(Self {
            dogecoind: env
                .string("DOGECOIND_PATH", "/opt/dogecoin/bin/dogecoind".into())?
                .into(),
            source_datadir: env.required("SOURCE_DATADIR")?.into(),
            network: env.string("NETWORK", default_network())?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::test_config;
    fn environment(values: &[(&str, &str)]) -> Environment {
        Environment(
            values
                .iter()
                .map(|(k, v)| ((*k).into(), (*v).into()))
                .collect(),
        )
    }

    #[test]
    fn configuration_defaults_are_independent_of_process_environment() {
        let config =
            Config::from_environment(&environment(&[("SOURCE_DATADIR", "/source")])).unwrap();
        assert_eq!(config.instance.port_range, (32000, 32100));
        assert_eq!(config.instance.max_instances, 1);
        assert_eq!(config.instance.max_concurrent_creates, 1);
        assert_eq!(config.instance.instance_dbcache_mb, 50);
        assert_eq!(config.instance.instance_maxmempool_mb, 50);
        assert_eq!(config.instance.instance_rpc_workqueue, 128);
        assert_eq!(config.instance.instance_rpc_threads, 16);
        assert_eq!(config.instance.instance_startup_timeout_secs, 1800);
        assert_eq!(config.source.source_flush_timeout_secs, 300);
        assert_eq!(config.source.testnet_rpc.port, 44555);
        assert_eq!(config.source.network, "test");
        assert_eq!(config.maintenance.stale_instance_warning_age_secs, 21600);
        assert_eq!(config.maintenance.gc_default_min_age_secs, 86400);
        assert_eq!(config.maintenance.gc_default_limit, 10);
        assert_eq!(config.maintenance.warm_pool_size, 0);
        assert_eq!(config.prepared_volume.iops, 3000);
        assert_eq!(config.prepared_volume.throughput, 125);
        assert_eq!(config.prepared_volume.wallet_keypool, 1);
        assert_eq!(config.prepared_volume.max_forward_blocks, 10000);
        assert!(config.prepared_volume.skip_wallet_rescan);
        assert_eq!(
            config.prepared_volume.resource_scope,
            "orchestrator-shadowfork"
        );
        assert!(Config::from_environment(&environment(&[]))
            .unwrap_err()
            .to_string()
            .contains("SOURCE_DATADIR"));
    }

    #[test]
    fn configuration_rejects_invalid_numbers_and_booleans_with_variable_names() {
        for name in [
            "MAX_INSTANCES",
            "MAX_CONCURRENT_CREATES",
            "INSTANCE_DBCACHE_MB",
            "INSTANCE_MAXMEMPOOL_MB",
            "INSTANCE_RPC_WORKQUEUE",
            "INSTANCE_RPC_THREADS",
            "INSTANCE_STARTUP_TIMEOUT_SECS",
            "WARM_POOL_SIZE",
            "SOURCE_FLUSH_TIMEOUT_SECS",
            "STALE_INSTANCE_WARNING_SECS",
            "GC_DEFAULT_MIN_AGE_SECS",
            "GC_DEFAULT_LIMIT",
            "TESTNET_RPC_PORT",
            "PREPARED_VOLUME_IOPS",
            "PREPARED_VOLUME_THROUGHPUT",
            "PREPARED_VOLUME_WALLET_KEYPOOL",
            "PREPARED_VOLUME_BASE_HEIGHT",
            "PREPARED_VOLUME_MAX_FORWARD_BLOCKS",
        ] {
            for value in ["", "abc", "-1", "1.5", "184467440737095516160"] {
                let err = Config::from_environment(&environment(&[
                    ("SOURCE_DATADIR", "/source"),
                    (name, value),
                ]))
                .unwrap_err();
                assert!(err.to_string().contains(name), "{name}: {err}");
            }
        }
        for name in [
            "MAX_CONCURRENT_CREATES",
            "INSTANCE_DBCACHE_MB",
            "INSTANCE_MAXMEMPOOL_MB",
            "INSTANCE_RPC_WORKQUEUE",
            "INSTANCE_RPC_THREADS",
            "INSTANCE_STARTUP_TIMEOUT_SECS",
            "SOURCE_FLUSH_TIMEOUT_SECS",
            "STALE_INSTANCE_WARNING_SECS",
            "GC_DEFAULT_MIN_AGE_SECS",
            "GC_DEFAULT_LIMIT",
            "PREPARED_VOLUME_IOPS",
            "PREPARED_VOLUME_THROUGHPUT",
            "PREPARED_VOLUME_BASE_HEIGHT",
        ] {
            assert!(Config::from_environment(&environment(&[
                ("SOURCE_DATADIR", "/source"),
                (name, "0")
            ]))
            .unwrap_err()
            .to_string()
            .contains(name));
        }
        for name in [
            "ALLOW_UNAUTHENTICATED",
            "DEFAULT_USE_REFLINKS",
            "SOURCE_FLUSH_BEFORE_COPY",
            "RECOVERY_AUTO_CLEANUP_STALE",
            "RPC_PROXY_ALLOW_ALL_METHODS",
            "PREPARED_VOLUME_SKIP_WALLET_RESCAN",
            "PREPARED_VOLUME_DISABLE_WALLET",
            "PREPARED_VOLUME_MEMORY_ONLY_WALLET",
            "PREPARED_VOLUME_TRUST_STARTUP_CUT",
        ] {
            for value in ["", "treu", "2"] {
                assert!(Config::from_environment(&environment(&[
                    ("SOURCE_DATADIR", "/source"),
                    (name, value)
                ]))
                .unwrap_err()
                .to_string()
                .contains(name));
            }
            for value in [
                "true", "TRUE", "yes", "1", "on", "false", "FALSE", "no", "0", "off",
            ] {
                Config::from_environment(&environment(&[
                    ("SOURCE_DATADIR", "/source"),
                    (name, value),
                ]))
                .unwrap();
            }
        }
    }

    #[test]
    fn configuration_preserves_aliases_zero_values_and_whitespace_rules() {
        let config = Config::from_environment(&environment(&[
            ("SOURCE_DATADIR", "/source"),
            ("MAX_INSTANCES", "0"),
            ("WARM_POOL_SIZE", "0"),
            ("PREPARED_VOLUME_WALLET_KEYPOOL", "0"),
            ("PREPARED_VOLUME_BASE_HEIGHT", " 123 "),
            ("PREPARED_VOLUME_MAX_FORWARD_BLOCKS", " 0 "),
            ("SHADOWFORK_RESOURCE_SCOPE", " alias "),
            ("DOGECOIN_IMAGE", "runtime:reviewed"),
        ]))
        .unwrap();
        assert_eq!(config.instance.max_instances, 0);
        assert_eq!(config.prepared_volume.wallet_keypool, 0);
        assert_eq!(config.prepared_volume.base_height, Some(123));
        assert_eq!(config.prepared_volume.max_forward_blocks, 0);
        assert_eq!(config.prepared_volume.resource_scope, "alias");
        assert_eq!(config.prepared_volume.image, "runtime:reviewed");
        for (name, value) in [
            ("INSTANCE_BACKEND", "prepared_volme"),
            ("LISTEN_ADDR", "not-an-address"),
            ("TESTNET_RPC_PORT", "65536"),
        ] {
            assert!(Config::from_environment(&environment(&[
                ("SOURCE_DATADIR", "/source"),
                (name, value)
            ]))
            .unwrap_err()
            .to_string()
            .contains(name));
        }
    }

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
            config.server.cors_allowed_origins = vec![bad.into()];
            assert!(cors_origins(&config).is_err(), "{bad}");
        }
        config.server.cors_allowed_origins =
            vec!["https://example.com".into(), "http://localhost:3000".into()];
        assert_eq!(cors_origins(&config).unwrap().len(), 2);
    }

    #[test]
    fn startup_config_requires_source_password_and_auth() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = test_config(dir.path().into());
        config.source.network = "test".into();
        config.server.allow_unauthenticated = false;
        config.server.api_key = Some("k".into());
        assert!(validate_startup_config(&config).unwrap().is_empty());

        let mut no_pass = config.clone();
        no_pass.source.testnet_rpc.password = String::new();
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
            bad_pass.source.testnet_rpc.password = bad.into();
            assert!(validate_startup_config(&bad_pass).is_err(), "{:?}", bad);
            let mut bad_user = config.clone();
            bad_user.source.testnet_rpc.user = bad.into();
            assert!(validate_startup_config(&bad_user).is_err(), "{:?}", bad);
        }

        let mut no_key = config.clone();
        no_key.server.api_key = None;
        assert!(validate_startup_config(&no_key).is_err());

        let mut all = config.clone();
        all.server.rpc_proxy.allow_all_methods = true;
        assert_eq!(validate_startup_config(&all).unwrap().len(), 1);
    }
}
