//! Shadow Fork Orchestrator Server
//!
//! HTTP API server for managing ephemeral shadow fork dogecoind instances.
//!
//! ## Architecture
//!
//! - Shadow fork instances: Ephemeral dogecoind processes in shadowfork mode
//! - This server: Manages instance lifecycle, port allocation, and RPC access
//! - Phase 1: Instances start from genesis with trivial PoW mining
//! - Phase 2 (planned): `step` endpoint to import blocks from a source chain node
//!
//! ## API Endpoints
//!
//! - POST   /v1/shadowforks       - Create a new shadow fork instance
//! - GET    /v1/shadowforks       - List all instances
//! - GET    /v1/shadowforks/{id}  - Get instance status
//! - DELETE /v1/shadowforks/{id}  - Stop and cleanup instance
//! - POST   /v1/shadowforks/{id}/mine - Mine blocks on instance

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use axum::{
    extract::{Path, State},
    http::StatusCode,
    response::IntoResponse,
    routing::{delete, get, post},
    Json, Router,
};
use nix::sys::signal::{self, Signal};
use nix::sys::wait::{waitpid, WaitPidFlag};
use nix::unistd::Pid;
use rand::Rng;
use serde::{Deserialize, Serialize};
use tokio::process::Command as TokioCommand;
use tokio::sync::RwLock;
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

    /// API key for authentication (optional)
    pub api_key: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RpcConfig {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
}

fn default_bind_addr() -> String {
    "127.0.0.1:8080".to_string()
}

fn default_data_root() -> PathBuf {
    dirs::data_local_dir()
        .unwrap_or_else(|| PathBuf::from("/tmp"))
        .join("shadow-orchestrator")
}

fn default_port_range() -> (u16, u16) {
    (32000, 32100)
}

fn default_max_instances() -> usize {
    10
}

// =============================================================================
// Instance Management
// =============================================================================

/// A running shadow fork instance
#[derive(Debug, Clone)]
pub struct ShadowInstance {
    pub id: Uuid,
    pub name: String,
    pub fork_height: u64,
    pub rpc_port: u16,
    pub p2p_port: u16,
    pub datadir: PathBuf,
    pub rpc_user: String,
    pub rpc_password: String,
    pub pid: Option<u32>,
    pub created_at: SystemTime,
    pub status: InstanceStatus,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum InstanceStatus {
    Starting,
    Running,
    Stopped,
    Failed,
}

/// Instance info returned by API (without process handle)
#[derive(Debug, Serialize)]
pub struct InstanceInfo {
    pub id: Uuid,
    pub name: String,
    pub fork_height: u64,
    pub rpc_port: u16,
    pub p2p_port: u16,
    pub rpc_url: String,
    pub rpc_user: String,
    pub rpc_password: String,
    pub status: InstanceStatus,
    pub created_at: u64,
}

impl From<&ShadowInstance> for InstanceInfo {
    fn from(inst: &ShadowInstance) -> Self {
        Self {
            id: inst.id,
            name: inst.name.clone(),
            fork_height: inst.fork_height,
            rpc_port: inst.rpc_port,
            p2p_port: inst.p2p_port,
            rpc_url: format!("http://127.0.0.1:{}", inst.rpc_port),
            rpc_user: inst.rpc_user.clone(),
            rpc_password: inst.rpc_password.clone(),
            status: inst.status,
            created_at: inst
                .created_at
                .duration_since(SystemTime::UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0),
        }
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
}

impl AppState {
    pub fn new(config: Config) -> Self {
        Self {
            config,
            instances: RwLock::new(HashMap::new()),
            allocated_ports: RwLock::new(HashSet::new()),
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

    let output = cmd.output().await?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        anyhow::bail!("dogecoin-cli {} failed: {}", method, stderr.trim());
    }
    Ok(String::from_utf8_lossy(&output.stdout).to_string())
}

/// Shell out to dogecoin-cli for an instance-specific RPC call
async fn call_rpc(
    config: &Config,
    instance: &ShadowInstance,
    method: &str,
    params: &[&str],
) -> anyhow::Result<String> {
    let args = vec![
        format!("-datadir={}", instance.datadir.display()),
        format!("-rpcport={}", instance.rpc_port),
        format!("-rpcuser={}", instance.rpc_user),
        format!("-rpcpassword={}", instance.rpc_password),
    ];
    run_cli(&config.dogecoin_cli_path, &args, method, params).await
}

/// Query the source testnet node via RPC
/// Phase 2: Used by the `step` endpoint to import blocks from the source chain.
#[allow(dead_code)]
async fn query_testnet_rpc(
    config: &Config,
    method: &str,
    params: &[&str],
) -> anyhow::Result<String> {
    let args = vec![
        format!("-rpcconnect={}", config.testnet_rpc.host),
        format!("-rpcport={}", config.testnet_rpc.port),
        format!("-rpcuser={}", config.testnet_rpc.user),
        format!("-rpcpassword={}", config.testnet_rpc.password),
    ];
    run_cli(&config.dogecoin_cli_path, &args, method, params).await
}

/// Generate dogecoin.conf for the shadow fork instance
fn generate_config(instance: &mut ShadowInstance) -> anyhow::Result<()> {
    // Generate random alphanumeric password
    const CHARS: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyz";
    let mut rng = rand::thread_rng();
    let password: String = (0..32)
        .map(|_| CHARS[rng.gen_range(0..CHARS.len())] as char)
        .collect();
    instance.rpc_password = password;

    let conf_content = format!(
        "# Shadow fork configuration (auto-generated)\n\
         shadowfork={fork_height}\n\
         shadowforkchain=test\n\
         shadowforkmaturity=1\n\
         \n\
         # Network isolation\n\
         listen=0\n\
         discover=0\n\
         dnsseed=0\n\
         \n\
         # RPC configuration\n\
         server=1\n\
         rpcport={rpc_port}\n\
         rpcuser={rpc_user}\n\
         rpcpassword={rpc_password}\n\
         rpcbind=127.0.0.1\n\
         rpcallowip=127.0.0.1\n",
        fork_height = instance.fork_height,
        rpc_port = instance.rpc_port,
        rpc_user = instance.rpc_user,
        rpc_password = instance.rpc_password,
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
    if reindex {
        cmd.arg("-reindex");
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

        match call_rpc(config, instance, "getblockchaininfo", &[]).await {
            Ok(_) => return Ok(()),
            Err(_) => {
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
    let cmdline_path = format!("/proc/{}/cmdline", pid);
    let is_dogecoind = std::fs::read_to_string(&cmdline_path)
        .map(|s| s.contains("dogecoind"))
        .unwrap_or(false);

    if is_dogecoind {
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
    }
    let _ = std::fs::remove_dir_all(&inst.datadir);
}

/// Perform all setup steps for a new instance: create datadir, copy chainstate,
/// generate config, spawn dogecoind, wait for RPC, and verify chain mode.
/// Returns Err((message, error_code)) on failure.
async fn setup_instance(
    config: &Config,
    instance: &mut ShadowInstance,
    fork_height: u64,
    datadir: &PathBuf,
) -> Result<(), (String, &'static str)> {
    std::fs::create_dir_all(datadir)
        .map_err(|e| (format!("Failed to create datadir: {}", e), "INTERNAL_ERROR"))?;

    // Phase 1: Node starts from genesis. Phase 2 will add a `step` endpoint
    // to import blocks from the source chain via RPC.
    generate_config(instance).map_err(|e| {
        (
            format!("Failed to generate config: {}", e),
            "INTERNAL_ERROR",
        )
    })?;

    spawn_dogecoind(config, instance, false)
        .map_err(|e| (format!("Failed to spawn dogecoind: {}", e), "SPAWN_FAILED"))?;

    wait_for_rpc(config, instance, Duration::from_secs(120))
        .await
        .map_err(|e| {
            error!("RPC wait failed for instance {}: {}", instance.id, e);
            (
                format!("dogecoind RPC did not become responsive: {}", e),
                "RPC_TIMEOUT",
            )
        })?;

    // Verify the node is in shadowfork mode.
    // Phase 1 starts from genesis — fork_height is config metadata only.
    // Phase 2's `step` endpoint will import source blocks up to fork_height.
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
                info!(
                    "Node confirmed in shadowfork mode (fork_height={})",
                    fork_height
                );
            }
        }
        Err(e) => {
            warn!("Could not verify chain mode: {}", e);
        }
    }

    Ok(())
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
    let infos: Vec<InstanceInfo> = instances.values().map(InstanceInfo::from).collect();
    Json(ListInstancesResponse { instances: infos })
}

/// Create a new shadow fork instance
async fn create_instance(
    State(state): State<Arc<AppState>>,
    Json(req): Json<CreateInstanceRequest>,
) -> Result<Json<CreateInstanceResponse>, (StatusCode, Json<ErrorResponse>)> {
    // Check instance limit and duplicate name
    {
        let instances = state.instances.read().await;
        if instances.len() >= state.config.max_instances {
            return Err((
                StatusCode::TOO_MANY_REQUESTS,
                Json(ErrorResponse {
                    error: "Maximum instance limit reached".to_string(),
                    code: "MAX_INSTANCES".to_string(),
                }),
            ));
        }

        if instances.values().any(|i| i.name == req.name) {
            return Err((
                StatusCode::CONFLICT,
                Json(ErrorResponse {
                    error: format!("Instance with name '{}' already exists", req.name),
                    code: "DUPLICATE_NAME".to_string(),
                }),
            ));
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

    // Determine fork height: use explicit value or default to 0.
    // Phase 2 will add optional testnet RPC query for current tip.
    let fork_height = req.fork_height.unwrap_or(0);

    let id = Uuid::new_v4();
    let datadir = state.config.data_root.join(id.to_string());

    // Create instance with Starting status and insert immediately (prevents races)
    let instance = ShadowInstance {
        id,
        name: req.name.clone(),
        fork_height,
        rpc_port,
        p2p_port,
        datadir: datadir.clone(),
        rpc_user: "shadow".to_string(),
        rpc_password: String::new(), // Generated later
        pid: None,
        created_at: SystemTime::now(),
        status: InstanceStatus::Starting,
    };

    // Insert into state immediately (short-scoped lock, prevents races)
    {
        let mut instances = state.instances.write().await;
        instances.insert(id, instance.clone());
    }

    // Work on a local copy -- no lock held during long operations
    let mut local_instance = instance;

    // Run the setup steps, collecting errors as (message, code) pairs.
    // On any failure, cleanup happens once after this block.
    let setup_result =
        setup_instance(&state.config, &mut local_instance, fork_height, &datadir).await;

    if let Err((msg, code)) = setup_result {
        // Cleanup: kill process, remove datadir, deregister, release ports
        cleanup_instance(&mut local_instance);
        let mut instances = state.instances.write().await;
        instances.remove(&id);
        state.release_ports(rpc_port, p2p_port).await;
        return Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: msg,
                code: code.to_string(),
            }),
        ));
    }

    // Success -- update stored entry
    local_instance.status = InstanceStatus::Running;
    let info = {
        let mut instances = state.instances.write().await;
        // Check entry still exists (concurrent DELETE may have removed it)
        if !instances.contains_key(&id) {
            drop(instances);
            cleanup_instance(&mut local_instance);
            state.release_ports(rpc_port, p2p_port).await;
            return Err((
                StatusCode::CONFLICT,
                Json(ErrorResponse {
                    error: "Instance was deleted during creation".to_string(),
                    code: "CREATION_ABORTED".to_string(),
                }),
            ));
        }
        instances.insert(id, local_instance.clone());
        InstanceInfo::from(&local_instance)
    };

    info!("Created shadow fork instance: {} ({})", info.name, info.id);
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
        .map(|i| Json(InstanceInfo::from(i)))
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

/// Delete (stop and cleanup) an instance
async fn delete_instance(
    State(state): State<Arc<AppState>>,
    Path(id): Path<Uuid>,
) -> Result<StatusCode, (StatusCode, Json<ErrorResponse>)> {
    let mut instance = {
        let mut instances = state.instances.write().await;
        instances.remove(&id).ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                Json(ErrorResponse {
                    error: format!("Instance {} not found", id),
                    code: "NOT_FOUND".to_string(),
                }),
            )
        })?
    };

    // Release ports
    state
        .release_ports(instance.rpc_port, instance.p2p_port)
        .await;

    // Stop process if running
    if instance.pid.is_some() {
        if let Err(e) = stop_instance_process(&state.config, &mut instance).await {
            warn!("Error stopping instance {}: {}", id, e);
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
        }
    }

    info!(
        "Deleted shadow fork instance: {} ({})",
        instance.name, instance.id
    );

    Ok(StatusCode::NO_CONTENT)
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

    // Get or generate address
    let address = match req.address {
        Some(addr) => addr,
        None => {
            let addr_str = call_rpc(&state.config, &instance, "getnewaddress", &[])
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
            addr_str.trim().to_string()
        }
    };

    // Mine blocks
    let count_str = req.count.to_string();
    let result = call_rpc(
        &state.config,
        &instance,
        "generatetoaddress",
        &[&count_str, &address],
    )
    .await
    .map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: format!("Failed to mine blocks: {}", e),
                code: "RPC_ERROR".to_string(),
            }),
        )
    })?;

    // Parse result as JSON array of block hashes
    let block_hashes: Vec<String> = serde_json::from_str(result.trim()).unwrap_or_default();

    info!("Mined {} blocks on instance {}", block_hashes.len(), id);

    Ok(Json(MineBlocksResponse { block_hashes }))
}

// =============================================================================
// Server Setup
// =============================================================================

fn build_router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/v1/shadowforks", get(list_instances))
        .route("/v1/shadowforks", post(create_instance))
        .route("/v1/shadowforks/{id}", get(get_instance))
        .route("/v1/shadowforks/{id}", delete(delete_instance))
        .route("/v1/shadowforks/{id}/mine", post(mine_blocks))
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

    // Load configuration
    // TODO: Load from file, for now use defaults
    let config = Config {
        bind_addr: default_bind_addr(),
        dogecoind_path: PathBuf::from(
            std::env::var("DOGECOIND_PATH")
                .unwrap_or_else(|_| "/usr/local/bin/dogecoind".to_string()),
        ),
        dogecoin_cli_path: PathBuf::from(
            std::env::var("DOGECOIN_CLI_PATH")
                .unwrap_or_else(|_| "/usr/local/bin/dogecoin-cli".to_string()),
        ),
        data_root: default_data_root(),
        testnet_rpc: RpcConfig {
            host: "127.0.0.1".to_string(),
            port: 44555,
            user: "shadowfork".to_string(),
            password: "shadowfork_testnet_password".to_string(),
        },
        port_range: default_port_range(),
        max_instances: default_max_instances(),
        api_key: None,
    };

    info!("Shadow Fork Orchestrator starting...");
    info!("  Bind address: {}", config.bind_addr);
    info!("  Data root: {:?}", config.data_root);
    info!(
        "  Testnet RPC: {}:{}",
        config.testnet_rpc.host, config.testnet_rpc.port
    );
    info!("  Port range: {:?}", config.port_range);
    info!("  Max instances: {}", config.max_instances);

    let state = Arc::new(AppState::new(config.clone()));
    let app = build_router(state);

    let addr: SocketAddr = config.bind_addr.parse()?;
    info!("Listening on {}", addr);

    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app).await?;

    Ok(())
}
