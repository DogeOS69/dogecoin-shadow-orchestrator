//! Shared fixtures for unit tests.

use std::collections::HashMap;
use std::fs;
use std::path::{Path as FsPath, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use axum::body::Bytes;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use serde_json::json;
use tokio::sync::Notify;
use uuid::Uuid;

use crate::api::build_router;
use crate::api::rpc_proxy::RpcProxyPolicy;
use crate::api::types::ReorgRequest;
use crate::block_builder;
use crate::config::{
    default_bind_addr, default_instance_dbcache_mb, default_instance_maxmempool_mb,
    default_instance_rpc_threads, default_instance_rpc_workqueue,
    default_instance_startup_timeout_secs, default_max_concurrent_creates, default_max_instances,
    default_port_range, default_source_flush_before_copy, default_source_flush_timeout_secs,
    default_use_reflinks, default_warm_pool_size, Config, InstanceBackend, PreparedVolumeConfig,
    RpcConfig,
};
use crate::forward_import::{block_header_hash_hex, DOGECOIN_TESTNET_BLOCK_MAGIC};
use crate::instance::state::AppState;
use crate::instance::{InstanceStatus, PreparedVolumeInstanceState, ShadowInstance};
use crate::process::{spawn_tracked_child, ChildPid};

pub(crate) fn test_config(data_root: PathBuf) -> Config {
    Config {
        server: crate::config::ServerConfig {
            bind_addr: default_bind_addr(),
            api_key: None,
            allow_unauthenticated: true,
            rpc_proxy: RpcProxyPolicy::default(),
            allow_query_api_key: false,
            cors_allowed_origins: Vec::new(),
        },
        source: crate::config::SourceConfig {
            testnet_rpc: RpcConfig {
                host: "127.0.0.1".to_string(),
                port: 44555,
                user: "user".to_string(),
                password: "pass".to_string(),
            },
            source_datadir: PathBuf::from("/tmp/source"),
            network: "test".to_string(),
            source_height_marker: None,
            source_flush_before_copy: default_source_flush_before_copy(),
            source_flush_timeout_secs: default_source_flush_timeout_secs(),
        },
        instance: crate::config::InstanceConfig {
            dogecoind_path: PathBuf::from("/usr/local/bin/dogecoind"),
            dogecoin_cli_path: PathBuf::from("/usr/local/bin/dogecoin-cli"),
            data_root,
            port_range: default_port_range(),
            max_instances: default_max_instances(),
            instance_backend: InstanceBackend::LocalCopy,
            max_concurrent_creates: default_max_concurrent_creates(),
            default_use_reflinks: default_use_reflinks(),
            instance_dbcache_mb: default_instance_dbcache_mb(),
            instance_maxmempool_mb: default_instance_maxmempool_mb(),
            instance_rpc_workqueue: default_instance_rpc_workqueue(),
            instance_rpc_threads: default_instance_rpc_threads(),
            shadowfork_scan_threads: None,
            instance_startup_timeout_secs: default_instance_startup_timeout_secs(),
        },
        maintenance: crate::config::MaintenanceConfig {
            warm_pool_size: default_warm_pool_size(),
            stale_instance_warning_age_secs: 60,
            gc_default_min_age_secs: 120,
            gc_default_limit: 10,
            recovery_auto_cleanup_stale: false,
        },
        prepared_volume: PreparedVolumeConfig::default(),
    }
}

pub(crate) fn test_instance(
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
        pid: Default::default(),
        prepared_volume: None,
        health_degraded: false,
        runtime_actual_height: None,
        created_at,
        status: InstanceStatus::Running,
        generation: 0,
        deleting_counted: false,
        owner: None,
        health_failures: 0,
    }
}

/// Write an executable script that tests then run.
///
/// The bytes are written by a short-lived `sh` child, never through a file
/// descriptor of this process. Tests run in parallel threads, and any of them
/// may fork (to spawn dogecoind, a fake CLI, ...) while another thread holds a
/// script open for writing; the forked child inherits that descriptor until it
/// execs, and executing the script in that window fails with ETXTBSY ("Text
/// file busy"). Renaming a file written here would not help: the inode is the
/// same. The child writes a temporary name and exits before it is renamed into
/// place, so no descriptor of this process ever refers to the script.
pub(crate) fn write_executable(path: &std::path::Path, contents: &str) {
    use std::io::Write;
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let staged = path.with_file_name(format!(
        ".{}.staged.{}",
        path.file_name()
            .and_then(|name| name.to_str())
            .expect("file name"),
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    let mut child = Command::new("sh")
        .args(["-c", "cat > \"$1\" && chmod 755 \"$1\"", "sh"])
        .arg(&staged)
        .stdin(Stdio::piped())
        .spawn()
        .expect("spawn script writer");
    child
        .stdin
        .take()
        .expect("stdin")
        .write_all(contents.as_bytes())
        .expect("write script");
    let status = child.wait().expect("wait for script writer");
    assert!(status.success(), "script writer failed: {}", status);
    fs::rename(&staged, path).expect("install executable");
}

pub(crate) fn fake_blk_record(seed: u8) -> (String, Vec<u8>) {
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

pub(crate) fn write_fake_loadblock_cli(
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

pub(crate) fn write_fake_source_unavailable_cli(
    path: &std::path::Path,
    state_dir: &std::path::Path,
) {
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

pub(crate) async fn spawn_fake_source_hash_server(
    hashes_by_height: HashMap<u64, String>,
) -> (u16, tokio::task::JoinHandle<()>) {
    spawn_fake_source_rpc_server(hashes_by_height, HashMap::new()).await
}

pub(crate) async fn spawn_fake_source_rpc_server(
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

pub(crate) async fn configure_loadblock_forward_test_io(
    config: &mut Config,
    root: &std::path::Path,
    state_dir: &std::path::Path,
    source_height: u64,
    loadblock_height: u64,
    start_height: u64,
    end_height: u64,
) -> tokio::task::JoinHandle<()> {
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

pub(crate) async fn configure_loadblock_forward_test_io_with_divergence(
    config: &mut Config,
    root: &std::path::Path,
    state_dir: &std::path::Path,
    source_height: u64,
    loadblock_height: u64,
    block_range: std::ops::RangeInclusive<u64>,
    diverge_height: Option<u64>,
) -> tokio::task::JoinHandle<()> {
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
    config.source.testnet_rpc.host = "127.0.0.1".to_string();
    config.source.testnet_rpc.port = source_port;
    config.source.source_datadir = source_datadir;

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
    config.instance.dogecoin_cli_path = fake_cli;

    source_server
}

pub(crate) fn recovered_prepared_instance(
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

pub(crate) struct StubRpc {
    pub(crate) port: u16,
    pub(crate) requests: Arc<Mutex<Vec<serde_json::Value>>>,
    seen: Arc<Notify>,
    pub(crate) task: tokio::task::JoinHandle<()>,
}

/// JSON-RPC stub standing in for dogecoind. Records every request; when
/// `hang` is set it never answers (to hold an upstream call open).
pub(crate) async fn spawn_stub_rpc(hang: bool) -> StubRpc {
    spawn_stub_rpc_with(hang, HashMap::new()).await
}

/// `results` maps a method to its result; other methods return 42.
pub(crate) async fn spawn_stub_rpc_with(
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

pub(crate) async fn state_with_instance(
    config: Config,
    rpc_port: u16,
    degraded: bool,
) -> (Arc<AppState>, Uuid) {
    let state = Arc::new(AppState::new(config));
    let id = Uuid::new_v4();
    let mut instance = test_instance(
        id,
        "proxy-test",
        state.config.instance.data_root.join(id.to_string()),
        SystemTime::now(),
    );
    instance.rpc_port = rpc_port;
    instance.rpc_host = Some("127.0.0.1".to_string());
    instance.health_degraded = degraded;
    state.instances.write().await.insert(id, instance);
    (state, id)
}

pub(crate) async fn serve_router(state: Arc<AppState>) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        axum::serve(listener, build_router(state)).await.unwrap();
    });
    (format!("http://{}", address), task)
}

pub(crate) fn keyed_config(dir: &FsPath) -> Config {
    let mut config = test_config(dir.into());
    config.server.api_key = Some("router-test-key".into());
    config.server.allow_unauthenticated = false;
    config
}

pub(crate) async fn proxy(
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

/// Regression for BUG-3: a stuck upstream call must not hold the
/// instance map lock (writers such as create/delete/gc would block).
pub(crate) async fn assert_upstream_call_does_not_hold_instances_lock<F>(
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

#[derive(Default)]
pub(crate) struct MockChain {
    /// Active chain, index = height, display-order hashes.
    pub(crate) blocks: Vec<String>,
    /// Blocks disconnected by invalidateblock (fork height, tail).
    pub(crate) invalidated: Option<(usize, Vec<String>)>,
    pub(crate) tx_counts: HashMap<String, usize>,
    pub(crate) methods: Vec<String>,
    /// Answer invalidateblock (after applying it) with a non-JSON body.
    pub(crate) lose_invalidate_response: bool,
    /// Reject every submitblock after this many accepted ones.
    pub(crate) reject_submit_after: Option<usize>,
    pub(crate) accepted_submits: usize,
    /// Hold getblocktemplate until notified (and announce it was reached).
    pub(crate) hold_template: Option<(Arc<Notify>, Arc<Notify>)>,
}

pub(crate) struct MockRpc {
    pub(crate) port: u16,
    pub(crate) chain: Arc<Mutex<MockChain>>,
    pub(crate) task: tokio::task::JoinHandle<()>,
}

pub(crate) fn original_hash(height: usize) -> String {
    format!("{:064x}", 0xabc000 + height)
}

pub(crate) async fn spawn_mock_chain(height: usize, chain: MockChain) -> MockRpc {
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
            Json(json!({"result": result, "error": null, "id": request["id"]})).into_response()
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

pub(crate) async fn state_for_mock(dir: &FsPath, rpc_port: u16) -> (Arc<AppState>, Uuid) {
    let mut config = test_config(dir.into());
    config.instance.dogecoin_cli_path = PathBuf::from("/nonexistent/dogecoin-cli");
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

pub(crate) fn reorg_request(value: serde_json::Value) -> ReorgRequest {
    serde_json::from_value(value).unwrap()
}

pub(crate) fn methods(mock: &MockRpc) -> Vec<String> {
    mock.chain.lock().unwrap().methods.clone()
}

pub(crate) fn tip(mock: &MockRpc) -> String {
    mock.chain.lock().unwrap().blocks.last().unwrap().clone()
}

pub(crate) fn spawn_sh(script: &str) -> ChildPid {
    let mut cmd = Command::new("sh");
    cmd.args(["-c", script])
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    spawn_tracked_child(&mut cmd).expect("spawn sh")
}
