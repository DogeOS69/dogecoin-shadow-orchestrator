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
        rpc_client: crate::rpc::rpc_http_client(),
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

/// HTTP stub shared by source-batch and former CLI fixtures. Its explicit proxy
/// routes arbitrary prepared service names/ports to the local ephemeral listener,
/// while preserving the request's real Basic auth and JSON body. No production
/// transport branch is needed for fake Kubernetes endpoints.
pub(crate) struct RpcStub {
    pub port: u16,
    pub client: reqwest::Client,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Drop for RpcStub {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

type StubReply = Result<serde_json::Value, (i64, String)>;
type StubHandler = dyn Fn(&axum::http::HeaderMap, &serde_json::Value) -> StubReply + Send + Sync;

pub(crate) async fn spawn_rpc_stub(
    handle: impl Fn(&axum::http::HeaderMap, &serde_json::Value) -> StubReply + Send + Sync + 'static,
) -> RpcStub {
    async fn handler(
        State(handle): State<Arc<StubHandler>>,
        headers: axum::http::HeaderMap,
        body: Bytes,
    ) -> (StatusCode, Json<serde_json::Value>) {
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let reply = |request: &serde_json::Value| {
            let (result, error) = match handle(&headers, request) {
                Ok(result) => (result, serde_json::Value::Null),
                Err((code, message)) => (
                    serde_json::Value::Null,
                    json!({"code": code, "message": message}),
                ),
            };
            json!({"result": result, "error": error, "id": request["id"]})
        };
        if let Some(batch) = body.as_array() {
            (
                StatusCode::OK,
                Json(batch.iter().map(reply).collect::<Vec<_>>().into()),
            )
        } else {
            let result = reply(&body);
            let status = if result["error"].is_null() {
                StatusCode::OK
            } else {
                StatusCode::INTERNAL_SERVER_ERROR
            };
            (status, Json(result))
        }
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind RPC stub");
    let port = listener.local_addr().unwrap().port();
    let app = Router::new()
        .route("/", post(handler))
        .with_state(Arc::new(handle) as Arc<StubHandler>);
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let client = reqwest::Client::builder()
        .proxy(reqwest::Proxy::all(format!("http://127.0.0.1:{port}")).unwrap())
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(600))
        .build()
        .unwrap();
    RpcStub {
        port,
        client,
        tasks: vec![task],
    }
}

pub(crate) async fn spawn_loadblock_rpc(
    state_dir: &std::path::Path,
    source_height: u64,
    remote_dir: &std::path::Path,
    loadblock_height: u64,
    diverge_height: Option<u64>,
) -> RpcStub {
    let state_dir = state_dir.to_path_buf();
    let remote_dir = remote_dir.to_path_buf();
    spawn_rpc_stub(move |headers, request| {
        let shadow = is_shadow_auth(headers);
        let height_file = state_dir.join("shadow-height");
        let height = || fs::read_to_string(&height_file).unwrap().trim().parse::<u64>().unwrap();
        let params = &request["params"];
        Ok(match request["method"].as_str().unwrap() {
            "getblockchaininfo" => {
                let blocks = fs::read_to_string(state_dir.join("blockchaininfo-height"))
                    .ok().filter(|v| !v.is_empty()).map(|v| v.trim().parse::<u64>().unwrap()).unwrap_or_else(height);
                let countdown_file = state_dir.join("blockchaininfo-ibd-countdown");
                let countdown = fs::read_to_string(&countdown_file).ok().and_then(|v| v.trim().parse::<u64>().ok()).unwrap_or(0);
                if countdown > 0 { fs::write(countdown_file, (countdown - 1).to_string()).unwrap(); }
                json!({"chain":"shadowfork", "blocks": blocks, "headers": blocks, "initialblockdownload": countdown > 0})
            }
            "getblockcount" => json!(if shadow { height() } else { source_height }),
            "getblockhash" => {
                let h = params[0].as_u64().unwrap();
                json!(if shadow && diverge_height == Some(h) { format!("shadow-hash-{h}") } else { format!("hash-{h}") })
            }
            "getblock" => {
                let hash = params[0].as_str().unwrap();
                let h = hash.trim_start_matches("shadow-").trim_start_matches("hash-").parse::<u64>().unwrap();
                if h > loadblock_height { return Err((-1, format!("block data for {hash} not loaded"))); }
                json!(format!("block-{h}"))
            }
            "loadblockfile" => {
                if fs::metadata(remote_dir.join("shadowfork-forward.dat")).map(|m| m.len()).unwrap_or(0) == 0 {
                    return Err((-1, "missing forward loadblock file".into()));
                }
                fs::write(height_file, loadblock_height.to_string()).unwrap();
                json!({"height": loadblock_height})
            }
            "submitblock" => {
                let next = height() + 1;
                if next <= loadblock_height { fs::write(height_file, next.to_string()).unwrap(); }
                serde_json::Value::Null
            }
            "preciousblock" => {
                fs::write(height_file, loadblock_height.to_string()).unwrap();
                serde_json::Value::Null
            }
            "stop" => serde_json::Value::Null,
            _ => json!({}),
        })
    }).await
}

fn is_shadow_auth(headers: &axum::http::HeaderMap) -> bool {
    use base64::Engine;
    let header = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    let credentials = base64::engine::general_purpose::STANDARD
        .decode(header.trim_start_matches("Basic "))
        .unwrap();
    credentials.starts_with(b"shadow:")
}

pub(crate) async fn spawn_source_unavailable_rpc(state_dir: &std::path::Path) -> RpcStub {
    let state_dir = state_dir.to_path_buf();
    spawn_rpc_stub(move |headers, request| {
        let height = fs::read_to_string(state_dir.join("shadow-height")).unwrap().trim().parse::<u64>().unwrap();
        match request["method"].as_str().unwrap() {
            "getblockcount" => Ok(json!(height)),
            "getblockchaininfo" => Ok(json!({"chain":"shadowfork", "blocks":height, "headers":height, "initialblockdownload":false})),
            "getblockhash" if is_shadow_auth(headers) => Ok(json!(format!("hash-{}", request["params"][0]))),
            "getblockhash" => Err((-1, "source unavailable".into())),
            _ => Ok(json!({})),
        }
    }).await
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
    let mut stub =
        spawn_rpc_stub(
            move |_, request| match request["method"].as_str().unwrap_or_default() {
                "getblockhash" => hashes_by_height
                    .get(&request["params"][0].as_u64().unwrap_or(0))
                    .map(|hash| json!(hash))
                    .ok_or((-8, "height not found".into())),
                "getblock" => blocks_by_hash
                    .get(
                        &request["params"][0]
                            .as_str()
                            .unwrap_or_default()
                            .to_ascii_lowercase(),
                    )
                    .map(|hex| json!(hex))
                    .ok_or((-5, "block not found".into())),
                _ => Err((-32601, "method not found".into())),
            },
        )
        .await;
    (stub.port, stub.tasks.pop().unwrap())
}

pub(crate) async fn configure_loadblock_forward_test_io(
    config: &mut Config,
    root: &std::path::Path,
    state_dir: &std::path::Path,
    source_height: u64,
    loadblock_height: u64,
    start_height: u64,
    end_height: u64,
) -> RpcStub {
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
) -> RpcStub {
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

    let mut rpc = spawn_loadblock_rpc(
        state_dir,
        source_height,
        &remote_dir,
        loadblock_height,
        diverge_height,
    )
    .await;
    config.rpc_client = rpc.client.clone();

    rpc.tasks.push(source_server);
    rpc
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
