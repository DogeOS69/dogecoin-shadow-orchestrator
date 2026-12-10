//! `POST /v1/shadowforks/{id}/rpc`: the method allowlist, parameter bounds and the proxy.

use std::collections::BTreeSet;
use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::header::CONTENT_TYPE;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Deserialize;
use serde_json::json;
use tracing::warn;
use uuid::Uuid;

use crate::api::validation::MAX_MINE_BLOCKS;
use crate::api::{json_err, JsonError};
use crate::config::env_bool;
use crate::instance::lifecycle::{instance_write_unavailable, lock_instance_for_chain_op};
use crate::instance::state::AppState;
use crate::instance::InstanceStatus;
use crate::rpc::send_json_rpc_request;

/// Includes methods operators may enable through extras/allow-all. These can
/// change the active chain; read-only and wallet-only calls stay independent.
fn rpc_method_mutates_chain(method: &str, params: &serde_json::Value) -> bool {
    if method == "getauxblock" {
        // Without a hash this only builds a mining template; with a hash it
        // submits a block. Both positional and named parameters are supported.
        return rpc_param(params, 0, "hash").is_some();
    }
    matches!(
        method,
        "generate"
            | "generatetoaddress"
            | "setgenerate"
            | "submitblock"
            | "submitheader"
            | "submitauxblock"
            | "invalidateblock"
            | "reconsiderblock"
            | "preciousblock"
    )
}

pub(crate) fn rpc_method_allowed_while_degraded(method: &str) -> bool {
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
    pub(crate) fn from_env() -> anyhow::Result<Self> {
        Ok(Self {
            allow_all_methods: env_bool("RPC_PROXY_ALLOW_ALL_METHODS"),
            extra_methods: parse_rpc_method_list(
                &std::env::var("RPC_PROXY_EXTRA_METHODS").unwrap_or_default(),
            )?,
        })
    }

    pub(crate) fn describe(&self) -> String {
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

pub(crate) async fn rpc_proxy(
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
    // Use the same lock as /mine, /step, /reorg and DELETE, and recheck
    // availability after waiting. Keep the guard through the response body.
    let locked = if rpc_method_mutates_chain(method, params) {
        Some(
            lock_instance_for_chain_op(&state, id)
                .await
                .map_err(|(status, code, error)| json_err(status, code, error))?,
        )
    } else {
        None
    };
    let instance = locked
        .as_ref()
        .map(|(_, instance)| instance)
        .unwrap_or(instance);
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    use axum::body::Bytes;
    use axum::extract::{Path, State};
    use axum::http::StatusCode;
    use serde_json::json;

    use crate::test_support::{
        assert_upstream_call_does_not_hold_instances_lock, keyed_config, proxy, serve_router,
        spawn_stub_rpc, state_with_instance,
    };

    #[tokio::test]
    async fn proxy_mutation_holds_chain_lock_during_upstream_io() {
        use std::time::Duration;
        let dir = tempfile::tempdir().unwrap();
        let stub = spawn_stub_rpc(true).await;
        let (state, id) = state_with_instance(keyed_config(dir.path()), stub.port, false).await;
        let request_state = state.clone();
        let pending = tokio::spawn(async move {
            rpc_proxy(
                State(request_state),
                Path(id),
                Bytes::from_static(br#"{"method":"generatetoaddress","params":[1,"addr"]}"#),
            )
            .await
        });
        tokio::time::timeout(Duration::from_secs(2), async {
            while stub.requests.lock().unwrap().is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("request reached upstream");
        assert!(tokio::time::timeout(
            Duration::from_millis(20),
            lock_instance_for_chain_op(&state, id)
        )
        .await
        .is_err());
        pending.abort();
        let _ = pending.await;
        tokio::time::timeout(
            Duration::from_secs(2),
            lock_instance_for_chain_op(&state, id),
        )
        .await
        .expect("lock released")
        .unwrap();
        stub.task.abort();
    }

    #[tokio::test]
    async fn proxy_chain_mutations_wait_for_chain_lock_but_reads_do_not() {
        use std::time::Duration;
        let dir = tempfile::tempdir().unwrap();
        let stub = spawn_stub_rpc(false).await;
        let mut config = keyed_config(dir.path());
        config.rpc_proxy.extra_methods = parse_rpc_method_list(
            "generate,setgenerate,submitblock,submitheader,getauxblock,submitauxblock,invalidateblock,reconsiderblock,preciousblock"
        ).unwrap();
        let (state, id) = state_with_instance(config, stub.port, false).await;
        let (held, _) = lock_instance_for_chain_op(&state, id).await.unwrap();
        for method in [
            "generatetoaddress",
            "generate",
            "setgenerate",
            "submitblock",
            "submitheader",
            "getauxblock",
            "submitauxblock",
            "invalidateblock",
            "reconsiderblock",
            "preciousblock",
        ] {
            let body = Bytes::from(
                serde_json::to_vec(&json!({"method": method, "params": [1, "addr"]})).unwrap(),
            );
            let mut pending = Box::pin(rpc_proxy(State(state.clone()), Path(id), body));
            assert!(
                tokio::time::timeout(Duration::from_millis(20), &mut pending)
                    .await
                    .is_err(),
                "{method}"
            );
            assert!(
                stub.requests.lock().unwrap().is_empty(),
                "{method} reached upstream under another operation's lock"
            );
        }
        for (method, params) in [
            ("getblockcount", json!([])),
            ("getauxblock", json!([])),
            ("getauxblock", json!({})),
        ] {
            let body = Bytes::from(
                serde_json::to_vec(&json!({"method": method, "params": params})).unwrap(),
            );
            let response = tokio::time::timeout(
                Duration::from_secs(2),
                rpc_proxy(State(state.clone()), Path(id), body),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
        }
        assert_eq!(stub.requests.lock().unwrap().len(), 3);
        assert!(rpc_method_mutates_chain(
            "getauxblock",
            &json!({"hash":"h", "auxpow":"p"})
        ));
        drop(held);
        let body = Bytes::from_static(
            br#"{"id":"mine","method":"generatetoaddress","params":[1,"addr"]}"#,
        );
        let response = rpc_proxy(State(state.clone()), Path(id), body)
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(stub.requests.lock().unwrap().len(), 4);
        stub.task.abort();
    }

    #[tokio::test]
    async fn proxy_mutation_rechecks_deletion_after_waiting() {
        use std::time::Duration;
        let dir = tempfile::tempdir().unwrap();
        let stub = spawn_stub_rpc(false).await;
        let (state, id) = state_with_instance(keyed_config(dir.path()), stub.port, false).await;
        let held = state.chain_lock(id).lock_owned().await;
        let body = Bytes::from_static(br#"{"method":"generatetoaddress","params":[1,"addr"]}"#);
        let mut pending = Box::pin(rpc_proxy(State(state.clone()), Path(id), body));
        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut pending)
                .await
                .is_err()
        );
        state.instances.write().await.get_mut(&id).unwrap().status = InstanceStatus::Deleting;
        drop(held);
        let (status, Json(error)) = pending.await.unwrap_err();
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(error["error"], "NOT_RUNNING");
        assert!(stub.requests.lock().unwrap().is_empty());
        stub.task.abort();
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
    fn degraded_rpc_proxy_allows_read_only_diagnostics_only() {
        assert!(rpc_method_allowed_while_degraded("getblockchaininfo"));
        assert!(rpc_method_allowed_while_degraded("getblockcount"));
        assert!(rpc_method_allowed_while_degraded("getblockhash"));
        assert!(!rpc_method_allowed_while_degraded("getnewaddress"));
        assert!(!rpc_method_allowed_while_degraded("sendrawtransaction"));
        assert!(!rpc_method_allowed_while_degraded("generatetoaddress"));
    }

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
            extra_methods: parse_rpc_method_list(" invalidateblock, reconsiderblock ,,").unwrap(),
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
}
