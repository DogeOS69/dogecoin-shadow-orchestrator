//! HTTP JSON-RPC access to fork instances and the source node.

use std::net::IpAddr;
use std::time::{Duration, Instant};

use axum::http::header::CONTENT_TYPE;
use serde_json::json;
use tracing::warn;

use crate::config::Config;
use crate::instance::ShadowInstance;
use crate::process::{reap_child, ChildState};

/// Credentials still go into generated dogecoin.conf files; retain their
/// existing validation even though RPC transport no longer writes a temp conf.
pub(crate) fn cli_credential_is_representable(value: &str) -> bool {
    !value.contains(['#', '\n', '\r', '\0']) && value.trim() == value
}

/// One reusable HTTP transport for internal RPC and the proxy. Local RPC must
/// bypass ambient HTTP proxies and must never redirect Basic credentials.
pub(crate) fn rpc_http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(600))
        .pool_idle_timeout(Duration::from_secs(60))
        .pool_max_idle_per_host(0)
        .build()
        .expect("Failed to create HTTP client")
}

/// dogecoin-cli converts only designated parameter positions from JSON; a
/// hash, hex block, address or filename remains a string even if it looks like
/// a number/bool. These are all non-string positions used by internal calls.
fn internal_rpc_params(method: &str, params: &[&str]) -> anyhow::Result<Vec<serde_json::Value>> {
    params
        .iter()
        .enumerate()
        .map(|(index, value)| {
            if matches!(
                (method, index),
                ("getblockhash", 0)
                    | ("getblock", 1)
                    | ("generatetoaddress", 0 | 2 | 3)
                    | ("generate", 0..=2)
                    | ("createrawtransaction", 0..=2)
            ) {
                serde_json::from_str(value)
                    .map_err(|_| anyhow::anyhow!("error: Error parsing JSON:{}", value))
            } else {
                Ok(serde_json::Value::String((*value).to_owned()))
            }
        })
        .collect()
}

/// Compatibility adapter for internal callers that used CLI text. Strings
/// are unquoted, null/empty strings are empty, and other results are JSON.
/// Nonempty output retains the CLI newline.
fn cli_result(result: &serde_json::Value) -> anyhow::Result<String> {
    Ok(match result {
        serde_json::Value::Null => String::new(),
        serde_json::Value::String(value) if value.is_empty() => String::new(),
        serde_json::Value::String(value) => format!("{}\n", value),
        _ => format!("{}\n", serde_json::to_string_pretty(result)?),
    })
}

async fn internal_rpc_call(
    client: &reqwest::Client,
    endpoint: JsonRpcEndpoint,
    method: &str,
    params: &[&str],
    timeout: Duration,
) -> anyhow::Result<String> {
    let body = json!({"jsonrpc": "1.0", "id": "orchestrator", "method": method,
        "params": internal_rpc_params(method, params)
            .map_err(|error| anyhow::anyhow!("dogecoin-cli {} failed: {}", method, error))?});
    // A timed-out mutation may already have executed. Do not retry: /mine
    // reconciles its outcome, and lifecycle cleanup owns any later retry.
    let request = async {
        let response = client
            .post(&endpoint.url)
            .basic_auth(&endpoint.user, Some(&endpoint.password))
            .header(CONTENT_TYPE, "text/plain")
            .json(&body)
            .timeout(timeout)
            .send()
            .await?;
        let status = response.status();
        if status == reqwest::StatusCode::UNAUTHORIZED {
            anyhow::bail!("error: incorrect rpcuser or rpcpassword (authorization failed)");
        }
        if !status.is_success() && !matches!(status.as_u16(), 400 | 404 | 500) {
            anyhow::bail!("error: server returned HTTP error {}", status.as_u16());
        }
        let bytes = response.bytes().await?;
        let reply: serde_json::Value = serde_json::from_slice(&bytes)
            .map_err(|_| anyhow::anyhow!("error: couldn't parse reply from server"))?;
        anyhow::ensure!(
            reply.is_object()
                && reply.get("result").is_some()
                && reply.get("error").is_some()
                && reply.get("id").is_some(),
            "error: expected reply to have result, error and id properties"
        );
        if !reply["error"].is_null() {
            let error = &reply["error"];
            if let (Some(code), Some(message)) = (error["code"].as_i64(), error["message"].as_str())
            {
                anyhow::bail!("error code: {}\nerror message:\n{}", code, message);
            }
            anyhow::bail!("error: {}", error);
        }
        cli_result(&reply["result"])
    };
    tokio::time::timeout(timeout, request)
        .await
        .map_err(|_| anyhow::anyhow!("dogecoin-cli {} timed out after {:?}", method, timeout))?
        .map_err(|error| {
            if error
                .downcast_ref::<reqwest::Error>()
                .is_some_and(reqwest::Error::is_timeout)
            {
                anyhow::anyhow!("dogecoin-cli {} timed out after {:?}", method, timeout)
            } else {
                // Keep the existing public error text prefix for API/log callers.
                anyhow::anyhow!(
                    "dogecoin-cli {} failed: {}",
                    method,
                    error.to_string().trim()
                )
            }
        })
}

pub(crate) async fn call_rpc_with_timeout(
    config: &Config,
    instance: &ShadowInstance,
    method: &str,
    params: &[&str],
    timeout: Duration,
) -> anyhow::Result<String> {
    internal_rpc_call(
        &config.rpc_client,
        JsonRpcEndpoint {
            url: rpc_http_url(
                instance.rpc_host.as_deref().unwrap_or("127.0.0.1"),
                instance.rpc_port,
            ),
            user: instance.rpc_user.clone(),
            password: instance.rpc_password.clone(),
        },
        method,
        params,
        timeout,
    )
    .await
}

pub(crate) async fn call_rpc(
    config: &Config,
    instance: &ShadowInstance,
    method: &str,
    params: &[&str],
) -> anyhow::Result<String> {
    call_rpc_with_timeout(config, instance, method, params, Duration::from_secs(30)).await
}

pub(crate) async fn query_testnet_rpc(
    config: &Config,
    method: &str,
    params: &[&str],
) -> anyhow::Result<String> {
    query_testnet_rpc_with_timeout(config, method, params, Duration::from_secs(30)).await
}

pub(crate) async fn query_testnet_rpc_with_timeout(
    config: &Config,
    method: &str,
    params: &[&str],
    timeout: Duration,
) -> anyhow::Result<String> {
    internal_rpc_call(
        &config.rpc_client,
        source_json_rpc_endpoint(config),
        method,
        params,
        timeout,
    )
    .await
}

#[derive(Debug, Clone)]
pub(crate) struct JsonRpcEndpoint {
    pub(crate) url: String,
    pub(crate) user: String,
    pub(crate) password: String,
}

pub(crate) fn source_json_rpc_endpoint(config: &Config) -> JsonRpcEndpoint {
    JsonRpcEndpoint {
        url: rpc_http_url(
            &config.source.testnet_rpc.host,
            config.source.testnet_rpc.port,
        ),
        user: config.source.testnet_rpc.user.clone(),
        password: config.source.testnet_rpc.password.clone(),
    }
}

pub(crate) fn rpc_http_url(host: &str, port: u16) -> String {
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

/// Poll until the instance's RPC becomes responsive
pub(crate) async fn wait_for_rpc(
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
        if let Some(pid) = instance.pid.get() {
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
pub(crate) async fn send_json_rpc_request(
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
pub(crate) async fn json_rpc_call(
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rpc_http_url_brackets_ipv6_literals() {
        assert_eq!(rpc_http_url("127.0.0.1", 22555), "http://127.0.0.1:22555");
        assert_eq!(rpc_http_url("localhost", 22555), "http://localhost:22555");
        assert_eq!(rpc_http_url("::1", 22555), "http://[::1]:22555");
        assert_eq!(rpc_http_url("[::1]", 22555), "http://[::1]:22555");
    }
    #[test]
    fn internal_rpc_parameter_types_match_cli_conversion() {
        assert_eq!(
            internal_rpc_params("getblockhash", &["123"]).unwrap(),
            vec![json!(123)]
        );
        for flag in ["false", "0", "true", "2"] {
            assert_eq!(
                internal_rpc_params("getblock", &["123", flag]).unwrap(),
                vec![
                    json!("123"),
                    serde_json::from_str::<serde_json::Value>(flag).unwrap()
                ]
            );
        }
        assert_eq!(
            internal_rpc_params("generatetoaddress", &["2", "123"]).unwrap(),
            vec![json!(2), json!("123")]
        );
        assert_eq!(
            internal_rpc_params("submitblock", &["123"]).unwrap(),
            vec![json!("123")]
        );
        assert_eq!(
            internal_rpc_params("loadblockfile", &["true"]).unwrap(),
            vec![json!("true")]
        );
        assert_eq!(
            internal_rpc_params("createrawtransaction", &["[]", "{\"address\":1.00000001}"])
                .unwrap(),
            vec![
                json!([]),
                serde_json::from_str::<serde_json::Value>("{\"address\":1.00000001}").unwrap()
            ]
        );
        assert!(internal_rpc_params("getblockhash", &["typo"]).is_err());
        assert!(internal_rpc_params("getblockhash", &["1,2"]).is_err());
    }

    #[tokio::test]
    async fn rpc_credentials_stay_in_http_auth() {
        use crate::test_support::{spawn_rpc_stub, test_config, test_instance};
        use base64::Engine;
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let records = seen.clone();
        let stub = spawn_rpc_stub(move |headers, request| {
            records
                .lock()
                .unwrap()
                .push((headers.clone(), request.clone()));
            Ok(json!(123))
        })
        .await;
        let mut config = test_config(std::path::PathBuf::from("/unused"));
        config.rpc_client = stub.client.clone();
        // A nonexistent binary path proves the transport has no subprocess dependency.
        config.instance.dogecoin_cli_path = "/nonexistent/dogecoin-cli".into();
        let mut instance = test_instance(
            uuid::Uuid::new_v4(),
            "rpc",
            "/unused".into(),
            std::time::SystemTime::UNIX_EPOCH,
        );
        instance.rpc_host = Some("fork.internal".into());
        instance.rpc_port = 12345;
        assert_eq!(
            call_rpc(&config, &instance, "getblockhash", &["123"])
                .await
                .unwrap(),
            "123\n"
        );
        assert_eq!(
            query_testnet_rpc(&config, "getblockcount", &[])
                .await
                .unwrap(),
            "123\n"
        );
        let requests = seen.lock().unwrap();
        for (i, (headers, body)) in requests.iter().enumerate() {
            let (user, password) = if i == 0 {
                (&instance.rpc_user, &instance.rpc_password)
            } else {
                (
                    &config.source.testnet_rpc.user,
                    &config.source.testnet_rpc.password,
                )
            };
            let encoded =
                base64::engine::general_purpose::STANDARD.encode(format!("{user}:{password}"));
            assert_eq!(headers["authorization"], format!("Basic {encoded}"));
            assert!(!body.to_string().contains(password));
            assert!(!headers["host"].to_str().unwrap().contains(password));
            assert_eq!(headers["content-type"], "text/plain");
        }
        assert_eq!(requests[0].0["host"], "fork.internal:12345");
        assert_eq!(requests[0].1["params"], json!([123]));
        assert_eq!(requests[1].0["host"], "127.0.0.1:44555");
        for bad in ["a#b", "a\nb", "a\rb", "a\0b", " pw", "pw "] {
            assert!(!cli_credential_is_representable(bad));
        }
    }

    #[tokio::test]
    async fn internal_rpc_preserves_cli_result_and_error_semantics() {
        use crate::test_support::{spawn_rpc_stub, test_config, test_instance};
        let stub = spawn_rpc_stub(|_, request| match request["method"].as_str().unwrap() {
            "string" => Ok(json!("block-hash")),
            "null" => Ok(serde_json::Value::Null),
            "empty" => Ok(json!("")),
            "number" => Ok(json!(123)),
            "object" => Ok(json!({"blocks":123})),
            "array" => Ok(json!(["a", "b"])),
            _ => Err((-28, "Loading block index...".into())),
        })
        .await;
        let mut config = test_config("/unused".into());
        config.rpc_client = stub.client.clone();
        let instance = test_instance(
            uuid::Uuid::new_v4(),
            "rpc",
            "/unused".into(),
            std::time::SystemTime::UNIX_EPOCH,
        );
        assert_eq!(
            call_rpc(&config, &instance, "string", &[]).await.unwrap(),
            "block-hash\n"
        );
        assert_eq!(call_rpc(&config, &instance, "null", &[]).await.unwrap(), "");
        assert_eq!(
            call_rpc(&config, &instance, "number", &[]).await.unwrap(),
            "123\n"
        );
        assert_eq!(
            call_rpc(&config, &instance, "empty", &[]).await.unwrap(),
            ""
        );
        assert_eq!(
            call_rpc(&config, &instance, "getblockhash", &["invalid"])
                .await
                .unwrap_err()
                .to_string(),
            "dogecoin-cli getblockhash failed: error: Error parsing JSON:invalid"
        );
        for (method, expected) in [
            ("object", json!({"blocks":123})),
            ("array", json!(["a", "b"])),
        ] {
            let text = call_rpc(&config, &instance, method, &[]).await.unwrap();
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&text).unwrap(),
                expected
            );
        }
        let error = call_rpc(&config, &instance, "getblockchaininfo", &[])
            .await
            .unwrap_err()
            .to_string();
        assert_eq!(error, "dogecoin-cli getblockchaininfo failed: error code: -28\nerror message:\nLoading block index...");
    }

    #[tokio::test]
    async fn internal_rpc_timeout_does_not_retry_a_mutation() {
        use crate::test_support::{spawn_stub_rpc, test_config, test_instance};
        let stub = spawn_stub_rpc(true).await;
        let config = test_config("/unused".into());
        let mut instance = test_instance(
            uuid::Uuid::new_v4(),
            "rpc",
            "/unused".into(),
            std::time::SystemTime::UNIX_EPOCH,
        );
        instance.rpc_port = stub.port;
        let started = Instant::now();
        let error = call_rpc_with_timeout(
            &config,
            &instance,
            "generatetoaddress",
            &["1", "address"],
            Duration::from_millis(100),
        )
        .await
        .unwrap_err();
        stub.task.abort();
        assert_eq!(
            error.to_string(),
            "dogecoin-cli generatetoaddress timed out after 100ms"
        );
        assert!(started.elapsed() < Duration::from_secs(2));
        let requests = stub.requests.lock().unwrap();
        assert_eq!(
            requests.len(),
            1,
            "a timed-out mutation must not be replayed"
        );
        assert_eq!(requests[0]["params"], json!([1, "address"]));
    }
}
