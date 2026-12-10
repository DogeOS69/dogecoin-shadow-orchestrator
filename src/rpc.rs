//! JSON-RPC access to dogecoind: `dogecoin-cli` calls, HTTP JSON-RPC and the source-node client.

use std::io::Write;
use std::net::IpAddr;
use std::path::PathBuf;
use std::process::Stdio;
use std::time::{Duration, Instant};

use axum::http::header::CONTENT_TYPE;
use serde_json::json;
use tokio::process::Command as TokioCommand;
use tracing::warn;

use crate::config::Config;
use crate::instance::ShadowInstance;
use crate::process::{reap_child, ChildState};

/// Whether a credential survives a round trip through dogecoin.conf syntax:
/// '#' starts a comment, a line break would add keys, and the parser trims
/// surrounding whitespace.
pub(crate) fn cli_credential_is_representable(value: &str) -> bool {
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
pub(crate) async fn call_rpc_with_timeout(
    config: &Config,
    instance: &ShadowInstance,
    method: &str,
    params: &[&str],
    timeout: Duration,
) -> anyhow::Result<String> {
    let args = instance_cli_args(instance, Some(timeout));
    run_cli_with_timeout(
        &config.instance.dogecoin_cli_path,
        &args,
        (&instance.rpc_user, &instance.rpc_password),
        method,
        params,
        timeout,
    )
    .await
}

/// Shell out to dogecoin-cli for an instance-specific RPC call
pub(crate) async fn call_rpc(
    config: &Config,
    instance: &ShadowInstance,
    method: &str,
    params: &[&str],
) -> anyhow::Result<String> {
    let args = instance_cli_args(instance, None);
    run_cli(
        &config.instance.dogecoin_cli_path,
        &args,
        (&instance.rpc_user, &instance.rpc_password),
        method,
        params,
    )
    .await
}

/// Query the source testnet node via RPC
pub(crate) async fn query_testnet_rpc(
    config: &Config,
    method: &str,
    params: &[&str],
) -> anyhow::Result<String> {
    query_testnet_rpc_with_timeout(config, method, params, Duration::from_secs(30)).await
}

/// Query the source testnet node via RPC with a configurable timeout.
pub(crate) async fn query_testnet_rpc_with_timeout(
    config: &Config,
    method: &str,
    params: &[&str],
    timeout: Duration,
) -> anyhow::Result<String> {
    let args = vec![
        format!("-rpcconnect={}", config.source.testnet_rpc.host),
        format!("-rpcport={}", config.source.testnet_rpc.port),
        format!("-rpcclienttimeout={}", timeout.as_secs().max(1)),
    ];
    run_cli_with_timeout(
        &config.instance.dogecoin_cli_path,
        &args,
        (
            &config.source.testnet_rpc.user,
            &config.source.testnet_rpc.password,
        ),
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
    use std::fs;
    use std::os::unix::fs::PermissionsExt;
    use std::path::PathBuf;
    use std::time::{Duration, SystemTime};

    use uuid::Uuid;

    use crate::test_support::test_instance;

    #[test]
    fn rpc_http_url_brackets_ipv6_literals() {
        assert_eq!(rpc_http_url("127.0.0.1", 22555), "http://127.0.0.1:22555");
        assert_eq!(rpc_http_url("localhost", 22555), "http://localhost:22555");
        assert_eq!(rpc_http_url("::1", 22555), "http://[::1]:22555");
        assert_eq!(rpc_http_url("[::1]", 22555), "http://[::1]:22555");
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
}
