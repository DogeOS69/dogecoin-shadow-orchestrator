//! API-key authentication middleware and its startup checks.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::middleware::Next;
use axum::response::IntoResponse;
use axum::Json;
use serde_json::json;

use crate::instance::state::AppState;

/// Decide whether the API may start with the given auth settings.
/// - `API_KEY` set: it must not be empty or whitespace.
/// - `API_KEY` unset: refused unless `ALLOW_UNAUTHENTICATED=true` and the bind
///   address is loopback.
pub(crate) fn validate_api_auth(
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

pub(crate) async fn check_api_key(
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use axum::http::StatusCode;
    use serde_json::json;
    use uuid::Uuid;

    use crate::api::validation::MAX_REQUEST_BODY_BYTES;
    use crate::instance::state::AppState;
    use crate::test_support::{
        keyed_config, serve_router, spawn_stub_rpc, state_with_instance, test_config,
    };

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
}
