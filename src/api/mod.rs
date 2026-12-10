//! HTTP API: router, error envelope and the read-only endpoints.

pub(crate) mod auth;
pub(crate) mod chain;
pub(crate) mod gc;
pub(crate) mod rpc_proxy;
pub(crate) mod sentinel;
pub(crate) mod types;
pub(crate) mod validation;

use std::sync::Arc;

use axum::extract::{Path, Query, Request, State};
use axum::http::{header, Method, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use serde::Serialize;
use serde_json::json;
use tower_http::cors::CorsLayer;
use uuid::Uuid;

use crate::api::auth::check_api_key;
use crate::api::chain::{mine_blocks, reorg_blocks, step_blocks};
use crate::api::gc::gc_instances;
use crate::api::rpc_proxy::rpc_proxy;
use crate::api::sentinel::sentinel_send;
use crate::api::types::{AuditQuery, InstanceInfo, ListInstancesResponse};
use crate::api::validation::MAX_REQUEST_BODY_BYTES;
use crate::audit::{audit_log_path, read_recent_audit_events};
use crate::instance::lifecycle::{create_instance, delete_instance, start_instance};
use crate::instance::state::AppState;

pub(crate) fn bad_request(
    code: &str,
    error: impl Into<String>,
) -> (StatusCode, Json<ErrorResponse>) {
    (
        StatusCode::BAD_REQUEST,
        Json(ErrorResponse {
            error: error.into(),
            code: code.to_string(),
        }),
    )
}

#[derive(Debug)]
pub struct ErrorResponse {
    pub error: String,
    pub code: String,
}

// Keep one serializer for typed lifecycle errors and dynamically built errors.
impl Serialize for ErrorResponse {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct Detail<'a> {
            code: &'a str,
            message: &'a str,
            retryable: bool,
        }
        #[derive(Serialize)]
        struct Envelope<'a> {
            error: Detail<'a>,
        }
        Envelope {
            error: Detail {
                code: &self.code,
                message: &self.error,
                // Only failures known to occur before admission are safe to retry.
                retryable: matches!(
                    self.code.as_str(),
                    "MAX_INSTANCES" | "CREATE_IN_PROGRESS" | "NO_PORTS" | "WARM_EVICTION_FAILED"
                ),
            },
        }
        .serialize(serializer)
    }
}

/// Marks raw upstream replies, whose status, content type and body are preserved.
#[derive(Clone)]
pub(crate) struct ProxyUpstreamResponse;

/// Axum extractor and routing rejections must use the same wire error contract.
async fn normalize_rejection(req: Request, next: Next) -> Response {
    let response = next.run(req).await;
    if response
        .extensions()
        .get::<ProxyUpstreamResponse>()
        .is_some()
        || response
            .headers()
            .get(header::CONTENT_TYPE)
            .is_some_and(|v| v == "application/json")
        || !response.status().is_client_error()
    {
        return response;
    }
    let status = response.status();
    let code = match status {
        StatusCode::PAYLOAD_TOO_LARGE => "PAYLOAD_TOO_LARGE",
        StatusCode::UNSUPPORTED_MEDIA_TYPE => "UNSUPPORTED_MEDIA_TYPE",
        StatusCode::NOT_FOUND => "ROUTE_NOT_FOUND",
        StatusCode::METHOD_NOT_ALLOWED => "METHOD_NOT_ALLOWED",
        _ => "INVALID_REQUEST",
    };
    let (parts, body) = response.into_parts();
    let message = axum::body::to_bytes(body, 64 * 1024)
        .await
        .ok()
        .and_then(|body| String::from_utf8(body.to_vec()).ok())
        .filter(|message| !message.is_empty())
        .unwrap_or_else(|| {
            status
                .canonical_reason()
                .unwrap_or("Invalid request")
                .to_string()
        });
    let mut response = json_err(status, code, message).into_response();
    if let Some(allow) = parts.headers.get(header::ALLOW) {
        response.headers_mut().insert(header::ALLOW, allow.clone());
    }
    response
}

/// Health check endpoint
async fn health() -> impl IntoResponse {
    Json(serde_json::json!({ "status": "ok" }))
}

/// List all shadow fork instances
async fn list_instances(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let instances = state.instances.read().await;
    let infos: Vec<InstanceInfo> = instances
        .values()
        .map(|inst| InstanceInfo::from_config(inst, &state.config))
        .collect();
    Json(ListInstancesResponse { instances: infos })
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

/// JSON error response used by rpc_proxy and sentinel_send handlers.
pub(crate) type JsonError = (StatusCode, Json<serde_json::Value>);

pub(crate) fn json_err(
    status: StatusCode,
    error: &str,
    message: impl std::fmt::Display,
) -> JsonError {
    (
        status,
        Json(
            serde_json::to_value(ErrorResponse {
                code: error.to_string(),
                error: message.to_string(),
            })
            .expect("error envelope is serializable"),
        ),
    )
}

pub(crate) fn build_router(state: Arc<AppState>) -> Router {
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

    let router = Router::new()
        .route("/health", get(health))
        .merge(api_routes)
        .layer(axum::extract::DefaultBodyLimit::max(MAX_REQUEST_BODY_BYTES))
        .with_state(state.clone())
        .layer(axum::middleware::from_fn(normalize_rejection));

    if state.config.server.cors_allowed_origins.is_empty() {
        router
    } else {
        router.layer(
            CorsLayer::new()
                .allow_origin(
                    crate::config::cors_origins(&state.config).expect("validated CORS origins"),
                )
                .allow_methods([Method::GET, Method::POST, Method::DELETE])
                .allow_headers([
                    header::CONTENT_TYPE,
                    header::AUTHORIZATION,
                    header::HeaderName::from_static("x-api-key"),
                ]),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use axum::http::StatusCode;
    use serde_json::json;

    use crate::audit::append_audit_event;
    use crate::instance::state::AppState;
    use crate::test_support::test_config;

    #[tokio::test]
    async fn orchestrator_and_framework_errors_share_one_envelope() {
        use crate::test_support::{keyed_config, serve_router};
        let dir = tempfile::tempdir().unwrap();
        let (base, server) = serve_router(Arc::new(AppState::new(keyed_config(dir.path())))).await;
        let client = reqwest::Client::new();
        let id = Uuid::new_v4();
        let cases = [
            (
                Method::GET,
                "/v1/shadowforks".to_string(),
                None,
                false,
                401,
                "UNAUTHORIZED",
            ),
            (
                Method::GET,
                format!("/v1/shadowforks/{id}"),
                None,
                true,
                404,
                "NOT_FOUND",
            ),
            (
                Method::GET,
                "/v1/shadowforks/bad-uuid".to_string(),
                None,
                true,
                400,
                "INVALID_REQUEST",
            ),
            (
                Method::GET,
                "/v1/audit?limit=no".to_string(),
                None,
                true,
                400,
                "INVALID_REQUEST",
            ),
            (
                Method::POST,
                "/v1/shadowforks".to_string(),
                Some("{"),
                true,
                400,
                "INVALID_REQUEST",
            ),
            (
                Method::POST,
                "/v1/shadowforks".to_string(),
                Some("{}"),
                true,
                422,
                "INVALID_REQUEST",
            ),
            (
                Method::POST,
                "/v1/shadowforks".to_string(),
                Some(r#"{"name":"bad name"}"#),
                true,
                400,
                "INVALID_NAME",
            ),
            (
                Method::GET,
                "/missing".to_string(),
                None,
                true,
                404,
                "ROUTE_NOT_FOUND",
            ),
            (
                Method::PUT,
                "/health".to_string(),
                None,
                true,
                405,
                "METHOD_NOT_ALLOWED",
            ),
        ];
        for (method, path, body, auth, status, code) in cases {
            let mut request = client.request(method, format!("{base}{path}"));
            if auth {
                request = request.header("X-API-Key", "router-test-key");
            }
            if let Some(body) = body {
                request = request
                    .header("Content-Type", "application/json")
                    .body(body);
            }
            let response = request.send().await.unwrap();
            assert_eq!(response.status().as_u16(), status, "{path}");
            let body: serde_json::Value = response.json().await.unwrap();
            assert_eq!(body["error"]["code"], code, "{path}");
            assert!(body["error"]["message"].is_string(), "{path}");
            assert_eq!(body["error"]["retryable"], false, "{path}");
            assert_eq!(body.as_object().unwrap().len(), 1);
        }
        for code in [
            "MAX_INSTANCES",
            "CREATE_IN_PROGRESS",
            "NO_PORTS",
            "WARM_EVICTION_FAILED",
        ] {
            let (_, Json(error)) = json_err(StatusCode::TOO_MANY_REQUESTS, code, "retry later");
            assert_eq!(error["error"]["retryable"], true);
        }
        let response = client
            .post(format!("{base}/v1/shadowforks"))
            .header("X-API-Key", "router-test-key")
            .body("{}")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
        assert_eq!(
            response.json::<serde_json::Value>().await.unwrap()["error"]["code"],
            "UNSUPPORTED_MEDIA_TYPE"
        );
        server.abort();
    }

    #[tokio::test]
    async fn cors_is_disabled_by_default_and_allows_only_configured_origins() {
        for enabled in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let mut config = test_config(dir.path().into());
            config.server.api_key = Some("cors-test-key".into());
            if enabled {
                config.server.cors_allowed_origins = vec!["https://app.example.com".into()];
            }
            let (base, server) =
                crate::test_support::serve_router(Arc::new(AppState::new(config))).await;
            let client = reqwest::Client::new();
            for origin in ["https://app.example.com", "https://other.example.com"] {
                let response = client
                    .request(Method::OPTIONS, format!("{base}/v1/shadowforks"))
                    .header("Origin", origin)
                    .header("Access-Control-Request-Method", "POST")
                    .header("Access-Control-Request-Headers", "x-api-key,content-type")
                    .send()
                    .await
                    .unwrap();
                assert_eq!(
                    response
                        .headers()
                        .get("access-control-allow-origin")
                        .map(|v| v.to_str().unwrap()),
                    if enabled && origin == "https://app.example.com" {
                        Some(origin)
                    } else {
                        None
                    }
                );
            }
            let response = client
                .get(format!("{base}/v1/shadowforks"))
                .header("Origin", "https://app.example.com")
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
            server.abort();
        }
    }

    #[tokio::test]
    async fn audit_endpoint_requires_api_key_and_caps_result_count() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = test_config(dir.path().into());
        config.server.api_key = Some("audit-test-key".into());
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
}
