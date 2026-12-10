//! HTTP API: router, error envelope and the read-only endpoints.

pub(crate) mod auth;
pub(crate) mod chain;
pub(crate) mod gc;
pub(crate) mod rpc_proxy;
pub(crate) mod sentinel;
pub(crate) mod types;
pub(crate) mod validation;

use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::{header, Method, StatusCode};
use axum::response::IntoResponse;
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
use crate::instance::is_warm_instance;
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

#[derive(Debug, Serialize)]
pub struct ErrorResponse {
    pub error: String,
    pub code: String,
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
        .filter(|inst| !is_warm_instance(inst))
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
        Json(json!({"error": error, "message": message.to_string()})),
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
        .with_state(state.clone());

    if state.config.cors_allowed_origins.is_empty() {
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
    async fn cors_is_disabled_by_default_and_allows_only_configured_origins() {
        for enabled in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let mut config = test_config(dir.path().into());
            config.api_key = Some("cors-test-key".into());
            if enabled {
                config.cors_allowed_origins = vec!["https://app.example.com".into()];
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
        config.api_key = Some("audit-test-key".into());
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
