//! Chain operations on an instance: `/mine`, `/step` and `/reorg`.

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use tracing::{info, warn};
use uuid::Uuid;

use crate::api::sentinel::resolve_address_script;
use crate::api::types::{
    AddTxRequest, MineBlocksRequest, MineBlocksResponse, ReminedBlock, ReorgRequest, ReorgResponse,
    StepBlocksRequest, StepBlocksResponse,
};
use crate::api::validation::{validate_mine_count, validate_reorg_request_sizes, MAX_REORG_DEPTH};
use crate::api::{json_err, ErrorResponse, JsonError};
use crate::block_builder;
use crate::instance::lifecycle::lock_instance_for_chain_op;
use crate::instance::state::AppState;
use crate::instance::ShadowInstance;
use crate::rpc::{call_rpc, call_rpc_with_timeout, json_rpc_call, query_testnet_rpc, RpcError};

/// Mine blocks on an instance
pub(crate) async fn mine_blocks(
    State(state): State<Arc<AppState>>,
    Path(id): Path<Uuid>,
    Json(req): Json<MineBlocksRequest>,
) -> Result<Json<MineBlocksResponse>, (StatusCode, Json<ErrorResponse>)> {
    validate_mine_count(req.count)?;
    let (_chain_guard, instance) =
        lock_instance_for_chain_op(&state, id)
            .await
            .map_err(|(status, code, error)| {
                (
                    status,
                    Json(ErrorResponse {
                        error,
                        code: code.to_string(),
                    }),
                )
            })?;

    let mine_start = Instant::now();

    // Use dogecoin-cli for the mine path. The prepared-volume backend already
    // proves readiness with this route, and it avoids rare reqwest/service
    // stalls that can consume the whole harness mine timeout before dogecoind
    // receives the request.
    let address_start = Instant::now();
    let address = match req.address {
        Some(addr) => addr,
        None => {
            let addr = call_rpc_with_timeout(
                &state.config,
                &instance,
                "getnewaddress",
                &[],
                Duration::from_secs(30),
            )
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
            addr.trim().to_string()
        }
    };
    let address_elapsed = address_start.elapsed();

    let before_height = match call_rpc_with_timeout(
        &state.config,
        &instance,
        "getblockcount",
        &[],
        Duration::from_secs(30),
    )
    .await
    {
        Ok(height) => height.trim().parse::<u64>().ok(),
        Err(e) => {
            warn!(
                "Failed to read pre-mine height for instance {}; timeout reconciliation disabled: {}",
                id, e
            );
            None
        }
    };

    let mine_rpc_start = Instant::now();
    let count = req.count.to_string();
    let mine_timeout = std::cmp::min(
        std::cmp::max(
            Duration::from_secs(180),
            Duration::from_secs(60 + u64::from(req.count) * 5),
        ),
        Duration::from_secs(600),
    );
    let result = match call_rpc_with_timeout(
        &state.config,
        &instance,
        "generatetoaddress",
        &[&count, &address],
        mine_timeout,
    )
    .await
    {
        Ok(result) => result,
        Err(e) => {
            warn!(
                "generatetoaddress failed for instance {}; checking whether the block was mined anyway: {}",
                id, e
            );

            let mut reconciled_result = None;
            if let Some(before_height) = before_height {
                let expected_height = before_height + u64::from(req.count);
                let reconcile_deadline = Instant::now() + Duration::from_secs(20);
                while Instant::now() < reconcile_deadline {
                    let current_height = call_rpc_with_timeout(
                        &state.config,
                        &instance,
                        "getblockcount",
                        &[],
                        Duration::from_secs(15),
                    )
                    .await
                    .ok()
                    .and_then(|height| height.trim().parse::<u64>().ok());

                    if current_height.is_some_and(|height| height >= expected_height) {
                        let mut reconciled_hashes = Vec::new();
                        for height in (before_height + 1)..=expected_height {
                            let height_str = height.to_string();
                            let hash = call_rpc_with_timeout(
                                &state.config,
                                &instance,
                                "getblockhash",
                                &[&height_str],
                                Duration::from_secs(15),
                            )
                            .await
                            .map_err(|hash_err| {
                                (
                                    StatusCode::INTERNAL_SERVER_ERROR,
                                    Json(ErrorResponse {
                                        error: format!(
                                            "Mining RPC timed out and failed to reconcile block hash at height {}: {}",
                                            height, hash_err
                                        ),
                                        code: "RPC_ERROR".to_string(),
                                    }),
                                )
                            })?;
                            reconciled_hashes.push(hash.trim().to_string());
                        }

                        warn!(
                            "Reconciled timed-out generatetoaddress for instance {} as successful before_height={} expected_height={} hashes={}",
                            id,
                            before_height,
                            expected_height,
                            reconciled_hashes.len()
                        );
                        reconciled_result = Some(
                            serde_json::to_string(&reconciled_hashes).map_err(|json_err| {
                                (
                                    StatusCode::INTERNAL_SERVER_ERROR,
                                    Json(ErrorResponse {
                                        error: format!(
                                            "Failed to serialize reconciled block hashes: {}",
                                            json_err
                                        ),
                                        code: "RPC_RESPONSE_PARSE_ERROR".to_string(),
                                    }),
                                )
                            })?,
                        );
                        break;
                    }

                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }

            if let Some(result) = reconciled_result {
                result
            } else {
                return Err((
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(ErrorResponse {
                        error: format!("Failed to mine blocks: {}", e),
                        code: "RPC_ERROR".to_string(),
                    }),
                ));
            }
        }
    };
    let mine_rpc_elapsed = mine_rpc_start.elapsed();

    // Parse result as array of block hashes
    let block_hashes: Vec<String> = serde_json::from_str(result.trim()).map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: format!(
                    "Failed to parse generatetoaddress response as block hash array: {}",
                    e
                ),
                code: "RPC_RESPONSE_PARSE_ERROR".to_string(),
            }),
        )
    })?;

    info!(
        "Mined {} blocks on instance {} address_s={:.3} mine_rpc_s={:.3} total_s={:.3}",
        block_hashes.len(),
        id,
        address_elapsed.as_secs_f64(),
        mine_rpc_elapsed.as_secs_f64(),
        mine_start.elapsed().as_secs_f64()
    );

    Ok(Json(MineBlocksResponse { block_hashes }))
}

/// Import blocks from the source chain into a shadow fork instance
pub(crate) async fn step_blocks(
    State(state): State<Arc<AppState>>,
    Path(id): Path<Uuid>,
    Json(req): Json<StepBlocksRequest>,
) -> Result<Json<StepBlocksResponse>, (StatusCode, Json<ErrorResponse>)> {
    let (_chain_guard, instance) =
        lock_instance_for_chain_op(&state, id)
            .await
            .map_err(|(status, code, error)| {
                (
                    status,
                    Json(ErrorResponse {
                        error,
                        code: code.to_string(),
                    }),
                )
            })?;

    // Get current shadow node height
    let current_height: u64 = call_rpc(&state.config, &instance, "getblockcount", &[])
        .await
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ErrorResponse {
                    error: format!("Failed to get block count: {}", e),
                    code: "RPC_ERROR".to_string(),
                }),
            )
        })?
        .trim()
        .parse()
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ErrorResponse {
                    error: format!("Invalid block count from instance: {}", e),
                    code: "RPC_ERROR".to_string(),
                }),
            )
        })?;

    // Determine target height (clamped to current + 1000)
    let target = if let Some(to) = req.to_height {
        to.min(current_height + 1000)
    } else {
        current_height + req.count.min(1000)
    };

    if target <= current_height {
        return Ok(Json(StepBlocksResponse {
            blocks_stepped: 0,
            new_height: current_height,
            error: None,
        }));
    }

    // Verify source availability and get source height
    let source_height: u64 = match query_testnet_rpc(&state.config, "getblockcount", &[]).await {
        Ok(h) => h.trim().parse().unwrap_or(0),
        Err(e) => {
            return Err((
                StatusCode::BAD_GATEWAY,
                Json(ErrorResponse {
                    error: format!("Source node unreachable: {}", e),
                    code: "SOURCE_UNREACHABLE".to_string(),
                }),
            ));
        }
    };

    if source_height < current_height {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ErrorResponse {
                error: format!(
                    "Source height ({}) is behind shadow height ({})",
                    source_height, current_height
                ),
                code: "SOURCE_BEHIND".to_string(),
            }),
        ));
    }

    // Clamp target to source height
    let target = target.min(source_height);
    if target <= current_height {
        return Ok(Json(StepBlocksResponse {
            blocks_stepped: 0,
            new_height: current_height,
            error: None,
        }));
    }

    // Divergence check: verify shadow tip matches source at current height
    let current_height_str = current_height.to_string();
    let shadow_hash = call_rpc(
        &state.config,
        &instance,
        "getblockhash",
        &[&current_height_str],
    )
    .await
    .map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ErrorResponse {
                error: format!("Failed to get shadow block hash: {}", e),
                code: "RPC_ERROR".to_string(),
            }),
        )
    })?;

    let source_hash = query_testnet_rpc(&state.config, "getblockhash", &[&current_height_str])
        .await
        .map_err(|e| {
            (
                StatusCode::BAD_GATEWAY,
                Json(ErrorResponse {
                    error: format!("Source node error getting block hash: {}", e),
                    code: "SOURCE_UNREACHABLE".to_string(),
                }),
            )
        })?;

    if shadow_hash.trim() != source_hash.trim() {
        return Err((
            StatusCode::CONFLICT,
            Json(ErrorResponse {
                error: format!(
                    "Chain has diverged at height {}: shadow={} source={}",
                    current_height,
                    shadow_hash.trim(),
                    source_hash.trim()
                ),
                code: "CHAIN_DIVERGED".to_string(),
            }),
        ));
    }

    // Import loop: fetch blocks from source and submit to shadow node
    let mut last_error: Option<String> = None;

    for height in (current_height + 1)..=target {
        let height_str = height.to_string();

        // Get block hash from source
        let block_hash =
            match query_testnet_rpc(&state.config, "getblockhash", &[&height_str]).await {
                Ok(h) => h.trim().to_string(),
                Err(e) => {
                    last_error = Some(format!(
                        "Failed to get block hash at height {}: {}",
                        height, e
                    ));
                    break;
                }
            };

        // Get raw block hex from source
        let block_hex =
            match query_testnet_rpc(&state.config, "getblock", &[&block_hash, "0"]).await {
                Ok(hex) => hex.trim().to_string(),
                Err(e) => {
                    last_error = Some(format!(
                        "Failed to get block data at height {}: {}",
                        height, e
                    ));
                    break;
                }
            };

        // Submit block to shadow node
        match call_rpc(&state.config, &instance, "submitblock", &[&block_hex]).await {
            Ok(result) => {
                let trimmed = result.trim();
                // submitblock returns empty/null on success, "duplicate*" for already-known blocks
                if trimmed.is_empty() || trimmed == "null" || trimmed.starts_with("duplicate") {
                    // Block accepted or already known — continue to next
                } else {
                    last_error = Some(format!(
                        "submitblock rejected at height {}: {}",
                        height, trimmed
                    ));
                    break;
                }
            }
            Err(e) => {
                last_error = Some(format!(
                    "submitblock RPC failed at height {}: {}",
                    height, e
                ));
                break;
            }
        }
    }

    // Query actual height from node (more reliable than counter arithmetic
    // since "duplicate" responses don't advance height)
    let new_height: u64 = call_rpc(&state.config, &instance, "getblockcount", &[])
        .await
        .map(|h| h.trim().parse().unwrap_or(current_height))
        .unwrap_or(current_height);
    let blocks_stepped = new_height.saturating_sub(current_height);

    info!(
        "Stepped {} blocks on instance {} (height {} -> {})",
        blocks_stepped, id, current_height, new_height
    );

    Ok(Json(StepBlocksResponse {
        blocks_stepped,
        new_height,
        error: last_error,
    }))
}

/// Reorg: roll back to a height and re-mine blocks with custom tx inclusion/exclusion
///
/// # Limit Validation
///
/// Block size is validated against the template's `sizelimit`. Returns `BLOCK_TOO_LARGE` if exceeded.
///
/// Sigops are validated with the following policy:
/// - **Template transactions**: Exact sigops from `getblocktemplate` are enforced. Returns `TOO_MANY_SIGOPS` if exceeded.
/// - **Added transactions**: Sigops are estimated (1 per input) but **NOT enforced** during validation.
///   If the actual sigops exceed consensus limits, `submitblock` will reject the block.
///   This is acceptable for shadow fork testing where simplicity is prioritized.
pub(crate) async fn reorg_blocks(
    State(state): State<Arc<AppState>>,
    Path(id): Path<Uuid>,
    Json(req): Json<ReorgRequest>,
) -> Result<Json<ReorgResponse>, JsonError> {
    validate_reorg_request_sizes(&req)
        .map_err(|e| json_err(StatusCode::BAD_REQUEST, "INVALID_REQUEST", e))?;

    let (_chain_guard, instance) = lock_instance_for_chain_op(&state, id)
        .await
        .map_err(|(status, code, error)| json_err(status, code, error))?;
    let http = &state.http_client;
    let rpc_err = |e: RpcError| json_err(StatusCode::BAD_GATEWAY, "RPC_ERROR", e.message);
    let parse_err = |what: &str| json_err(StatusCode::INTERNAL_SERVER_ERROR, "PARSE_ERROR", what);

    // Get current height
    let current_height: u64 = json_rpc_call(http, &instance, "getblockcount", &[])
        .await
        .map_err(rpc_err)?
        .as_u64()
        .ok_or_else(|| parse_err("invalid height"))?;

    // Validate to_height
    if req.to_height >= current_height {
        return Err(json_err(
            StatusCode::BAD_REQUEST,
            "INVALID_HEIGHT",
            format!(
                "to_height ({}) must be less than current height ({})",
                req.to_height, current_height
            ),
        ));
    }

    if req.to_height < instance.fork_height {
        return Err(json_err(
            StatusCode::BAD_REQUEST,
            "BELOW_FORK_HEIGHT",
            format!(
                "to_height ({}) must be >= fork_height ({})",
                req.to_height, instance.fork_height
            ),
        ));
    }

    if current_height - req.to_height > MAX_REORG_DEPTH {
        return Err(json_err(
            StatusCode::BAD_REQUEST,
            "REORG_TOO_DEEP",
            format!(
                "reorg depth {} exceeds the limit of {} blocks",
                current_height - req.to_height,
                MAX_REORG_DEPTH
            ),
        ));
    }

    let blocks_to_remine = current_height - req.to_height;

    // Everything that can be checked without changing the chain is checked
    // before invalidateblock, so a bad request leaves the chain untouched.
    validate_reorg_add_txs(&req.add_txs, blocks_to_remine)
        .map_err(|(code, message)| json_err(StatusCode::BAD_REQUEST, code, message))?;

    let mining_address = match &req.mining_address {
        Some(addr) => addr.clone(),
        None => json_rpc_call(http, &instance, "getnewaddress", &[])
            .await
            .map_err(|e| {
                json_err(
                    StatusCode::BAD_GATEWAY,
                    "RPC_ERROR",
                    format!("getnewaddress failed: {}", e.message),
                )
            })?
            .as_str()
            .ok_or_else(|| parse_err("invalid address"))?
            .to_string(),
    };
    let script_pubkey = resolve_address_script(http, &instance, &mining_address).await?;

    let original_tip: String = json_rpc_call(http, &instance, "getbestblockhash", &[])
        .await
        .map_err(rpc_err)?
        .as_str()
        .ok_or_else(|| parse_err("invalid hash"))?
        .to_string();
    let invalidate_height = req.to_height + 1;
    let invalidate_hash: String = json_rpc_call(
        http,
        &instance,
        "getblockhash",
        &[serde_json::json!(invalidate_height)],
    )
    .await
    .map_err(rpc_err)?
    .as_str()
    .ok_or_else(|| parse_err("invalid hash"))?
    .to_string();

    // From the moment invalidateblock is sent the chain may have changed, so
    // every failure (including a lost invalidateblock response) goes through
    // restore_after_failed_reorg.
    let result = remine_after_invalidate(
        http,
        &instance,
        &req,
        &invalidate_hash,
        blocks_to_remine,
        &script_pubkey,
    )
    .await;
    match result {
        Ok(response) => Ok(Json(response)),
        Err(err) => {
            Err(
                restore_after_failed_reorg(http, &instance, &invalidate_hash, &original_tip, err)
                    .await,
            )
        }
    }
}

/// Checks on `add_txs` that need no chain state: the target block exists and
/// the transaction is structurally complete.
fn validate_reorg_add_txs(
    add_txs: &[AddTxRequest],
    blocks_to_remine: u64,
) -> Result<(), (&'static str, String)> {
    for (i, add) in add_txs.iter().enumerate() {
        if u64::try_from(add.block_offset).map_or(true, |offset| offset >= blocks_to_remine) {
            return Err((
                "INVALID_BLOCK_OFFSET",
                format!(
                    "add_txs[{}].block_offset {} must be between 0 and {}",
                    i,
                    add.block_offset,
                    blocks_to_remine.saturating_sub(1)
                ),
            ));
        }
        block_builder::parse_raw_tx(&add.raw_tx)
            .map_err(|e| ("INVALID_TX", format!("add_txs[{}]: {}", i, e)))?;
    }
    Ok(())
}

async fn remine_after_invalidate(
    http: &reqwest::Client,
    instance: &ShadowInstance,
    req: &ReorgRequest,
    invalidate_hash: &str,
    blocks_to_remine: u64,
    script_pubkey: &[u8],
) -> Result<ReorgResponse, JsonError> {
    use crate::block_builder::BlockBuilder;

    let rpc_err = |e: RpcError| json_err(StatusCode::BAD_GATEWAY, "RPC_ERROR", e.message);

    json_rpc_call(
        http,
        instance,
        "invalidateblock",
        &[serde_json::json!(invalidate_hash)],
    )
    .await
    .map_err(|e| {
        json_err(
            StatusCode::BAD_GATEWAY,
            "RPC_ERROR",
            format!("invalidateblock failed: {}", e.message),
        )
    })?;

    info!(
        "Invalidated block {} at height {}, rolled back to height {}",
        invalidate_hash,
        req.to_height + 1,
        req.to_height
    );

    // Build drop set
    let drop_set: std::collections::HashSet<String> = req.drop_txids.iter().cloned().collect();

    // Group added txs by block offset (offsets were validated up front)
    let mut add_by_offset: std::collections::HashMap<u64, Vec<&AddTxRequest>> =
        std::collections::HashMap::new();
    for add_req in &req.add_txs {
        add_by_offset
            .entry(add_req.block_offset as u64)
            .or_default()
            .push(add_req);
    }

    // Re-mine blocks
    let mut remined_blocks = Vec::new();
    let mut all_dropped_txids = Vec::new();
    let mut all_added_txids = Vec::new();

    for block_idx in 0..blocks_to_remine {
        // Get block template
        let template: serde_json::Value =
            json_rpc_call(http, instance, "getblocktemplate", &[serde_json::json!({})])
                .await
                .map_err(|e| {
                    json_err(
                        StatusCode::BAD_GATEWAY,
                        "RPC_ERROR",
                        format!("getblocktemplate failed: {}", e.message),
                    )
                })?;

        let mut builder = BlockBuilder::from_template(&template).map_err(|e| {
            json_err(
                StatusCode::INTERNAL_SERVER_ERROR,
                "BLOCK_BUILD_ERROR",
                e.to_string(),
            )
        })?;

        builder.set_script_pubkey(script_pubkey.to_vec());

        // Handle drop_all or selective dropping
        if req.drop_all {
            all_dropped_txids.extend(builder.drop_all_txs());
        } else {
            // Remove dropped txids
            for txid in &drop_set {
                let removed = builder.remove_tx(txid);
                all_dropped_txids.extend(removed);
            }
        }

        // Add new transactions for this block
        if let Some(add_reqs) = add_by_offset.get(&block_idx) {
            for add_req in add_reqs {
                let txid = builder
                    .add_tx(&add_req.raw_tx)
                    .map_err(|e| json_err(StatusCode::BAD_REQUEST, "INVALID_TX", e.to_string()))?;
                all_added_txids.push(txid);
            }
        }

        // Validate limits
        if let Err(e) = builder.validate_limits() {
            let code = match &e {
                block_builder::BlockBuilderError::SizeLimitExceeded(_, _) => "BLOCK_TOO_LARGE",
                block_builder::BlockBuilderError::SigopLimitExceeded(_, _) => "TOO_MANY_SIGOPS",
                _ => "BLOCK_LIMIT_EXCEEDED",
            };
            return Err(json_err(StatusCode::BAD_REQUEST, code, e.to_string()));
        }

        // Build: scrypt proof of work is CPU work, so keep it off the async workers.
        let build_err =
            |e: String| json_err(StatusCode::INTERNAL_SERVER_ERROR, "BLOCK_BUILD_ERROR", e);
        let (block_hex, block_hash) = tokio::task::spawn_blocking(move || builder.build())
            .await
            .map_err(|e| build_err(e.to_string()))?
            .map_err(|e| build_err(e.to_string()))?;

        // Submit block
        let submit_result: serde_json::Value = json_rpc_call(
            http,
            instance,
            "submitblock",
            &[serde_json::json!(block_hex)],
        )
        .await
        .map_err(|e| {
            json_err(
                StatusCode::BAD_GATEWAY,
                "RPC_ERROR",
                format!("submitblock failed: {}", e.message),
            )
        })?;

        // Check result (null means success, string is error)
        if !submit_result.is_null() {
            let err_msg = submit_result.as_str().unwrap_or("unknown error");
            return Err(json_err(
                StatusCode::INTERNAL_SERVER_ERROR,
                "BLOCK_REJECTED",
                format!("submitblock rejected: {}", err_msg),
            ));
        }

        // Verify the block was accepted
        let new_height: u64 = json_rpc_call(http, instance, "getblockcount", &[])
            .await
            .map_err(rpc_err)?
            .as_u64()
            .unwrap_or(0);

        let expected_height = req.to_height + 1 + block_idx;
        if new_height != expected_height {
            return Err(json_err(
                StatusCode::INTERNAL_SERVER_ERROR,
                "BLOCK_NOT_ACCEPTED",
                format!("Expected height {} but got {}", expected_height, new_height),
            ));
        }

        // Get tx count from the block we just submitted
        let block_info: serde_json::Value = json_rpc_call(
            http,
            instance,
            "getblock",
            &[serde_json::json!(block_hash.clone()), serde_json::json!(1)],
        )
        .await
        .map_err(rpc_err)?;

        let tx_count = block_info["tx"].as_array().map(Vec::len).ok_or_else(|| {
            json_err(
                StatusCode::INTERNAL_SERVER_ERROR,
                "PARSE_ERROR",
                "getblock response has no tx list",
            )
        })?;

        info!(
            "Re-mined block {} at height {} with {} txs",
            block_hash, expected_height, tx_count
        );
        remined_blocks.push(ReminedBlock {
            height: expected_height,
            hash: block_hash,
            tx_count,
        });
    }

    // Deduplicate dropped txids
    all_dropped_txids.sort();
    all_dropped_txids.dedup();

    Ok(ReorgResponse {
        rolled_back_blocks: blocks_to_remine,
        remined_blocks,
        dropped_txids: all_dropped_txids,
        added_txids: all_added_txids,
    })
}

/// Best-effort rollback after a reorg failed once invalidateblock was sent:
/// reconsider the invalidated block (the original chain has more work than any
/// partial replacement, so the node switches back) and say in the error message
/// whether the original tip is active again.
async fn restore_after_failed_reorg(
    http: &reqwest::Client,
    instance: &ShadowInstance,
    invalidate_hash: &str,
    original_tip: &str,
    mut err: JsonError,
) -> JsonError {
    let reconsider = json_rpc_call(
        http,
        instance,
        "reconsiderblock",
        &[serde_json::json!(invalidate_hash)],
    )
    .await;
    let tip = json_rpc_call(http, instance, "getbestblockhash", &[]).await;
    let suffix = match (&reconsider, &tip) {
        (_, Ok(tip)) if tip.as_str() == Some(original_tip) => {
            "; original chain restored".to_string()
        }
        (Err(e), _) => format!(
            "; WARNING: original chain not restored (reconsiderblock failed: {})",
            e.message
        ),
        (Ok(_), Ok(tip)) => format!(
            "; WARNING: original chain not verified restored (tip is {}, was {})",
            tip, original_tip
        ),
        (Ok(_), Err(e)) => format!(
            "; WARNING: original chain not verified restored (getbestblockhash failed: {})",
            e.message
        ),
    };
    warn!(
        "Reorg on instance {} failed after invalidateblock{}",
        instance.id, suffix
    );
    if let Some(message) = err.1 .0["error"].get_mut("message") {
        let text = format!("{}{}", message.as_str().unwrap_or_default(), suffix);
        *message = serde_json::Value::String(text);
    }
    err
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    use axum::extract::{Path, State};
    use axum::http::StatusCode;
    use axum::Json;
    use serde_json::json;

    use crate::api::types::{AddTxRequest, ReorgRequest};
    use crate::api::validation::MAX_REORG_DROP_TXIDS;
    use crate::test_support::{
        keyed_config, methods, original_hash, reorg_request, spawn_mock_chain, spawn_stub_rpc_with,
        state_for_mock, state_with_instance, tip, MockChain,
    };

    #[tokio::test]
    async fn reorg_depth_is_bounded_before_any_chain_change() {
        let dir = tempfile::tempdir().unwrap();
        let stub = spawn_stub_rpc_with(
            false,
            HashMap::from([("getblockcount".to_string(), json!(2000))]),
        )
        .await;
        let (state, id) = state_with_instance(keyed_config(dir.path()), stub.port, false).await;
        let reorg = |to_height: u64| -> ReorgRequest {
            serde_json::from_value(json!({"to_height": to_height, "drop_all": true})).unwrap()
        };
        let methods = || -> Vec<String> {
            stub.requests
                .lock()
                .unwrap()
                .drain(..)
                .map(|r| r["method"].as_str().unwrap_or_default().to_string())
                .collect()
        };

        // Depth 1001: refused right after reading the height.
        let err = reorg_blocks(State(state.clone()), Path(id), Json(reorg(999)))
            .await
            .expect_err("too deep");
        assert_eq!(err.0, StatusCode::BAD_REQUEST);
        assert_eq!(err.1 .0["error"]["code"], "REORG_TOO_DEEP");
        assert_eq!(methods(), vec!["getblockcount"]);

        // Depth 1000: passes the bound (the stub's fake address then fails
        // parsing, still before invalidateblock).
        let err = reorg_blocks(State(state.clone()), Path(id), Json(reorg(1000)))
            .await
            .expect_err("stub address is not a string");
        assert_ne!(err.1 .0["error"]["code"], "REORG_TOO_DEEP");
        let seen = methods();
        assert_eq!(seen[0], "getblockcount");
        assert!(seen.len() > 1, "{:?}", seen);
        assert!(!seen.iter().any(|m| m == "invalidateblock"));

        // Oversized lists are refused before any RPC.
        let too_many: ReorgRequest = serde_json::from_value(json!({
            "to_height": 1999,
            "drop_txids": vec!["00"; MAX_REORG_DROP_TXIDS + 1],
        }))
        .unwrap();
        let err = reorg_blocks(State(state), Path(id), Json(too_many))
            .await
            .expect_err("too many drop_txids");
        assert_eq!(err.0, StatusCode::BAD_REQUEST);
        assert!(methods().is_empty());
        stub.task.abort();
    }

    #[tokio::test]
    async fn reorg_remines_and_reports_the_node_block_hashes() {
        let dir = tempfile::tempdir().unwrap();
        let mock = spawn_mock_chain(130, MockChain::default()).await;
        let (state, id) = state_for_mock(dir.path(), mock.port).await;

        let response = reorg_blocks(
            State(state),
            Path(id),
            Json(reorg_request(json!({"to_height": 128, "drop_all": true}))),
        )
        .await
        .expect("reorg")
        .0;

        let blocks = mock.chain.lock().unwrap().blocks.clone();
        assert_eq!(blocks.len(), 131);
        assert_eq!(response.rolled_back_blocks, 2);
        assert_eq!(response.remined_blocks.len(), 2);
        for (i, remined) in response.remined_blocks.iter().enumerate() {
            let height = 129 + i;
            assert_eq!(remined.height, height as u64);
            // The hash getblock accepted is the node's own id for the block.
            assert_eq!(remined.hash, blocks[height]);
            assert_ne!(remined.hash, original_hash(height));
            assert_eq!(remined.tx_count, 1);
        }
        let seen = methods(&mock);
        assert!(!seen.iter().any(|m| m == "getaddressinfo"), "{:?}", seen);
        assert_eq!(
            seen,
            vec![
                "getblockcount",
                "getnewaddress",
                "validateaddress",
                "getbestblockhash",
                "getblockhash",
                "invalidateblock",
                "getblocktemplate",
                "submitblock",
                "getblockcount",
                "getblock",
                "getblocktemplate",
                "submitblock",
                "getblockcount",
                "getblock",
            ]
        );
        mock.task.abort();
    }

    #[tokio::test]
    async fn reorg_rejects_bad_input_before_invalidating_anything() {
        let dir = tempfile::tempdir().unwrap();
        let mock = spawn_mock_chain(130, MockChain::default()).await;
        let (state, id) = state_for_mock(dir.path(), mock.port).await;
        let complete_tx = concat!(
            "0100000001",
            "0000000000000000000000000000000000000000000000000000000000000000",
            "ffffffff00ffffffff01000000000000000000",
            "00000000"
        );
        let cases = [
            (
                json!({"to_height": 128, "add_txs": [{"raw_tx": "zz"}]}),
                "INVALID_TX",
            ),
            (
                // Truncated: locktime missing.
                json!({"to_height": 128, "add_txs": [{"raw_tx": &complete_tx[..complete_tx.len() - 8]}]}),
                "INVALID_TX",
            ),
            (
                json!({"to_height": 128, "add_txs": [{"raw_tx": complete_tx, "block_offset": 2}]}),
                "INVALID_BLOCK_OFFSET",
            ),
            (
                json!({"to_height": 128, "add_txs": [{"raw_tx": complete_tx, "block_offset": -1}]}),
                "INVALID_BLOCK_OFFSET",
            ),
            (
                json!({"to_height": 128, "mining_address": "bad"}),
                "INVALID_ADDRESS",
            ),
        ];
        let original_tip = tip(&mock);
        for (request, code) in cases {
            let err = reorg_blocks(State(state.clone()), Path(id), Json(reorg_request(request)))
                .await
                .expect_err(code);
            assert_eq!(err.0, StatusCode::BAD_REQUEST, "{}", code);
            assert_eq!(err.1 .0["error"]["code"], code);
        }
        assert!(!methods(&mock).iter().any(|m| m == "invalidateblock"));
        assert_eq!(tip(&mock), original_tip);
        mock.task.abort();
    }

    #[tokio::test]
    async fn reorg_restores_the_chain_when_the_invalidate_response_is_lost() {
        let dir = tempfile::tempdir().unwrap();
        let mock = spawn_mock_chain(
            130,
            MockChain {
                lose_invalidate_response: true,
                ..MockChain::default()
            },
        )
        .await;
        let (state, id) = state_for_mock(dir.path(), mock.port).await;
        let original_tip = tip(&mock);

        let err = reorg_blocks(
            State(state),
            Path(id),
            Json(reorg_request(json!({"to_height": 128}))),
        )
        .await
        .expect_err("lost response");

        let message = err.1 .0["error"]["message"].as_str().unwrap().to_string();
        assert!(message.contains("invalidateblock failed"), "{}", message);
        assert!(message.ends_with("original chain restored"), "{}", message);
        let seen = methods(&mock);
        let invalidate = seen.iter().position(|m| m == "invalidateblock").unwrap();
        assert_eq!(seen[invalidate + 1], "reconsiderblock");
        // invalidateblock was not retried.
        assert_eq!(seen.iter().filter(|m| *m == "invalidateblock").count(), 1);
        assert_eq!(tip(&mock), original_tip);
        mock.task.abort();
    }

    #[tokio::test]
    async fn reorg_restores_the_chain_when_a_later_block_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let mock = spawn_mock_chain(
            130,
            MockChain {
                reject_submit_after: Some(1),
                ..MockChain::default()
            },
        )
        .await;
        let (state, id) = state_for_mock(dir.path(), mock.port).await;
        let original_tip = tip(&mock);

        let err = reorg_blocks(
            State(state),
            Path(id),
            Json(reorg_request(json!({"to_height": 128}))),
        )
        .await
        .expect_err("second block rejected");

        assert_eq!(err.1 .0["error"]["code"], "BLOCK_REJECTED");
        let message = err.1 .0["error"]["message"].as_str().unwrap();
        assert!(message.ends_with("original chain restored"), "{}", message);
        let chain = mock.chain.lock().unwrap();
        assert_eq!(
            chain.accepted_submits, 1,
            "one replacement block was accepted"
        );
        assert!(chain.methods.iter().any(|m| m == "reconsiderblock"));
        drop(chain);
        assert_eq!(tip(&mock), original_tip);
        mock.task.abort();
    }

    #[test]
    fn reorg_add_tx_offsets_must_name_a_remined_block() {
        let tx = concat!(
            "0100000001",
            "0000000000000000000000000000000000000000000000000000000000000000",
            "ffffffff00ffffffff01000000000000000000",
            "00000000"
        );
        let add = |offset: i32| AddTxRequest {
            raw_tx: tx.to_string(),
            block_offset: offset,
        };
        assert!(validate_reorg_add_txs(&[add(0), add(2)], 3).is_ok());
        assert_eq!(
            validate_reorg_add_txs(&[add(3)], 3).unwrap_err().0,
            "INVALID_BLOCK_OFFSET"
        );
        assert_eq!(
            validate_reorg_add_txs(&[add(-1)], 3).unwrap_err().0,
            "INVALID_BLOCK_OFFSET"
        );
    }

    // ---------------------------------------------------------------
    // Per-instance chain lock.
    // ---------------------------------------------------------------
}
