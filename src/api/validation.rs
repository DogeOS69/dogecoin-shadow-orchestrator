//! Input validation and size limits for API requests.

use std::time::Duration;

use axum::http::StatusCode;
use axum::Json;

use crate::api::sentinel::unlock_err;
use crate::api::types::{ReorgRequest, SentinelSendRequest, UnlockParams};
use crate::api::{bad_request, json_err, ErrorResponse, JsonError};
use crate::config::Config;

/// Longest accepted instance name. Names reach AWS tags, Kubernetes object
/// names (after sanitizing) and log lines, so they are kept short and plain.
const MAX_INSTANCE_NAME_LEN: usize = 63;
/// Upper bound for a per-request `startup_timeout_secs` (6 hours). A create
/// holds a create-semaphore permit for this long at most.
pub(crate) const MAX_STARTUP_TIMEOUT_SECS: u64 = 6 * 60 * 60;
/// Most entries in a create request's `disabled_features`.
pub(crate) const MAX_DISABLED_FEATURES: usize = 32;
/// Most blocks one `POST /mine` may generate.
pub(crate) const MAX_MINE_BLOCKS: u32 = 1_000;
/// Deepest rollback one `POST /reorg` may perform (each block is re-mined).
pub(crate) const MAX_REORG_DEPTH: u64 = 1_000;
/// Most transactions one `POST /reorg` may add, and txids it may drop.
const MAX_REORG_ADD_TXS: usize = 1_000;
pub(crate) const MAX_REORG_DROP_TXIDS: usize = 10_000;
/// Most outputs one `POST /send` may create (each needs a validateaddress RPC).
const MAX_SEND_OUTPUTS: usize = 1_000;
/// OP_CHECKMULTISIG accepts at most 20 keys, so at most 20 signatures.
const MAX_MULTISIG_SIGNATURES: usize = 20;
/// Consensus limit for a pushed redeem script (MAX_SCRIPT_ELEMENT_SIZE).
const MAX_REDEEM_SCRIPT_BYTES: usize = 520;
/// Request bodies larger than this are refused with 413 (axum's default,
/// set explicitly so the limit is visible and tested).
pub(crate) const MAX_REQUEST_BODY_BYTES: usize = 2 * 1024 * 1024;

/// Instance names: 1-63 characters from `[A-Za-z0-9._-]`, starting with a
/// letter or digit. This keeps names safe to place in AWS tags, Kubernetes
/// manifests and shell arguments, and rules out the internal `__warm-` prefix.
pub(crate) fn validate_instance_name(name: &str) -> Result<(), String> {
    if name.is_empty() || name.len() > MAX_INSTANCE_NAME_LEN {
        return Err(format!(
            "name must be 1-{} characters long",
            MAX_INSTANCE_NAME_LEN
        ));
    }
    if !name.as_bytes()[0].is_ascii_alphanumeric() {
        return Err("name must start with a letter or digit".to_string());
    }
    if let Some(bad) = name
        .chars()
        .find(|c| !(c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-')))
    {
        return Err(format!(
            "name contains {:?}; allowed characters are A-Z, a-z, 0-9, '.', '_' and '-'",
            bad
        ));
    }
    Ok(())
}

pub(crate) fn create_startup_timeout(
    config: &Config,
    requested_secs: Option<u64>,
) -> Result<Duration, (StatusCode, Json<ErrorResponse>)> {
    let secs = requested_secs.unwrap_or(config.instance.instance_startup_timeout_secs);
    if secs == 0 {
        return Err(bad_request(
            "INVALID_STARTUP_TIMEOUT",
            "startup_timeout_secs must be greater than 0",
        ));
    }
    if requested_secs.is_some() && secs > MAX_STARTUP_TIMEOUT_SECS {
        return Err(bad_request(
            "INVALID_STARTUP_TIMEOUT",
            format!(
                "startup_timeout_secs must be at most {}",
                MAX_STARTUP_TIMEOUT_SECS
            ),
        ));
    }
    Ok(Duration::from_secs(secs))
}

pub(crate) fn validate_mine_count(count: u32) -> Result<(), (StatusCode, Json<ErrorResponse>)> {
    if count == 0 || count > MAX_MINE_BLOCKS {
        return Err(bad_request(
            "INVALID_COUNT",
            format!("count must be between 1 and {}", MAX_MINE_BLOCKS),
        ));
    }
    Ok(())
}

/// Bounds a reorg request that does not need chain state (list sizes).
pub(crate) fn validate_reorg_request_sizes(req: &ReorgRequest) -> Result<(), String> {
    if req.add_txs.len() > MAX_REORG_ADD_TXS {
        return Err(format!(
            "add_txs may hold at most {} entries",
            MAX_REORG_ADD_TXS
        ));
    }
    if req.drop_txids.len() > MAX_REORG_DROP_TXIDS {
        return Err(format!(
            "drop_txids may hold at most {} entries",
            MAX_REORG_DROP_TXIDS
        ));
    }
    Ok(())
}

/// Bounds a sentinel send request before any RPC is made.
pub(crate) fn validate_sentinel_send_bounds(req: &SentinelSendRequest) -> Result<(), JsonError> {
    let unlock_bounds = sentinel_unlock_bounds(req);
    unlock_bounds.map_err(unlock_err)?;
    if req.outputs.len() > MAX_SEND_OUTPUTS {
        return Err(json_err(
            StatusCode::BAD_REQUEST,
            "TOO_MANY_OUTPUTS",
            format!("outputs may hold at most {} entries", MAX_SEND_OUTPUTS),
        ));
    }
    Ok(())
}

fn sentinel_unlock_bounds(req: &SentinelSendRequest) -> Result<(), String> {
    if let UnlockParams::Multisig { m } | UnlockParams::P2SHMultisig { m, .. } = &req.unlock {
        if !(1..=MAX_MULTISIG_SIGNATURES).contains(m) {
            return Err(format!(
                "m must be between 1 and {}",
                MAX_MULTISIG_SIGNATURES
            ));
        }
    }
    if let UnlockParams::P2SHP2PKH { redeem_script, .. }
    | UnlockParams::P2SHMultisig { redeem_script, .. } = &req.unlock
    {
        if redeem_script.len() > MAX_REDEEM_SCRIPT_BYTES * 2 {
            return Err(format!(
                "redeem_script must be at most {} bytes",
                MAX_REDEEM_SCRIPT_BYTES
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::StatusCode;
    use serde_json::json;

    use crate::api::types::{ReorgRequest, SentinelSendRequest};
    use crate::test_support::test_config;

    #[test]
    fn instance_names_accept_dogeos_core_names_and_reject_injection() {
        let long_harness_name = format!("e2e-{}-1a2b3c4d", "a-".repeat(19) + "b-");
        assert_eq!(long_harness_name.len(), 53);
        for name in [
            "e2e-ci-1a2b3c4d",
            "e2e-default-deadbeef",
            "e2e-my-run--0f0f0f0f",
            long_harness_name.as_str(),
            "fork-a",
            "e2e-explicit",
            "Fork_1.test",
            "a",
            &"x".repeat(MAX_INSTANCE_NAME_LEN),
        ] {
            assert!(validate_instance_name(name).is_ok(), "{:?}", name);
        }
        for name in [
            "",
            "__warm-abc",
            "-leading-dash",
            ".hidden",
            "a,b",
            "x},{Key=Owner,Value=evil",
            "a]b",
            "a b",
            "a\nb",
            "a\"b",
            "a$(id)",
            "a/b",
            "é",
            &"x".repeat(MAX_INSTANCE_NAME_LEN + 1),
        ] {
            assert!(validate_instance_name(name).is_err(), "{:?}", name);
        }
    }

    #[test]
    fn request_bounds() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path().into());
        assert!(validate_mine_count(0).is_err());
        assert!(validate_mine_count(1).is_ok());
        assert!(validate_mine_count(MAX_MINE_BLOCKS).is_ok());
        assert!(validate_mine_count(MAX_MINE_BLOCKS + 1).is_err());
        assert!(validate_mine_count(u32::MAX).is_err());

        assert!(create_startup_timeout(&config, Some(0)).is_err());
        assert!(create_startup_timeout(&config, Some(MAX_STARTUP_TIMEOUT_SECS)).is_ok());
        assert!(create_startup_timeout(&config, Some(MAX_STARTUP_TIMEOUT_SECS + 1)).is_err());
        assert!(create_startup_timeout(&config, Some(u64::MAX)).is_err());
        assert!(create_startup_timeout(&config, None).is_ok());

        let send = |unlock: serde_json::Value, outputs: usize| -> SentinelSendRequest {
            serde_json::from_value(json!({
                "txid": "00".repeat(32),
                "vout": 0,
                "unlock": unlock,
                "outputs": (0..outputs)
                    .map(|_| json!({"address": "a", "amount_sat": 1}))
                    .collect::<Vec<_>>(),
            }))
            .unwrap()
        };
        let rs = "51".repeat(MAX_REDEEM_SCRIPT_BYTES);
        assert!(
            validate_sentinel_send_bounds(&send(json!({"type": "multisig", "m": 20}), 0)).is_ok()
        );
        assert!(
            validate_sentinel_send_bounds(&send(json!({"type": "multisig", "m": 0}), 0)).is_err()
        );
        assert!(
            validate_sentinel_send_bounds(&send(json!({"type": "multisig", "m": 21}), 0)).is_err()
        );
        assert!(validate_sentinel_send_bounds(&send(
            json!({"type": "multisig", "m": 500_000_000u64}),
            0
        ))
        .is_err());
        assert!(validate_sentinel_send_bounds(&send(
            json!({"type": "p2sh-multisig", "m": 2, "redeem_script": rs}),
            0
        ))
        .is_ok());
        assert!(validate_sentinel_send_bounds(&send(
            json!({"type": "p2sh-multisig", "m": 2, "redeem_script": format!("{}51", rs)}),
            0
        ))
        .is_err());
        assert!(
            validate_sentinel_send_bounds(&send(json!({"type": "p2pk"}), MAX_SEND_OUTPUTS)).is_ok()
        );
        let too_many =
            validate_sentinel_send_bounds(&send(json!({"type": "p2pk"}), MAX_SEND_OUTPUTS + 1))
                .unwrap_err();
        assert_eq!(too_many.0, StatusCode::BAD_REQUEST);
        assert_eq!(too_many.1 .0["error"]["code"], "TOO_MANY_OUTPUTS");

        let reorg = |adds: usize, drops: usize| -> ReorgRequest {
            serde_json::from_value(json!({
                "to_height": 1,
                "add_txs": (0..adds).map(|_| json!({"raw_tx": "00"})).collect::<Vec<_>>(),
                "drop_txids": (0..drops).map(|_| "00").collect::<Vec<_>>(),
            }))
            .unwrap()
        };
        assert!(
            validate_reorg_request_sizes(&reorg(MAX_REORG_ADD_TXS, MAX_REORG_DROP_TXIDS)).is_ok()
        );
        assert!(validate_reorg_request_sizes(&reorg(MAX_REORG_ADD_TXS + 1, 0)).is_err());
        assert!(validate_reorg_request_sizes(&reorg(0, MAX_REORG_DROP_TXIDS + 1)).is_err());
    }
}
