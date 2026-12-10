//! `POST /v1/shadowforks/{id}/send`: build and submit a sentinel-signed transaction.

use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use serde_json::json;
use uuid::Uuid;

use crate::api::types::{SentinelSendRequest, SentinelSendResponse, UnlockParams};
use crate::api::validation::validate_sentinel_send_bounds;
use crate::api::{json_err, JsonError};
use crate::instance::lifecycle::instance_write_unavailable;
use crate::instance::state::AppState;
use crate::instance::ShadowInstance;
use crate::rpc::json_rpc_call;

/// DER-encoded sentinel signature (r=1, s=1) + SIGHASH_ALL
const SENTINEL_SIG: [u8; 9] = [0x30, 0x06, 0x02, 0x01, 0x01, 0x02, 0x01, 0x01, 0x01];

/// Push data onto script with proper opcodes
fn push_data(script: &mut Vec<u8>, data: &[u8]) {
    let len = data.len();
    if len <= 75 {
        script.push(len as u8);
    } else if len <= 0xff {
        script.push(0x4c); // OP_PUSHDATA1
        script.push(len as u8);
    } else if len <= 0xffff {
        script.push(0x4d); // OP_PUSHDATA2
        script.extend_from_slice(&(len as u16).to_le_bytes());
    } else {
        script.push(0x4e); // OP_PUSHDATA4
        script.extend_from_slice(&(len as u32).to_le_bytes());
    }
    script.extend_from_slice(data);
}

/// Bitcoin varint encoding
fn push_varint(buf: &mut Vec<u8>, n: usize) {
    if n < 0xfd {
        buf.push(n as u8);
    } else if n <= 0xffff {
        buf.push(0xfd);
        buf.extend_from_slice(&(n as u16).to_le_bytes());
    } else if n <= 0xffff_ffff {
        buf.push(0xfe);
        buf.extend_from_slice(&(n as u32).to_le_bytes());
    } else {
        buf.push(0xff);
        buf.extend_from_slice(&(n as u64).to_le_bytes());
    }
}

fn build_p2pkh_script_sig(pubkey: &[u8]) -> Vec<u8> {
    let mut script = Vec::new();
    push_data(&mut script, &SENTINEL_SIG);
    push_data(&mut script, pubkey);
    script
}

fn build_p2pk_script_sig() -> Vec<u8> {
    let mut script = Vec::new();
    push_data(&mut script, &SENTINEL_SIG);
    script
}

fn build_multisig_script_sig(m: usize) -> Vec<u8> {
    let mut script = Vec::new();
    script.push(0x00); // OP_0 (CHECKMULTISIG bug dummy)
    for _ in 0..m {
        push_data(&mut script, &SENTINEL_SIG);
    }
    script
}

fn build_p2sh_p2pkh_script_sig(pubkey: &[u8], redeem_script: &[u8]) -> Vec<u8> {
    let mut script = Vec::new();
    push_data(&mut script, &SENTINEL_SIG);
    push_data(&mut script, pubkey);
    push_data(&mut script, redeem_script);
    script
}

fn build_p2sh_multisig_script_sig(m: usize, redeem_script: &[u8]) -> Vec<u8> {
    let mut script = Vec::new();
    script.push(0x00); // OP_0
    for _ in 0..m {
        push_data(&mut script, &SENTINEL_SIG);
    }
    push_data(&mut script, redeem_script);
    script
}

/// Serialize a single-input, single-output transaction
/// A single transaction output (value + locking script).
struct TxOutput<'a> {
    value_satoshis: i64,
    script_pubkey: &'a [u8],
}

#[allow(dead_code)]
fn serialize_tx(
    txid: &[u8; 32],
    vout: u32,
    script_sig: &[u8],
    value_satoshis: i64,
    script_pubkey: &[u8],
) -> Vec<u8> {
    serialize_tx_multi(
        txid,
        vout,
        script_sig,
        &[TxOutput {
            value_satoshis,
            script_pubkey,
        }],
    )
}

fn serialize_tx_multi(
    txid: &[u8; 32],
    vout: u32,
    script_sig: &[u8],
    outputs: &[TxOutput<'_>],
) -> Vec<u8> {
    let mut tx = Vec::new();
    // Version (1)
    tx.extend_from_slice(&1u32.to_le_bytes());
    // Input count
    tx.push(1);
    // Previous output (txid in internal byte order + vout)
    let mut txid_rev = *txid;
    txid_rev.reverse();
    tx.extend_from_slice(&txid_rev);
    tx.extend_from_slice(&vout.to_le_bytes());
    // Script sig
    push_varint(&mut tx, script_sig.len());
    tx.extend_from_slice(script_sig);
    // Sequence
    tx.extend_from_slice(&0xffff_ffffu32.to_le_bytes());
    // Output count
    push_varint(&mut tx, outputs.len());
    for out in outputs {
        // Value (satoshis)
        tx.extend_from_slice(&out.value_satoshis.to_le_bytes());
        // Script pubkey
        push_varint(&mut tx, out.script_pubkey.len());
        tx.extend_from_slice(out.script_pubkey);
    }
    // Locktime
    tx.extend_from_slice(&0u32.to_le_bytes());
    tx
}

/// Parse JSON number → satoshis using string representation (no f64 rounding).
/// Rejects values that do not fit in i64 satoshis and values with non-zero
/// digits beyond 8 decimals instead of truncating them.
fn parse_value_to_satoshis(value: &serde_json::Value) -> Result<i64, String> {
    let s = match value {
        serde_json::Value::Number(n) => n.to_string(),
        _ => return Err("value is not a number".into()),
    };
    if s.contains('e') || s.contains('E') {
        return Err(format!("scientific notation not supported: {}", s));
    }
    let (negative, digits) = match s.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, s.as_str()),
    };
    let (whole_str, frac_str) = digits.split_once('.').unwrap_or((digits, ""));
    let all_digits = |part: &str| part.bytes().all(|b| b.is_ascii_digit());
    if whole_str.is_empty() || !all_digits(whole_str) || !all_digits(frac_str) {
        return Err(format!("invalid amount: {}", s));
    }
    let (frac_kept, frac_extra) = frac_str.split_at(frac_str.len().min(8));
    if frac_extra.bytes().any(|b| b != b'0') {
        return Err(format!("more than 8 decimal places: {}", s));
    }
    let overflow = || format!("amount out of range: {}", s);
    let whole: i64 = whole_str.parse().map_err(|_| overflow())?;
    let frac: i64 = format!("{:0<8}", frac_kept)
        .parse()
        .map_err(|_| overflow())?;
    let magnitude = whole
        .checked_mul(100_000_000)
        .and_then(|v| v.checked_add(frac))
        .ok_or_else(overflow)?;
    Ok(if negative { -magnitude } else { magnitude })
}

fn decode_hex_exact<const N: usize>(hex_str: &str) -> Result<[u8; N], String> {
    let bytes = hex::decode(hex_str).map_err(|e| format!("invalid hex: {}", e))?;
    let len = bytes.len();
    bytes
        .try_into()
        .map_err(|_| format!("expected {} bytes, got {}", N, len))
}

fn decode_hex(hex_str: &str) -> Result<Vec<u8>, String> {
    hex::decode(hex_str).map_err(|e| format!("invalid hex: {}", e))
}

fn decode_pubkey(hex_str: &str) -> Result<Vec<u8>, String> {
    let pk = decode_hex(hex_str)?;
    if pk.len() != 33 && pk.len() != 65 {
        return Err("pubkey must be 33 or 65 bytes".into());
    }
    Ok(pk)
}

fn decode_redeem_script(hex_str: &str) -> Result<Vec<u8>, String> {
    let rs = decode_hex(hex_str)?;
    if rs.is_empty() {
        return Err("redeem_script is empty".into());
    }
    Ok(rs)
}

/// Map a validation error string into a JsonError with INVALID_UNLOCK_PARAMS.
pub(crate) fn unlock_err(msg: impl std::fmt::Display) -> JsonError {
    json_err(StatusCode::BAD_REQUEST, "INVALID_UNLOCK_PARAMS", msg)
}

/// Resolve an address to its scriptPubKey with `validateaddress` (works
/// without a wallet and exists in Dogecoin Core 1.14, unlike `getaddressinfo`).
pub(crate) async fn resolve_address_script(
    http: &reqwest::Client,
    inst: &ShadowInstance,
    addr: &str,
) -> Result<Vec<u8>, JsonError> {
    let info = json_rpc_call(http, inst, "validateaddress", &[json!(addr)])
        .await
        .map_err(|e| json_err(StatusCode::BAD_GATEWAY, "RPC_ERROR", e.message))?;
    if !info
        .get("isvalid")
        .and_then(|v| v.as_bool())
        .unwrap_or(false)
    {
        return Err(json_err(
            StatusCode::BAD_REQUEST,
            "INVALID_ADDRESS",
            format!("{} is invalid", addr),
        ));
    }
    let hex = info
        .get("scriptPubKey")
        .and_then(|v| v.as_str())
        .ok_or_else(|| {
            json_err(
                StatusCode::INTERNAL_SERVER_ERROR,
                "PARSE_ERROR",
                "no scriptPubKey in validateaddress response",
            )
        })?;
    decode_hex(hex).map_err(|e| {
        json_err(
            StatusCode::INTERNAL_SERVER_ERROR,
            "PARSE_ERROR",
            format!("scriptPubKey hex: {}", e),
        )
    })
}

/// Sum of satoshi amounts; an overflow is a client error, not a wraparound
/// that could slip past the funds check.
fn checked_amount_sum(a: i64, b: i64) -> Result<i64, JsonError> {
    a.checked_add(b).ok_or_else(|| {
        json_err(
            StatusCode::BAD_REQUEST,
            "INSUFFICIENT_FUNDS",
            "amount overflow: outputs plus fee exceed the satoshi range",
        )
    })
}

pub(crate) async fn sentinel_send(
    State(state): State<Arc<AppState>>,
    Path(id): Path<Uuid>,
    Json(req): Json<SentinelSendRequest>,
) -> Result<Json<SentinelSendResponse>, JsonError> {
    validate_sentinel_send_bounds(&req)?;
    // Clone the instance and release the map guard before any RPC: holding the
    // read guard across upstream I/O blocks every writer (create/delete/gc/health).
    let instance = {
        let instances = state.instances.read().await;
        let inst = instances
            .get(&id)
            .ok_or_else(|| json_err(StatusCode::NOT_FOUND, "NOT_FOUND", "instance not found"))?;
        if let Some((status, code, error)) = instance_write_unavailable(inst) {
            return Err(json_err(status, code, error));
        }
        inst.clone()
    };
    let instance = &instance;

    // Validate txid hex early
    let txid_bytes: [u8; 32] =
        decode_hex_exact(&req.txid).map_err(|e| unlock_err(format!("txid: {}", e)))?;

    // Build scriptSig based on unlock params
    let script_sig = match &req.unlock {
        UnlockParams::P2PKH { pubkey } => {
            let pk = decode_pubkey(pubkey).map_err(unlock_err)?;
            build_p2pkh_script_sig(&pk)
        }
        UnlockParams::P2PK => build_p2pk_script_sig(),
        UnlockParams::Multisig { m } => {
            if *m == 0 {
                return Err(unlock_err("m must be > 0"));
            }
            build_multisig_script_sig(*m)
        }
        UnlockParams::P2SHP2PKH {
            pubkey,
            redeem_script,
        } => {
            let pk = decode_pubkey(pubkey).map_err(unlock_err)?;
            let rs = decode_redeem_script(redeem_script).map_err(unlock_err)?;
            build_p2sh_p2pkh_script_sig(&pk, &rs)
        }
        UnlockParams::P2SHMultisig { m, redeem_script } => {
            if *m == 0 {
                return Err(unlock_err("m must be > 0"));
            }
            let rs = decode_redeem_script(redeem_script).map_err(unlock_err)?;
            build_p2sh_multisig_script_sig(*m, &rs)
        }
    };

    // Look up UTXO
    let gettxout_result = json_rpc_call(
        &state.http_client,
        instance,
        "gettxout",
        &[json!(req.txid), json!(req.vout)],
    )
    .await
    .map_err(|e| json_err(StatusCode::BAD_GATEWAY, "RPC_ERROR", e.message))?;

    if gettxout_result.is_null() {
        return Err(json_err(
            StatusCode::BAD_REQUEST,
            "UTXO_NOT_FOUND",
            "UTXO not found (spent or invalid)",
        ));
    }

    // Parse UTXO value
    let utxo_value_sat = parse_value_to_satoshis(&gettxout_result["value"]).map_err(|e| {
        json_err(
            StatusCode::INTERNAL_SERVER_ERROR,
            "PARSE_ERROR",
            format!("value parse: {}", e),
        )
    })?;

    if utxo_value_sat < 0 {
        return Err(json_err(
            StatusCode::INTERNAL_SERVER_ERROR,
            "PARSE_ERROR",
            format!("negative UTXO value {}", utxo_value_sat),
        ));
    }

    // Validate fee
    if req.fee_sat < 0 {
        return Err(unlock_err("fee_sat must be >= 0"));
    }

    // Build outputs — either multi-output mode or single-output mode.
    let output_scripts: Vec<(i64, Vec<u8>)> = if !req.outputs.is_empty() {
        // Multi-output mode: each entry specifies {address, amount_sat}.
        let mut pairs = Vec::with_capacity(req.outputs.len());
        let mut total_out: i64 = 0;
        for out in &req.outputs {
            if out.amount_sat <= 0 {
                return Err(json_err(
                    StatusCode::BAD_REQUEST,
                    "INSUFFICIENT_FUNDS",
                    "each output amount_sat must be > 0",
                ));
            }
            let script = resolve_address_script(&state.http_client, instance, &out.address).await?;
            total_out = checked_amount_sum(total_out, out.amount_sat)?;
            pairs.push((out.amount_sat, script));
        }
        if checked_amount_sum(total_out, req.fee_sat)? > utxo_value_sat {
            return Err(json_err(
                StatusCode::BAD_REQUEST,
                "INSUFFICIENT_FUNDS",
                format!(
                    "outputs({}) + fee({}) > utxo({})",
                    total_out, req.fee_sat, utxo_value_sat
                ),
            ));
        }
        // Optional change output for multi-output mode
        let change_sat = utxo_value_sat - total_out - req.fee_sat;
        if let Some(change_addr) = &req.change_address {
            if change_sat > 0 {
                let script =
                    resolve_address_script(&state.http_client, instance, change_addr).await?;
                pairs.push((change_sat, script));
            }
        }
        pairs
    } else {
        // Single-output mode (original behavior)
        let output_sat = match req.amount_sat {
            Some(amt) if amt <= 0 => {
                return Err(json_err(
                    StatusCode::BAD_REQUEST,
                    "INSUFFICIENT_FUNDS",
                    "amount_sat must be > 0",
                ));
            }
            Some(amt) => amt,
            None => utxo_value_sat - req.fee_sat,
        };
        if output_sat <= 0 || checked_amount_sum(output_sat, req.fee_sat)? > utxo_value_sat {
            return Err(json_err(
                StatusCode::BAD_REQUEST,
                "INSUFFICIENT_FUNDS",
                format!(
                    "output({}) + fee({}) > utxo({})",
                    output_sat, req.fee_sat, utxo_value_sat
                ),
            ));
        }
        let dest_script =
            resolve_address_script(&state.http_client, instance, &req.to_address).await?;
        let mut pairs = vec![(output_sat, dest_script)];

        // Optional change for single-output
        let change_sat = utxo_value_sat - output_sat - req.fee_sat;
        if let Some(change_addr) = &req.change_address {
            if change_sat > 0 {
                let script =
                    resolve_address_script(&state.http_client, instance, change_addr).await?;
                pairs.push((change_sat, script));
            }
        }
        pairs
    };

    // Convert to TxOutput references for serialization
    let tx_outputs: Vec<TxOutput<'_>> = output_scripts
        .iter()
        .map(|(value, script)| TxOutput {
            value_satoshis: *value,
            script_pubkey: script,
        })
        .collect();

    // Serialize transaction
    let tx_bytes = serialize_tx_multi(&txid_bytes, req.vout, &script_sig, &tx_outputs);
    let tx_hex = hex::encode(&tx_bytes);

    // Broadcast
    let txid_result = json_rpc_call(
        &state.http_client,
        instance,
        "sendrawtransaction",
        &[json!(tx_hex)],
    )
    .await
    .map_err(|e| json_err(StatusCode::BAD_REQUEST, "TX_REJECTED", e.message))?;

    let txid_str = txid_result.as_str().unwrap_or("").to_string();
    Ok(Json(SentinelSendResponse {
        txid: txid_str,
        hex: tx_hex,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::extract::{Path, State};
    use axum::http::StatusCode;
    use axum::Json;
    use serde_json::json;

    use crate::api::types::SentinelSendRequest;
    use crate::test_support::assert_upstream_call_does_not_hold_instances_lock;

    #[tokio::test]
    async fn sentinel_send_does_not_hold_instances_lock_during_upstream_call() {
        assert_upstream_call_does_not_hold_instances_lock(|state, id| async move {
            let req: SentinelSendRequest = serde_json::from_value(json!({
                "txid": "11".repeat(32),
                "vout": 0,
                "to_address": "addr",
                "unlock": {"type": "p2pk"},
            }))
            .unwrap();
            let _ = sentinel_send(State(state), Path(id), Json(req)).await;
        })
        .await;
    }

    #[test]
    fn satoshi_parser_keeps_sign_and_rejects_overflow_and_extra_precision() {
        let sat = |text: &str| parse_value_to_satoshis(&serde_json::from_str(text).unwrap());
        assert_eq!(sat("1.5"), Ok(150_000_000));
        assert_eq!(sat("0.00000001"), Ok(1));
        assert_eq!(sat("12"), Ok(1_200_000_000));
        assert_eq!(sat("-0.5"), Ok(-50_000_000));
        assert_eq!(sat("-2.25"), Ok(-225_000_000));
        assert!(sat("100000000000").is_err(), "overflows i64 satoshis");
        assert!(sat("0.123456789").is_err(), "9 decimals");
        assert!(sat("\"1\"").is_err());
    }

    #[test]
    fn amount_sums_reject_overflow() {
        assert_eq!(checked_amount_sum(1, 2).unwrap(), 3);
        let err = checked_amount_sum(i64::MAX, 1).unwrap_err();
        assert_eq!(err.0, StatusCode::BAD_REQUEST);
        assert_eq!(err.1 .0["error"], "INSUFFICIENT_FUNDS");
    }
}
