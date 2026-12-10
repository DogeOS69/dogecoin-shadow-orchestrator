//! Block Builder for Shadow Fork Reorg
//!
//! Parses `getblocktemplate` responses and builds valid Dogecoin blocks with:
//! - Custom transaction inclusion/exclusion
//! - Scrypt proof-of-work (trivial in shadow fork mode)
//! - Proper merkle root calculation
//! - Coinbase transaction construction
//!
//! ## Sigops Validation Policy
//!
//! **Template transactions**: Sigops are validated against the template's sigop limit.
//! The sigop counts are provided by `getblocktemplate` and are exact.
//!
//! **Added transactions**: Sigops are estimated as a conservative lower-bound (1 per input)
//! but are **NOT enforced** during `validate_limits()`. This is intentional:
//! - Full sigops counting requires complete script parsing (complex for marginal benefit)
//! - Invalid blocks exceeding consensus limits will be rejected by `submitblock`
//! - This behavior is acceptable for shadow fork testing where we prioritize simplicity
//!
//! If strict sigops enforcement is needed, callers should provide accurate sigops counts
//! externally or rely on `submitblock` rejection.

use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use thiserror::Error;
use tracing::debug;

/// BIP34 constraints for coinbase scriptSig length
const COINBASE_SCRIPTSIG_MIN: usize = 2;
const COINBASE_SCRIPTSIG_MAX: usize = 100;

/// Extra nonce space in coinbase (used for mining variance)
const EXTRA_NONCE_LEN: usize = 8;

// =============================================================================
// Errors
// =============================================================================

#[derive(Debug, Error)]
pub enum BlockBuilderError {
    #[error("Missing required field: {0}")]
    MissingField(String),

    #[error("Invalid hex: {0}")]
    InvalidHex(String),

    #[error("Invalid transaction: {0}")]
    InvalidTransaction(String),

    #[error("Block exceeds size limit: {0} > {1}")]
    SizeLimitExceeded(usize, usize),

    #[error("Block exceeds sigop limit: {0} > {1}")]
    SigopLimitExceeded(u64, u64),

    #[error("Circular dependency detected in added transactions")]
    CircularDependency,

    #[error("Mining failed: no valid nonce found")]
    MiningFailed,

    #[error("Invalid block template: {0}")]
    InvalidTemplate(String),

    #[allow(dead_code)]
    #[error("JSON error: {0}")]
    Json(String),
}

// =============================================================================
// Data Structures
// =============================================================================

/// Parsed block template from getblocktemplate RPC
#[derive(Debug, Clone)]
pub struct BlockTemplate {
    pub version: i32,
    pub prev_hash: [u8; 32],
    pub timestamp: u32,
    pub bits: u32,
    pub height: u64,
    pub coinbase_value: i64,
    pub transactions: Vec<TemplateTransaction>,
    pub sigop_limit: u64,
    pub size_limit: usize,
    #[allow(dead_code)]
    pub default_witness_commitment: Option<Vec<u8>>,
}

/// A transaction from the template
#[derive(Debug, Clone)]
pub struct TemplateTransaction {
    pub txid: String,
    pub data: Vec<u8>,
    /// Fee in satoshis (BIP22 `fee`). Needed to lower the coinbase value when
    /// the transaction is left out of the block.
    pub fee: Option<i64>,
    pub sigops: u64,
    /// Indices of dependencies (0-based, converted from BIP22's 1-based)
    pub depends: Vec<usize>,
}

/// A transaction added by the user (not from template)
#[derive(Debug, Clone)]
pub struct AddedTransaction {
    pub data: Vec<u8>,
    pub txid: [u8; 32],
    #[allow(dead_code)]
    pub txid_hex: String,
    #[allow(dead_code)]
    // Intentionally not used - sigops for added txs rely on submitblock rejection
    pub sigops: u64,
}

/// Block header structure
#[derive(Debug, Clone)]
pub struct BlockHeader {
    pub version: i32,
    pub prev_hash: [u8; 32],
    pub merkle_root: [u8; 32],
    pub timestamp: u32,
    pub bits: u32,
    pub nonce: u32,
}

/// Builder for constructing blocks from templates
#[derive(Debug)]
pub struct BlockBuilder {
    template: BlockTemplate,
    /// Indices of template transactions to include
    included_tx_indices: HashSet<usize>,
    /// Additional transactions to add
    added_txs: Vec<AddedTransaction>,
    /// Coinbase output script
    script_pubkey: Vec<u8>,
    /// Whether to drop all template transactions
    drop_all: bool,
}

// =============================================================================
// Core Implementation
// =============================================================================

impl BlockBuilder {
    /// Parse a getblocktemplate JSON response into a BlockBuilder
    pub fn from_template(json: &serde_json::Value) -> Result<Self, BlockBuilderError> {
        let version = json["version"]
            .as_i64()
            .ok_or_else(|| BlockBuilderError::MissingField("version".into()))?
            as i32;

        let prev_hash_hex = json["previousblockhash"]
            .as_str()
            .ok_or_else(|| BlockBuilderError::MissingField("previousblockhash".into()))?;
        let prev_hash = hex_to_hash_le(prev_hash_hex)?;

        let timestamp = json["curtime"]
            .as_u64()
            .ok_or_else(|| BlockBuilderError::MissingField("curtime".into()))?
            as u32;

        // Parse bits from hex string (e.g., "1e0fffff")
        let bits_hex = json["bits"]
            .as_str()
            .ok_or_else(|| BlockBuilderError::MissingField("bits".into()))?;
        let bits = parse_bits_hex(bits_hex)?;
        bits_to_target(bits)?;

        let height = json["height"]
            .as_u64()
            .ok_or_else(|| BlockBuilderError::MissingField("height".into()))?;

        let coinbase_value = json["coinbasevalue"]
            .as_i64()
            .ok_or_else(|| BlockBuilderError::MissingField("coinbasevalue".into()))?;

        let sigop_limit = json["sigoplimit"].as_u64().unwrap_or(80000);
        let size_limit = json["sizelimit"].as_u64().unwrap_or(1000000) as usize;

        // Parse transactions (with BIP22 1-based to 0-based index conversion)
        let mut transactions = Vec::new();
        if let Some(txs) = json["transactions"].as_array() {
            for (position, tx_json) in txs.iter().enumerate() {
                let txid = tx_json["txid"]
                    .as_str()
                    .ok_or_else(|| BlockBuilderError::MissingField("transaction txid".into()))?
                    .to_string();

                let data_hex = tx_json["data"]
                    .as_str()
                    .ok_or_else(|| BlockBuilderError::MissingField("transaction data".into()))?;
                let data = hex::decode(data_hex)
                    .map_err(|e| BlockBuilderError::InvalidHex(format!("tx data: {}", e)))?;

                let fee = tx_json["fee"].as_i64();
                let sigops = tx_json["sigops"].as_u64().unwrap_or(0);

                // BIP22 depends array uses 1-based indices into the template's
                // transaction list, and a transaction can only depend on
                // transactions before it. Convert to 0-based.
                let mut depends = Vec::new();
                for value in tx_json["depends"].as_array().into_iter().flatten() {
                    let idx = value
                        .as_u64()
                        .and_then(|idx| usize::try_from(idx).ok())
                        .filter(|idx| (1..=position).contains(idx))
                        .ok_or_else(|| {
                            BlockBuilderError::InvalidTemplate(format!(
                                "transaction {} has invalid depends entry {}",
                                position + 1,
                                value
                            ))
                        })?;
                    depends.push(idx - 1);
                }

                transactions.push(TemplateTransaction {
                    txid,
                    data,
                    fee,
                    sigops,
                    depends,
                });
            }
        }

        let default_witness_commitment = json["default_witness_commitment"]
            .as_str()
            .and_then(|s| hex::decode(s).ok());

        let template = BlockTemplate {
            version,
            prev_hash,
            timestamp,
            bits,
            height,
            coinbase_value,
            transactions,
            sigop_limit,
            size_limit,
            default_witness_commitment,
        };

        // By default, include all template transactions
        let included_tx_indices: HashSet<usize> = (0..template.transactions.len()).collect();

        Ok(Self {
            template,
            included_tx_indices,
            added_txs: Vec::new(),
            script_pubkey: Vec::new(),
            drop_all: false,
        })
    }

    /// Set the coinbase output scriptPubKey
    pub fn set_script_pubkey(&mut self, script: Vec<u8>) {
        self.script_pubkey = script;
    }

    /// Drop all template transactions (for full control mode).
    /// Returns the txids of the template transactions that were dropped.
    pub fn drop_all_txs(&mut self) -> Vec<String> {
        self.drop_all = true;
        let mut dropped: Vec<usize> = self.included_tx_indices.drain().collect();
        dropped.sort_unstable();
        dropped
            .into_iter()
            .map(|idx| self.template.transactions[idx].txid.clone())
            .collect()
    }

    /// Remove a transaction by txid.
    /// Returns list of txids that were removed (including dependents).
    pub fn remove_tx(&mut self, txid: &str) -> Vec<String> {
        let mut removed = Vec::new();

        // Find the transaction index
        let target_idx = self
            .template
            .transactions
            .iter()
            .position(|t| t.txid == txid);

        if let Some(idx) = target_idx {
            // Remove this transaction and all dependents
            let to_remove = self.find_dependents(idx);
            for i in &to_remove {
                if self.included_tx_indices.remove(i) {
                    removed.push(self.template.transactions[*i].txid.clone());
                }
            }
        }

        removed
    }

    /// Find all transactions that depend on the given index (including itself)
    fn find_dependents(&self, idx: usize) -> HashSet<usize> {
        let mut dependents = HashSet::new();
        let mut stack = vec![idx];

        while let Some(current) = stack.pop() {
            if dependents.insert(current) {
                // Find all transactions that directly depend on this one
                for (i, tx) in self.template.transactions.iter().enumerate() {
                    if tx.depends.contains(&current) && !dependents.contains(&i) {
                        stack.push(i);
                    }
                }
            }
        }

        dependents
    }

    /// Add a raw transaction (hex string).
    /// Returns the txid on success.
    ///
    /// **Sigops handling**: This method estimates sigops as a conservative lower-bound
    /// (1 per input). However, **sigops are NOT enforced for added transactions** during
    /// `validate_limits()`. If the block exceeds the consensus sigops limit, it will
    /// be rejected by `submitblock` with a clear error. This is acceptable for shadow
    /// fork testing where we prioritize simplicity over strict pre-validation.
    pub fn add_tx(&mut self, raw_hex: &str) -> Result<String, BlockBuilderError> {
        let parsed = parse_raw_tx(raw_hex)?;
        let txid_hex = parsed.txid_hex.clone();
        self.added_txs.push(AddedTransaction {
            data: parsed.data,
            txid: parsed.txid,
            txid_hex: parsed.txid_hex,
            // Conservative estimate: 1 sigop per input (P2PKH/P2SH).
            sigops: parsed.input_count,
        });

        Ok(txid_hex)
    }

    /// Validate that the block won't exceed template limits
    pub fn validate_limits(&self) -> Result<(), BlockBuilderError> {
        let (total_size, total_sigops) = self.calculate_totals();

        if total_size > self.template.size_limit {
            return Err(BlockBuilderError::SizeLimitExceeded(
                total_size,
                self.template.size_limit,
            ));
        }

        if total_sigops > self.template.sigop_limit {
            return Err(BlockBuilderError::SigopLimitExceeded(
                total_sigops,
                self.template.sigop_limit,
            ));
        }

        Ok(())
    }

    /// Calculate total size and sigops.
    ///
    /// **Note on sigops for added transactions**: We intentionally skip sigops
    /// counting for user-added transactions because accurate sigops counting
    /// requires full script parsing, which adds significant complexity.
    /// Invalid blocks exceeding the consensus sigops limit will be rejected
    /// by `submitblock`. This is acceptable for shadow fork testing.
    fn calculate_totals(&self) -> (usize, u64) {
        let coinbase_size = self.estimate_coinbase_size();
        let header_size = 80;
        let varint_size = 5; // Conservative estimate for tx count varint

        let mut total_size = header_size + varint_size + coinbase_size;
        let mut total_sigops: u64 = 1; // Coinbase counts as 1

        if !self.drop_all {
            for idx in &self.included_tx_indices {
                let tx = &self.template.transactions[*idx];
                total_size += tx.data.len();
                total_sigops += tx.sigops;
            }
        }

        // Note: We skip sigops counting for added transactions.
        // Size is still validated; sigops relies on submitblock rejection.
        for tx in &self.added_txs {
            total_size += tx.data.len();
            // Intentionally NOT adding tx.sigops here - see docstring above
        }

        (total_size, total_sigops)
    }

    fn estimate_coinbase_size(&self) -> usize {
        // Version(4) + input_count(1) + prev_out(36) + script_len(~10) + height_script(~10) +
        // sequence(4) + output_count(1) + value(8) + scriptpubkey_len(~3) + scriptpubkey + locktime(4)
        80 + self.script_pubkey.len()
    }

    /// Build the final block.
    /// Returns (block_hex, block_hash_hex)
    pub fn build(&self) -> Result<(String, String), BlockBuilderError> {
        // Build coinbase transaction
        let coinbase_tx = self.build_coinbase()?;
        let coinbase_txid = sha256d(&coinbase_tx);

        // Collect all transaction data and txids
        let mut all_txs = vec![coinbase_tx.clone()];
        let mut all_txids = vec![coinbase_txid];

        // Add included template transactions (in order)
        if !self.drop_all {
            let mut sorted_indices: Vec<usize> = self.included_tx_indices.iter().copied().collect();
            sorted_indices.sort();

            for idx in sorted_indices {
                let tx = &self.template.transactions[idx];
                all_txs.push(tx.data.clone());
                // Template txids are big-endian display format; convert to internal little-endian
                let txid = hex_to_hash_le(&tx.txid)?;
                all_txids.push(txid);
            }
        }

        // Add user-added transactions (topologically sorted)
        let sorted_added = self.sort_added_txs()?;
        for tx in &sorted_added {
            all_txs.push(tx.data.clone());
            all_txids.push(tx.txid);
        }

        // Calculate merkle root
        let merkle_root = calculate_merkle_root(&all_txids);

        // Build and mine header
        let mut header = BlockHeader {
            version: self.template.version,
            prev_hash: self.template.prev_hash,
            merkle_root,
            timestamp: self.template.timestamp,
            bits: self.template.bits,
            nonce: 0,
        };

        // Mine with Scrypt PoW (trivial in shadow fork mode)
        if !self.mine_header(&mut header)? {
            return Err(BlockBuilderError::MiningFailed);
        }

        // Serialize full block
        let block_bytes = serialize_block(&header, &all_txs);
        let block_hex = hex::encode(&block_bytes);

        // Block identifier: sha256d of the header, as returned by getblockhash and
        // accepted by getblock. (The scrypt hash is only the proof of work.)
        let header_bytes = serialize_header(&header);
        let block_hash_hex = dogecoin_block_header_hash_hex(&header_bytes);

        Ok((block_hex, block_hash_hex))
    }

    /// Build the coinbase transaction
    fn build_coinbase(&self) -> Result<Vec<u8>, BlockBuilderError> {
        let mut tx = Vec::with_capacity(150);

        // Version (4 bytes, little-endian)
        tx.extend_from_slice(&1i32.to_le_bytes());

        // Input count (1 byte)
        tx.push(1u8);

        // Previous output (null for coinbase)
        tx.extend_from_slice(&[0u8; 32]); // txid
        tx.extend_from_slice(&0xffffffffu32.to_le_bytes()); // vout

        // Coinbase script (height + extra nonce space)
        // BIP34 requires coinbase scriptSig to be between 2 and 100 bytes
        let height_script = build_height_script(self.template.height);
        let coinbase_script_len = height_script.len() + EXTRA_NONCE_LEN;

        // BIP34 constraint validation
        validate_coinbase_scriptsig_len(coinbase_script_len)?;

        write_varint(&mut tx, coinbase_script_len as u64);
        tx.extend_from_slice(&height_script);
        tx.extend_from_slice(&[0u8; EXTRA_NONCE_LEN]); // Extra nonce (zeros)

        // Sequence
        tx.extend_from_slice(&0xffffffffu32.to_le_bytes());

        // Output count
        tx.push(1u8);

        // Output value
        tx.extend_from_slice(&self.coinbase_value()?.to_le_bytes());

        // Output script
        write_varint(&mut tx, self.script_pubkey.len() as u64);
        tx.extend_from_slice(&self.script_pubkey);

        // Locktime
        tx.extend_from_slice(&0u32.to_le_bytes());

        Ok(tx)
    }

    /// Coinbase output value: the template's `coinbasevalue` (subsidy plus the
    /// fees of every template transaction) minus the fees of the template
    /// transactions left out of this block. Fees of added transactions are not
    /// claimed; paying less than allowed is valid.
    fn coinbase_value(&self) -> Result<i64, BlockBuilderError> {
        let mut value = self.template.coinbase_value;
        for (idx, tx) in self.template.transactions.iter().enumerate() {
            if !self.drop_all && self.included_tx_indices.contains(&idx) {
                continue;
            }
            let fee = tx.fee.ok_or_else(|| {
                BlockBuilderError::InvalidTemplate(format!(
                    "dropped transaction {} has no fee; cannot compute the coinbase value",
                    tx.txid
                ))
            })?;
            value = value.checked_sub(fee).ok_or_else(|| {
                BlockBuilderError::InvalidTemplate("coinbase value overflow".into())
            })?;
        }
        if value < 0 {
            return Err(BlockBuilderError::InvalidTemplate(format!(
                "dropped transaction fees exceed coinbasevalue {}",
                self.template.coinbase_value
            )));
        }
        Ok(value)
    }

    /// Mine the block header (find valid nonce)
    fn mine_header(&self, header: &mut BlockHeader) -> Result<bool, BlockBuilderError> {
        let target = bits_to_target(header.bits)?;

        // In shadow fork mode, powLimit is 0x7fff..., so ~50% of hashes pass
        // Usually nonce=0 works, but try a few just in case
        for nonce in 0..0x100000u32 {
            header.nonce = nonce;
            let header_bytes = serialize_header(header);
            let hash = scrypt_1024_1_1_256(&header_bytes);

            if hash_le_target(&hash, &target) {
                debug!("Found valid nonce {} after {} attempts", nonce, nonce + 1);
                return Ok(true);
            }
        }

        Ok(false)
    }

    /// Sort added transactions topologically by their dependencies
    fn sort_added_txs(&self) -> Result<Vec<&AddedTransaction>, BlockBuilderError> {
        if self.added_txs.is_empty() {
            return Ok(Vec::new());
        }

        // Build a map of txid -> index
        let txid_to_idx: HashMap<[u8; 32], usize> = self
            .added_txs
            .iter()
            .enumerate()
            .map(|(i, tx)| (tx.txid, i))
            .collect();

        // Build dependency graph: tx depends on another added tx if its input references it
        let mut dependencies: Vec<HashSet<usize>> = vec![HashSet::new(); self.added_txs.len()];

        for (i, tx) in self.added_txs.iter().enumerate() {
            // Parse inputs from tx data to find dependencies
            let input_txids = extract_input_txids(&tx.data)?;
            for input_txid in input_txids {
                if let Some(&dep_idx) = txid_to_idx.get(&input_txid) {
                    if dep_idx != i {
                        dependencies[i].insert(dep_idx);
                    }
                }
            }
        }

        // Topological sort (Kahn's algorithm)
        let mut in_degree: Vec<usize> = dependencies.iter().map(|d| d.len()).collect();
        let mut queue: Vec<usize> = in_degree
            .iter()
            .enumerate()
            .filter(|(_, &d)| d == 0)
            .map(|(i, _)| i)
            .collect();
        let mut result = Vec::with_capacity(self.added_txs.len());

        while let Some(idx) = queue.pop() {
            result.push(&self.added_txs[idx]);

            // Find transactions that depend on this one
            for (i, deps) in dependencies.iter().enumerate() {
                if deps.contains(&idx) {
                    in_degree[i] -= 1;
                    if in_degree[i] == 0 {
                        queue.push(i);
                    }
                }
            }
        }

        if result.len() != self.added_txs.len() {
            return Err(BlockBuilderError::CircularDependency);
        }

        Ok(result)
    }
}

// =============================================================================
// Helper Functions
// =============================================================================

/// Convert hex string to 32-byte hash (little-endian for internal use)
/// Dogecoin displays hashes in big-endian, but stores them little-endian
fn hex_to_hash_le(hex: &str) -> Result<[u8; 32], BlockBuilderError> {
    let bytes =
        hex::decode(hex).map_err(|e| BlockBuilderError::InvalidHex(format!("{}: {}", hex, e)))?;

    if bytes.len() != 32 {
        return Err(BlockBuilderError::InvalidHex(format!(
            "expected 32 bytes, got {}",
            bytes.len()
        )));
    }

    let mut result = [0u8; 32];
    result.copy_from_slice(&bytes);
    result.reverse(); // Big-endian display -> little-endian internal
    Ok(result)
}

/// Parse bits field from hex string (e.g., "1e0fffff")
fn parse_bits_hex(hex: &str) -> Result<u32, BlockBuilderError> {
    u32::from_str_radix(hex, 16)
        .map_err(|e| BlockBuilderError::InvalidHex(format!("bits '{}': {}", hex, e)))
}

/// SHA256d (double SHA256)
fn sha256d(data: &[u8]) -> [u8; 32] {
    let first = Sha256::digest(data);
    let second = Sha256::digest(first);
    let mut result = [0u8; 32];
    result.copy_from_slice(&second);
    result
}

/// Scrypt hash with Dogecoin parameters: N=1024, r=1, p=1, dkLen=32
/// This matches `scrypt_1024_1_1_256` from pureheader.cpp
fn scrypt_1024_1_1_256(header: &[u8; 80]) -> [u8; 32] {
    use scrypt::{scrypt, Params};

    // Dogecoin uses header as both input and salt
    let params = Params::new(10, 1, 1, 32).expect("valid scrypt params");
    let mut output = [0u8; 32];
    scrypt(header, header, &params, &mut output).expect("scrypt hash");
    output
}

/// Dogecoin block identifier hash (`CPureBlockHeader::GetHash`).
///
/// This is the double-SHA256 serialization hash returned by `getblockhash` and
/// accepted by `getblock`, not the scrypt proof-of-work hash used by mining.
pub(crate) fn dogecoin_block_header_hash_hex(header: &[u8; 80]) -> String {
    let mut display = sha256d(header);
    display.reverse();
    hex::encode(display)
}

/// Calculate merkle root from txids (in internal little-endian format)
fn calculate_merkle_root(txids: &[[u8; 32]]) -> [u8; 32] {
    if txids.is_empty() {
        return [0u8; 32];
    }

    let mut level: Vec<[u8; 32]> = txids.to_vec();

    while level.len() > 1 {
        // Duplicate last element if odd count
        if level.len() % 2 == 1 {
            level.push(*level.last().unwrap());
        }

        level = level
            .chunks(2)
            .map(|pair| {
                let mut concat = Vec::with_capacity(64);
                concat.extend_from_slice(&pair[0]);
                concat.extend_from_slice(&pair[1]);
                sha256d(&concat)
            })
            .collect();
    }

    level[0]
}

/// Convert compact bits to a 256-bit little-endian target, rejecting the
/// negative and overflowing encodings that Core's `CheckProofOfWork` rejects.
fn bits_to_target(bits: u32) -> Result<[u8; 32], BlockBuilderError> {
    let mut target = [0u8; 32];
    let exponent = ((bits >> 24) & 0xff) as usize;
    let mantissa = bits & 0x007fffff;

    // Same rules as arith_uint256::SetCompact.
    let (value, offset) = if exponent <= 3 {
        (mantissa >> (8 * (3 - exponent)), 0)
    } else {
        (mantissa, exponent - 3)
    };
    if value != 0 && bits & 0x00800000 != 0 {
        return Err(BlockBuilderError::InvalidTemplate(format!(
            "bits {:08x} encode a negative target",
            bits
        )));
    }
    if value != 0
        && (exponent > 34 || (value > 0xff && exponent > 33) || (value > 0xffff && exponent > 32))
    {
        return Err(BlockBuilderError::InvalidTemplate(format!(
            "bits {:08x} overflow a 256-bit target",
            bits
        )));
    }
    for (i, byte) in value.to_le_bytes()[..3].iter().enumerate() {
        if let Some(slot) = target.get_mut(offset + i) {
            *slot = *byte;
        }
    }

    Ok(target)
}

/// Check if hash (little-endian) is less than or equal to target
fn hash_le_target(hash: &[u8; 32], target: &[u8; 32]) -> bool {
    // Compare from most significant byte (index 31) to least
    for i in (0..32).rev() {
        if hash[i] < target[i] {
            return true;
        }
        if hash[i] > target[i] {
            return false;
        }
    }
    true // Equal
}

/// Validate coinbase scriptSig length per BIP34 (must be 2-100 bytes)
fn validate_coinbase_scriptsig_len(len: usize) -> Result<(), BlockBuilderError> {
    if !(COINBASE_SCRIPTSIG_MIN..=COINBASE_SCRIPTSIG_MAX).contains(&len) {
        return Err(BlockBuilderError::InvalidTransaction(format!(
            "coinbase scriptSig length {} outside BIP34 range [{}, {}]",
            len, COINBASE_SCRIPTSIG_MIN, COINBASE_SCRIPTSIG_MAX
        )));
    }
    Ok(())
}

/// Build height script for coinbase (BIP34)
fn build_height_script(height: u64) -> Vec<u8> {
    let mut script = Vec::new();

    if height == 0 {
        script.push(0x00); // OP_0
    } else if height <= 16 {
        script.push(0x50 + height as u8); // OP_1 through OP_16
    } else {
        // Serialize as little-endian with minimal encoding
        let mut h = height;
        let mut bytes = Vec::new();

        while h > 0 {
            bytes.push((h & 0xff) as u8);
            h >>= 8;
        }

        // Add sign byte if high bit is set (to avoid negative interpretation)
        if bytes.last().is_some_and(|&b| b & 0x80 != 0) {
            bytes.push(0x00);
        }

        script.push(bytes.len() as u8); // Length prefix
        script.extend(bytes);
    }

    script
}

/// Serialize block header to 80 bytes
fn serialize_header(header: &BlockHeader) -> [u8; 80] {
    let mut buf = [0u8; 80];

    buf[0..4].copy_from_slice(&header.version.to_le_bytes());
    buf[4..36].copy_from_slice(&header.prev_hash);
    buf[36..68].copy_from_slice(&header.merkle_root);
    buf[68..72].copy_from_slice(&header.timestamp.to_le_bytes());
    buf[72..76].copy_from_slice(&header.bits.to_le_bytes());
    buf[76..80].copy_from_slice(&header.nonce.to_le_bytes());

    buf
}

/// Serialize full block (header + transactions)
fn serialize_block(header: &BlockHeader, txs: &[Vec<u8>]) -> Vec<u8> {
    let total_tx_size: usize = txs.iter().map(|t| t.len()).sum();
    let mut buf = Vec::with_capacity(80 + 9 + total_tx_size);

    buf.extend_from_slice(&serialize_header(header));
    write_varint(&mut buf, txs.len() as u64);

    for tx in txs {
        buf.extend_from_slice(tx);
    }

    buf
}

/// Write a Bitcoin-style varint
pub(crate) fn write_varint(buf: &mut Vec<u8>, value: u64) {
    if value < 0xfd {
        buf.push(value as u8);
    } else if value <= 0xffff {
        buf.push(0xfd);
        buf.extend_from_slice(&(value as u16).to_le_bytes());
    } else if value <= 0xffffffff {
        buf.push(0xfe);
        buf.extend_from_slice(&(value as u32).to_le_bytes());
    } else {
        buf.push(0xff);
        buf.extend_from_slice(&value.to_le_bytes());
    }
}

/// Read a varint from a slice, returning (value, bytes_consumed)
fn read_varint(data: &[u8]) -> Result<(u64, usize), BlockBuilderError> {
    if data.is_empty() {
        return Err(BlockBuilderError::InvalidTransaction(
            "unexpected end of data".into(),
        ));
    }

    let first = data[0];
    if first < 0xfd {
        Ok((first as u64, 1))
    } else if first == 0xfd {
        if data.len() < 3 {
            return Err(BlockBuilderError::InvalidTransaction(
                "varint too short".into(),
            ));
        }
        let value = u16::from_le_bytes([data[1], data[2]]) as u64;
        Ok((value, 3))
    } else if first == 0xfe {
        if data.len() < 5 {
            return Err(BlockBuilderError::InvalidTransaction(
                "varint too short".into(),
            ));
        }
        let value = u32::from_le_bytes([data[1], data[2], data[3], data[4]]) as u64;
        Ok((value, 5))
    } else {
        if data.len() < 9 {
            return Err(BlockBuilderError::InvalidTransaction(
                "varint too short".into(),
            ));
        }
        let value = u64::from_le_bytes([
            data[1], data[2], data[3], data[4], data[5], data[6], data[7], data[8],
        ]);
        Ok((value, 9))
    }
}

/// A user-supplied raw transaction that passed structural parsing.
#[derive(Debug, Clone)]
pub struct ParsedTx {
    pub data: Vec<u8>,
    /// sha256d of the serialization (internal byte order)
    pub txid: [u8; 32],
    /// txid in display (reversed) hex
    pub txid_hex: String,
    pub input_count: u64,
}

/// Decode and structurally parse a raw transaction (hex). See `parse_tx_layout`.
pub fn parse_raw_tx(raw_hex: &str) -> Result<ParsedTx, BlockBuilderError> {
    let data = hex::decode(raw_hex)
        .map_err(|e| BlockBuilderError::InvalidHex(format!("raw transaction: {}", e)))?;
    let input_count = parse_tx_layout(&data)?;
    let txid = sha256d(&data);
    let mut txid_display = txid;
    txid_display.reverse();
    Ok(ParsedTx {
        txid_hex: hex::encode(txid_display),
        data,
        txid,
        input_count,
    })
}

/// Walk a legacy (non-witness) transaction serialization: version, inputs,
/// outputs and locktime, requiring every length to fit and every byte to be
/// consumed. Returns the input count. This is a structural check only; script
/// and consensus validity are left to the node.
fn parse_tx_layout(raw_tx: &[u8]) -> Result<u64, BlockBuilderError> {
    let invalid = |msg: &str| BlockBuilderError::InvalidTransaction(msg.to_string());
    let take = |offset: usize, len: u64| -> Result<usize, BlockBuilderError> {
        usize::try_from(len)
            .ok()
            .and_then(|len| offset.checked_add(len))
            .filter(|end| *end <= raw_tx.len())
            .ok_or_else(|| invalid("transaction truncated"))
    };
    let varint_at = |offset: usize| -> Result<(u64, usize), BlockBuilderError> {
        let (value, len) = read_varint(raw_tx.get(offset..).unwrap_or_default())?;
        Ok((value, offset + len))
    };

    let mut offset = take(0, 4)?; // version
    let (input_count, next) = varint_at(offset)?;
    offset = next;
    if input_count == 0 {
        // A zero input count is the segwit marker; Dogecoin has no segwit, and a
        // transaction without inputs is invalid anyway.
        return Err(invalid(
            "transaction has no inputs (or uses witness serialization)",
        ));
    }
    for _ in 0..input_count {
        offset = take(offset, 36)?; // prevout txid + vout
        let (script_len, next) = varint_at(offset)?;
        offset = take(next, script_len)?;
        offset = take(offset, 4)?; // sequence
    }
    let (output_count, next) = varint_at(offset)?;
    offset = next;
    if output_count == 0 {
        return Err(invalid("transaction has no outputs"));
    }
    for _ in 0..output_count {
        offset = take(offset, 8)?; // value
        let (script_len, next) = varint_at(offset)?;
        offset = take(next, script_len)?;
    }
    offset = take(offset, 4)?; // locktime
    if offset != raw_tx.len() {
        return Err(invalid("trailing bytes after locktime"));
    }
    Ok(input_count)
}

/// Extract input txids from a raw transaction
fn extract_input_txids(raw_tx: &[u8]) -> Result<Vec<[u8; 32]>, BlockBuilderError> {
    if raw_tx.len() < 5 {
        return Err(BlockBuilderError::InvalidTransaction("too short".into()));
    }

    let mut offset = 4; // Skip version

    // Check for segwit marker
    let has_witness =
        raw_tx.len() > offset + 2 && raw_tx[offset] == 0x00 && raw_tx[offset + 1] != 0x00;
    if has_witness {
        offset += 2;
    }

    // Read input count
    let (input_count, consumed) = read_varint(&raw_tx[offset..])?;
    offset += consumed;

    // Each input takes at least 41 bytes (32 txid + 4 vout + 1 script len + 4
    // sequence), so never reserve more than the remaining bytes can hold: the
    // count is untrusted input.
    let max_inputs = (raw_tx.len() - offset) / 41;
    let mut txids = Vec::with_capacity((input_count as usize).min(max_inputs));

    let truncated = || BlockBuilderError::InvalidTransaction("input truncated".into());
    for _ in 0..input_count {
        // txid (32) + vout (4)
        let outpoint_end = offset.checked_add(36).ok_or_else(truncated)?;
        if outpoint_end > raw_tx.len() {
            return Err(truncated());
        }
        let mut txid = [0u8; 32];
        txid.copy_from_slice(&raw_tx[offset..offset + 32]);
        txids.push(txid);
        offset = outpoint_end;

        // scriptSig length, scriptSig and sequence (4) must all be present.
        let (script_len, varint_len) = read_varint(&raw_tx[offset..])?;
        let script_len = usize::try_from(script_len).map_err(|_| truncated())?;
        let input_end = offset
            .checked_add(varint_len)
            .and_then(|end| end.checked_add(script_len))
            .and_then(|end| end.checked_add(4))
            .ok_or_else(truncated)?;
        if input_end > raw_tx.len() {
            return Err(truncated());
        }
        offset = input_end;
    }

    Ok(txids)
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sha256d() {
        // Known test vector
        let input = b"hello";
        let hash = sha256d(input);
        let hex = hex::encode(hash);
        assert_eq!(
            hex,
            "9595c9df90075148eb06860365df33584b75bff782a510c6cd4883a419833d50"
        );
    }

    #[test]
    fn test_parse_bits_hex() {
        assert_eq!(parse_bits_hex("1e0fffff").unwrap(), 0x1e0fffff);
        assert_eq!(parse_bits_hex("1d00ffff").unwrap(), 0x1d00ffff);
    }

    #[test]
    fn test_hex_to_hash_le() {
        let hex = "0000000000000000000000000000000000000000000000000000000000000001";
        let hash = hex_to_hash_le(hex).unwrap();
        // After reversing, 01 should be at index 0
        assert_eq!(hash[0], 1);
        assert_eq!(hash[31], 0);
    }

    #[test]
    fn test_bits_to_target() {
        // Shadow fork powLimit: 0x1e0fffff means exponent=0x1e=30, mantissa=0x0fffff
        let bits = 0x1e0fffff;
        let target = bits_to_target(bits).unwrap();
        // Should have 0x0fffff at bytes 27,28,29 (exponent-3=27)
        assert_eq!(target[27], 0xff);
        assert_eq!(target[28], 0xff);
        assert_eq!(target[29], 0x0f);
    }

    #[test]
    fn bits_to_target_small_exponents_keep_every_mantissa_byte() {
        // exponent 3: the whole 3-byte mantissa is the target.
        let target = bits_to_target(0x03123456).unwrap();
        assert_eq!(&target[..4], &[0x56, 0x34, 0x12, 0x00]);
        // exponent 2: mantissa shifted right by one byte.
        let target = bits_to_target(0x02123456).unwrap();
        assert_eq!(&target[..3], &[0x34, 0x12, 0x00]);
        // exponent 1: one byte left.
        let target = bits_to_target(0x01123456).unwrap();
        assert_eq!(&target[..2], &[0x12, 0x00]);
        // regtest powLimit
        let target = bits_to_target(0x207fffff).unwrap();
        assert_eq!(&target[29..], &[0xff, 0xff, 0x7f]);
    }

    #[test]
    fn bits_to_target_rejects_negative_and_overflow() {
        assert!(bits_to_target(0x04923456).is_err(), "negative");
        assert!(bits_to_target(0x23000001).is_err(), "exponent > 34");
        assert!(bits_to_target(0x22000100).is_err(), "> 0xff at 34");
        assert!(bits_to_target(0x21010000).is_err(), "> 0xffff at 33");
        // Sign bit with a zero mantissa is just zero, not negative.
        assert!(bits_to_target(0x04800000).is_ok());
    }

    #[test]
    fn test_build_height_script() {
        // Height 0
        assert_eq!(build_height_script(0), vec![0x00]);

        // Height 1-16 use OP_1 through OP_16
        assert_eq!(build_height_script(1), vec![0x51]);
        assert_eq!(build_height_script(16), vec![0x60]);

        // Height 17 needs explicit encoding
        let script = build_height_script(17);
        assert_eq!(script, vec![1, 17]); // length=1, value=17

        // Height 500000
        let script = build_height_script(500000);
        // 500000 = 0x7A120, needs 3 bytes: [0x20, 0xA1, 0x07]
        assert_eq!(script[0], 3); // length
    }

    #[test]
    fn test_merkle_root_single() {
        let txid = sha256d(b"test");
        let root = calculate_merkle_root(&[txid]);
        assert_eq!(root, txid);
    }

    #[test]
    fn test_merkle_root_two() {
        let tx1 = sha256d(b"tx1");
        let tx2 = sha256d(b"tx2");
        let root = calculate_merkle_root(&[tx1, tx2]);

        // Manual calculation
        let mut concat = Vec::new();
        concat.extend_from_slice(&tx1);
        concat.extend_from_slice(&tx2);
        let expected = sha256d(&concat);

        assert_eq!(root, expected);
    }

    #[test]
    fn test_varint_roundtrip() {
        let test_values = [
            0u64,
            1,
            0xfc,
            0xfd,
            0xffff,
            0x10000,
            0xffffffff,
            0x100000000,
        ];

        for &value in &test_values {
            let mut buf = Vec::new();
            write_varint(&mut buf, value);
            let (decoded, _) = read_varint(&buf).unwrap();
            assert_eq!(decoded, value, "Failed for value {}", value);
        }

        // Canonical encodings at every size boundary (also used for the
        // sentinel transaction serializer).
        let expected: [(u64, &[u8]); 8] = [
            (0, &[0x00]),
            (0xfc, &[0xfc]),
            (0xfd, &[0xfd, 0xfd, 0x00]),
            (0xffff, &[0xfd, 0xff, 0xff]),
            (0x10000, &[0xfe, 0x00, 0x00, 0x01, 0x00]),
            (0xffff_ffff, &[0xfe, 0xff, 0xff, 0xff, 0xff]),
            (
                0x1_0000_0000,
                &[0xff, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00],
            ),
            (
                u64::MAX,
                &[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff],
            ),
        ];
        for (value, bytes) in expected {
            let mut buf = Vec::new();
            write_varint(&mut buf, value);
            assert_eq!(buf, bytes, "encoding of {value:#x}");
        }
    }

    #[test]
    fn test_scrypt_known_vector() {
        // Scrypt with N=1024, r=1, p=1, dkLen=32
        // Using header as both password and salt (Dogecoin-style)
        //
        // Known vector computed with Python hashlib.scrypt:
        // Input: "hello world 80-bytes padding" padded to 80 bytes with 'x' and null bytes
        // Expected output verified independently
        let mut header = [0u8; 80];
        let input = b"hello world 80-bytes padding xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx";
        header[..input.len().min(80)].copy_from_slice(&input[..input.len().min(80)]);

        let hash = scrypt_1024_1_1_256(&header);

        // Expected hash from Python: hashlib.scrypt(header, salt=header, n=1024, r=1, p=1, dklen=32)
        let expected =
            hex::decode("60e5db084fe3163ac438af4bec34d5bdfc19e8adf426a34ea0a19c3278452746")
                .expect("valid hex");

        assert_eq!(
            hash.as_slice(),
            expected.as_slice(),
            "Scrypt output doesn't match known vector. Got: {}",
            hex::encode(hash)
        );
    }

    #[test]
    fn test_dogecoin_block_header_hash_matches_getblockhash_for_auxpow_header() {
        // Example source height 62245253. The version includes Dogecoin auxpow
        // chain bits, but `getblockhash` still identifies the block by
        // CPureBlockHeader::GetHash(), not by the scrypt proof-of-work hash.
        let header_hex = concat!(
            "04006200",
            "911cef374079995565d10ad5f13970230ff9cf6e2e5f838099c453705",
            "3dcb4a8c2229c9b3cdddd308c4599ee12f4bf81150ba5bc9b321788a7597b2492",
            "ee4c2086",
            "a11f6a02",
            "5d091e00",
            "08f892",
        );
        let header: [u8; 80] = hex::decode(header_hex)
            .expect("valid header hex")
            .try_into()
            .expect("80-byte header");

        assert_eq!(
            dogecoin_block_header_hash_hex(&header),
            "085822a6d83d81e66427ea43f6985d35b25ce13f3ef34f4a98a3cc121329d0a0"
        );
    }

    #[test]
    fn test_hash_le_target_comparison() {
        // Test that hash_le_target correctly compares little-endian hashes to targets

        // Hash that's clearly below target (lots of leading zeros in big-endian = high bytes in LE)
        let low_hash: [u8; 32] = [
            0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00,
        ];

        // High target (shadow fork's easy difficulty)
        let high_target: [u8; 32] = [
            0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
            0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x0f,
            0x00, 0x00, 0x00, 0x00,
        ];

        assert!(hash_le_target(&low_hash, &high_target));

        // Hash equal to target should pass
        assert!(hash_le_target(&high_target, &high_target));
    }

    #[test]
    fn test_coinbase_scriptsig_length_bip34() {
        // BIP34 requires coinbase scriptSig to be 2-100 bytes
        // Test that various heights produce valid coinbase scriptSig lengths
        let test_heights: Vec<u64> = vec![
            0,
            1,
            16,
            17,
            127,
            255,
            256,
            65535,
            65536,
            500000,
            1000000,
            0xFFFFFFFF,     // Max u32
            0xFFFFFFFFFFFF, // Large u64 (48 bits)
        ];

        for height in test_heights {
            let height_script = build_height_script(height);
            let coinbase_script_len = height_script.len() + EXTRA_NONCE_LEN;

            // BIP34 bounds: [2, 100]
            assert!(
                coinbase_script_len >= COINBASE_SCRIPTSIG_MIN,
                "Height {} produces scriptSig length {} < {}",
                height,
                coinbase_script_len,
                COINBASE_SCRIPTSIG_MIN
            );
            assert!(
                coinbase_script_len <= COINBASE_SCRIPTSIG_MAX,
                "Height {} produces scriptSig length {} > {}",
                height,
                coinbase_script_len,
                COINBASE_SCRIPTSIG_MAX
            );
        }

        // Also verify height_script bounds directly
        // Max u64 height should produce at most 9 bytes (1 length + 8 data)
        let max_height_script = build_height_script(u64::MAX);
        assert!(
            max_height_script.len() <= 10,
            "Max height script {} bytes exceeds expected max",
            max_height_script.len()
        );
    }

    #[test]
    fn test_coinbase_scriptsig_length_validation_error() {
        // Test the BIP34 validation helper directly to exercise the error path

        // Valid lengths should pass
        assert!(validate_coinbase_scriptsig_len(2).is_ok());
        assert!(validate_coinbase_scriptsig_len(50).is_ok());
        assert!(validate_coinbase_scriptsig_len(100).is_ok());

        // Too short - should fail
        let result = validate_coinbase_scriptsig_len(1);
        assert!(result.is_err(), "Length 1 should be rejected");
        if let Err(BlockBuilderError::InvalidTransaction(msg)) = result {
            assert!(
                msg.contains("outside BIP34 range"),
                "Error message should mention BIP34"
            );
        } else {
            panic!("Expected InvalidTransaction error");
        }

        // Length 0 - should fail
        let result = validate_coinbase_scriptsig_len(0);
        assert!(result.is_err(), "Length 0 should be rejected");

        // Too long - should fail
        let result = validate_coinbase_scriptsig_len(101);
        assert!(result.is_err(), "Length 101 should be rejected");
        if let Err(BlockBuilderError::InvalidTransaction(msg)) = result {
            assert!(
                msg.contains("outside BIP34 range"),
                "Error message should mention BIP34"
            );
            assert!(
                msg.contains("101"),
                "Error message should include actual length"
            );
        } else {
            panic!("Expected InvalidTransaction error");
        }

        // Way too long - should fail
        let result = validate_coinbase_scriptsig_len(200);
        assert!(result.is_err(), "Length 200 should be rejected");
    }

    #[test]
    fn test_coinbase_height_encoding() {
        // BIP34 requires height in coinbase for heights >= 227,931 (Bitcoin)
        // Dogecoin also follows this

        // Test various heights
        let heights = [0u64, 1, 16, 17, 127, 128, 255, 256, 500000, 1000000];

        for &height in &heights {
            let script = build_height_script(height);

            // Script should not be empty
            assert!(!script.is_empty(), "Empty script for height {}", height);

            // First byte should be valid (either OP_0, OP_1-16, or a push length)
            let first = script[0];
            if height == 0 {
                assert_eq!(first, 0x00, "Height 0 should use OP_0");
            } else if height <= 16 {
                assert!(
                    (0x51..=0x60).contains(&first),
                    "Height 1-16 should use OP_1-OP_16"
                );
            } else {
                // Push operation: first byte is length
                assert!(
                    first <= 4,
                    "Height {} push length {} too large",
                    height,
                    first
                );
            }
        }
    }

    #[test]
    fn test_estimate_sigops_basic() {
        // Create a minimal valid P2PKH transaction (1 input, 1 output)
        // Version: 01000000
        // Input count: 01
        // Prev txid: 32 zeros
        // Prev vout: ffffffff
        // ScriptSig len: 00 (empty for this test)
        // Sequence: ffffffff
        // Output count: 01
        // Value: 8 bytes
        // ScriptPubKey len: 00
        // Locktime: 00000000

        let tx = hex::decode(concat!(
            "01000000",                                                         // version
            "01",                                                               // input count
            "0000000000000000000000000000000000000000000000000000000000000000", // prev txid
            "ffffffff",                                                         // prev vout
            "00",               // scriptSig length (empty)
            "ffffffff",         // sequence
            "01",               // output count
            "0000000000000000", // value
            "00",               // scriptPubKey length
            "00000000"          // locktime
        ))
        .unwrap();

        let sigops = parse_tx_layout(&tx).unwrap();
        assert_eq!(sigops, 1, "1 input should estimate to 1 sigop");
    }

    #[test]
    fn test_estimate_sigops_multiple_inputs() {
        // Transaction with 3 inputs
        let tx = hex::decode(concat!(
            "01000000", // version
            "03",       // 3 inputs
            // Input 1
            "0000000000000000000000000000000000000000000000000000000000000000",
            "00000000",
            "00",
            "ffffffff",
            // Input 2
            "0000000000000000000000000000000000000000000000000000000000000000",
            "00000000",
            "00",
            "ffffffff",
            // Input 3
            "0000000000000000000000000000000000000000000000000000000000000000",
            "00000000",
            "00",
            "ffffffff",
            // Outputs
            "01",
            "0000000000000000",
            "00",
            "00000000"
        ))
        .unwrap();

        let sigops = parse_tx_layout(&tx).unwrap();
        assert_eq!(sigops, 3, "3 inputs should estimate to 3 sigops");
    }

    fn one_input_tx(script_len_varint: &[u8], script: &[u8], with_sequence: bool) -> Vec<u8> {
        let mut tx = Vec::new();
        tx.extend_from_slice(&1i32.to_le_bytes());
        tx.push(1);
        tx.extend_from_slice(&[0x11; 32]);
        tx.extend_from_slice(&0u32.to_le_bytes());
        tx.extend_from_slice(script_len_varint);
        tx.extend_from_slice(script);
        if with_sequence {
            tx.extend_from_slice(&0xffffffffu32.to_le_bytes());
        }
        tx
    }

    #[test]
    fn extract_input_txids_rejects_hostile_lengths_without_panicking() {
        // Input count of u64::MAX: must not try to reserve it.
        let mut huge_count = 1i32.to_le_bytes().to_vec();
        huge_count.push(0xff);
        huge_count.extend_from_slice(&u64::MAX.to_le_bytes());
        huge_count.extend_from_slice(&[0u8; 8]);
        assert!(extract_input_txids(&huge_count).is_err());

        // scriptSig length of u64::MAX: offset arithmetic must not overflow.
        let mut huge_script = vec![0xff];
        huge_script.extend_from_slice(&u64::MAX.to_le_bytes());
        assert!(extract_input_txids(&one_input_tx(&huge_script, &[], true)).is_err());

        // scriptSig shorter than its declared length.
        assert!(extract_input_txids(&one_input_tx(&[10], &[0x51; 3], false)).is_err());

        // Missing sequence after the scriptSig.
        assert!(extract_input_txids(&one_input_tx(&[1], &[0x51], false)).is_err());

        // Complete input still parses.
        assert_eq!(
            extract_input_txids(&one_input_tx(&[1], &[0x51], true)).unwrap(),
            vec![[0x11; 32]]
        );
    }

    #[test]
    fn test_extract_input_txids() {
        // Create a transaction spending from a known txid
        let prev_txid = "1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef";
        let prev_txid_bytes = hex::decode(prev_txid).unwrap();

        let mut tx = Vec::new();
        tx.extend_from_slice(&1i32.to_le_bytes()); // version
        tx.push(1); // 1 input
        tx.extend_from_slice(&prev_txid_bytes); // prev txid (already LE in wire format)
        tx.extend_from_slice(&0u32.to_le_bytes()); // vout
        tx.push(0); // empty scriptSig
        tx.extend_from_slice(&0xffffffffu32.to_le_bytes()); // sequence
        tx.push(1); // 1 output
        tx.extend_from_slice(&0i64.to_le_bytes()); // value
        tx.push(0); // empty scriptPubKey
        tx.extend_from_slice(&0u32.to_le_bytes()); // locktime

        let txids = extract_input_txids(&tx).unwrap();
        assert_eq!(txids.len(), 1);

        // The extracted txid should match what we put in
        let mut expected = [0u8; 32];
        expected.copy_from_slice(&prev_txid_bytes);
        assert_eq!(txids[0], expected);
    }

    #[test]
    fn test_size_limit_validation() {
        // Create a template with a very restrictive size limit
        // An empty block with just coinbase is ~165 bytes (header=80 + varint=5 + coinbase~=80)
        let template_json = serde_json::json!({
            "version": 1,
            "previousblockhash": "0000000000000000000000000000000000000000000000000000000000000000",
            "curtime": 1700000000u64,
            "bits": "1e0fffff",
            "height": 100,
            "coinbasevalue": 1000000000i64,
            "transactions": [],
            "sizelimit": 50,  // Impossibly small - even empty block is ~165 bytes
            "sigoplimit": 20000
        });

        let builder = BlockBuilder::from_template(&template_json).expect("valid template");

        let result = builder.validate_limits();

        // This should fail because even an empty block is > 50 bytes
        assert!(
            result.is_err(),
            "Expected size limit error for tiny sizelimit of 50 bytes"
        );

        if let Err(BlockBuilderError::SizeLimitExceeded(actual, limit)) = result {
            assert_eq!(limit, 50);
            assert!(actual > 50, "Actual size {} should exceed limit 50", actual);
        } else {
            panic!("Expected SizeLimitExceeded error, got {:?}", result);
        }
    }

    #[test]
    fn test_sigop_limit_validation_template_txs() {
        // Test that sigop limit is enforced for template transactions
        // (Added transactions are intentionally NOT validated for sigops)
        let template_json = serde_json::json!({
            "version": 1,
            "previousblockhash": "0000000000000000000000000000000000000000000000000000000000000000",
            "curtime": 1700000000u64,
            "bits": "1e0fffff",
            "height": 100,
            "coinbasevalue": 1000000000i64,
            "transactions": [
                {
                    "txid": "1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef",
                    "data": "01000000010000000000000000000000000000000000000000000000000000000000000000ffffffff00ffffffff0100000000000000000000000000",
                    "depends": [],
                    "fee": 1000,
                    "sigops": 50000  // Very high sigops
                }
            ],
            "sizelimit": 1000000,
            "sigoplimit": 100  // Very low limit
        });

        let builder = BlockBuilder::from_template(&template_json).expect("valid template");

        // This should fail because the tx has more sigops than the limit
        let result = builder.validate_limits();

        assert!(
            result.is_err(),
            "Expected sigop limit error for high-sigops tx"
        );

        if let Err(BlockBuilderError::SigopLimitExceeded(actual, limit)) = result {
            assert_eq!(limit, 100);
            assert!(
                actual > 100,
                "Actual sigops {} should exceed limit 100",
                actual
            );
        } else {
            panic!("Expected SigopLimitExceeded error, got {:?}", result);
        }
    }

    #[test]
    fn test_drop_all_transactions() {
        // Test that drop_all removes all template transactions
        let template_json = serde_json::json!({
            "version": 1,
            "previousblockhash": "0000000000000000000000000000000000000000000000000000000000000000",
            "curtime": 1700000000u64,
            "bits": "1e0fffff",
            "height": 100,
            "coinbasevalue": 1000000000i64,
            "transactions": [
                {
                    "txid": "1111111111111111111111111111111111111111111111111111111111111111",
                    "data": "01000000010000000000000000000000000000000000000000000000000000000000000000ffffffff00ffffffff0100000000000000000000000000",
                    "depends": [],
                    "fee": 1000,
                    "sigops": 1
                },
                {
                    "txid": "2222222222222222222222222222222222222222222222222222222222222222",
                    "data": "01000000010000000000000000000000000000000000000000000000000000000000000000ffffffff00ffffffff0100000000000000000000000000",
                    "depends": [],
                    "fee": 2000,
                    "sigops": 1
                }
            ],
            "sizelimit": 1000000,
            "sigoplimit": 20000
        });

        let mut builder = BlockBuilder::from_template(&template_json).expect("valid template");

        // Initially should have 2 transactions included
        let (initial_size, _) = builder.calculate_totals();

        // Drop all transactions
        builder.drop_all_txs();

        // After drop_all, size should be smaller
        let (after_size, _) = builder.calculate_totals();
        assert!(
            after_size < initial_size,
            "Size after drop_all ({}) should be less than initial ({})",
            after_size,
            initial_size
        );
    }

    #[test]
    fn test_remove_tx_with_dependents() {
        // Test that removing a transaction also removes its dependents
        let template_json = serde_json::json!({
            "version": 1,
            "previousblockhash": "0000000000000000000000000000000000000000000000000000000000000000",
            "curtime": 1700000000u64,
            "bits": "1e0fffff",
            "height": 100,
            "coinbasevalue": 1000000000i64,
            "transactions": [
                {
                    "txid": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "data": "01000000010000000000000000000000000000000000000000000000000000000000000000ffffffff00ffffffff0100000000000000000000000000",
                    "depends": [],  // tx 0 - no dependencies
                    "fee": 1000,
                    "sigops": 1
                },
                {
                    "txid": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                    "data": "01000000010000000000000000000000000000000000000000000000000000000000000000ffffffff00ffffffff0100000000000000000000000000",
                    "depends": [1],  // tx 1 depends on tx 0 (BIP22 uses 1-based indices)
                    "fee": 2000,
                    "sigops": 1
                },
                {
                    "txid": "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                    "data": "01000000010000000000000000000000000000000000000000000000000000000000000000ffffffff00ffffffff0100000000000000000000000000",
                    "depends": [2],  // tx 2 depends on tx 1 (cascade dependency)
                    "fee": 3000,
                    "sigops": 1
                }
            ],
            "sizelimit": 1000000,
            "sigoplimit": 20000
        });

        let mut builder = BlockBuilder::from_template(&template_json).expect("valid template");

        // Remove the first transaction (tx 0)
        let removed =
            builder.remove_tx("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");

        // Should remove tx 0, tx 1 (depends on 0), and tx 2 (depends on 1)
        assert_eq!(
            removed.len(),
            3,
            "Should have removed 3 transactions (cascade)"
        );
        assert!(removed.contains(
            &"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string()
        ));
        assert!(removed.contains(
            &"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_string()
        ));
        assert!(removed.contains(
            &"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc".to_string()
        ));
    }

    #[test]
    fn test_block_serialization() {
        // Test that serialize_block produces correct output for known inputs
        let header = BlockHeader {
            version: 1,
            prev_hash: [0u8; 32],
            merkle_root: [0xaau8; 32], // Known pattern for easy verification
            timestamp: 0x12345678,
            bits: 0x1e0fffff,
            nonce: 42,
        };

        // Simple transaction: just a short byte sequence
        let tx1 = vec![0x01, 0x02, 0x03, 0x04];
        let tx2 = vec![0x05, 0x06, 0x07, 0x08, 0x09];

        let block = serialize_block(&header, &[tx1.clone(), tx2.clone()]);

        // Verify header portion (first 80 bytes)
        assert_eq!(block.len(), 80 + 1 + tx1.len() + tx2.len()); // header + varint(2) + txs

        // Verify version (little-endian)
        assert_eq!(&block[0..4], &[0x01, 0x00, 0x00, 0x00]);

        // Verify prev_hash (32 zeros)
        assert_eq!(&block[4..36], &[0u8; 32]);

        // Verify merkle_root (32 0xaa bytes)
        assert_eq!(&block[36..68], &[0xaau8; 32]);

        // Verify timestamp (0x12345678 little-endian)
        assert_eq!(&block[68..72], &[0x78, 0x56, 0x34, 0x12]);

        // Verify bits (0x1e0fffff little-endian)
        assert_eq!(&block[72..76], &[0xff, 0xff, 0x0f, 0x1e]);

        // Verify nonce (42 little-endian)
        assert_eq!(&block[76..80], &[42, 0, 0, 0]);

        // Verify transaction count varint (2 txs = 0x02)
        assert_eq!(block[80], 0x02);

        // Verify transactions follow
        assert_eq!(&block[81..85], tx1.as_slice());
        assert_eq!(&block[85..90], tx2.as_slice());
    }

    #[test]
    fn test_coinbase_structure() {
        // Test that coinbase size estimation is reasonable
        // We don't call build() here since that involves PoW mining
        let template_json = serde_json::json!({
            "version": 1,
            "previousblockhash": "0000000000000000000000000000000000000000000000000000000000000000",
            "curtime": 1700000000u64,
            "bits": "1e0fffff",
            "height": 12345,
            "coinbasevalue": 5000000000i64,  // 50 DOGE
            "transactions": [],
            "sizelimit": 1000000,
            "sigoplimit": 20000
        });

        let mut builder = BlockBuilder::from_template(&template_json).expect("valid template");

        // Set a simple P2PKH-like scriptPubKey (OP_DUP OP_HASH160 <20 bytes> OP_EQUALVERIFY OP_CHECKSIG)
        let script_pubkey =
            hex::decode("76a914000000000000000000000000000000000000000088ac").unwrap();
        builder.set_script_pubkey(script_pubkey.clone());

        // Verify calculate_totals returns reasonable values
        let (total_size, total_sigops) = builder.calculate_totals();

        // Empty block with just coinbase should be:
        // header(80) + varint(~5) + coinbase(~80 + scriptPubKey length)
        // = ~165 + 25 = ~190 bytes
        assert!(
            total_size > 100 && total_size < 500,
            "Block size {} seems unreasonable",
            total_size
        );

        // With just coinbase, sigops should be 1
        assert_eq!(total_sigops, 1, "Coinbase should contribute 1 sigop");

        // Test height script for the height 12345
        let height_script = build_height_script(12345);
        // Height 12345 = 0x3039, needs 2 bytes: [0x39, 0x30] little-endian
        assert_eq!(height_script[0], 2, "Height script should push 2 bytes");

        // Validate limits should pass
        assert!(
            builder.validate_limits().is_ok(),
            "Should pass limit validation"
        );
    }

    const SIMPLE_TX: &str = concat!(
        "01000000",
        "01",
        "0000000000000000000000000000000000000000000000000000000000000000",
        "ffffffff",
        "00",
        "ffffffff",
        "01",
        "0000000000000000",
        "00",
        "00000000"
    );

    fn regtest_template(transactions: serde_json::Value) -> serde_json::Value {
        serde_json::json!({
            "version": 4,
            "previousblockhash": "1111111111111111111111111111111111111111111111111111111111111111",
            "curtime": 1700000000u64,
            "bits": "207fffff",
            "height": 300,
            "coinbasevalue": 1_000_000_000_000i64 + 6000,
            "transactions": transactions,
            "sizelimit": 1000000,
            "sigoplimit": 20000
        })
    }

    fn three_template_txs() -> serde_json::Value {
        serde_json::json!([
            {"txid": "aa".repeat(32), "data": SIMPLE_TX, "depends": [], "fee": 1000, "sigops": 1},
            {"txid": "bb".repeat(32), "data": SIMPLE_TX, "depends": [1], "fee": 2000, "sigops": 1},
            {"txid": "cc".repeat(32), "data": SIMPLE_TX, "depends": [], "fee": 3000, "sigops": 1}
        ])
    }

    /// Coinbase output value of a block built by `BlockBuilder::build`.
    fn built_coinbase_value(block_hex: &str) -> i64 {
        let block = hex::decode(block_hex).unwrap();
        let (_, tx_count_len) = read_varint(&block[80..]).unwrap();
        let coinbase = &block[80 + tx_count_len..];
        // version(4) + input count(1) + prevout(36)
        let (script_len, script_varint_len) = read_varint(&coinbase[41..]).unwrap();
        // + script + sequence(4) + output count(1)
        let value_offset = 41 + script_varint_len + script_len as usize + 4 + 1;
        i64::from_le_bytes(coinbase[value_offset..value_offset + 8].try_into().unwrap())
    }

    #[test]
    fn build_returns_sha256d_block_hash_not_the_scrypt_pow_hash() {
        let mut builder = BlockBuilder::from_template(&regtest_template(serde_json::json!([])))
            .expect("template");
        builder.set_script_pubkey(vec![0x51]);
        let (block_hex, block_hash) = builder.build().expect("build");
        let header: [u8; 80] = hex::decode(&block_hex).unwrap()[..80].try_into().unwrap();
        assert_eq!(block_hash, dogecoin_block_header_hash_hex(&header));
        let mut pow = scrypt_1024_1_1_256(&header);
        pow.reverse();
        assert_ne!(block_hash, hex::encode(pow));
    }

    #[test]
    fn coinbase_value_drops_fees_of_left_out_template_txs() {
        let template = regtest_template(three_template_txs());
        let subsidy = 1_000_000_000_000i64;

        let mut all = BlockBuilder::from_template(&template).unwrap();
        all.set_script_pubkey(vec![0x51]);
        let (hex_all, _) = all.build().unwrap();
        assert_eq!(built_coinbase_value(&hex_all), subsidy + 6000);

        // Removing tx 1 also removes tx 2 (depends on it): fees 1000 + 2000.
        let mut removed = BlockBuilder::from_template(&template).unwrap();
        removed.set_script_pubkey(vec![0x51]);
        assert_eq!(removed.remove_tx(&"aa".repeat(32)).len(), 2);
        let (hex_removed, _) = removed.build().unwrap();
        assert_eq!(built_coinbase_value(&hex_removed), subsidy + 3000);

        let mut empty = BlockBuilder::from_template(&template).unwrap();
        empty.set_script_pubkey(vec![0x51]);
        assert_eq!(
            empty.drop_all_txs(),
            vec!["aa".repeat(32), "bb".repeat(32), "cc".repeat(32)]
        );
        let (hex_empty, _) = empty.build().unwrap();
        assert_eq!(built_coinbase_value(&hex_empty), subsidy);
    }

    #[test]
    fn dropping_a_template_tx_without_a_fee_is_an_error() {
        let template = regtest_template(serde_json::json!([
            {"txid": "aa".repeat(32), "data": SIMPLE_TX, "depends": [], "sigops": 1}
        ]));
        let mut builder = BlockBuilder::from_template(&template).unwrap();
        builder.set_script_pubkey(vec![0x51]);
        builder.build().expect("kept tx needs no fee");
        builder.drop_all_txs();
        assert!(matches!(
            builder.build(),
            Err(BlockBuilderError::InvalidTemplate(_))
        ));
    }

    #[test]
    fn template_depends_must_point_at_earlier_transactions() {
        for depends in [
            serde_json::json!([0]),
            serde_json::json!([2]),
            serde_json::json!([5]),
        ] {
            let template = regtest_template(serde_json::json!([
                {"txid": "aa".repeat(32), "data": SIMPLE_TX, "depends": [], "fee": 1},
                {"txid": "bb".repeat(32), "data": SIMPLE_TX, "depends": depends, "fee": 1}
            ]));
            assert!(
                matches!(
                    BlockBuilder::from_template(&template),
                    Err(BlockBuilderError::InvalidTemplate(_))
                ),
                "depends {} must be rejected",
                depends
            );
        }
        let template = regtest_template(serde_json::json!([
            {"txid": "aa".repeat(32), "data": SIMPLE_TX, "depends": [], "fee": 1},
            {"txid": "bb".repeat(32), "data": SIMPLE_TX, "depends": [1], "fee": 1}
        ]));
        BlockBuilder::from_template(&template).expect("depends on tx 1 is valid");
    }

    #[test]
    fn template_with_invalid_bits_is_rejected() {
        let mut template = regtest_template(serde_json::json!([]));
        template["bits"] = serde_json::json!("04923456");
        assert!(matches!(
            BlockBuilder::from_template(&template),
            Err(BlockBuilderError::InvalidTemplate(_))
        ));
    }

    #[test]
    fn parse_raw_tx_requires_a_complete_transaction() {
        let parsed = parse_raw_tx(SIMPLE_TX).expect("complete tx");
        assert_eq!(parsed.input_count, 1);
        let mut txid = sha256d(&hex::decode(SIMPLE_TX).unwrap());
        txid.reverse();
        assert_eq!(parsed.txid_hex, hex::encode(txid));

        let full = SIMPLE_TX;
        // Missing locktime.
        assert!(parse_raw_tx(&full[..full.len() - 8]).is_err());
        // Truncated output (value cut short, no script/locktime).
        let output_start = full.len() - 8 - 2 - 16;
        assert!(parse_raw_tx(&full[..output_start + 8]).is_err());
        // Trailing data.
        assert!(parse_raw_tx(&format!("{}00", full)).is_err());
        // No outputs.
        let no_outputs = format!("{}00{}", &full[..output_start - 2], "00000000");
        assert!(parse_raw_tx(&no_outputs).is_err());
        // Zero inputs / witness marker.
        assert!(parse_raw_tx(&format!("01000000{}", "0001")).is_err());
        // Not hex.
        assert!(matches!(
            parse_raw_tx("zz"),
            Err(BlockBuilderError::InvalidHex(_))
        ));
        // Huge declared script length must not panic or overflow.
        let huge = format!("0100000001{}ffffffffff{}", "00".repeat(32), "ff".repeat(8));
        assert!(parse_raw_tx(&huge).is_err());
    }
}
