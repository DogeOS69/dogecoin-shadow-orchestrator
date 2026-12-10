//! Forward import: building a `loadblock` file of source blocks above the fork base.

use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::time::Duration;

use serde::Deserialize;
use serde_json::json;
use tokio::io::AsyncWriteExt;
use tracing::warn;

use crate::block_builder;
use crate::config::Config;
use crate::local_copy::block_file_sort_key;
use crate::rpc::source_json_rpc_endpoint;

#[derive(Debug, Deserialize)]
struct JsonRpcBatchResponse {
    id: u64,
    result: Option<String>,
    error: Option<serde_json::Value>,
}

async fn fetch_source_block_hashes(
    config: &Config,
    start_height: u64,
    end_height: u64,
    timeout: Duration,
) -> Result<Vec<String>, (String, &'static str)> {
    if start_height > end_height {
        return Ok(Vec::new());
    }

    let client = reqwest::Client::builder()
        .timeout(timeout)
        .build()
        .map_err(|e| {
            (
                format!("Failed to create source block-hash HTTP client: {}", e),
                "BOOTSTRAP_FAILED",
            )
        })?;
    let endpoint = source_json_rpc_endpoint(config);
    let total = (end_height - start_height + 1) as usize;
    let mut hashes = Vec::with_capacity(total);
    let batch_size = 10_000_u64;
    let mut height = start_height;

    while height <= end_height {
        let count = (end_height - height + 1).min(batch_size);
        let batch: Vec<_> = (0..count)
            .map(|offset| {
                json!({
                    "jsonrpc": "1.0",
                    "id": offset,
                    "method": "getblockhash",
                    "params": [height + offset],
                })
            })
            .collect();
        let response = client
            .post(&endpoint.url)
            .basic_auth(&endpoint.user, Some(&endpoint.password))
            .json(&batch)
            .send()
            .await
            .map_err(|e| {
                (
                    format!(
                        "Source node unreachable while fetching block hashes {}..{}: {}",
                        height,
                        height + count - 1,
                        e
                    ),
                    "BOOTSTRAP_FAILED",
                )
            })?;
        let status = response.status();
        let text = response.text().await.map_err(|e| {
            (
                format!("Failed to read source block-hash batch response: {}", e),
                "BOOTSTRAP_FAILED",
            )
        })?;
        if !status.is_success() {
            return Err((
                format!(
                    "Source block-hash batch {}..{} failed with HTTP {}: {}",
                    height,
                    height + count - 1,
                    status,
                    text
                ),
                "BOOTSTRAP_FAILED",
            ));
        }

        let mut results: Vec<Option<String>> = vec![None; count as usize];
        let replies: Vec<JsonRpcBatchResponse> = serde_json::from_str(&text).map_err(|e| {
            (
                format!("Failed to parse source block-hash batch response: {}", e),
                "BOOTSTRAP_FAILED",
            )
        })?;
        for reply in replies {
            if reply.id >= count {
                return Err((
                    format!(
                        "Source block-hash batch returned unexpected id {} for range {}..{}",
                        reply.id,
                        height,
                        height + count - 1
                    ),
                    "BOOTSTRAP_FAILED",
                ));
            }
            if let Some(error) = reply.error {
                return Err((
                    format!(
                        "Source getblockhash failed at height {}: {}",
                        height + reply.id,
                        error
                    ),
                    "BOOTSTRAP_FAILED",
                ));
            }
            let hash = reply.result.ok_or_else(|| {
                (
                    format!(
                        "Source getblockhash returned no result at height {}",
                        height + reply.id
                    ),
                    "BOOTSTRAP_FAILED",
                )
            })?;
            results[reply.id as usize] = Some(hash);
        }
        for (offset, hash) in results.into_iter().enumerate() {
            hashes.push(hash.ok_or_else(|| {
                (
                    format!(
                        "Source getblockhash missing response at height {}",
                        height + offset as u64
                    ),
                    "BOOTSTRAP_FAILED",
                )
            })?);
        }

        height += count;
    }

    Ok(hashes)
}

pub(crate) fn block_header_hash_hex(header: &[u8]) -> String {
    let header: &[u8; 80] = header
        .try_into()
        .expect("Dogecoin block header hash requires exactly 80 bytes");
    block_builder::dogecoin_block_header_hash_hex(header)
}

#[derive(Debug, Clone)]
struct ForwardBlockLocation {
    path: PathBuf,
    offset: u64,
    record_len: u64,
}

#[derive(Debug)]
enum ForwardBlockFileScanResult {
    Complete(u64),
    Exhausted {
        found_count: usize,
        scanned_records: usize,
        budget: usize,
    },
}

const FORWARD_BLOCK_FILE_SCAN_BUDGET_EXTRA: usize = 50_000;
const FORWARD_BLOCK_FILE_SCAN_BUDGET_FACTOR: usize = 3;
const FORWARD_SOURCE_RAW_BLOCK_BATCH_SIZE: usize = 500;

const DOGECOIN_MAINNET_BLOCK_MAGIC: [u8; 4] = [0xc0, 0xc0, 0xc0, 0xc0];
pub(crate) const DOGECOIN_TESTNET_BLOCK_MAGIC: [u8; 4] = [0xfc, 0xc1, 0xb7, 0xdc];

pub(crate) fn block_magic_for_network(network: &str) -> Result<[u8; 4], (String, &'static str)> {
    match network {
        "main" => Ok(DOGECOIN_MAINNET_BLOCK_MAGIC),
        "test" => Ok(DOGECOIN_TESTNET_BLOCK_MAGIC),
        other => Err((
            format!(
                "forward loadblock import supports only NETWORK=test or NETWORK=main, got '{}'",
                other
            ),
            "INTERNAL_ERROR",
        )),
    }
}

fn forward_block_file_scan_record_budget(hash_count: usize) -> usize {
    hash_count
        .saturating_mul(FORWARD_BLOCK_FILE_SCAN_BUDGET_FACTOR)
        .saturating_add(FORWARD_BLOCK_FILE_SCAN_BUDGET_EXTRA)
        .max(hash_count)
}

fn write_forward_loadblock_file_from_source_blocks_with_budget(
    blocks_dir: PathBuf,
    hashes: Vec<String>,
    output_path: PathBuf,
    block_magic: [u8; 4],
    scan_record_budget: Option<usize>,
) -> anyhow::Result<ForwardBlockFileScanResult> {
    if hashes.is_empty() {
        anyhow::bail!("forward loadblock hash list is empty");
    }
    if !blocks_dir.is_dir() {
        anyhow::bail!(
            "source blocks directory does not exist: {}",
            blocks_dir.display()
        );
    }
    if let Some(parent) = output_path.parent() {
        fs::create_dir_all(parent)?;
    }

    let wanted: HashMap<String, usize> = hashes
        .iter()
        .enumerate()
        .map(|(idx, hash)| (hash.to_ascii_lowercase(), idx))
        .collect();
    let mut block_files = fs::read_dir(&blocks_dir)?
        .filter_map(|entry| entry.ok())
        .filter_map(|entry| {
            let path = entry.path();
            let name = path.file_name()?.to_str()?;
            if name.starts_with("blk") && name.ends_with(".dat") {
                Some(path)
            } else {
                None
            }
        })
        .collect::<Vec<_>>();
    block_files.sort_by_key(|path| {
        block_file_sort_key(
            path.file_name()
                .and_then(|n| n.to_str())
                .unwrap_or_default(),
        )
    });

    let tmp_path = output_path.with_extension("dat.tmp");
    let mut locations: Vec<Option<ForwardBlockLocation>> = vec![None; hashes.len()];
    let mut found_count = 0_usize;
    let mut matching_magic_records = 0_usize;

    for path in block_files.iter().rev() {
        let mut file = File::open(path)?;
        let file_len = file.metadata()?.len();
        loop {
            let offset = file.stream_position()?;
            let mut prefix = [0_u8; 8];
            match file.read_exact(&mut prefix) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break,
                Err(e) => return Err(e.into()),
            }

            if prefix.iter().all(|byte| *byte == 0) {
                break;
            }

            if prefix[..4] != block_magic {
                file.seek(SeekFrom::Start(offset + 1))?;
                continue;
            }

            let size = u32::from_le_bytes([prefix[4], prefix[5], prefix[6], prefix[7]]) as usize;
            if !(80..=128 * 1024 * 1024).contains(&size) {
                anyhow::bail!(
                    "source block file {} has invalid block record size {} at offset {}",
                    path.display(),
                    size,
                    offset
                );
            }
            matching_magic_records += 1;

            // Only the 80-byte header is needed to identify the block; skip
            // the rest of the record instead of reading it into memory.
            let record_end = offset + prefix.len() as u64 + size as u64;
            if record_end > file_len {
                break;
            }
            let mut header = [0_u8; 80];
            file.read_exact(&mut header)?;
            file.seek(SeekFrom::Start(record_end))?;

            let hash = block_header_hash_hex(&header);
            if let Some(index) = wanted.get(&hash).copied() {
                if locations[index].is_none() {
                    locations[index] = Some(ForwardBlockLocation {
                        path: path.clone(),
                        offset,
                        record_len: prefix.len() as u64 + size as u64,
                    });
                    found_count += 1;
                    if found_count == hashes.len() {
                        break;
                    }
                }
            }
            if let Some(budget) = scan_record_budget {
                if matching_magic_records >= budget {
                    return Ok(ForwardBlockFileScanResult::Exhausted {
                        found_count,
                        scanned_records: matching_magic_records,
                        budget,
                    });
                }
            }
        }
        if found_count == hashes.len() {
            break;
        }
    }

    let missing_index = locations.iter().position(Option::is_none);
    if let Some(index) = missing_index {
        let _ = fs::remove_file(&tmp_path);
        if matching_magic_records == 0 {
            anyhow::bail!(
                "source block files did not contain any records with expected network magic {}; check NETWORK and SOURCE_DATADIR",
                hex::encode(block_magic)
            );
        }
        anyhow::bail!(
            "source block files did not contain full forward range: found {}/{} blocks, first missing hash {}",
            found_count,
            hashes.len(),
            hashes[index]
        );
    }

    let mut output = File::create(&tmp_path)?;
    let mut bytes_written = 0_u64;
    let mut input_cache: Option<(PathBuf, File)> = None;

    for location in locations.into_iter().flatten() {
        let input = match input_cache.as_mut() {
            Some((cached_path, file)) if *cached_path == location.path => file,
            _ => {
                input_cache = Some((location.path.clone(), File::open(&location.path)?));
                &mut input_cache.as_mut().expect("input cache initialized").1
            }
        };
        input.seek(SeekFrom::Start(location.offset))?;
        let mut limited = input.take(location.record_len);
        let copied = io::copy(&mut limited, &mut output)?;
        if copied != location.record_len {
            let _ = fs::remove_file(&tmp_path);
            anyhow::bail!(
                "short read while writing forward loadblock file from {} at offset {}: copied {} of {} bytes",
                location.path.display(),
                location.offset,
                copied,
                location.record_len
            );
        }
        bytes_written += copied;
    }

    output.flush()?;
    drop(output);
    fs::rename(&tmp_path, &output_path)?;
    Ok(ForwardBlockFileScanResult::Complete(bytes_written))
}

#[cfg(test)]
fn write_forward_loadblock_file_from_source_blocks(
    blocks_dir: PathBuf,
    hashes: Vec<String>,
    output_path: PathBuf,
    block_magic: [u8; 4],
) -> anyhow::Result<u64> {
    match write_forward_loadblock_file_from_source_blocks_with_budget(
        blocks_dir,
        hashes,
        output_path,
        block_magic,
        None,
    )? {
        ForwardBlockFileScanResult::Complete(bytes) => Ok(bytes),
        ForwardBlockFileScanResult::Exhausted { .. } => {
            unreachable!("unbounded forward block-file scan cannot exhaust")
        }
    }
}

async fn write_forward_loadblock_file_from_source_rpc(
    config: &Config,
    hashes: &[String],
    output_path: PathBuf,
    block_magic: [u8; 4],
    timeout: Duration,
) -> Result<u64, (String, &'static str)> {
    if hashes.is_empty() {
        return Err((
            "forward loadblock hash list is empty".to_string(),
            "BOOTSTRAP_FAILED",
        ));
    }
    if let Some(parent) = output_path.parent() {
        tokio::fs::create_dir_all(parent).await.map_err(|e| {
            (
                format!(
                    "Failed to create forward loadblock output directory {}: {}",
                    parent.display(),
                    e
                ),
                "BOOTSTRAP_FAILED",
            )
        })?;
    }

    let client = reqwest::Client::builder()
        .timeout(timeout)
        .build()
        .map_err(|e| {
            (
                format!("Failed to create source raw-block HTTP client: {}", e),
                "BOOTSTRAP_FAILED",
            )
        })?;
    let endpoint = source_json_rpc_endpoint(config);
    let tmp_path = output_path.with_extension("dat.tmp");
    let result = async {
        let mut output = tokio::fs::File::create(&tmp_path).await.map_err(|e| {
            (
                format!(
                    "Failed to create forward loadblock temp file {}: {}",
                    tmp_path.display(),
                    e
                ),
                "BOOTSTRAP_FAILED",
            )
        })?;
        let mut bytes_written = 0_u64;

        for (chunk_index, chunk) in hashes
            .chunks(FORWARD_SOURCE_RAW_BLOCK_BATCH_SIZE)
            .enumerate()
        {
            let batch: Vec<_> = chunk
                .iter()
                .enumerate()
                .map(|(offset, hash)| {
                    json!({
                        "jsonrpc": "1.0",
                        "id": offset,
                        "method": "getblock",
                        "params": [hash, 0],
                    })
                })
                .collect();
            let response = client
                .post(&endpoint.url)
                .basic_auth(&endpoint.user, Some(&endpoint.password))
                .json(&batch)
                .send()
                .await
                .map_err(|e| {
                    (
                        format!(
                            "Source node unreachable while fetching raw block batch {}: {}",
                            chunk_index + 1,
                            e
                        ),
                        "BOOTSTRAP_FAILED",
                    )
                })?;
            let status = response.status();
            let text = response.text().await.map_err(|e| {
                (
                    format!("Failed to read source raw-block batch response: {}", e),
                    "BOOTSTRAP_FAILED",
                )
            })?;
            if !status.is_success() {
                return Err((
                    format!(
                        "Source raw-block batch {} failed with HTTP {}: {}",
                        chunk_index + 1,
                        status,
                        text
                    ),
                    "BOOTSTRAP_FAILED",
                ));
            }

            let mut results: Vec<Option<String>> = vec![None; chunk.len()];
            let replies: Vec<JsonRpcBatchResponse> = serde_json::from_str(&text).map_err(|e| {
                (
                    format!("Failed to parse source raw-block batch response: {}", e),
                    "BOOTSTRAP_FAILED",
                )
            })?;
            for reply in replies {
                if reply.id >= chunk.len() as u64 {
                    return Err((
                        format!(
                            "Source raw-block batch returned unexpected id {} for batch {}",
                            reply.id,
                            chunk_index + 1
                        ),
                        "BOOTSTRAP_FAILED",
                    ));
                }
                if let Some(error) = reply.error {
                    return Err((
                        format!(
                            "Source getblock failed for hash {}: {}",
                            chunk[reply.id as usize], error
                        ),
                        "BOOTSTRAP_FAILED",
                    ));
                }
                let block_hex = reply.result.ok_or_else(|| {
                    (
                        format!(
                            "Source getblock returned no result for hash {}",
                            chunk[reply.id as usize]
                        ),
                        "BOOTSTRAP_FAILED",
                    )
                })?;
                results[reply.id as usize] = Some(block_hex);
            }

            for (offset, block_hex) in results.into_iter().enumerate() {
                let expected_hash = &chunk[offset];
                let block_hex = block_hex.ok_or_else(|| {
                    (
                        format!(
                            "Source getblock missing response for hash {}",
                            expected_hash
                        ),
                        "BOOTSTRAP_FAILED",
                    )
                })?;
                let block = hex::decode(block_hex.trim()).map_err(|e| {
                    (
                        format!(
                            "Source getblock returned non-hex block for hash {}: {}",
                            expected_hash, e
                        ),
                        "BOOTSTRAP_FAILED",
                    )
                })?;
                if block.len() < 80 {
                    return Err((
                        format!(
                            "Source getblock returned too-short block for hash {}: {} bytes",
                            expected_hash,
                            block.len()
                        ),
                        "BOOTSTRAP_FAILED",
                    ));
                }
                let actual_hash = block_header_hash_hex(&block[..80]);
                if actual_hash != expected_hash.to_ascii_lowercase() {
                    return Err((
                        format!(
                            "Source getblock hash mismatch: expected {}, got {}",
                            expected_hash, actual_hash
                        ),
                        "BOOTSTRAP_FAILED",
                    ));
                }

                let block_len = u32::try_from(block.len()).map_err(|_| {
                    (
                        format!(
                            "Source getblock returned oversized block for hash {}: {} bytes",
                            expected_hash,
                            block.len()
                        ),
                        "BOOTSTRAP_FAILED",
                    )
                })?;
                output.write_all(&block_magic).await.map_err(|e| {
                    (
                        format!("Failed to write forward loadblock magic: {}", e),
                        "BOOTSTRAP_FAILED",
                    )
                })?;
                output
                    .write_all(&block_len.to_le_bytes())
                    .await
                    .map_err(|e| {
                        (
                            format!("Failed to write forward loadblock size: {}", e),
                            "BOOTSTRAP_FAILED",
                        )
                    })?;
                output.write_all(&block).await.map_err(|e| {
                    (
                        format!("Failed to write forward loadblock block bytes: {}", e),
                        "BOOTSTRAP_FAILED",
                    )
                })?;
                bytes_written += 8 + u64::from(block_len);
            }
        }

        output.flush().await.map_err(|e| {
            (
                format!("Failed to flush forward loadblock file: {}", e),
                "BOOTSTRAP_FAILED",
            )
        })?;
        drop(output);
        tokio::fs::rename(&tmp_path, &output_path)
            .await
            .map_err(|e| {
                (
                    format!(
                        "Failed to publish forward loadblock file {}: {}",
                        output_path.display(),
                        e
                    ),
                    "BOOTSTRAP_FAILED",
                )
            })?;
        Ok(bytes_written)
    }
    .await;

    if result.is_err() {
        let _ = tokio::fs::remove_file(&tmp_path).await;
    }
    result
}

async fn build_forward_loadblock_file_with_scan_budget(
    config: &Config,
    start_height: u64,
    end_height: u64,
    output_path: PathBuf,
    timeout: Duration,
    scan_record_budget: Option<usize>,
) -> Result<u64, (String, &'static str)> {
    let hashes = fetch_source_block_hashes(config, start_height, end_height, timeout).await?;
    let blocks_dir = config.source.source_datadir.join("blocks");
    let block_magic = block_magic_for_network(&config.source.network)?;
    let scan_hashes = hashes.clone();
    let scan_output_path = output_path.clone();
    let scan_result = tokio::task::spawn_blocking(move || {
        #[cfg(test)]
        scan_gate::wait(&blocks_dir);
        write_forward_loadblock_file_from_source_blocks_with_budget(
            blocks_dir,
            scan_hashes,
            scan_output_path,
            block_magic,
            scan_record_budget,
        )
    })
    .await
    .map_err(|e| {
        (
            format!("Forward loadblock file builder task failed: {}", e),
            "BOOTSTRAP_FAILED",
        )
    })?
    .map_err(|e| {
        (
            format!("Failed to build forward loadblock file: {}", e),
            "BOOTSTRAP_FAILED",
        )
    })?;

    match scan_result {
        ForwardBlockFileScanResult::Complete(bytes) => Ok(bytes),
        ForwardBlockFileScanResult::Exhausted {
            found_count,
            scanned_records,
            budget,
        } => {
            warn!(
                "Forward block-file scan exhausted after {} records (budget {}, found {}/{}); falling back to source RPC raw block fetch",
                scanned_records,
                budget,
                found_count,
                hashes.len()
            );
            write_forward_loadblock_file_from_source_rpc(
                config,
                &hashes,
                output_path,
                block_magic,
                timeout,
            )
            .await
        }
    }
}

/// Test-only: hold the blocking block-file scan for a given blocks dir, to
/// model a scan that keeps running after its async task was aborted.
#[cfg(test)]
pub(crate) mod scan_gate {
    use std::collections::HashMap;
    use std::path::{Path, PathBuf};
    use std::sync::mpsc::{Receiver, Sender};
    use std::sync::{LazyLock, Mutex};

    type Gate = (Sender<()>, Receiver<()>);
    static GATES: LazyLock<Mutex<HashMap<PathBuf, Gate>>> = LazyLock::new(Default::default);

    /// Returns (reached, release): `reached` gets a message when the scan
    /// starts; the scan continues once `release` is sent to.
    pub(crate) fn install(blocks_dir: &Path) -> (Receiver<()>, Sender<()>) {
        let (reached_tx, reached_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        GATES
            .lock()
            .unwrap()
            .insert(blocks_dir.to_path_buf(), (reached_tx, release_rx));
        (reached_rx, release_tx)
    }

    pub(super) fn wait(blocks_dir: &Path) {
        let gate = GATES.lock().unwrap().remove(blocks_dir);
        if let Some((reached, release)) = gate {
            let _ = reached.send(());
            let _ = release.recv();
        }
    }
}

pub(crate) async fn build_forward_loadblock_file(
    config: &Config,
    start_height: u64,
    end_height: u64,
    output_path: PathBuf,
    timeout: Duration,
) -> Result<u64, (String, &'static str)> {
    let hash_count = if end_height >= start_height {
        (end_height - start_height + 1) as usize
    } else {
        0
    };
    build_forward_loadblock_file_with_scan_budget(
        config,
        start_height,
        end_height,
        output_path,
        timeout,
        Some(forward_block_file_scan_record_budget(hash_count)),
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::fs;
    use std::time::Duration;

    use axum::Router;
    use serde_json::json;

    use crate::test_support::{
        fake_blk_record, spawn_fake_source_hash_server, spawn_fake_source_rpc_server, test_config,
    };

    #[test]
    fn block_magic_for_network_uses_supported_dogecoin_networks() {
        assert_eq!(
            block_magic_for_network("test").expect("test magic"),
            DOGECOIN_TESTNET_BLOCK_MAGIC
        );
        assert_eq!(
            block_magic_for_network("main").expect("main magic"),
            DOGECOIN_MAINNET_BLOCK_MAGIC
        );
        assert!(block_magic_for_network("regtest").is_err());
    }

    async fn spawn_bad_source_hash_id_server(bad_id: u64) -> (u16, tokio::task::JoinHandle<()>) {
        async fn handler(
            axum::extract::State(bad_id): axum::extract::State<u64>,
        ) -> axum::Json<Vec<serde_json::Value>> {
            axum::Json(vec![json!({
                "jsonrpc": "1.0",
                "id": bad_id,
                "result": "bad-hash",
                "error": null,
            })])
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind bad source RPC");
        let port = listener.local_addr().expect("local addr").port();
        let app = Router::new()
            .route("/", axum::routing::post(handler))
            .with_state(bad_id);
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (port, handle)
    }

    #[tokio::test]
    async fn fetch_source_block_hashes_preserves_order_across_batches() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let start_height = 50_u64;
        let end_height = 10_050_u64;
        let hashes_by_height = (start_height..=end_height)
            .map(|height| (height, format!("hash-{}", height)))
            .collect::<HashMap<_, _>>();
        let (source_port, source_server) = spawn_fake_source_hash_server(hashes_by_height).await;

        let mut config = test_config(tempdir.path().join("instances"));
        config.source.testnet_rpc.host = "127.0.0.1".to_string();
        config.source.testnet_rpc.port = source_port;

        let hashes =
            fetch_source_block_hashes(&config, start_height, end_height, Duration::from_secs(10))
                .await
                .expect("hash range");
        source_server.abort();

        assert_eq!(hashes.len(), (end_height - start_height + 1) as usize);
        assert_eq!(hashes.first().map(String::as_str), Some("hash-50"));
        assert_eq!(hashes.last().map(String::as_str), Some("hash-10050"));
        for (offset, hash) in hashes.iter().enumerate() {
            assert_eq!(hash, &format!("hash-{}", start_height + offset as u64));
        }
    }

    #[tokio::test]
    async fn fetch_source_block_hashes_rejects_out_of_range_batch_id() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let (source_port, source_server) = spawn_bad_source_hash_id_server(1).await;

        let mut config = test_config(tempdir.path().join("instances"));
        config.source.testnet_rpc.host = "127.0.0.1".to_string();
        config.source.testnet_rpc.port = source_port;

        let (message, code) = fetch_source_block_hashes(&config, 200, 200, Duration::from_secs(10))
            .await
            .expect_err("bad batch id should fail");
        source_server.abort();

        assert_eq!(code, "BOOTSTRAP_FAILED");
        assert!(message.contains("unexpected id 1 for range 200..200"));
    }

    #[tokio::test]
    async fn forward_loadblock_builder_falls_back_to_source_rpc_when_scan_budget_exhausts() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let source_datadir = tempdir.path().join("source");
        let blocks_dir = source_datadir.join("blocks");
        fs::create_dir_all(&blocks_dir).expect("blocks dir");
        let output_path = tempdir.path().join("forward.dat");

        let (target_hash, target_record) = fake_blk_record(1);
        let (_newer_hash, newer_record) = fake_blk_record(2);
        fs::write(blocks_dir.join("blk00000.dat"), target_record.clone()).expect("write target");
        fs::write(blocks_dir.join("blk99999.dat"), newer_record).expect("write newer");

        let hashes_by_height = HashMap::from([(201_u64, target_hash.clone())]);
        let blocks_by_hash =
            HashMap::from([(target_hash.clone(), hex::encode(&target_record[8..]))]);
        let (source_port, source_server) =
            spawn_fake_source_rpc_server(hashes_by_height, blocks_by_hash).await;

        let mut config = test_config(tempdir.path().join("instances"));
        config.source.source_datadir = source_datadir;
        config.source.testnet_rpc.host = "127.0.0.1".to_string();
        config.source.testnet_rpc.port = source_port;

        let bytes_written = build_forward_loadblock_file_with_scan_budget(
            &config,
            201,
            201,
            output_path.clone(),
            Duration::from_secs(10),
            Some(1),
        )
        .await
        .expect("fallback should build forward file");
        source_server.abort();

        assert_eq!(bytes_written, target_record.len() as u64);
        assert_eq!(fs::read(output_path).expect("read output"), target_record);
    }

    #[test]
    fn forward_loadblock_builder_writes_requested_blocks_in_height_order() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let blocks_dir = tempdir.path().join("blocks");
        fs::create_dir_all(&blocks_dir).expect("blocks dir");
        let output_path = tempdir.path().join("forward.dat");

        let records: Vec<(String, Vec<u8>)> = (0..6).map(fake_blk_record).collect();
        let blk0 = [
            records[0].1.as_slice(),
            records[1].1.as_slice(),
            records[2].1.as_slice(),
        ]
        .concat();
        let blk1 = [
            records[3].1.as_slice(),
            records[4].1.as_slice(),
            records[5].1.as_slice(),
        ]
        .concat();
        fs::write(blocks_dir.join("blk00000.dat"), blk0).expect("write blk0");
        fs::write(blocks_dir.join("blk00001.dat"), blk1).expect("write blk1");

        let hashes = records[1..=4]
            .iter()
            .map(|(hash, _)| hash.clone())
            .collect::<Vec<_>>();
        let bytes_written = write_forward_loadblock_file_from_source_blocks(
            blocks_dir,
            hashes,
            output_path.clone(),
            DOGECOIN_TESTNET_BLOCK_MAGIC,
        )
        .expect("range file should build");

        let expected = records[1..=4]
            .iter()
            .flat_map(|(_, record)| record.clone())
            .collect::<Vec<_>>();
        assert_eq!(bytes_written, expected.len() as u64);
        assert_eq!(fs::read(output_path).expect("read output"), expected);
    }

    #[test]
    fn forward_loadblock_builder_skips_payloads_and_stops_at_a_truncated_record() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let blocks_dir = tempdir.path().join("blocks");
        fs::create_dir_all(&blocks_dir).expect("blocks dir");
        let output_path = tempdir.path().join("forward.dat");

        // The newest file (scanned first) ends with a record that declares
        // 100 MiB but whose payload is cut short (a block still being written);
        // the wanted block is in the older file.
        let (hash, record) = fake_blk_record(1);
        let (_, other) = fake_blk_record(2);
        let (_, partial) = fake_blk_record(3);
        let mut partial = partial[..8 + 80].to_vec();
        partial[4..8].copy_from_slice(&(100u32 * 1024 * 1024).to_le_bytes());
        fs::write(blocks_dir.join("blk00000.dat"), &record).expect("write blk0");
        fs::write(blocks_dir.join("blk00001.dat"), [other, partial].concat()).expect("write blk1");

        let bytes_written = write_forward_loadblock_file_from_source_blocks(
            blocks_dir,
            vec![hash],
            output_path.clone(),
            DOGECOIN_TESTNET_BLOCK_MAGIC,
        )
        .expect("range file should build");
        assert_eq!(bytes_written, record.len() as u64);
        assert_eq!(fs::read(output_path).expect("read output"), record);
    }

    #[test]
    fn forward_loadblock_builder_fails_closed_when_hash_is_missing() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let blocks_dir = tempdir.path().join("blocks");
        fs::create_dir_all(&blocks_dir).expect("blocks dir");
        let output_path = tempdir.path().join("forward.dat");

        let (present_hash, present_record) = fake_blk_record(1);
        fs::write(blocks_dir.join("blk00000.dat"), present_record).expect("write blk");

        let err = write_forward_loadblock_file_from_source_blocks(
            blocks_dir,
            vec![present_hash, "00".repeat(32)],
            output_path.clone(),
            DOGECOIN_TESTNET_BLOCK_MAGIC,
        )
        .expect_err("missing hash should fail");

        assert!(err
            .to_string()
            .contains("source block files did not contain full forward range"));
        assert!(!output_path.exists());
        assert!(!output_path.with_extension("dat.tmp").exists());
    }

    #[test]
    fn forward_loadblock_builder_rejects_wrong_network_magic() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let blocks_dir = tempdir.path().join("blocks");
        fs::create_dir_all(&blocks_dir).expect("blocks dir");
        let output_path = tempdir.path().join("forward.dat");

        let (hash, mut record) = fake_blk_record(1);
        record[..4].copy_from_slice(&[0xfa, 0xbf, 0xb5, 0xda]);
        fs::write(blocks_dir.join("blk00000.dat"), record).expect("write wrong magic blk");

        let err = write_forward_loadblock_file_from_source_blocks(
            blocks_dir,
            vec![hash],
            output_path.clone(),
            DOGECOIN_TESTNET_BLOCK_MAGIC,
        )
        .expect_err("wrong network magic should fail");

        assert!(err
            .to_string()
            .contains("did not contain any records with expected network magic"));
        assert!(!output_path.exists());
        assert!(!output_path.with_extension("dat.tmp").exists());
    }

    #[test]
    fn forward_loadblock_builder_rejects_empty_hash_list() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let blocks_dir = tempdir.path().join("blocks");
        fs::create_dir_all(&blocks_dir).expect("blocks dir");
        let output_path = tempdir.path().join("forward.dat");

        let err = write_forward_loadblock_file_from_source_blocks(
            blocks_dir,
            vec![],
            output_path.clone(),
            DOGECOIN_TESTNET_BLOCK_MAGIC,
        )
        .expect_err("empty hash list should fail");

        assert!(err
            .to_string()
            .contains("forward loadblock hash list is empty"));
        assert!(!output_path.exists());
        assert!(!output_path.with_extension("dat.tmp").exists());
    }

    #[test]
    fn forward_loadblock_builder_rejects_missing_blocks_directory() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let blocks_dir = tempdir.path().join("missing-blocks");
        let output_path = tempdir.path().join("forward.dat");

        let err = write_forward_loadblock_file_from_source_blocks(
            blocks_dir,
            vec!["00".repeat(32)],
            output_path.clone(),
            DOGECOIN_TESTNET_BLOCK_MAGIC,
        )
        .expect_err("missing blocks dir should fail");

        assert!(err
            .to_string()
            .contains("source blocks directory does not exist"));
        assert!(!output_path.exists());
        assert!(!output_path.with_extension("dat.tmp").exists());
    }

    #[test]
    fn forward_loadblock_builder_rejects_invalid_record_size() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let blocks_dir = tempdir.path().join("blocks");
        fs::create_dir_all(&blocks_dir).expect("blocks dir");
        let output_path = tempdir.path().join("forward.dat");

        let (hash, _record) = fake_blk_record(1);
        let mut bad_record = DOGECOIN_TESTNET_BLOCK_MAGIC.to_vec();
        bad_record.extend_from_slice(&1_u32.to_le_bytes());
        fs::write(blocks_dir.join("blk00000.dat"), bad_record).expect("write corrupt blk");

        let err = write_forward_loadblock_file_from_source_blocks(
            blocks_dir,
            vec![hash],
            output_path.clone(),
            DOGECOIN_TESTNET_BLOCK_MAGIC,
        )
        .expect_err("matching magic with invalid size should fail");

        assert!(err.to_string().contains("invalid block record size 1"));
        assert!(!output_path.exists());
        assert!(!output_path.with_extension("dat.tmp").exists());
    }

    #[test]
    fn forward_loadblock_builder_resyncs_after_non_magic_garbage() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let blocks_dir = tempdir.path().join("blocks");
        fs::create_dir_all(&blocks_dir).expect("blocks dir");
        let output_path = tempdir.path().join("forward.dat");

        let (first_hash, first_record) = fake_blk_record(1);
        let (second_hash, second_record) = fake_blk_record(2);
        let bad_record = b"not-a-block-record".to_vec();
        fs::write(
            blocks_dir.join("blk00000.dat"),
            [
                first_record.as_slice(),
                bad_record.as_slice(),
                second_record.as_slice(),
            ]
            .concat(),
        )
        .expect("write corrupt blk");

        let bytes_written = write_forward_loadblock_file_from_source_blocks(
            blocks_dir,
            vec![first_hash, second_hash],
            output_path.clone(),
            DOGECOIN_TESTNET_BLOCK_MAGIC,
        )
        .expect("invalid record should be skipped by resync");

        let expected = [first_record.as_slice(), second_record.as_slice()].concat();
        assert_eq!(bytes_written, expected.len() as u64);
        assert_eq!(fs::read(output_path).expect("read output"), expected);
    }

    #[test]
    fn forward_loadblock_builder_preserves_requested_order_when_files_scan_in_reverse() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let blocks_dir = tempdir.path().join("blocks");
        fs::create_dir_all(&blocks_dir).expect("blocks dir");
        let output_path = tempdir.path().join("forward.dat");

        let records: Vec<(String, Vec<u8>)> = (0..4).map(fake_blk_record).collect();
        fs::write(
            blocks_dir.join("blk00000.dat"),
            [records[2].1.as_slice(), records[3].1.as_slice()].concat(),
        )
        .expect("write lower blk");
        fs::write(
            blocks_dir.join("blk00001.dat"),
            [records[0].1.as_slice(), records[1].1.as_slice()].concat(),
        )
        .expect("write higher blk");

        let hashes = records
            .iter()
            .map(|(hash, _)| hash.clone())
            .collect::<Vec<_>>();
        let bytes_written = write_forward_loadblock_file_from_source_blocks(
            blocks_dir,
            hashes,
            output_path.clone(),
            DOGECOIN_TESTNET_BLOCK_MAGIC,
        )
        .expect("range file should build");

        let expected = records
            .iter()
            .flat_map(|(_, record)| record.clone())
            .collect::<Vec<_>>();
        assert_eq!(bytes_written, expected.len() as u64);
        assert_eq!(fs::read(output_path).expect("read output"), expected);
    }

    #[test]
    fn forward_loadblock_builder_writes_duplicate_hash_once() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let blocks_dir = tempdir.path().join("blocks");
        fs::create_dir_all(&blocks_dir).expect("blocks dir");
        let output_path = tempdir.path().join("forward.dat");

        let (hash, record) = fake_blk_record(1);
        fs::write(blocks_dir.join("blk00000.dat"), record.clone()).expect("write blk0");
        fs::write(blocks_dir.join("blk00001.dat"), record.clone()).expect("write blk1");

        let bytes_written = write_forward_loadblock_file_from_source_blocks(
            blocks_dir,
            vec![hash],
            output_path.clone(),
            DOGECOIN_TESTNET_BLOCK_MAGIC,
        )
        .expect("range file should build");

        assert_eq!(bytes_written, record.len() as u64);
        assert_eq!(fs::read(output_path).expect("read output"), record);
    }
}
