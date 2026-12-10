//! Advancing a prepared volume from its base height to the requested height, and verifying it.

use std::io;
use std::path::Path as FsPath;
use std::time::{Duration, Instant};

use serde_json::json;
use tokio::io::AsyncReadExt;
use tracing::{info, warn};

use crate::config::Config;
use crate::dogecoind::ForkFeatures;
use crate::forward_import::{block_magic_for_network, build_forward_loadblock_file};
use crate::instance::ShadowInstance;
use crate::prepared_volume::provisioner::prepared_forward_delta_error;
use crate::rpc::{call_rpc, call_rpc_with_timeout, json_rpc_call, query_testnet_rpc};
use crate::source::flush_source_before_copy_if_enabled;

pub(crate) async fn advance_prepared_instance_to_requested_height(
    config: &Config,
    instance: &ShadowInstance,
    current_height: u64,
    requested_height: u64,
    load_timeout: Duration,
    features: ForkFeatures,
) -> Result<u64, (String, &'static str)> {
    if current_height < requested_height {
        flush_source_before_copy_if_enabled(config, features, instance.id, Instant::now()).await;
    }
    advance_prepared_instance_to_requested_height_loadblock(
        config,
        instance,
        current_height,
        requested_height,
        load_timeout,
    )
    .await
}

async fn read_exact_or_eof(file: &mut tokio::fs::File, buf: &mut [u8]) -> io::Result<bool> {
    let mut filled = 0usize;
    while filled < buf.len() {
        let bytes_read = file.read(&mut buf[filled..]).await?;
        if bytes_read == 0 {
            if filled == 0 {
                return Ok(false);
            }
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "partial record",
            ));
        }
        filled += bytes_read;
    }
    Ok(true)
}

async fn submit_forward_loadblock_file_to_instance(
    config: &Config,
    instance: &ShadowInstance,
    local_path: &FsPath,
    request_timeout: Duration,
) -> Result<usize, (String, &'static str)> {
    let mut file = tokio::fs::File::open(local_path).await.map_err(|e| {
        (
            format!(
                "Failed to open forward loadblock file {}: {}",
                local_path.display(),
                e
            ),
            "BOOTSTRAP_FAILED",
        )
    })?;
    let magic = block_magic_for_network(&config.source.network)?;
    let per_block_timeout = request_timeout.min(Duration::from_secs(600));
    let client = reqwest::Client::builder()
        .timeout(per_block_timeout)
        .pool_idle_timeout(Duration::from_secs(60))
        .pool_max_idle_per_host(0)
        .build()
        .map_err(|e| {
            (
                format!(
                    "Failed to create prepared forward submitblock HTTP client: {}",
                    e
                ),
                "BOOTSTRAP_FAILED",
            )
        })?;
    let mut offset = 0u64;
    let mut submitted = 0usize;

    loop {
        let mut prefix = [0_u8; 8];
        let has_record = read_exact_or_eof(&mut file, &mut prefix)
            .await
            .map_err(|e| {
                (
                    format!(
                        "Forward loadblock file {} is truncated at byte {}: {}",
                        local_path.display(),
                        offset,
                        e
                    ),
                    "BOOTSTRAP_FAILED",
                )
            })?;
        if !has_record {
            break;
        }

        if prefix[0..4] != magic {
            return Err((
                format!(
                    "Forward loadblock file {} has unexpected network magic at byte {}",
                    local_path.display(),
                    offset
                ),
                "BOOTSTRAP_FAILED",
            ));
        }
        let block_len = u32::from_le_bytes([prefix[4], prefix[5], prefix[6], prefix[7]]) as usize;
        if !(80..=128 * 1024 * 1024).contains(&block_len) {
            return Err((
                format!(
                    "Forward loadblock file {} has invalid block record size {} at byte {}",
                    local_path.display(),
                    block_len,
                    offset
                ),
                "BOOTSTRAP_FAILED",
            ));
        }
        offset += 8;

        let mut block = vec![0_u8; block_len];
        let has_block = read_exact_or_eof(&mut file, &mut block)
            .await
            .map_err(|e| {
                (
                    format!(
                        "Forward loadblock file {} block record {} is truncated: {}",
                        local_path.display(),
                        submitted + 1,
                        e
                    ),
                    "BOOTSTRAP_FAILED",
                )
            })?;
        if !has_block {
            return Err((
                format!(
                    "Forward loadblock file {} block record {} is truncated",
                    local_path.display(),
                    submitted + 1
                ),
                "BOOTSTRAP_FAILED",
            ));
        }
        offset += block_len as u64;

        let block_hex = hex::encode(&block);
        #[cfg(test)]
        let submit_result = if instance
            .rpc_host
            .as_deref()
            .is_some_and(|host| !matches!(host, "127.0.0.1" | "localhost" | "::1"))
        {
            let cli_result = call_rpc_with_timeout(
                config,
                instance,
                "submitblock",
                &[block_hex.as_str()],
                per_block_timeout,
            )
            .await
            .map_err(|cli_error| {
                (
                    format!(
                        "Prepared forward submitblock test CLI fallback failed for record {} from {}: {}",
                        submitted + 1,
                        local_path.display(),
                        cli_error
                    ),
                    "BOOTSTRAP_FAILED",
                )
            })?;
            serde_json::Value::String(cli_result)
        } else {
            json_rpc_call(&client, instance, "submitblock", &[json!(block_hex)])
                .await
                .map_err(|e| {
                    (
                        format!(
                            "Prepared forward submitblock failed for record {} from {}: {}",
                            submitted + 1,
                            local_path.display(),
                            e
                        ),
                        "BOOTSTRAP_FAILED",
                    )
                })?
        };
        #[cfg(not(test))]
        let submit_result = json_rpc_call(&client, instance, "submitblock", &[json!(block_hex)])
            .await
            .map_err(|e| {
                (
                    format!(
                        "Prepared forward submitblock failed for record {} from {}: {}",
                        submitted + 1,
                        local_path.display(),
                        e
                    ),
                    "BOOTSTRAP_FAILED",
                )
            })?;
        let submit_result = match submit_result {
            serde_json::Value::Null => String::new(),
            serde_json::Value::String(value) => value,
            other => other.to_string(),
        };
        let submit_result = submit_result.trim();
        if !submit_result.is_empty() && !submit_result.starts_with("duplicate") {
            return Err((
                format!(
                    "Prepared forward submitblock rejected record {} from {}: {}",
                    submitted + 1,
                    local_path.display(),
                    submit_result
                ),
                "BOOTSTRAP_FAILED",
            ));
        }
        submitted += 1;
        if submitted == 1 || submitted.rem_euclid(1000) == 0 {
            info!(
                "Prepared-volume forward submitblock fallback progress: instance={} submitted={} file={}",
                instance.id,
                submitted,
                local_path.display()
            );
        }
    }

    Ok(submitted)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PreparedHashVerificationErrorKind {
    ShadowRpc,
    SourceRpc,
    Mismatch,
}

#[derive(Debug)]
pub(crate) struct PreparedHashVerificationError {
    pub(crate) message: String,
    pub(crate) code: &'static str,
    pub(crate) kind: PreparedHashVerificationErrorKind,
}

impl PreparedHashVerificationError {
    fn new(message: String, code: &'static str, kind: PreparedHashVerificationErrorKind) -> Self {
        Self {
            message,
            code,
            kind,
        }
    }

    fn into_tuple(self) -> (String, &'static str) {
        (self.message, self.code)
    }
}

pub(crate) async fn verify_prepared_shadow_hash_matches_source_detail(
    config: &Config,
    instance: &ShadowInstance,
    height: u64,
    context: &str,
) -> Result<(), PreparedHashVerificationError> {
    let height_str = height.to_string();
    let shadow_hash = call_rpc(config, instance, "getblockhash", &[&height_str])
        .await
        .map_err(|e| {
            PreparedHashVerificationError::new(
                format!(
                    "Failed to get prepared shadow block hash at height {} for {}: {}",
                    height, context, e
                ),
                "BOOTSTRAP_FAILED",
                PreparedHashVerificationErrorKind::ShadowRpc,
            )
        })?;
    let source_hash = query_testnet_rpc(config, "getblockhash", &[&height_str])
        .await
        .map_err(|e| {
            PreparedHashVerificationError::new(
                format!(
                    "Source node error getting block hash at height {} for {}: {}",
                    height, context, e
                ),
                "BOOTSTRAP_FAILED",
                PreparedHashVerificationErrorKind::SourceRpc,
            )
        })?;
    if shadow_hash.trim() != source_hash.trim() {
        return Err(PreparedHashVerificationError::new(
            format!(
                "Prepared-volume {} hash mismatch at height {}: shadow={} source={}",
                context,
                height,
                shadow_hash.trim(),
                source_hash.trim()
            ),
            "BOOTSTRAP_FAILED",
            PreparedHashVerificationErrorKind::Mismatch,
        ));
    }
    Ok(())
}

pub(crate) async fn verify_prepared_shadow_hash_matches_source(
    config: &Config,
    instance: &ShadowInstance,
    height: u64,
    context: &str,
) -> Result<(), (String, &'static str)> {
    verify_prepared_shadow_hash_matches_source_detail(config, instance, height, context)
        .await
        .map_err(PreparedHashVerificationError::into_tuple)
}

async fn prepared_blockchaininfo_state(
    config: &Config,
    instance: &ShadowInstance,
    context: &str,
) -> Result<(u64, bool), (String, &'static str)> {
    let info = call_rpc(config, instance, "getblockchaininfo", &[])
        .await
        .map_err(|e| {
            (
                format!(
                    "Failed to get prepared getblockchaininfo for {}: {}",
                    context, e
                ),
                "BOOTSTRAP_FAILED",
            )
        })?;
    let value = serde_json::from_str::<serde_json::Value>(&info).map_err(|e| {
        (
            format!(
                "Failed to parse prepared getblockchaininfo for {}: {}",
                context, e
            ),
            "BOOTSTRAP_FAILED",
        )
    })?;
    let blocks = value
        .get("blocks")
        .and_then(|blocks| blocks.as_u64())
        .ok_or_else(|| {
            (
                format!(
                    "Prepared getblockchaininfo for {} did not contain numeric blocks: {}",
                    context,
                    info.trim()
                ),
                "BOOTSTRAP_FAILED",
            )
        })?;
    let initial_block_download = value
        .get("initialblockdownload")
        .and_then(|ibd| ibd.as_bool())
        .unwrap_or(false);
    Ok((blocks, initial_block_download))
}

pub(crate) async fn verify_prepared_blockchaininfo_height(
    config: &Config,
    instance: &ShadowInstance,
    expected_height: u64,
    context: &str,
    timeout: Duration,
) -> Result<(), (String, &'static str)> {
    let start = Instant::now();
    let mut delay = Duration::from_millis(200);

    loop {
        let (blocks, initial_block_download) =
            match prepared_blockchaininfo_state(config, instance, context).await {
                Ok(state) => state,
                Err((message, code)) => {
                    if start.elapsed() >= timeout {
                        return Err((message, code));
                    }
                    tokio::time::sleep(delay).await;
                    delay = std::cmp::min(delay * 2, Duration::from_secs(2));
                    continue;
                }
            };
        if blocks == expected_height && !initial_block_download {
            return Ok(());
        }

        if blocks > expected_height || (blocks != expected_height && !initial_block_download) {
            return Err((
                format!(
                    "Prepared getblockchaininfo.blocks for {} is {}, expected {}",
                    context, blocks, expected_height
                ),
                "BOOTSTRAP_FAILED",
            ));
        }

        let wait_reason = if initial_block_download {
            format!(
                "Prepared getblockchaininfo for {} still reports initialblockdownload=true at height {}, expected {}",
                context, blocks, expected_height
            )
        } else {
            format!(
                "Prepared getblockchaininfo.blocks for {} is {}, expected {}",
                context, blocks, expected_height
            )
        };

        if start.elapsed() >= timeout {
            return Err((wait_reason, "BOOTSTRAP_FAILED"));
        }
        tokio::time::sleep(delay).await;
        delay = std::cmp::min(delay * 2, Duration::from_secs(2));
    }
}

async fn wait_for_prepared_block_data(
    config: &Config,
    instance: &ShadowInstance,
    height: u64,
    context: &str,
    timeout: Duration,
) -> Result<String, (String, &'static str)> {
    let start = Instant::now();
    let mut delay = Duration::from_millis(500);
    let height_arg = height.to_string();

    loop {
        let wait_reason = match call_rpc_with_timeout(
            config,
            instance,
            "getblockhash",
            &[height_arg.as_str()],
            Duration::from_secs(10),
        )
        .await
        {
            Ok(hash) => {
                let hash = hash.trim().to_string();
                match call_rpc_with_timeout(
                    config,
                    instance,
                    "getblock",
                    &[hash.as_str(), "false"],
                    Duration::from_secs(10),
                )
                .await
                {
                    Ok(block_hex) if !block_hex.trim().is_empty() => return Ok(hash),
                    Ok(_) => format!(
                        "Prepared getblock returned empty data for {} at height {}",
                        context, height
                    ),
                    Err(e) => format!(
                        "Prepared block {} for {} is not loaded yet: {}",
                        hash, context, e
                    ),
                }
            }
            Err(e) => format!(
                "Prepared getblockhash for {} at height {} is not available yet: {}",
                context, height, e
            ),
        };

        if start.elapsed() >= timeout {
            return Err((wait_reason, "RPC_TIMEOUT"));
        }
        tokio::time::sleep(delay).await;
        delay = std::cmp::min(delay * 2, Duration::from_secs(2));
    }
}

pub(crate) async fn activate_prepared_startup_loadblock_import(
    config: &Config,
    instance: &ShadowInstance,
    requested_height: u64,
    timeout: Duration,
) -> Result<(), (String, &'static str)> {
    let start = Instant::now();
    let target_hash = wait_for_prepared_block_data(
        config,
        instance,
        requested_height,
        "prepared-volume startup forward loadblock",
        timeout,
    )
    .await?;

    let remaining = timeout
        .checked_sub(start.elapsed())
        .filter(|duration| !duration.is_zero())
        .unwrap_or_else(|| Duration::from_secs(1));
    info!(
        "Activating prepared-volume startup loadblock import: instance={} requested_height={} target_hash={} timeout_s={}",
        instance.id,
        requested_height,
        target_hash,
        remaining.as_secs()
    );
    call_rpc_with_timeout(
        config,
        instance,
        "preciousblock",
        &[target_hash.as_str()],
        remaining,
    )
    .await
    .map_err(|e| {
        (
            format!(
                "Failed to activate prepared startup loadblock target {} at height {}: {}",
                target_hash, requested_height, e
            ),
            "BOOTSTRAP_FAILED",
        )
    })?;

    let remaining = timeout
        .checked_sub(start.elapsed())
        .filter(|duration| !duration.is_zero())
        .unwrap_or_else(|| Duration::from_secs(1));
    verify_prepared_blockchaininfo_height(
        config,
        instance,
        requested_height,
        "prepared-volume startup forward loadblock activation",
        remaining,
    )
    .await?;
    verify_prepared_shadow_hash_matches_source(
        config,
        instance,
        requested_height,
        "startup forward loadblock activation tip",
    )
    .await
}

/// Directory under the data root for forward loadblock files; emptied at startup.
pub(crate) const FORWARD_SCRATCH_DIR: &str = ".forward-scratch";

fn forward_scratch_path(
    config: &Config,
    instance: &ShadowInstance,
    from: u64,
    to: u64,
) -> io::Result<std::path::PathBuf> {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let dir = config.instance.data_root.join(FORWARD_SCRATCH_DIR);
    std::fs::create_dir_all(&dir)?;
    Ok(dir.join(format!(
        "{}-forward-{}-{}-{}.dat",
        instance.id,
        from,
        to,
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    )))
}

async fn advance_prepared_instance_to_requested_height_loadblock(
    config: &Config,
    instance: &ShadowInstance,
    current_height: u64,
    requested_height: u64,
    load_timeout: Duration,
) -> Result<u64, (String, &'static str)> {
    if current_height >= requested_height {
        return Ok(current_height);
    }

    let source_height_str = query_testnet_rpc(config, "getblockcount", &[])
        .await
        .map_err(|e| {
            (
                format!(
                    "Source node unreachable while advancing prepared fork: {}",
                    e
                ),
                "BOOTSTRAP_FAILED",
            )
        })?;
    let source_height = source_height_str.trim().parse::<u64>().map_err(|e| {
        (
            format!(
                "Failed to parse source RPC height '{}': {}",
                source_height_str.trim(),
                e
            ),
            "BOOTSTRAP_FAILED",
        )
    })?;
    if source_height < current_height {
        return Err((
            format!(
                "Source height {} is behind prepared shadow height {}",
                source_height, current_height
            ),
            "BOOTSTRAP_FAILED",
        ));
    }
    if source_height < requested_height {
        return Err((
            format!(
                "Requested fork_height {} is ahead of source RPC height {}. Retry with a height <= {}.",
                requested_height, source_height, source_height
            ),
            "FORK_HEIGHT_AHEAD_OF_SOURCE",
        ));
    }
    if let Some((code, error)) = prepared_forward_delta_error(
        requested_height,
        current_height,
        config.prepared_volume.max_forward_blocks,
        Some(source_height),
    ) {
        return Err((error, code));
    }

    let current_height_str = current_height.to_string();
    let shadow_hash = call_rpc(config, instance, "getblockhash", &[&current_height_str])
        .await
        .map_err(|e| {
            (
                format!(
                    "Failed to get prepared shadow block hash at height {}: {}",
                    current_height, e
                ),
                "BOOTSTRAP_FAILED",
            )
        })?;
    let source_hash = query_testnet_rpc(config, "getblockhash", &[&current_height_str])
        .await
        .map_err(|e| {
            (
                format!(
                    "Source node error getting block hash at height {}: {}",
                    current_height, e
                ),
                "BOOTSTRAP_FAILED",
            )
        })?;
    if shadow_hash.trim() != source_hash.trim() {
        return Err((
            format!(
                "Prepared shadow chain diverged from source at height {}: shadow={} source={}",
                current_height,
                shadow_hash.trim(),
                source_hash.trim()
            ),
            "BOOTSTRAP_FAILED",
        ));
    }

    let advance_start = Instant::now();
    let total_blocks = requested_height - current_height;
    // Built outside the instance datadir: if the task that builds it is
    // aborted (DELETE during a forward resume), the blocking scan may still
    // finish writing, and it must never write into (or recreate) a datadir
    // that is being removed.
    let local_forward_path =
        forward_scratch_path(config, instance, current_height + 1, requested_height).map_err(
            |e| {
                (
                    format!("Failed to prepare forward scratch directory: {}", e),
                    "BOOTSTRAP_FAILED",
                )
            },
        )?;
    info!(
        "Prepared-volume forward loadblock import started: instance={} current_height={} requested_height={} blocks={}",
        instance.id,
        current_height,
        requested_height,
        total_blocks
    );

    let build_start = Instant::now();
    let bytes = build_forward_loadblock_file(
        config,
        current_height + 1,
        requested_height,
        local_forward_path.clone(),
        load_timeout,
    )
    .await?;
    info!(
        "Prepared-volume forward loadblock file built: instance={} path={} bytes={} elapsed_s={:.1}",
        instance.id,
        local_forward_path.display(),
        bytes,
        build_start.elapsed().as_secs_f64()
    );

    let submit_timeout = load_timeout
        .checked_sub(advance_start.elapsed())
        .filter(|remaining| !remaining.is_zero());
    let import_result = if let Some(submit_timeout) = submit_timeout {
        match tokio::time::timeout(submit_timeout, async {
            let submitted = submit_forward_loadblock_file_to_instance(
                config,
                instance,
                &local_forward_path,
                submit_timeout,
            )
            .await?;
            info!(
                "Prepared-volume forward submitblock fallback complete: instance={} submitted_blocks={} elapsed_s={:.1}",
                instance.id,
                submitted,
                advance_start.elapsed().as_secs_f64()
            );

            let new_height_str = call_rpc(config, instance, "getblockcount", &[])
                .await
                .map_err(|e| {
                    (
                        format!(
                            "Failed to get prepared block count after forward loadblock import: {}",
                            e
                        ),
                        "BOOTSTRAP_FAILED",
                    )
                })?;
            let new_height = new_height_str.trim().parse::<u64>().map_err(|e| {
                (
                    format!(
                        "Failed to parse prepared forward-import height '{}': {}",
                        new_height_str.trim(),
                        e
                    ),
                    "BOOTSTRAP_FAILED",
                )
            })?;
            if new_height != requested_height {
                return Err((
                    format!(
                        "Prepared-volume forward loadblock import ended at height {}, expected requested fork_height {}",
                        new_height, requested_height
                    ),
                    "BOOTSTRAP_FAILED",
                ));
            }

            verify_prepared_shadow_hash_matches_source(
                config,
                instance,
                requested_height,
                "forward import tip",
            )
            .await?;
            Ok(new_height)
        })
        .await
        {
            Ok(result) => result,
            Err(_) => Err((
                format!(
                    "Prepared-volume forward submitblock import timed out after {:?}",
                    submit_timeout
                ),
                "RPC_TIMEOUT",
            )),
        }
    } else {
        Err((
            format!(
                "Prepared-volume forward submitblock import had no remaining timeout budget from {:?}",
                load_timeout
            ),
            "RPC_TIMEOUT",
        ))
    };
    match tokio::fs::remove_file(&local_forward_path).await {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => warn!(
            "Failed to remove local forward loadblock file {}: {}",
            local_forward_path.display(),
            e
        ),
    }
    let new_height = import_result?;

    info!(
        "Prepared-volume forward loadblock import complete: instance={} height {} -> {} elapsed_s={:.1}",
        instance.id,
        current_height,
        new_height,
        advance_start.elapsed().as_secs_f64()
    );
    Ok(new_height)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, SystemTime};

    use axum::Router;
    use serde_json::json;
    use uuid::Uuid;

    use crate::instance::InstanceStatus;
    use crate::test_support::{
        fake_blk_record, recovered_prepared_instance, test_config, test_instance,
        write_fake_loadblock_cli,
    };

    async fn spawn_fake_submitblock_server(
        submitted: Arc<AtomicUsize>,
    ) -> (u16, tokio::task::JoinHandle<()>) {
        async fn handler(
            axum::extract::State(submitted): axum::extract::State<Arc<AtomicUsize>>,
            body: axum::body::Bytes,
        ) -> axum::Json<serde_json::Value> {
            let request: serde_json::Value = serde_json::from_slice(&body).expect("JSON-RPC body");
            assert_eq!(
                request.get("method").and_then(|value| value.as_str()),
                Some("submitblock")
            );
            assert!(
                request
                    .get("params")
                    .and_then(|params| params.get(0))
                    .and_then(|value| value.as_str())
                    .is_some_and(|block_hex| !block_hex.is_empty()),
                "submitblock must receive block hex in JSON params"
            );
            submitted.fetch_add(1, Ordering::SeqCst);
            axum::Json(json!({
                "jsonrpc": "1.0",
                "id": request.get("id").cloned().unwrap_or(json!("proxy")),
                "result": null,
                "error": null,
            }))
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fake submitblock RPC");
        let port = listener.local_addr().expect("local addr").port();
        let app = Router::new()
            .route("/", axum::routing::post(handler))
            .with_state(submitted);
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (port, handle)
    }

    #[tokio::test]
    async fn forward_loadblock_submit_fallback_streams_records_over_http() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let forward_path = tempdir.path().join("forward.dat");
        let (_, first_record) = fake_blk_record(1);
        let (_, second_record) = fake_blk_record(2);
        fs::write(
            &forward_path,
            [first_record.as_slice(), second_record.as_slice()].concat(),
        )
        .expect("write forward file");

        let submitted = Arc::new(AtomicUsize::new(0));
        let (rpc_port, submit_server) = spawn_fake_submitblock_server(submitted.clone()).await;
        let config = test_config(tempdir.path().join("instances"));
        let mut instance = test_instance(
            Uuid::new_v4(),
            "http-submit",
            tempdir.path().join("shadow"),
            SystemTime::now(),
        );
        instance.rpc_host = Some("127.0.0.1".to_string());
        instance.rpc_port = rpc_port;

        let count = submit_forward_loadblock_file_to_instance(
            &config,
            &instance,
            &forward_path,
            Duration::from_secs(30),
        )
        .await
        .expect("submit forward file");
        submit_server.abort();

        assert_eq!(count, 2);
        assert_eq!(submitted.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn prepared_forward_import_rejects_request_ahead_of_source() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");

        let fake_cli = tempdir.path().join("dogecoin-cli");
        let remote_dir = tempdir.path().join("remote");
        fs::create_dir_all(&remote_dir).expect("remote dir");
        write_fake_loadblock_cli(&fake_cli, &state_dir, 202, &remote_dir, 203, None);

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance.dogecoin_cli_path = fake_cli;
        config.prepared_volume.max_forward_blocks = 10;
        let instance = test_instance(
            Uuid::new_v4(),
            "source-ahead",
            tempdir.path().join("shadow"),
            SystemTime::now(),
        );

        let (message, code) = advance_prepared_instance_to_requested_height_loadblock(
            &config,
            &instance,
            200,
            203,
            Duration::from_secs(30),
        )
        .await
        .expect_err("requested height above source should fail");

        assert_eq!(code, "FORK_HEIGHT_AHEAD_OF_SOURCE");
        assert!(message.contains("Requested fork_height 203 is ahead of source RPC height 202"));
    }

    #[tokio::test]
    async fn prepared_forward_import_rejects_source_behind_prepared_height() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");

        let fake_cli = tempdir.path().join("dogecoin-cli");
        let remote_dir = tempdir.path().join("remote");
        fs::create_dir_all(&remote_dir).expect("remote dir");
        write_fake_loadblock_cli(&fake_cli, &state_dir, 199, &remote_dir, 203, None);

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance.dogecoin_cli_path = fake_cli;
        config.prepared_volume.max_forward_blocks = 10;
        let instance = test_instance(
            Uuid::new_v4(),
            "source-behind",
            tempdir.path().join("shadow"),
            SystemTime::now(),
        );

        let (message, code) = advance_prepared_instance_to_requested_height_loadblock(
            &config,
            &instance,
            200,
            203,
            Duration::from_secs(30),
        )
        .await
        .expect_err("source height behind prepared height should fail");

        assert_eq!(code, "BOOTSTRAP_FAILED");
        assert!(message.contains("Source height 199 is behind prepared shadow height 200"));
    }

    #[tokio::test]
    async fn prepared_forward_import_rejects_diverged_base_hash() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");

        let fake_cli = tempdir.path().join("dogecoin-cli");
        let remote_dir = tempdir.path().join("remote");
        fs::create_dir_all(&remote_dir).expect("remote dir");
        write_fake_loadblock_cli(&fake_cli, &state_dir, 203, &remote_dir, 203, Some(200));

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance.dogecoin_cli_path = fake_cli;
        config.prepared_volume.max_forward_blocks = 10;
        let instance = test_instance(
            Uuid::new_v4(),
            "diverged-base",
            tempdir.path().join("shadow"),
            SystemTime::now(),
        );

        let (message, code) = advance_prepared_instance_to_requested_height_loadblock(
            &config,
            &instance,
            200,
            203,
            Duration::from_secs(30),
        )
        .await
        .expect_err("diverged base hash should fail");

        assert_eq!(code, "BOOTSTRAP_FAILED");
        assert!(message.contains("Prepared shadow chain diverged from source at height 200"));
    }

    #[tokio::test]
    async fn prepared_blockchaininfo_height_waits_for_ibd_to_finish() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let state_dir = tempdir.path().join("state");
        fs::create_dir_all(&state_dir).expect("state dir");
        fs::write(state_dir.join("shadow-height"), "200").expect("height");
        fs::write(state_dir.join("blockchaininfo-ibd-countdown"), "2").expect("ibd countdown");

        let fake_cli = tempdir.path().join("dogecoin-cli");
        let remote_dir = tempdir.path().join("remote");
        fs::create_dir_all(&remote_dir).expect("remote dir");
        write_fake_loadblock_cli(&fake_cli, &state_dir, 205, &remote_dir, 200, None);
        let mut config = test_config(tempdir.path().join("instances"));
        config.instance.dogecoin_cli_path = fake_cli;

        let instance = recovered_prepared_instance(
            Uuid::new_v4(),
            "ibd-poll",
            tempdir.path().join("ibd-poll"),
            200,
            200,
            InstanceStatus::Starting,
        );

        verify_prepared_blockchaininfo_height(
            &config,
            &instance,
            200,
            "ibd poll test",
            Duration::from_secs(5),
        )
        .await
        .expect("IBD polling should wait until the node reports ready");
        assert_eq!(
            fs::read_to_string(state_dir.join("blockchaininfo-ibd-countdown"))
                .expect("countdown")
                .trim(),
            "0"
        );
    }
}
