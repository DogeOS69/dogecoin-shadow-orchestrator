//! The source node: height marker, fork-height resolution and flush-before-copy.

use std::fs;
use std::path::{Path as FsPath, PathBuf};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use tracing::{info, warn};
use uuid::Uuid;

use crate::config::Config;
use crate::dogecoind::ForkFeatures;
use crate::rpc::query_testnet_rpc_with_timeout;

fn parse_height_marker(contents: &str) -> anyhow::Result<u64> {
    let trimmed = contents.trim();
    if trimmed.is_empty() {
        anyhow::bail!("height marker is empty");
    }

    if let Ok(height) = trimmed.parse::<u64>() {
        return Ok(height);
    }

    let value: serde_json::Value = serde_json::from_str(trimmed)?;
    value
        .get("height")
        .and_then(|height| height.as_u64())
        .ok_or_else(|| anyhow::anyhow!("height marker must be an integer or JSON with height"))
}

pub(crate) fn read_source_height_marker(config: &Config) -> anyhow::Result<Option<u64>> {
    let Some(path) = &config.source.source_height_marker else {
        return Ok(None);
    };

    if !path.exists() {
        return Ok(None);
    }

    let contents = fs::read_to_string(path)?;
    parse_height_marker(&contents).map(Some)
}

fn source_height_marker_write_lock() -> &'static Mutex<()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
}

pub(crate) fn write_source_height_marker(config: &Config, height: u64) -> anyhow::Result<()> {
    let Some(path) = &config.source.source_height_marker else {
        return Ok(());
    };

    let _guard = source_height_marker_write_lock()
        .lock()
        .expect("source height marker lock poisoned");

    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }

    match read_source_height_marker(config) {
        Ok(Some(current_height)) if current_height >= height => return Ok(()),
        Ok(_) => {}
        Err(e) => warn!(
            "Failed to read existing source height marker before write; continuing with update to {}: {}",
            height, e
        ),
    }

    let tmp_path = path.with_extension(format!("tmp.{}.{}", std::process::id(), Uuid::new_v4()));
    fs::write(&tmp_path, format!("{}\n", height))?;
    fs::rename(&tmp_path, path)?;
    Ok(())
}

pub(crate) fn requested_fork_height_error(
    fork_height: u64,
    marker_height: Option<u64>,
    source_height: Option<u64>,
) -> Option<(&'static str, String)> {
    if let Some(source_height) = source_height {
        if fork_height > source_height {
            return Some((
                "FORK_HEIGHT_AHEAD_OF_SOURCE",
                format!(
                    "Requested fork_height {} is ahead of source RPC height {}. Retry with a height <= {}.",
                    fork_height, source_height, source_height
                ),
            ));
        }
        return None;
    }

    if let Some(marker_height) = marker_height {
        if fork_height > marker_height {
            return Some((
                "FORK_HEIGHT_AHEAD_OF_SOURCE_MARKER",
                format!(
                    "Requested fork_height {} is ahead of source height marker {}. Retry with a height <= {} or refresh the frozen source marker.",
                    fork_height, marker_height, marker_height
                ),
            ));
        }
    }

    None
}

pub(crate) fn normalized_requested_fork_height(fork_height: Option<u64>) -> Option<u64> {
    fork_height.filter(|height| *height > 0)
}

/// The source node's base datadir (`-datadir`): the chain data itself for main,
/// its parent for test (`testnet3`) and regtest (`regtest`).
pub(crate) fn source_base_datadir(source_datadir: &FsPath, network: &str) -> Option<PathBuf> {
    match network {
        "main" => Some(source_datadir.to_path_buf()),
        "test" | "regtest" => source_datadir.parent().map(FsPath::to_path_buf),
        _ => None,
    }
}

pub(crate) async fn flush_source_before_copy_if_enabled(
    config: &Config,
    features: ForkFeatures,
    instance_id: Uuid,
    setup_start: Instant,
) -> Option<u64> {
    if !config.source.source_flush_before_copy || !features.source_flush {
        return None;
    }

    let flush_start = Instant::now();
    let timeout = Duration::from_secs(config.source.source_flush_timeout_secs);
    info!(
        "Source flush before copy started: instance={} method=gettxoutsetinfo timeout_s={}",
        instance_id, config.source.source_flush_timeout_secs
    );

    match query_testnet_rpc_with_timeout(config, "gettxoutsetinfo", &[], timeout).await {
        Ok(output) => match serde_json::from_str::<serde_json::Value>(&output)
            .ok()
            .and_then(|value| value.get("height").and_then(|height| height.as_u64()))
        {
            Some(height) if height > 0 => {
                info!(
                    "Source flush before copy complete: instance={} height={} elapsed_s={:.1} total_s={:.1}",
                    instance_id,
                    height,
                    flush_start.elapsed().as_secs_f64(),
                    setup_start.elapsed().as_secs_f64()
                );
                if let Err(e) = write_source_height_marker(config, height) {
                    warn!(
                        "Failed to write source height marker after source flush at height {}: {}",
                        height, e
                    );
                }
                Some(height)
            }
            _ => {
                warn!(
                    "Source flush before copy returned without a usable height: instance={} elapsed_s={:.1} total_s={:.1}",
                    instance_id,
                    flush_start.elapsed().as_secs_f64(),
                    setup_start.elapsed().as_secs_f64()
                );
                None
            }
        },
        Err(e) => {
            warn!(
                "Source flush before copy failed; continuing with existing source datadir state: instance={} error={} elapsed_s={:.1} total_s={:.1}",
                instance_id,
                e,
                flush_start.elapsed().as_secs_f64(),
                setup_start.elapsed().as_secs_f64()
            );
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::PathBuf;

    use crate::api::rpc_proxy::RpcProxyPolicy;
    use crate::config::{
        default_bind_addr, default_gc_default_limit, default_gc_default_min_age_secs,
        default_instance_dbcache_mb, default_instance_maxmempool_mb, default_instance_rpc_threads,
        default_instance_rpc_workqueue, default_instance_startup_timeout_secs,
        default_max_concurrent_creates, default_max_instances, default_network, default_port_range,
        default_recovery_auto_cleanup_stale, default_source_flush_before_copy,
        default_source_flush_timeout_secs, default_stale_instance_warning_age_secs,
        default_use_reflinks, default_warm_pool_size, Config, InstanceBackend,
        PreparedVolumeConfig, RpcConfig,
    };

    #[test]
    fn parse_height_marker_accepts_plain_integer() {
        assert_eq!(parse_height_marker("12345\n").unwrap(), 12345);
    }

    #[test]
    fn parse_height_marker_accepts_json_height() {
        assert_eq!(parse_height_marker(r#"{"height":12345}"#).unwrap(), 12345);
    }

    #[test]
    fn requested_fork_height_prefers_live_source_over_stale_marker() {
        assert_eq!(requested_fork_height_error(150, Some(100), Some(200)), None);
    }

    #[test]
    fn requested_fork_height_uses_marker_when_source_unavailable() {
        let (code, message) =
            requested_fork_height_error(150, Some(100), None).expect("marker guard should reject");

        assert_eq!(code, "FORK_HEIGHT_AHEAD_OF_SOURCE_MARKER");
        assert!(message.contains("height marker 100"));
    }

    #[test]
    fn write_source_height_marker_is_monotonic() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let marker_path = tempdir.path().join("source-height.marker");
        let config = Config {
            rpc_client: crate::rpc::rpc_http_client(),
            server: crate::config::ServerConfig {
                bind_addr: default_bind_addr(),
                api_key: None,
                allow_unauthenticated: true,
                rpc_proxy: RpcProxyPolicy::default(),
                allow_query_api_key: true,
                cors_allowed_origins: Vec::new(),
            },
            source: crate::config::SourceConfig {
                testnet_rpc: RpcConfig {
                    host: "127.0.0.1".to_string(),
                    port: 44555,
                    user: "user".to_string(),
                    password: "pass".to_string(),
                },
                source_datadir: tempdir.path().join("source"),
                network: default_network(),
                source_height_marker: Some(marker_path.clone()),
                source_flush_before_copy: default_source_flush_before_copy(),
                source_flush_timeout_secs: default_source_flush_timeout_secs(),
            },
            instance: crate::config::InstanceConfig {
                dogecoind_path: PathBuf::from("/usr/local/bin/dogecoind"),
                dogecoin_cli_path: PathBuf::from("/usr/local/bin/dogecoin-cli"),
                data_root: tempdir.path().join("instances"),
                port_range: default_port_range(),
                max_instances: default_max_instances(),
                instance_backend: InstanceBackend::LocalCopy,
                max_concurrent_creates: default_max_concurrent_creates(),
                default_use_reflinks: default_use_reflinks(),
                instance_dbcache_mb: default_instance_dbcache_mb(),
                instance_maxmempool_mb: default_instance_maxmempool_mb(),
                instance_rpc_workqueue: default_instance_rpc_workqueue(),
                instance_rpc_threads: default_instance_rpc_threads(),
                shadowfork_scan_threads: None,
                instance_startup_timeout_secs: default_instance_startup_timeout_secs(),
            },
            maintenance: crate::config::MaintenanceConfig {
                warm_pool_size: default_warm_pool_size(),
                stale_instance_warning_age_secs: default_stale_instance_warning_age_secs(),
                gc_default_min_age_secs: default_gc_default_min_age_secs(),
                gc_default_limit: default_gc_default_limit(),
                recovery_auto_cleanup_stale: default_recovery_auto_cleanup_stale(),
            },
            prepared_volume: PreparedVolumeConfig::default(),
        };

        write_source_height_marker(&config, 200).expect("write 200");
        write_source_height_marker(&config, 100).expect("write 100");

        let marker = fs::read_to_string(marker_path).expect("read marker");
        assert_eq!(marker.trim(), "200");
    }

    #[test]
    fn normalized_requested_fork_height_treats_zero_as_auto_detect() {
        assert_eq!(normalized_requested_fork_height(Some(0)), None);
        assert_eq!(normalized_requested_fork_height(Some(42)), Some(42));
    }
}
