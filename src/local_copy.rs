//! The local-copy backend: copy or reflink the source datadir and run dogecoind as a child.

use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::PathBuf;
use std::time::{Duration, Instant};

use tracing::{error, info, warn};

use crate::config::Config;
use crate::dogecoind::{generate_config, spawn_dogecoind, ForkFeatures, ForkHeightMode};
use crate::instance::ShadowInstance;
use crate::process::run_blocking;
use crate::rpc::{call_rpc, call_rpc_with_timeout, wait_for_rpc};
use crate::snapshot::log_source_snapshot_status;
use crate::source::{flush_source_before_copy_if_enabled, write_source_height_marker};

/// Physically copy a file via userspace read/write. This intentionally avoids
/// CoW/reflink helpers for mutable LevelDB and chainstate files.
fn copy_file_physical(src: &std::path::Path, dst: &std::path::Path) -> io::Result<()> {
    if let Some(parent) = dst.parent() {
        fs::create_dir_all(parent)?;
    }

    let mut reader = File::open(src)?;
    let mut writer = File::create(dst)?;
    let mut buf = vec![0; 1024 * 1024];
    loop {
        let read = reader.read(&mut buf)?;
        if read == 0 {
            break;
        }
        writer.write_all(&buf[..read])?;
    }

    if let Ok(metadata) = fs::metadata(src) {
        let _ = fs::set_permissions(dst, metadata.permissions());
    }

    Ok(())
}

/// Recursively copy a directory tree using physical copies only.
fn copy_dir_physical(src: &std::path::Path, dst: &std::path::Path) -> io::Result<()> {
    fs::create_dir_all(dst)?;
    for entry in fs::read_dir(src)? {
        let entry = entry?;
        let dest_path = dst.join(entry.file_name());
        let file_type = entry.file_type()?;
        if file_type.is_dir() {
            copy_dir_physical(&entry.path(), &dest_path)?;
        } else if file_type.is_symlink() {
            let target = fs::read_link(entry.path())?;
            std::os::unix::fs::symlink(target, &dest_path)?;
        } else {
            copy_file_physical(&entry.path(), &dest_path)?;
        }
    }
    Ok(())
}

/// Test whether a file can be reflinked from the source filesystem into the
/// destination directory without modifying the source tree.
fn can_reflink_to_dir(src_file: &std::path::Path, dst_dir: &std::path::Path) -> bool {
    let test_dst = dst_dir.join(format!(".reflink_test_dst_{}", std::process::id()));
    let result = reflink_copy::reflink(src_file, &test_dst).is_ok();
    let _ = fs::remove_file(&test_dst);
    result
}

/// Sort key for `blkNNNNN.dat` / `revNNNNN.dat`: the file number, with any
/// non-numeric name after all numbered files.
pub(crate) fn block_file_sort_key(name: &str) -> (u64, String) {
    let number = name
        .get(3..)
        .and_then(|rest| rest.strip_suffix(".dat"))
        .and_then(|digits| digits.parse::<u64>().ok())
        .unwrap_or(u64::MAX);
    (number, name.to_string())
}

/// Bootstrap blocks/ using either reflinks or symlinks for immutable block data files.
///
/// We never reflink mutable data:
/// - `blocks/index/` is LevelDB and must be a physical copy.
/// - The latest blk/rev file may be appended to and must be a physical copy.
/// - Unknown files are physical copies.
/// - Older blk/rev files are immutable in practice and can be reflinked when
///   explicitly requested and supported; otherwise they are symlinked.
fn bootstrap_blocks(
    src: &std::path::Path,
    dst: &std::path::Path,
    use_reflinks: bool,
) -> io::Result<()> {
    fs::create_dir_all(dst)?;
    // Symlink targets must be absolute: a relative source path would resolve
    // against the destination directory.
    let src = &fs::canonicalize(src)?;

    let mut blk_files: Vec<String> = Vec::new();
    let mut rev_files: Vec<String> = Vec::new();

    for entry in fs::read_dir(src)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().to_string();
        if entry.file_type()?.is_dir() {
            // Subdirectories (blocks/index/) — LevelDB must be a physical copy.
            copy_dir_physical(&entry.path(), &dst.join(entry.file_name()))?;
        } else if name.starts_with("blk") && name.ends_with(".dat") {
            blk_files.push(name);
        } else if name.starts_with("rev") && name.ends_with(".dat") {
            rev_files.push(name);
        } else {
            // Any other file — copy it physically.
            copy_file_physical(&entry.path(), &dst.join(&name))?;
        }
    }

    // Numeric order: the newest (appendable) file must sort last even past
    // blk99999.dat.
    blk_files.sort_by_key(|name| block_file_sort_key(name));
    rev_files.sort_by_key(|name| block_file_sort_key(name));

    let reflink_blocks = if use_reflinks {
        let probe_file = blk_files.first().or_else(|| rev_files.first());
        match probe_file {
            Some(name) if can_reflink_to_dir(&src.join(name), dst) => {
                info!("Using reflinks for immutable blk/rev files");
                true
            }
            Some(_) => {
                warn!("Requested reflinks, but source-to-destination reflink probe failed; falling back to symlinks for immutable blk/rev files");
                false
            }
            None => false,
        }
    } else {
        false
    };

    // Symlink all blk/rev files EXCEPT the last one (which may be appended to).
    // Copy the last one so it's writable.
    for files in [&blk_files, &rev_files] {
        let last = files.last().map(|s| s.as_str());
        for name in files {
            let src_path = src.join(name);
            let dst_path = dst.join(name);
            if Some(name.as_str()) == last {
                copy_file_physical(&src_path, &dst_path)?;
            } else if reflink_blocks {
                reflink_copy::reflink(&src_path, &dst_path)?;
            } else {
                std::os::unix::fs::symlink(&src_path, &dst_path)?;
            }
        }
    }

    Ok(())
}

fn copy_optional_wallet_state(
    source_datadir: &std::path::Path,
    shadow_datadir: &std::path::Path,
) -> io::Result<bool> {
    let mut copied_any = false;

    for file_name in ["wallet.dat", "db.log"] {
        let src = source_datadir.join(file_name);
        if src.is_file() {
            copy_file_physical(&src, &shadow_datadir.join(file_name))?;
            copied_any = true;
        }
    }

    for dir_name in ["database", "wallets"] {
        let src = source_datadir.join(dir_name);
        let dst = shadow_datadir.join(dir_name);
        if src.is_dir() {
            if dst.exists() {
                fs::remove_dir_all(&dst)?;
            }
            copy_dir_physical(&src, &dst)?;
            copied_any = true;
        }
    }

    Ok(copied_any)
}

/// Set up a shadow fork instance: create datadir, copy bootstrap data, generate
/// config, spawn dogecoind, and wait for RPC.
/// Returns the bootstrap height on success, or (message, error_code) on failure.
pub(crate) async fn setup_instance(
    config: &Config,
    instance: &mut ShadowInstance,
    datadir: &PathBuf,
    use_reflinks: bool,
    fork_height_mode: ForkHeightMode,
    startup_timeout: Duration,
    features: ForkFeatures,
) -> Result<u64, (String, &'static str)> {
    let setup_start = Instant::now();
    info!(
        "Create setup started: instance={} fork_height={} fork_height_mode={:?} use_reflinks={} dbcache_mb={} maxmempool_mb={}",
        instance.id,
        instance.fork_height,
        fork_height_mode,
        use_reflinks,
        config.instance.instance_dbcache_mb,
        config.instance.instance_maxmempool_mb
    );

    let config_start = Instant::now();
    std::fs::create_dir_all(datadir)
        .map_err(|e| (format!("Failed to create datadir: {}", e), "INTERNAL_ERROR"))?;

    flush_source_before_copy_if_enabled(config, features, instance.id, setup_start).await;
    if fork_height_mode == ForkHeightMode::AutoDetect {
        // Source RPC and height markers are hints, not the tip of this copy.
        // Omit the height so dogecoind loads exactly the copied chain's tip.
        instance.fork_height = 0;
    }

    generate_config(instance, config, features).map_err(|e| {
        (
            format!("Failed to generate config: {}", e),
            "INTERNAL_ERROR",
        )
    })?;

    // Bootstrap: copy source chain data so the node starts with canonical blocks.
    // The shadowfork node looks for data under <datadir>/shadowfork/ because
    // CBaseShadowForkParams::strDataDir = "shadowfork".
    let shadow_datadir = datadir.join("shadowfork");
    std::fs::create_dir_all(&shadow_datadir).map_err(|e| {
        (
            format!("Failed to create shadow datadir: {}", e),
            "INTERNAL_ERROR",
        )
    })?;
    info!(
        "Create phase config prepared: instance={} elapsed_s={:.1} total_s={:.1}",
        instance.id,
        config_start.elapsed().as_secs_f64(),
        setup_start.elapsed().as_secs_f64()
    );

    let bootstrap_start = Instant::now();
    let source_blocks = config.source.source_datadir.join("blocks");
    if use_reflinks {
        info!(
            "Reflinks requested for immutable block bootstrap from {:?}",
            config.source.source_datadir
        );
    } else {
        info!(
            "Reflinks disabled; symlinking immutable block data files from {:?}",
            config.source.source_datadir
        );
    }
    let blocks_dst = shadow_datadir.join("blocks");
    run_blocking(move || bootstrap_blocks(&source_blocks, &blocks_dst, use_reflinks))
        .await
        .map_err(|e| {
            (
                format!("Failed to bootstrap blocks: {}", e),
                "BOOTSTRAP_FAILED",
            )
        })?;

    // chainstate is always copied (always modified by the node)
    let chainstate_src = config.source.source_datadir.join("chainstate");
    let chainstate_dst = shadow_datadir.join("chainstate");
    run_blocking(move || copy_dir_physical(&chainstate_src, &chainstate_dst))
        .await
        .map_err(|e| {
            (
                format!("Failed to copy chainstate: {}", e),
                "BOOTSTRAP_FAILED",
            )
        })?;

    match copy_optional_wallet_state(&config.source.source_datadir, &shadow_datadir) {
        Ok(true) => info!(
            "Wallet state copied for instance {} from {:?}",
            instance.id, config.source.source_datadir
        ),
        Ok(false) => info!(
            "No wallet state present for instance {} under {:?}",
            instance.id, config.source.source_datadir
        ),
        Err(e) => {
            return Err((
                format!("Failed to copy wallet state: {}", e),
                "BOOTSTRAP_FAILED",
            ));
        }
    }

    log_source_snapshot_status(config, instance.id, features.use_snapshot);
    info!(
        "Bootstrap data copied successfully: instance={} elapsed_s={:.1} total_s={:.1}",
        instance.id,
        bootstrap_start.elapsed().as_secs_f64(),
        setup_start.elapsed().as_secs_f64()
    );

    let spawn_start = Instant::now();
    spawn_dogecoind(config, instance)
        .map_err(|e| (format!("Failed to spawn dogecoind: {}", e), "SPAWN_FAILED"))?;
    info!(
        "Create phase dogecoind spawned: instance={} elapsed_s={:.1} total_s={:.1}",
        instance.id,
        spawn_start.elapsed().as_secs_f64(),
        setup_start.elapsed().as_secs_f64()
    );

    let rpc_start = Instant::now();
    wait_for_rpc(config, instance, startup_timeout)
        .await
        .map_err(|e| {
            error!("RPC wait failed for instance {}: {}", instance.id, e);
            (
                format!("dogecoind RPC did not become responsive: {}", e),
                "RPC_TIMEOUT",
            )
        })?;
    info!(
        "Create phase RPC responsive: instance={} elapsed_s={:.1} total_s={:.1}",
        instance.id,
        rpc_start.elapsed().as_secs_f64(),
        setup_start.elapsed().as_secs_f64()
    );

    // Wait for the node to finish loading all blocks from disk (IBD complete).
    // After CoW bootstrap, the LevelDB contains blocks up to the source tip,
    // but dogecoind replays them asynchronously. getblockcount returns a partial
    // height until replay finishes. We must wait for initialblockdownload=false
    // before checking the bootstrap height or calling invalidateblock.
    {
        let ibd_start = Instant::now();
        let ibd_timeout = startup_timeout;
        let mut last_log = Instant::now() - Duration::from_secs(30);
        loop {
            if ibd_start.elapsed() > ibd_timeout {
                return Err((
                    format!(
                        "Node did not finish initial block download within {:?}",
                        ibd_timeout
                    ),
                    "IBD_TIMEOUT",
                ));
            }
            match call_rpc(config, instance, "getblockchaininfo", &[]).await {
                Ok(info_str) => {
                    if let Ok(info_json) = serde_json::from_str::<serde_json::Value>(&info_str) {
                        let chain = info_json["chain"].as_str().unwrap_or("");
                        if chain != "shadowfork" {
                            error!("Node started in wrong chain mode: {}", chain);
                            return Err((
                                format!("Node started in '{}' mode instead of 'shadowfork'", chain),
                                "WRONG_CHAIN_MODE",
                            ));
                        }
                        let ibd = info_json["initialblockdownload"].as_bool().unwrap_or(true);
                        let height = info_json["blocks"].as_u64().unwrap_or(0);
                        if !ibd {
                            info!(
                                "IBD complete: node fully loaded at height {} (instance={} elapsed_s={:.1} total_s={:.1})",
                                height,
                                instance.id,
                                ibd_start.elapsed().as_secs_f64(),
                                setup_start.elapsed().as_secs_f64()
                            );
                            break;
                        }
                        if last_log.elapsed() >= Duration::from_secs(30) {
                            info!(
                                "Waiting for IBD to complete: height {} ({:.0}s elapsed)",
                                height,
                                ibd_start.elapsed().as_secs_f64()
                            );
                            last_log = Instant::now();
                        }
                    }
                }
                Err(e) => {
                    warn!("getblockchaininfo failed during IBD wait: {}", e);
                }
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    }

    // Validate bootstrap: node should be at a height > 0 after loading copied data
    let height_str = call_rpc(config, instance, "getblockcount", &[])
        .await
        .map_err(|e| {
            (
                format!("Failed to query block count: {}", e),
                "BOOTSTRAP_FAILED",
            )
        })?;
    let bootstrap_height: u64 = height_str.trim().parse().unwrap_or(0);
    if bootstrap_height == 0 {
        return Err((
            "Bootstrap failed: node at height 0 despite copied data".to_string(),
            "BOOTSTRAP_FAILED",
        ));
    }
    info!("Bootstrap successful: node at height {}", bootstrap_height);

    if fork_height_mode == ForkHeightMode::AutoDetect {
        if let Err(e) = write_source_height_marker(config, bootstrap_height) {
            warn!(
                "Failed to write source height marker after bootstrap at height {}: {}",
                bootstrap_height, e
            );
        }
    } else {
        info!(
            "Skipping source height marker update for requested fork height {} after startup at height {}",
            instance.fork_height, bootstrap_height
        );
    }

    if fork_height_mode == ForkHeightMode::Requested && instance.fork_height > bootstrap_height {
        return Err((
            format!(
                "Requested fork_height {} is ahead of bootstrapped source datadir height {}. Retry with a height <= {} or after the source datadir catches up.",
                instance.fork_height, bootstrap_height, bootstrap_height
            ),
            "FORK_HEIGHT_AHEAD_OF_BOOTSTRAP",
        ));
    }

    // When fork_height is specified and the source chain is ahead, roll back
    // to fork_height using invalidateblock. This disconnects blocks above the
    // fork point so getblockcount matches fork_height and new blocks mine on
    // top of it.
    if fork_height_mode == ForkHeightMode::Requested
        && instance.fork_height > 0
        && bootstrap_height > instance.fork_height
    {
        let rollback_start = Instant::now();
        let rollback_count = bootstrap_height - instance.fork_height;
        info!(
            "Source chain tip ({}) is ahead of requested fork_height ({}), \
             rolling back {} blocks via invalidateblock",
            bootstrap_height, instance.fork_height, rollback_count
        );

        // Get the hash of the block at fork_height + 1 (first block to invalidate)
        let target_height = (instance.fork_height + 1).to_string();
        let block_hash = call_rpc_with_timeout(
            config,
            instance,
            "getblockhash",
            &[&target_height],
            Duration::from_secs(600),
        )
            .await
            .map_err(|e| {
                (
                    format!(
                        "Failed to get block hash at height {} for rollback of {} blocks after {:.1}s: {}",
                        target_height,
                        rollback_count,
                        rollback_start.elapsed().as_secs_f64(),
                        e
                    ),
                    "ROLLBACK_FAILED",
                )
            })?;
        let block_hash = block_hash.trim();

        // Invalidate the block — this disconnects it and all descendants in one call.
        // Use a long timeout: disconnecting thousands of blocks can take minutes.
        info!(
            "Invalidating block {} at height {}",
            block_hash, target_height
        );
        call_rpc_with_timeout(
            config,
            instance,
            "invalidateblock",
            &[block_hash],
            Duration::from_secs(600),
        )
        .await
        .map_err(|e| (format!("invalidateblock failed: {}", e), "ROLLBACK_FAILED"))?;

        // Verify the rollback
        let new_height_str = call_rpc(config, instance, "getblockcount", &[])
            .await
            .map_err(|e| {
                (
                    format!("Failed to verify rollback: {}", e),
                    "ROLLBACK_FAILED",
                )
            })?;
        let new_height: u64 = new_height_str.trim().parse().unwrap_or(0);
        info!(
            "Rollback complete: height {} -> {} (target was {}, instance={}, elapsed_s={:.1}, total_s={:.1})",
            bootstrap_height,
            new_height,
            instance.fork_height,
            instance.id,
            rollback_start.elapsed().as_secs_f64(),
            setup_start.elapsed().as_secs_f64()
        );

        if new_height != instance.fork_height {
            return Err((
                format!(
                    "Rollback verification failed: expected height {}, got {}",
                    instance.fork_height, new_height
                ),
                "ROLLBACK_FAILED",
            ));
        }
    }

    if fork_height_mode == ForkHeightMode::AutoDetect {
        instance.fork_height = bootstrap_height;
        // Keep the initial conf (tip cut when supported, omitted otherwise).
        // instance.json records the original fork height independently of the
        // current chain tip.
        info!(
            "Auto-detected fork height from copied source tip without restart: instance={} bootstrap_height={} total_s={:.1}",
            instance.id,
            bootstrap_height,
            setup_start.elapsed().as_secs_f64()
        );
    }

    info!(
        "Create setup complete: instance={} bootstrap_height={} total_s={:.1}",
        instance.id,
        bootstrap_height,
        setup_start.elapsed().as_secs_f64()
    );

    Ok(bootstrap_height)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::{Path as FsPath, PathBuf};
    use std::process::Stdio;
    use std::sync::Arc;
    use std::time::Duration;

    use axum::extract::{Path, State};
    use axum::http::StatusCode;
    use axum::Json;
    use nix::sys::signal::{self, Signal};
    use serde_json::json;
    use uuid::Uuid;

    use crate::api::build_router;
    use crate::api::chain::{mine_blocks, reorg_blocks};
    use crate::api::types::{CreateInstanceRequest, MineBlocksRequest, ReorgRequest};
    use crate::config::RpcConfig;
    use crate::instance::lifecycle::{create_instance, delete_instance, start_instance};
    use crate::instance::recovery::{auto_start_recovered_instances, recover_instances_from_disk};
    use crate::instance::state::AppState;
    use crate::instance::InstanceStatus;
    use crate::process::stop_instance_process;
    use crate::rpc::{call_rpc, query_testnet_rpc};
    use crate::snapshot::{build_source_snapshot, snapshot_file_status, SnapshotFileStatus};
    use crate::test_support::{test_config, write_executable};

    /// Stops every dogecoind this test started (source node and instances),
    /// even when an assertion fails.
    struct E2eProcessGuard {
        data_roots: Vec<PathBuf>,
        source: Option<std::process::Child>,
    }

    impl Drop for E2eProcessGuard {
        fn drop(&mut self) {
            if let Some(child) = self.source.as_mut() {
                let _ = child.kill();
                let _ = child.wait();
            }
            let entries = self
                .data_roots
                .iter()
                .filter_map(|root| fs::read_dir(root).ok())
                .flat_map(|entries| entries.flatten());
            for entry in entries {
                let pid_file = entry.path().join("shadowfork").join("dogecoind.pid");
                if let Some(pid) = fs::read_to_string(&pid_file)
                    .ok()
                    .and_then(|raw| raw.trim().parse::<i32>().ok())
                {
                    let pid = nix::unistd::Pid::from_raw(pid);
                    let _ = signal::kill(pid, Signal::SIGTERM);
                    for _ in 0..100 {
                        if signal::kill(pid, None).is_err() {
                            break;
                        }
                        std::thread::sleep(Duration::from_millis(100));
                    }
                }
            }
        }
    }

    fn e2e_source_cli(cli: &FsPath, port: u16, args: &[&str]) -> Option<String> {
        let output = std::process::Command::new(cli)
            .arg("-regtest")
            .arg(format!("-rpcport={}", port))
            .arg("-rpcuser=e2e")
            .arg("-rpcpassword=e2e")
            .args(args)
            .output()
            .ok()?;
        output
            .status
            .success()
            .then(|| String::from_utf8_lossy(&output.stdout).trim().to_string())
    }

    async fn e2e_instance_rpc(
        state: &Arc<AppState>,
        id: Uuid,
        method: &str,
        params: &[&str],
    ) -> String {
        let instance = state.instances.read().await[&id].clone();
        call_rpc(&state.config, &instance, method, params)
            .await
            .unwrap_or_else(|e| panic!("{} on {}: {}", method, id, e))
            .trim()
            .to_string()
    }

    async fn e2e_stop_cleanly(state: &Arc<AppState>, id: Uuid) {
        let mut instance = state.instances.read().await[&id].clone();
        stop_instance_process(&state.config, &mut instance)
            .await
            .expect("clean stop");
        let mut instances = state.instances.write().await;
        let inst = instances.get_mut(&id).expect("instance");
        inst.pid = Default::default();
        inst.status = InstanceStatus::Stopped;
    }

    /// Local-copy backend against a real dogecoind built from DogeOS69/dogecoin
    /// feat/shadow (--enable-shadowfork), on a regtest source chain (test-only:
    /// production config accepts only test/main). Run with
    /// `SHADOW_E2E_DOGECOIND=/path/to/src/dogecoind cargo test -- --ignored local_copy_real_binary`.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs SHADOW_E2E_DOGECOIND pointing at a feat/shadow dogecoind"]
    async fn local_copy_real_binary_e2e() {
        let dogecoind =
            PathBuf::from(std::env::var("SHADOW_E2E_DOGECOIND").expect("set SHADOW_E2E_DOGECOIND"));
        let cli = dogecoind.with_file_name("dogecoin-cli");
        assert!(cli.exists(), "dogecoin-cli next to {}", dogecoind.display());
        let tempdir = tempfile::tempdir().expect("tempdir");
        let data_root = tempdir.path().join("instances");
        fs::create_dir_all(&data_root).expect("data root");
        let base_port = 40000 + (std::process::id() % 1000) as u16 * 20;
        // Instances of a second orchestrator state whose dogecoind hides the v3 token.
        let no_v3_root = tempdir.path().join("instances-no-v3");
        fs::create_dir_all(&no_v3_root).expect("no-v3 data root");
        let mut guard = E2eProcessGuard {
            data_roots: vec![data_root.clone(), no_v3_root.clone()],
            source: None,
        };

        // Regtest source chain at height 120.
        let source_dir = tempdir.path().join("source");
        fs::create_dir_all(&source_dir).expect("source dir");
        let source_port = base_port;
        guard.source = Some(
            std::process::Command::new(&dogecoind)
                .arg("-regtest")
                .arg(format!("-datadir={}", source_dir.display()))
                .arg(format!("-rpcport={}", source_port))
                .arg(format!("-port={}", source_port + 1))
                .args([
                    "-rpcuser=e2e",
                    "-rpcpassword=e2e",
                    "-server",
                    "-listen=0",
                    "-txindex=1",
                    "-disablewallet=1",
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .expect("start source dogecoind"),
        );
        let mut ready = false;
        for _ in 0..300 {
            if e2e_source_cli(&cli, source_port, &["getblockcount"]).is_some() {
                ready = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        assert!(ready, "source node RPC");
        e2e_source_cli(
            &cli,
            source_port,
            &[
                "generatetoaddress",
                "120",
                "miEqpvcpEXKQ3vHP4EhvhVktgqkA8t1vMo",
            ],
        )
        .expect("mine source chain");
        let source_hash_100 =
            e2e_source_cli(&cli, source_port, &["getblockhash", "100"]).expect("hash 100");
        let source_tip = e2e_source_cli(&cli, source_port, &["getbestblockhash"]).expect("tip");
        // Leave stored blocks above the active tip in the source index. The tip
        // cut must erase them before a fork can invalidate newly mined blocks.
        let inherited: serde_json::Value = serde_json::from_str(
            &e2e_source_cli(
                &cli,
                source_port,
                &[
                    "generatetoaddress",
                    "4",
                    "miEqpvcpEXKQ3vHP4EhvhVktgqkA8t1vMo",
                ],
            )
            .expect("mine inherited branch"),
        )
        .unwrap();
        e2e_source_cli(
            &cli,
            source_port,
            &["invalidateblock", inherited[0].as_str().unwrap()],
        )
        .expect("return source to height 120");
        // Source RPC through the orchestrator's own dogecoin-cli path, which
        // passes credentials in a private conf file instead of argv.
        let mut source_config = test_config(data_root.clone());
        source_config.instance.dogecoin_cli_path = cli.clone();
        source_config.source.testnet_rpc = RpcConfig {
            host: "127.0.0.1".to_string(),
            port: source_port,
            user: "e2e".to_string(),
            password: "e2e".to_string(),
        };
        assert_eq!(
            query_testnet_rpc(&source_config, "getblockcount", &[])
                .await
                .expect("source RPC via conf-file credentials")
                .trim(),
            "120"
        );
        source_config.source.testnet_rpc.password = "wrong".to_string();
        assert!(query_testnet_rpc(&source_config, "getblockcount", &[])
            .await
            .is_err());
        // The snapshot build refuses while the source node runs, and leaves it running.
        let err = build_source_snapshot(&dogecoind, &source_dir.join("regtest"), "regtest", None)
            .expect_err("build refused while the source runs");
        assert!(err.to_string().contains("never stops it"), "{}", err);
        assert!(e2e_source_cli(&cli, source_port, &["getblockcount"]).is_some());
        e2e_source_cli(&cli, source_port, &["stop"]).expect("stop source");
        guard
            .source
            .as_mut()
            .expect("source")
            .wait()
            .expect("source exit");
        guard.source = None;

        // Build the snapshot with no RPC credentials, from a source started with
        // command-line-only settings, through a conf that tries to select another
        // network: the pinned network selectors win.
        let conflicting_conf = tempdir.path().join("conflicting.conf");
        fs::write(&conflicting_conf, "testnet=1\nregtest=0\ntxindex=0\n").expect("conf");
        // A stopped source still has WAL entries from its final chainstate
        // flush. Snapshot building opens LevelDB with reuse_logs=false, so its
        // recovery should consume those entries once, for all future copies.
        let chainstate = source_dir.join("regtest/chainstate");
        let old_logs: Vec<_> = fs::read_dir(&chainstate)
            .expect("chainstate")
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.extension().is_some_and(|ext| ext == "log"))
            .filter(|path| fs::metadata(path).unwrap().len() > 0)
            .collect();
        assert!(
            !old_logs.is_empty(),
            "source must have a WAL to test recovery"
        );
        let snapshot_path = build_source_snapshot(
            &dogecoind,
            &source_dir.join("regtest"),
            "regtest",
            Some(&conflicting_conf),
        )
        .expect("build snapshot from the stopped source");
        for path in old_logs {
            assert!(
                !path.exists(),
                "snapshot build did not retire WAL {}",
                path.display()
            );
        }
        assert_eq!(
            snapshot_path,
            source_dir.join("shadow-snapshots/regtest/blockindex.dat")
        );
        assert_eq!(
            snapshot_file_status(&snapshot_path),
            SnapshotFileStatus::Compatible
        );
        const SNAPSHOT_LOADED: &str = "on the snapshot chain";
        const SNAPSHOT_FALLBACK: &str = "not using the block-index snapshot";
        let instance_log = |root: &FsPath, id: Uuid| {
            fs::read_to_string(
                root.join(id.to_string())
                    .join("shadowfork")
                    .join("debug.log"),
            )
            .expect("instance debug.log")
        };

        let mut config = test_config(data_root.clone());
        config.instance.max_instances = 4; // This integration test keeps multiple forks alive.
        config.instance.dogecoind_path = dogecoind.clone();
        config.instance.dogecoin_cli_path = cli.clone();
        config.source.source_datadir = source_dir.join("regtest");
        config.source.network = "regtest".to_string();
        config.source.source_flush_before_copy = false;
        config.instance.port_range = (base_port + 2, base_port + 13);
        config.server.api_key = Some("e2e-api-key".to_string());
        config.server.allow_unauthenticated = false;

        // Legacy instance next to the new ones: recovered as Failed, never spawned.
        let legacy_id = Uuid::new_v4();
        let legacy_dir = data_root.join(legacy_id.to_string());
        fs::create_dir_all(&legacy_dir).expect("legacy dir");
        fs::write(
            legacy_dir.join("dogecoin.conf"),
            format!(
                "# Shadow fork configuration (auto-generated)\nshadowfork=100\nrpcport={}\n",
                base_port + 9
            ),
        )
        .expect("legacy conf");

        let state = Arc::new(AppState::new(config.clone()));
        let create = |name: &str, fork_height: Option<u64>| CreateInstanceRequest {
            name: name.to_string(),
            fork_height,
            use_reflinks: None,
            startup_timeout_secs: None,
            disabled_features: None,
        };

        // Explicit height: the startup cut erases source blocks 101..120.
        let explicit = create_instance(
            State(state.clone()),
            Json(create("e2e-explicit", Some(100))),
        )
        .await
        .expect("create at height 100")
        .0
        .instance
        .id;
        assert_eq!(
            e2e_instance_rpc(&state, explicit, "getblockcount", &[]).await,
            "100"
        );
        assert_eq!(
            e2e_instance_rpc(&state, explicit, "getblockhash", &["100"]).await,
            source_hash_100
        );
        // The startup cut (not the invalidateblock fallback) produced height 100:
        // inherited blocks above it are erased, so there is no invalid side tip.
        let tips: serde_json::Value =
            serde_json::from_str(&e2e_instance_rpc(&state, explicit, "getchaintips", &[]).await)
                .expect("chaintips json");
        assert_eq!(tips.as_array().map(Vec::len), Some(1), "{}", tips);
        let explicit_log = data_root
            .join(explicit.to_string())
            .join("shadowfork")
            .join("debug.log");
        let log = fs::read_to_string(&explicit_log).expect("instance debug.log");
        assert!(
            log.contains("shadow fork cut to height 100 applied"),
            "cut not applied by dogecoind"
        );
        // The in-memory cut loads once. Older v3 binaries (including the
        // bundled image pin), or a cut that falls back to reloading, load twice.
        // Both preserve the same explicit-height behavior.
        let explicit_loads = if log.contains("finished the cut in memory") {
            1
        } else {
            2
        };
        assert_eq!(
            log.matches(SNAPSHOT_LOADED).count(),
            explicit_loads,
            "{}",
            log
        );
        assert!(!log.contains(SNAPSHOT_FALLBACK), "{}", log);
        let mined = mine_blocks(
            State(state.clone()),
            Path(explicit),
            Json(MineBlocksRequest {
                count: 3,
                address: None,
            }),
        )
        .await
        .expect("mine 3")
        .0
        .block_hashes;
        assert_eq!(mined.len(), 3);
        assert_eq!(
            e2e_instance_rpc(&state, explicit, "getblockcount", &[]).await,
            "103"
        );

        // Reorg against the real node: re-mine 102..103 as empty blocks.
        let reorg = |request: serde_json::Value| {
            reorg_blocks(
                State(state.clone()),
                Path(explicit),
                Json(serde_json::from_value::<ReorgRequest>(request).unwrap()),
            )
        };
        let reorged = reorg(json!({"to_height": 101, "drop_all": true}))
            .await
            .expect("reorg")
            .0;
        assert_eq!(reorged.remined_blocks.len(), 2);
        for remined in &reorged.remined_blocks {
            let height = remined.height.to_string();
            assert_eq!(
                e2e_instance_rpc(&state, explicit, "getblockhash", &[&height]).await,
                remined.hash
            );
            assert_eq!(remined.tx_count, 1);
        }
        let reorg_tip = reorged.remined_blocks[1].hash.clone();
        assert_ne!(reorg_tip, mined[2]);
        assert_eq!(
            e2e_instance_rpc(&state, explicit, "getbestblockhash", &[]).await,
            reorg_tip
        );
        // Malformed transaction: refused before the chain changes.
        let err = reorg(json!({"to_height": 101, "add_txs": [{"raw_tx": "00"}]}))
            .await
            .expect_err("malformed tx");
        assert_eq!(err.1 .0["error"]["code"], "INVALID_TX");
        assert_eq!(
            e2e_instance_rpc(&state, explicit, "getbestblockhash", &[]).await,
            reorg_tip
        );
        // Well-formed but spends a missing output: the node rejects the block
        // and the reorg is rolled back to the previous tip.
        let unspendable = format!(
            "{}{}{}{}{}",
            "0100000001",             // version, 1 input
            "11".repeat(32),          // prevout txid (does not exist)
            "0000000000ffffffff",     // vout 0, empty scriptSig, sequence
            "0100000000000000000151", // 1 output: value 0, script OP_TRUE
            "00000000"                // locktime
        );
        let err = reorg(json!({"to_height": 101, "add_txs": [{"raw_tx": unspendable}]}))
            .await
            .expect_err("block with a missing input");
        assert_eq!(err.1 .0["error"]["code"], "BLOCK_REJECTED", "{}", err.1 .0);
        let message = err.1 .0["error"]["message"].as_str().unwrap();
        assert!(message.ends_with("original chain restored"), "{}", message);
        assert_eq!(
            e2e_instance_rpc(&state, explicit, "getbestblockhash", &[]).await,
            reorg_tip
        );

        // HTTP API with auth, RPC proxy policy and name validation, end to end.
        {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let api = format!("http://{}", listener.local_addr().unwrap());
            let router = build_router(state.clone());
            let server = tokio::spawn(async move {
                axum::serve(listener, router).await.unwrap();
            });
            let client = reqwest::Client::new();
            let (rpc_user, rpc_password) = {
                let instances = state.instances.read().await;
                (
                    instances[&explicit].rpc_user.clone(),
                    instances[&explicit].rpc_password.clone(),
                )
            };
            let proxy = |method: &str, params: serde_json::Value, key: &str| {
                let request = client.post(format!("{}/v1/shadowforks/{}/rpc", api, explicit));
                let request = if state.config.server.allow_query_api_key {
                    request
                        .query(&[("api_key", key)])
                        .basic_auth(&rpc_user, Some(&rpc_password))
                } else {
                    request.basic_auth(&rpc_user, Some(key))
                };
                request
                    .json(
                        &json!({"jsonrpc": "1.0", "id": "e2e", "method": method, "params": params}),
                    )
                    .send()
            };
            let response = proxy("getblockcount", json!([]), "e2e-api-key")
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                response.json::<serde_json::Value>().await.unwrap()["result"],
                103
            );
            assert_eq!(
                proxy("getblockcount", json!([]), "wrong")
                    .await
                    .unwrap()
                    .status(),
                StatusCode::UNAUTHORIZED
            );
            for method in ["stop", "dumpwallet", "backupwallet", "invalidateblock"] {
                let response = proxy(method, json!(["/tmp/x"]), "e2e-api-key")
                    .await
                    .unwrap();
                assert_eq!(response.status(), StatusCode::NOT_FOUND, "{}", method);
                let body: serde_json::Value = response.json().await.unwrap();
                assert_eq!(body["error"]["code"], -32601, "{}", method);
                assert_eq!(body["id"], "e2e");
            }
            let response = proxy("generatetoaddress", json!([1001, "x"]), "e2e-api-key")
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            // `stop` was refused, so the node still answers.
            assert_eq!(
                e2e_instance_rpc(&state, explicit, "getblockcount", &[]).await,
                "103"
            );
            let response = client
                .post(format!("{}/v1/shadowforks", api))
                .header("X-API-Key", "e2e-api-key")
                .json(&json!({"name": "bad name,}"}))
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            assert_eq!(
                response.json::<serde_json::Value>().await.unwrap()["error"]["code"],
                "INVALID_NAME"
            );
            assert_eq!(
                client
                    .get(format!("{}/v1/shadowforks", api))
                    .send()
                    .await
                    .unwrap()
                    .status(),
                StatusCode::UNAUTHORIZED
            );
            server.abort();
        }

        // Auto height: forks at the copied source tip.
        let auto = create_instance(State(state.clone()), Json(create("e2e-auto", None)))
            .await
            .expect("create at the source tip")
            .0
            .instance
            .id;
        assert_eq!(
            e2e_instance_rpc(&state, auto, "getblockcount", &[]).await,
            "120"
        );
        assert_eq!(
            e2e_instance_rpc(&state, auto, "getbestblockhash", &[]).await,
            source_tip
        );
        let auto_loads = instance_log(&data_root, auto)
            .matches(SNAPSHOT_LOADED)
            .count();
        assert_eq!(auto_loads, 1, "auto-height create must start once");
        let assert_auto_height = || async {
            let instances = state.instances.read().await;
            let instance = &instances[&auto];
            assert_eq!(instance.fork_height, 120);
            let saved: serde_json::Value = serde_json::from_slice(
                &fs::read(instance.datadir.join("instance.json")).expect("metadata"),
            )
            .expect("instance.json");
            assert_eq!(saved["fork_height"], 120);
            assert!(fs::read_to_string(instance.datadir.join("dogecoin.conf"))
                .expect("conf")
                .contains("shadowforkheight=tip\n"));
        };
        assert_auto_height().await;
        let auto_mined = mine_blocks(
            State(state.clone()),
            Path(auto),
            Json(MineBlocksRequest {
                count: 2,
                address: None,
            }),
        )
        .await
        .expect("mine 2")
        .0
        .block_hashes;

        let reorged = reorg_blocks(
            State(state.clone()),
            Path(auto),
            Json(
                serde_json::from_value::<ReorgRequest>(json!({"to_height":120,"drop_all":true}))
                    .unwrap(),
            ),
        )
        .await
        .expect("auto-height reorg to recorded fork tip")
        .0;
        assert_eq!(reorged.remined_blocks.len(), 2);
        assert_ne!(reorged.remined_blocks[1].hash, auto_mined[1]);
        let auto_mined: Vec<String> = reorged.remined_blocks.into_iter().map(|b| b.hash).collect();
        // All inherited entries above the loaded tip were erased.
        let tips: serde_json::Value =
            serde_json::from_str(&e2e_instance_rpc(&state, auto, "getchaintips", &[]).await)
                .unwrap();
        for tip in tips.as_array().unwrap() {
            assert!(!inherited
                .as_array()
                .unwrap()
                .iter()
                .any(|h| h == &tip["hash"]));
        }

        // Stop + start through the API keeps mined blocks.
        e2e_stop_cleanly(&state, auto).await;
        let _ = start_instance(State(state.clone()), Path(auto))
            .await
            .expect("start auto");
        assert_eq!(
            e2e_instance_rpc(&state, auto, "getblockcount", &[]).await,
            "122"
        );
        // The restart loaded with the snapshot again (a new log line), and kept
        // the two blocks the fork mined (not on the snapshot chain).
        assert_eq!(
            instance_log(&data_root, auto)
                .matches(SNAPSHOT_LOADED)
                .count(),
            auto_loads + 1
        );
        assert_eq!(
            e2e_instance_rpc(&state, auto, "getbestblockhash", &[]).await,
            auto_mined[1]
        );

        assert_auto_height().await;

        // Orchestrator restart: daemons stopped cleanly, fresh state, recovery,
        // auto-start. Chains, including mined blocks, are kept.
        e2e_stop_cleanly(&state, explicit).await;
        e2e_stop_cleanly(&state, auto).await;
        drop(state);
        let state = Arc::new(AppState::new(config.clone()));
        recover_instances_from_disk(&state).await;
        {
            let instances = state.instances.read().await;
            assert_eq!(instances[&explicit].status, InstanceStatus::Stopped);
            assert_eq!(instances[&auto].status, InstanceStatus::Stopped);
            assert_eq!(instances[&legacy_id].status, InstanceStatus::Failed);
        }
        auto_start_recovered_instances(state.clone()).await;
        {
            let instances = state.instances.read().await;
            assert_eq!(instances[&explicit].status, InstanceStatus::Running);
            assert_eq!(instances[&auto].status, InstanceStatus::Running);
            assert_eq!(instances[&legacy_id].status, InstanceStatus::Failed);
            assert!(instances[&legacy_id].pid.get().is_none());
        }
        assert_eq!(
            e2e_instance_rpc(&state, explicit, "getblockcount", &[]).await,
            "103"
        );
        assert_eq!(
            e2e_instance_rpc(&state, explicit, "getbestblockhash", &[]).await,
            reorg_tip
        );
        let log = fs::read_to_string(&explicit_log).expect("instance debug.log");
        assert_eq!(log.matches("starting ordinary shadow fork cut").count(), 1);
        // One more snapshot load: the restart's (no new cut).
        assert_eq!(
            log.matches(SNAPSHOT_LOADED).count(),
            explicit_loads + 1,
            "{}",
            log
        );
        assert!(!log.contains(SNAPSHOT_FALLBACK), "{}", log);
        assert!(log.contains("already applied; keeping the active tip at height 103"));
        {
            let instances = state.instances.read().await;
            assert_eq!(instances[&explicit].fork_height, 100);
            assert_eq!(instances[&auto].fork_height, 120);
            let saved: serde_json::Value = serde_json::from_slice(
                &fs::read(instances[&auto].datadir.join("instance.json")).expect("metadata"),
            )
            .expect("instance.json");
            assert_eq!(saved["fork_height"], 120);
        }
        assert_eq!(
            e2e_instance_rpc(&state, explicit, "getblockhash", &["100"]).await,
            source_hash_100
        );
        assert_eq!(
            e2e_instance_rpc(&state, auto, "getbestblockhash", &[]).await,
            auto_mined[1]
        );
        let err = start_instance(State(state.clone()), Path(legacy_id))
            .await
            .expect_err("legacy start refused");
        assert_eq!(err.1 .0.code, "LEGACY_INSTANCE");

        // disabled_features: ["snapshot"]: the normal load, same chain.
        let mut opt_out_request = create("e2e-no-snapshot", Some(100));
        opt_out_request.disabled_features = Some(vec!["snapshot".to_string()]);
        let opt_out = create_instance(State(state.clone()), Json(opt_out_request))
            .await
            .expect("create with the snapshot disabled")
            .0
            .instance
            .id;
        assert_eq!(
            e2e_instance_rpc(&state, opt_out, "getblockhash", &["100"]).await,
            source_hash_100
        );
        assert_eq!(
            e2e_instance_rpc(&state, opt_out, "getblockcount", &[]).await,
            "100"
        );
        let log = instance_log(&data_root, opt_out);
        assert!(!log.contains(SNAPSHOT_LOADED), "{}", log);
        assert!(!log.contains(SNAPSHOT_FALLBACK), "{}", log);
        delete_instance(State(state.clone()), Path(opt_out))
            .await
            .expect("delete opt-out");

        // No snapshot file: dogecoind falls back to the normal load, same chain.
        let parked = snapshot_path.with_extension("parked");
        fs::rename(&snapshot_path, &parked).expect("park snapshot");
        let no_file = create_instance(
            State(state.clone()),
            Json(create("e2e-no-snapshot-file", Some(100))),
        )
        .await
        .expect("create without a snapshot file")
        .0
        .instance
        .id;
        fs::rename(&parked, &snapshot_path).expect("restore snapshot");
        assert_eq!(
            e2e_instance_rpc(&state, no_file, "getblockhash", &["100"]).await,
            source_hash_100
        );
        assert_eq!(
            e2e_instance_rpc(&state, no_file, "getblockcount", &[]).await,
            "100"
        );
        let log = instance_log(&data_root, no_file);
        assert!(log.contains(SNAPSHOT_FALLBACK), "{}", log);
        assert!(!log.contains(SNAPSHOT_LOADED), "{}", log);
        delete_instance(State(state.clone()), Path(no_file))
            .await
            .expect("delete no-file instance");

        // Real sendrawtransaction batch: two different signed spends of mature
        // wallet coinbases, alongside policy failures and a node-level failure.
        // This runs after the height/restart assertions above.
        let address = e2e_instance_rpc(&state, explicit, "getnewaddress", &[]).await;
        e2e_instance_rpc(&state, explicit, "generatetoaddress", &["110", &address]).await;
        let unspent: serde_json::Value =
            serde_json::from_str(&e2e_instance_rpc(&state, explicit, "listunspent", &[]).await)
                .unwrap();
        assert!(unspent.as_array().unwrap().len() >= 2);
        let mut raw_txs = Vec::new();
        let mut txids = Vec::new();
        for coin in unspent.as_array().unwrap().iter().take(2) {
            let inputs = json!([{"txid":coin["txid"],"vout":coin["vout"]}]).to_string();
            let outputs =
                json!({address.clone(): coin["amount"].as_f64().unwrap() - 0.01}).to_string();
            let raw = e2e_instance_rpc(
                &state,
                explicit,
                "createrawtransaction",
                &[&inputs, &outputs],
            )
            .await;
            let signed: serde_json::Value = serde_json::from_str(
                &e2e_instance_rpc(&state, explicit, "signrawtransaction", &[&raw]).await,
            )
            .unwrap();
            assert_eq!(signed["complete"], true);
            let raw = signed["hex"].as_str().unwrap().to_string();
            let decoded: serde_json::Value = serde_json::from_str(
                &e2e_instance_rpc(&state, explicit, "decoderawtransaction", &[&raw]).await,
            )
            .unwrap();
            txids.push(decoded["txid"].clone());
            raw_txs.push(raw);
        }
        let (base, server) = crate::test_support::serve_router(state.clone()).await;
        let client = reqwest::Client::new();
        let url = format!("{base}/v1/shadowforks/{explicit}/rpc");
        let response = client
            .post(&url)
            .basic_auth("rpc", Some("e2e-api-key"))
            .json(&json!([
                {"jsonrpc":"2.0","id":"tx1","method":"sendrawtransaction","params":[raw_txs[0]]},
                {"id":"denied","method":"stop"},
                {"id":"capped","method":"generatetoaddress","params":[1001,address]},
                {"jsonrpc":"2.0","id":2,"method":"sendrawtransaction","params":[raw_txs[1]]},
                {"id":"bad-tx","method":"sendrawtransaction","params":["00"]},
                {"id":"mempool","method":"getrawmempool"}
            ]))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let replies: serde_json::Value = response.json().await.unwrap();
        assert_eq!(replies[0]["id"], "tx1");
        assert_eq!(replies[0]["result"], txids[0], "{replies}");
        assert_eq!(replies[1]["id"], "denied");
        assert_eq!(replies[1]["error"]["code"], -32601);
        assert_eq!(replies[2]["id"], "capped");
        assert_eq!(replies[2]["error"]["code"], -8);
        assert_eq!(replies[3]["id"], 2);
        assert_eq!(replies[3]["result"], txids[1], "{replies}");
        assert_eq!(replies[4]["id"], "bad-tx");
        assert!(replies[4]["error"]["code"].is_number());
        assert_eq!(replies[5]["id"], "mempool");
        for txid in &txids {
            assert!(replies[5]["result"].as_array().unwrap().contains(txid));
        }
        let response = client
            .post(&url)
            .query(&[("api_key", "e2e-api-key")])
            .json(&json!({"method":"getblockcount"}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        let response = client
            .get(format!("{base}/v1/shadowforks/{explicit}"))
            .header("X-API-Key", "e2e-api-key")
            .send()
            .await
            .unwrap();
        let info: serde_json::Value = response.json().await.unwrap();
        for field in ["rpc_url", "rpc_user", "rpc_password"] {
            assert!(!info[field].as_str().unwrap().is_empty());
        }
        server.abort();

        e2e_stop_cleanly(&state, explicit).await;
        e2e_stop_cleanly(&state, auto).await;

        // A dogecoind without shadowfork-snapshot-v3: started with the snapshot
        // off on the command line, although its conf says shadowforkusesnapshot=1.
        let wrapper = tempdir.path().join("no-v3").join("dogecoind");
        fs::create_dir_all(wrapper.parent().unwrap()).expect("wrapper dir");
        write_executable(
            &wrapper,
            &format!(
                "#!/bin/sh\nif [ \"$1\" = -version ]; then {real} -version | sed 's/ shadowfork-snapshot-v3//'; exit 0; fi\nexec {real} \"$@\"\n",
                real = dogecoind.display()
            ),
        );
        let mut no_v3_config = config.clone();
        no_v3_config.instance.data_root = no_v3_root.clone();
        no_v3_config.instance.dogecoind_path = wrapper;
        no_v3_config.instance.port_range = (base_port + 14, base_port + 19);
        let no_v3_state = Arc::new(AppState::new(no_v3_config));
        let no_v3 = create_instance(
            State(no_v3_state.clone()),
            Json(create("e2e-no-v3", Some(100))),
        )
        .await
        .expect("create with a binary without v3")
        .0
        .instance
        .id;
        assert_eq!(
            e2e_instance_rpc(&no_v3_state, no_v3, "getblockhash", &["100"]).await,
            source_hash_100
        );
        let conf = fs::read_to_string(no_v3_root.join(no_v3.to_string()).join("dogecoin.conf"))
            .expect("conf");
        assert!(conf.lines().any(|line| line == "shadowforkusesnapshot=1"));
        let log = instance_log(&no_v3_root, no_v3);
        assert!(!log.contains(SNAPSHOT_LOADED), "{}", log);
        assert!(!log.contains(SNAPSHOT_FALLBACK), "{}", log);
        e2e_stop_cleanly(&no_v3_state, no_v3).await;
        drop(guard);
    }

    #[test]
    fn bootstrap_blocks_uses_absolute_links_and_numeric_file_order() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("source").join("blocks");
        fs::create_dir_all(src.join("index")).unwrap();
        for name in [
            "blk00000.dat",
            "blk99999.dat",
            "blk100000.dat",
            "rev99999.dat",
            "rev100000.dat",
        ] {
            fs::write(src.join(name), name).unwrap();
        }
        let dst = dir.path().join("dst").join("blocks");

        // A relative source path, as a relative SOURCE_DATADIR produces.
        let cwd = std::env::current_dir().unwrap();
        let relative_src = pathdiff_relative(&src, &cwd);
        bootstrap_blocks(&relative_src, &dst, false).unwrap();

        for name in ["blk00000.dat", "blk99999.dat", "rev99999.dat"] {
            let path = dst.join(name);
            assert!(
                fs::symlink_metadata(&path)
                    .unwrap()
                    .file_type()
                    .is_symlink(),
                "{}",
                name
            );
            assert!(fs::read_link(&path).unwrap().is_absolute(), "{}", name);
            assert_eq!(fs::read_to_string(&path).unwrap(), name, "link resolves");
        }
        // The newest file (highest number) is the writable physical copy.
        for name in ["blk100000.dat", "rev100000.dat"] {
            let meta = fs::symlink_metadata(dst.join(name)).unwrap();
            assert!(meta.file_type().is_file(), "{} must be a copy", name);
        }
    }

    /// `target` expressed relative to `base` (both absolute).
    fn pathdiff_relative(target: &FsPath, base: &FsPath) -> PathBuf {
        let target: Vec<_> = target.components().collect();
        let base: Vec<_> = base.components().collect();
        let common = target.iter().zip(&base).take_while(|(a, b)| a == b).count();
        let mut relative = PathBuf::new();
        for _ in common..base.len() {
            relative.push("..");
        }
        for component in &target[common..] {
            relative.push(component.as_os_str());
        }
        relative
    }

    #[test]
    fn block_files_sort_by_number() {
        let mut names = vec![
            "blk100000.dat",
            "blk99999.dat",
            "blk00001.dat",
            "blkfoo.dat",
        ];
        names.sort_by_key(|name| block_file_sort_key(name));
        assert_eq!(
            names,
            [
                "blk00001.dat",
                "blk99999.dat",
                "blk100000.dat",
                "blkfoo.dat"
            ]
        );
    }
}
