//! The dogecoind binary contract: capability checks, fork features, the conf file it reads and spawning it.

use std::os::unix::process::CommandExt;
use std::process::Command;

use rand::Rng;
use tracing::{info, warn};

use crate::config::Config;
use crate::fs_util::write_file_atomically;
use crate::instance::ShadowInstance;
use crate::process::spawn_tracked_child;
use crate::snapshot::source_snapshot_root;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ForkHeightMode {
    /// The caller requested this fork height. Local-copy instances roll back
    /// exactly; prepared-volume instances may clamp upward to the prepared base.
    Requested,
    /// The caller wants the copied source tip. A nonzero initial height may be
    /// used only as a dogecoind startup hint, not as a rollback target.
    AutoDetect,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ForkFeatures {
    pub(crate) source_flush: bool,
    pub(crate) use_snapshot: bool,
    pub(crate) defer_chainstate_flush: bool,
    pub(crate) fast_block_index_candidates: bool,
    pub(crate) instant_mining: bool,
    pub(crate) suppress_ibd_logs: bool,
    pub(crate) skip_versionbits_warnings: bool,
    pub(crate) startup_cut: bool,
}

impl Default for ForkFeatures {
    fn default() -> Self {
        Self {
            source_flush: true,
            // dogecoind (capability `shadowfork-snapshot-v3`) uses the snapshot only as
            // a load-order hint, with or without a startup cut; a missing or stale file
            // only slows startup down. Spawns turn it off for binaries without v3.
            use_snapshot: true,
            defer_chainstate_flush: true,
            fast_block_index_candidates: true,
            instant_mining: true,
            suppress_ibd_logs: true,
            skip_versionbits_warnings: true,
            startup_cut: true,
        }
    }
}

impl ForkFeatures {
    pub(crate) fn from_disabled(disabled_features: &[String]) -> Result<Self, String> {
        let mut features = Self::default();
        for feature in disabled_features {
            match feature.as_str() {
                "source_flush" => features.source_flush = false,
                "snapshot" => features.use_snapshot = false,
                "defer_chainstate_flush" => features.defer_chainstate_flush = false,
                "fast_block_index_candidates" => features.fast_block_index_candidates = false,
                "instant_mining" => features.instant_mining = false,
                // Removed from the fork (redundant); accepted so existing clients keep working.
                "skip_rewind" => warn!("disabled feature 'skip_rewind' is deprecated and ignored"),
                "suppress_ibd_logs" => features.suppress_ibd_logs = false,
                "skip_versionbits_warnings" => features.skip_versionbits_warnings = false,
                "startup_cut" => features.startup_cut = false,
                other => {
                    return Err(format!(
                        "Unknown disabled feature '{}'. Supported values: source_flush, snapshot, defer_chainstate_flush, fast_block_index_candidates, instant_mining, suppress_ibd_logs, skip_versionbits_warnings, startup_cut",
                        other
                    ));
                }
            }
        }
        Ok(features)
    }

    pub(crate) fn has_disabled_features(self) -> bool {
        self != Self::default()
    }
}

/// Generate dogecoin.conf with a random RPC password for the instance
/// First line of every dogecoin.conf written for the `-shadowfork -shadowforkheight`
/// binaries (fork capability `shadowfork-cut-v1`). Datadirs without it were made for
/// the older binaries and cannot be restarted safely: see `legacy_conf_refusal`.
const CONF_SCHEMA_V2_MARKER: &str = "# shadow-orchestrator-config-version=2";

/// Capability tokens the dogecoind binary must advertise in `-version`.
const REQUIRED_DOGECOIND_CAPABILITIES: [&str; 2] = ["shadowfork-flags-v2", "shadowfork-cut-v1"];

/// Why an existing local-copy datadir must not be started, or None if its
/// dogecoin.conf was written for the current binaries. Fails closed: a missing or
/// unreadable conf is refused too.
pub(crate) fn legacy_conf_refusal(datadir: &std::path::Path) -> Option<String> {
    let conf_path = datadir.join("dogecoin.conf");
    match std::fs::read_to_string(&conf_path) {
        Ok(conf) if conf.lines().any(|line| line.trim() == CONF_SCHEMA_V2_MARKER) => None,
        Ok(_) => Some(format!(
            "instance datadir {} was created by an older shadow-orchestrator for the older dogecoind \
             shadow fork flags and cannot be restarted safely; delete and recreate the instance",
            datadir.display()
        )),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Some(format!(
            "instance datadir {} has no dogecoin.conf; delete and recreate the instance",
            datadir.display()
        )),
        Err(e) => Some(format!(
            "cannot read {}: {}; refusing to start the instance",
            conf_path.display(),
            e
        )),
    }
}

/// Capability token of dogecoind builds that read block-index snapshot format 3
/// (eager load with the snapshot as a hint; safe with a startup cut). Optional:
/// without it instances start with the snapshot off.
pub(crate) const SNAPSHOT_CAPABILITY: &str = "shadowfork-snapshot-v3";

/// Tokens on the `Shadow fork capabilities:` line(s) of `dogecoind -version`.
fn advertised_dogecoind_capabilities(version_output: &str) -> Vec<&str> {
    version_output
        .lines()
        .filter_map(|line| line.trim().strip_prefix("Shadow fork capabilities:"))
        .flat_map(|rest| rest.split_whitespace())
        .collect()
}

/// Missing capability tokens in `dogecoind -version` output (empty = compatible).
fn missing_dogecoind_capabilities(version_output: &str) -> Vec<&'static str> {
    let advertised = advertised_dogecoind_capabilities(version_output);
    REQUIRED_DOGECOIND_CAPABILITIES
        .iter()
        .copied()
        .filter(|token| !advertised.contains(token))
        .collect()
}

/// Optional dogecoind features found by `ensure_dogecoind_capabilities`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DogecoindCapabilities {
    pub(crate) snapshot_v3: bool,
    pub(crate) cut_tip_v1: bool,
}

/// Check that `dogecoind` supports the shadow fork flags and startup-cut
/// semantics this orchestrator writes, and report its optional features. Runs
/// `dogecoind -version` every time (a few ms; spawns are rare), so replacing the
/// binary at the same path takes effect at the next spawn.
pub(crate) fn ensure_dogecoind_capabilities(
    dogecoind: &std::path::Path,
) -> anyhow::Result<DogecoindCapabilities> {
    let output = std::process::Command::new(dogecoind)
        .arg("-version")
        .output()
        .map_err(|e| anyhow::anyhow!("cannot run {} -version: {}", dogecoind.display(), e))?;
    let text = String::from_utf8_lossy(&output.stdout);
    let missing = missing_dogecoind_capabilities(&text);
    if !missing.is_empty() {
        anyhow::bail!(
            "{} does not advertise shadow fork capabilities {:?}; use a dogecoind built from \
             DogeOS69/dogecoin feat/shadow with --enable-shadowfork",
            dogecoind.display(),
            missing
        );
    }
    Ok(DogecoindCapabilities {
        snapshot_v3: advertised_dogecoind_capabilities(&text).contains(&SNAPSHOT_CAPABILITY),
        cut_tip_v1: advertised_dogecoind_capabilities(&text).contains(&CUT_TIP_CAPABILITY),
    })
}

pub(crate) const CUT_TIP_CAPABILITY: &str = "shadowfork-cut-tip-v1";

/// Add the optional cut only on the initial auto-height start. Keep it in the
/// conf so a restart uses the recorded cut; never add a fresh cut to an older
/// instance whose original fork height has already been persisted.
fn configure_tip_cut(
    instance: &ShadowInstance,
    capabilities: DogecoindCapabilities,
) -> anyhow::Result<()> {
    if instance.fork_height != 0 {
        return Ok(());
    }
    let path = instance.datadir.join("dogecoin.conf");
    let mut conf = std::fs::read_to_string(&path)?;
    if crate::instance::recovery::parse_conf_value(&conf, "shadowforkheight").is_some() {
        return Ok(());
    }
    if capabilities.cut_tip_v1 {
        conf.push_str("shadowforkheight=tip\n");
        write_file_atomically(&path, conf.as_bytes())?;
    } else {
        static WARNED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
        if !WARNED.swap(true, std::sync::atomic::Ordering::Relaxed) {
            warn!("dogecoind does not advertise {}; auto-height forks start without a recorded cut; upgrade the binary to erase inherited branches above the tip", CUT_TIP_CAPABILITY);
        }
    }
    Ok(())
}

/// Snapshot arguments for a local instance. They are decided at spawn, not in
/// dogecoin.conf, so they follow the binary and config in use now; dogecoind
/// gives command-line arguments precedence over the conf.
/// - Binary without v3: `-shadowforkusesnapshot=0`, whatever the conf says (an
///   older binary must not get the old snapshot path, which is unsafe with a cut).
/// - Binary with v3: the source node's snapshot root, read in place.
fn snapshot_spawn_args(config: &Config, capabilities: DogecoindCapabilities) -> Vec<String> {
    if !capabilities.snapshot_v3 {
        return vec!["-shadowforkusesnapshot=0".to_string()];
    }
    source_snapshot_root(&config.source.source_datadir, &config.source.network)
        .map(|root| vec![format!("-shadowforksnapshotroot={}", root.display())])
        .unwrap_or_default()
}

/// Reconcile on every spawn, including binary upgrades/downgrades. Never leave
/// this optional flag in the conf of a binary that does not advertise v3.
fn configure_scan_threads(
    datadir: &std::path::Path,
    threads: Option<u8>,
    capabilities: DogecoindCapabilities,
) -> anyhow::Result<()> {
    let path = datadir.join("dogecoin.conf");
    let conf = std::fs::read_to_string(&path)?;
    let mut updated = conf
        .lines()
        .filter(|line| !line.starts_with("shadowforkscanthreads="))
        .map(|line| format!("{line}\n"))
        .collect::<String>();
    if let Some(threads) = threads.filter(|_| capabilities.snapshot_v3) {
        updated.push_str(&format!("shadowforkscanthreads={threads}\n"));
    }
    if updated != conf {
        write_file_atomically(&path, updated.as_bytes())?;
    }
    Ok(())
}

pub(crate) fn generate_config(
    instance: &mut ShadowInstance,
    config: &Config,
    features: ForkFeatures,
) -> anyhow::Result<()> {
    // Only generate a new password if the instance doesn't already have one
    // (e.g., on first create). On restart (fork_height=0 auto-detect) we
    // regenerate the config but must keep the same password.
    if instance.rpc_password.is_empty() {
        const CHARS: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyz";
        let mut rng = rand::thread_rng();
        let password: String = (0..32)
            .map(|_| CHARS[rng.gen_range(0..CHARS.len())] as char)
            .collect();
        instance.rpc_password = password;
    }

    // Auto-height starts add the optional tip cut after probing the binary.
    let fork_height_line = if instance.fork_height > 0 {
        format!("shadowforkheight={}\n", instance.fork_height)
    } else {
        String::new()
    };
    let conf_content = format!(
        "{marker}\n\
         # Shadow fork configuration (auto-generated)\n\
         shadowfork=1\n\
         {fork_height_line}\
         shadowforkchain={network}\n\
         shadowforkmaturity=1\n\
         \n\
         # Network isolation\n\
         listen=0\n\
         discover=0\n\
         dnsseed=0\n\
         \n\
         # Suppress safe-mode warnings (fork is isolated by design)\n\
         disablesafemode=1\n\
         \n\
         # Performance: disable block index consistency checks (O(n) per block\n\
         # with 30M+ entries makes submitblock unusably slow)\n\
         checkblockindex=0\n\
         shadowforkusesnapshot={use_snapshot}\n\
         shadowforkdeferchainstateflush={defer_chainstate_flush}\n\
         shadowforkfastblockindexcandidates={fast_block_index_candidates}\n\
         shadowforkinstantmining={instant_mining}\n\
         shadowforksuppressibdlogs={suppress_ibd_logs}\n\
         shadowforkskipversionbitswarnings={skip_versionbits_warnings}\n\
         shadowforkstartupcut={startup_cut}\n\
         \n\
         # Memory: configurable per-fork cache sizing\n\
         dbcache={dbcache}\n\
         maxmempool={maxmempool}\n\
         \n\
         # Match source node's txindex setting\n\
         txindex=1\n\
         \n\
         # RPC configuration\n\
         server=1\n\
         rpcport={rpc_port}\n\
         rpcuser={rpc_user}\n\
         rpcpassword={rpc_password}\n\
         rpcworkqueue={rpc_workqueue}\n\
         rpcthreads={rpc_threads}\n\
         rpcbind=127.0.0.1\n\
         rpcallowip=127.0.0.1\n",
        marker = CONF_SCHEMA_V2_MARKER,
        fork_height_line = fork_height_line,
        network = config.source.network,
        use_snapshot = if features.use_snapshot { 1 } else { 0 },
        defer_chainstate_flush = if features.defer_chainstate_flush {
            1
        } else {
            0
        },
        fast_block_index_candidates = if features.fast_block_index_candidates {
            1
        } else {
            0
        },
        instant_mining = if features.instant_mining { 1 } else { 0 },
        suppress_ibd_logs = if features.suppress_ibd_logs { 1 } else { 0 },
        skip_versionbits_warnings = if features.skip_versionbits_warnings {
            1
        } else {
            0
        },
        startup_cut = if features.startup_cut { 1 } else { 0 },
        dbcache = config.instance.instance_dbcache_mb,
        maxmempool = config.instance.instance_maxmempool_mb,
        rpc_port = instance.rpc_port,
        rpc_user = instance.rpc_user,
        rpc_password = instance.rpc_password,
        rpc_workqueue = config.instance.instance_rpc_workqueue,
        rpc_threads = config.instance.instance_rpc_threads,
    );

    let conf_path = instance.datadir.join("dogecoin.conf");
    write_file_atomically(&conf_path, conf_content.as_bytes())?;
    info!("Written config to {}", conf_path.display());

    Ok(())
}

/// Spawn a dogecoind process and publish it in the instance's child slot.
pub(crate) fn spawn_dogecoind(
    config: &Config,
    instance: &mut ShadowInstance,
) -> anyhow::Result<()> {
    let mut cmd = prepare_dogecoind_command(config, instance)?;
    let pid = spawn_tracked_child(&mut cmd)?;
    instance.pid.set(pid);
    info!("Spawned dogecoind with PID {}", pid);
    Ok(())
}

/// Everything before the fork: the capability check, the command line and the
/// log file. Split out so a start can fork and publish the child inside one
/// locked section.
pub(crate) fn prepare_dogecoind_command(
    config: &Config,
    instance: &ShadowInstance,
) -> anyhow::Result<Command> {
    let capabilities = ensure_dogecoind_capabilities(&config.instance.dogecoind_path)?;
    configure_tip_cut(instance, capabilities)?;
    if !capabilities.snapshot_v3 {
        warn!(
            "{} does not advertise {}; starting instance {} without the block-index snapshot",
            config.instance.dogecoind_path.display(),
            SNAPSHOT_CAPABILITY,
            instance.id
        );
    }
    configure_scan_threads(
        &instance.datadir,
        config.instance.shadowfork_scan_threads,
        capabilities,
    )?;
    let mut cmd = Command::new(&config.instance.dogecoind_path);
    cmd.arg(format!("-datadir={}", instance.datadir.display()));
    cmd.arg("-daemon=0");
    cmd.arg("-maxconnections=0");
    cmd.args(snapshot_spawn_args(config, capabilities));
    // Raise file descriptor limit for the child process (macOS defaults to 256)
    unsafe {
        cmd.pre_exec(|| {
            use nix::sys::resource::{getrlimit, setrlimit, Resource};
            if let Ok((_, hard)) = getrlimit(Resource::RLIMIT_NOFILE) {
                let _ = setrlimit(Resource::RLIMIT_NOFILE, hard.min(4096), hard);
            }
            Ok(())
        });
    }
    // Log to file for debugging
    let log_path = instance.datadir.join("dogecoind.log");
    let log_file = std::fs::File::create(&log_path)?;
    let log_file_err = log_file.try_clone()?;
    cmd.stdout(log_file);
    cmd.stderr(log_file_err);
    Ok(cmd)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::time::SystemTime;

    use uuid::Uuid;

    use crate::instance::recovery::parse_conf_value;
    use crate::test_support::{test_config, test_instance, write_executable};

    #[test]
    fn auto_tip_cut_is_capability_gated_and_preserved() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("dogecoin.conf");
        fs::write(&path, "shadowfork=1\n").unwrap();
        let mut instance = test_instance(
            Uuid::new_v4(),
            "auto-tip",
            dir.path().to_path_buf(),
            SystemTime::now(),
        );
        instance.fork_height = 0;
        let mut caps = DogecoindCapabilities {
            snapshot_v3: false,
            cut_tip_v1: false,
        };
        configure_tip_cut(&instance, caps).unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), "shadowfork=1\n");
        caps.cut_tip_v1 = true;
        configure_tip_cut(&instance, caps).unwrap();
        instance.fork_height = 120;
        configure_tip_cut(&instance, caps).unwrap();
        assert_eq!(
            fs::read_to_string(&path).unwrap(),
            "shadowfork=1\nshadowforkheight=tip\n"
        );
        // An existing old auto-height instance must keep its uncut config.
        fs::write(&path, "shadowfork=1\n").unwrap();
        configure_tip_cut(&instance, caps).unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), "shadowfork=1\n");
    }

    #[test]
    fn scan_thread_conf_follows_capability_and_unset() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("dogecoin.conf");
        fs::write(&path, "shadowfork=1\nrpcpassword=keep\n").unwrap();
        let caps = |snapshot_v3| DogecoindCapabilities {
            snapshot_v3,
            cut_tip_v1: false,
        };
        configure_scan_threads(dir.path(), Some(2), caps(true)).unwrap();
        assert!(fs::read_to_string(&path)
            .unwrap()
            .contains("shadowforkscanthreads=2\n"));
        configure_scan_threads(dir.path(), Some(4), caps(false)).unwrap();
        assert_eq!(
            fs::read_to_string(&path).unwrap(),
            "shadowfork=1\nrpcpassword=keep\n"
        );
        configure_scan_threads(dir.path(), Some(4), caps(true)).unwrap();
        configure_scan_threads(dir.path(), None, caps(true)).unwrap();
        assert_eq!(
            fs::read_to_string(&path).unwrap(),
            "shadowfork=1\nrpcpassword=keep\n"
        );
    }

    #[test]
    fn fork_features_can_disable_instant_mining() {
        let disabled = vec!["instant_mining".to_string()];

        let features = ForkFeatures::from_disabled(&disabled).expect("feature should parse");

        assert!(!features.instant_mining);
        assert!(features.defer_chainstate_flush);
        assert!(features.fast_block_index_candidates);
        assert!(features.startup_cut);
    }

    #[test]
    fn fork_features_can_disable_deferred_chainstate_flush() {
        let disabled = vec!["defer_chainstate_flush".to_string()];

        let features = ForkFeatures::from_disabled(&disabled).expect("feature should parse");

        assert!(!features.defer_chainstate_flush);
        assert!(features.instant_mining);
    }

    #[test]
    fn fork_features_can_disable_snapshot() {
        let disabled = vec!["snapshot".to_string()];

        let features = ForkFeatures::from_disabled(&disabled).expect("feature should parse");

        assert!(!features.use_snapshot);
        assert!(features.instant_mining);
        assert!(features.defer_chainstate_flush);
        // The snapshot is on by default now, so the opt-out is a real deviation
        // (and keeps the request off the warm pool, whose instances use it).
        assert!(features.has_disabled_features());
    }

    #[test]
    fn fork_features_can_disable_versionbits_warning_skip() {
        let disabled = vec!["skip_versionbits_warnings".to_string()];

        let features = ForkFeatures::from_disabled(&disabled).expect("feature should parse");

        assert!(!features.skip_versionbits_warnings);
        assert!(features.instant_mining);
        assert!(features.defer_chainstate_flush);
    }

    #[test]
    fn fork_features_can_disable_startup_cut() {
        let disabled = vec!["startup_cut".to_string()];

        let features = ForkFeatures::from_disabled(&disabled).expect("feature should parse");

        assert!(!features.startup_cut);
        assert!(features.instant_mining);
        assert!(features.defer_chainstate_flush);
    }

    #[test]
    fn fork_features_reject_unknown_feature() {
        let disabled = vec!["unknown".to_string()];

        let err = ForkFeatures::from_disabled(&disabled).expect_err("unknown feature should fail");

        assert!(err.contains("snapshot"));
        assert!(err.contains("instant_mining"));
        assert!(err.contains("skip_versionbits_warnings"));
        assert!(err.contains("startup_cut"));
    }

    #[test]
    fn fork_features_default_matches_fork_release_gate() {
        let features = ForkFeatures::default();
        assert!(
            features.use_snapshot,
            "v3 snapshot is on by default, with or without a fork height"
        );
        assert!(features.source_flush);
        assert!(features.defer_chainstate_flush);
        assert!(features.fast_block_index_candidates);
        assert!(features.instant_mining);
        assert!(features.suppress_ibd_logs);
        assert!(features.skip_versionbits_warnings);
        assert!(features.startup_cut);

        let deprecated = ForkFeatures::from_disabled(&["skip_rewind".to_string()])
            .expect("skip_rewind stays accepted");
        assert_eq!(deprecated, ForkFeatures::default());
        assert!(!deprecated.has_disabled_features());
    }

    #[test]
    fn generate_config_writes_current_shadow_fork_flags() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let config = test_config(tempdir.path().to_path_buf());
        let datadir = tempdir.path().join("instance");
        fs::create_dir_all(&datadir).expect("datadir");
        let mut instance =
            test_instance(Uuid::new_v4(), "conf", datadir.clone(), SystemTime::now());
        instance.fork_height = 150;

        generate_config(&mut instance, &config, ForkFeatures::default()).expect("config");
        let conf = fs::read_to_string(datadir.join("dogecoin.conf")).expect("conf");
        assert_eq!(conf.lines().next(), Some(CONF_SCHEMA_V2_MARKER));
        assert!(conf.lines().any(|line| line == "shadowfork=1"));
        assert!(conf.lines().any(|line| line == "shadowforkheight=150"));
        assert!(conf.lines().any(|line| line == "shadowforkusesnapshot=1"));
        assert!(!conf.contains("skiprewind"));
        assert_eq!(
            parse_conf_value(&conf, "shadowforkheight").as_deref(),
            Some("150")
        );
        assert!(legacy_conf_refusal(&datadir).is_none());
        assert!(!datadir.join("dogecoin.conf.tmp").exists());

        // Height 0 = fork at the loaded tip: no height line. Rewrites replace the file.
        instance.fork_height = 0;
        generate_config(&mut instance, &config, ForkFeatures::default()).expect("config");
        let conf = fs::read_to_string(datadir.join("dogecoin.conf")).expect("conf");
        assert!(conf.lines().any(|line| line == "shadowfork=1"));
        assert!(!conf.contains("shadowforkheight"));
        assert!(conf.lines().any(|line| line == "shadowforkusesnapshot=1"));
        assert!(legacy_conf_refusal(&datadir).is_none());

        // disabled_features: ["snapshot"] turns it off, with or without a height.
        let no_snapshot = ForkFeatures::from_disabled(&["snapshot".to_string()]).expect("features");
        for height in [0, 150] {
            instance.fork_height = height;
            generate_config(&mut instance, &config, no_snapshot).expect("config");
            let conf = fs::read_to_string(datadir.join("dogecoin.conf")).expect("conf");
            assert!(conf.lines().any(|line| line == "shadowforkusesnapshot=0"));
        }
    }

    #[test]
    fn legacy_conf_refusal_fails_closed() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let dir = tempdir.path();

        let missing = legacy_conf_refusal(dir).expect("missing conf is refused");
        assert!(missing.contains("no dogecoin.conf"), "{}", missing);

        fs::write(
            dir.join("dogecoin.conf"),
            "# Shadow fork configuration (auto-generated)\nshadowfork=200\nshadowforkskiprewind=1\n",
        )
        .expect("write legacy conf");
        let legacy = legacy_conf_refusal(dir).expect("legacy conf is refused");
        assert!(legacy.contains("older shadow-orchestrator"), "{}", legacy);
        assert!(legacy.contains("recreate"), "{}", legacy);

        fs::remove_file(dir.join("dogecoin.conf")).expect("remove");
        fs::create_dir(dir.join("dogecoin.conf")).expect("unreadable conf");
        let unreadable = legacy_conf_refusal(dir).expect("unreadable conf is refused");
        assert!(unreadable.contains("cannot read"), "{}", unreadable);
    }

    #[test]
    fn dogecoind_capability_parser_requires_both_tokens() {
        let both = "Dogecoin Core Daemon version v1.14.99\nShadow fork capabilities: shadowfork-flags-v2 shadowfork-cut-v1\n";
        assert!(missing_dogecoind_capabilities(both).is_empty());
        let extra = "Shadow fork capabilities: shadowfork-cut-v1 future-thing shadowfork-flags-v2";
        assert!(missing_dogecoind_capabilities(extra).is_empty());
        assert_eq!(
            missing_dogecoind_capabilities("Shadow fork capabilities: shadowfork-flags-v2\n"),
            vec!["shadowfork-cut-v1"]
        );
        assert_eq!(
            missing_dogecoind_capabilities("Dogecoin Core Daemon version v1.14.9\n"),
            vec!["shadowfork-flags-v2", "shadowfork-cut-v1"]
        );
        // A token must be a whole word on the capabilities line.
        assert_eq!(
            missing_dogecoind_capabilities(
                "Shadow fork capabilities: shadowfork-flags-v2 shadowfork-cut-v10"
            ),
            vec!["shadowfork-cut-v1"]
        );
    }

    #[test]
    fn ensure_dogecoind_capabilities_runs_the_binary() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let good = tempdir.path().join("good-dogecoind");
        write_executable(
            &good,
            "#!/bin/sh\necho 'Shadow fork capabilities: shadowfork-flags-v2 shadowfork-cut-v1'\n",
        );
        ensure_dogecoind_capabilities(&good).expect("compatible binary");

        let old = tempdir.path().join("old-dogecoind");
        write_executable(
            &old,
            "#!/bin/sh\necho 'Shadow fork capabilities: shadowfork-flags-v2'\n",
        );
        let err = ensure_dogecoind_capabilities(&old).expect_err("old binary refused");
        assert!(err.to_string().contains("shadowfork-cut-v1"), "{}", err);

        let absent = tempdir.path().join("absent-dogecoind");
        assert!(ensure_dogecoind_capabilities(&absent).is_err());
    }

    #[test]
    fn tip_cut_capability_requires_exact_advertised_token() {
        let dir = tempfile::tempdir().unwrap();
        let binary = dir.path().join("dogecoind");
        for (token, expected) in [
            ("shadowfork-cut-tip-v1", true),
            ("shadowfork-cut-tip-v10", false),
            ("", false),
        ] {
            write_executable(&binary, &format!("#!/bin/sh\necho 'Shadow fork capabilities: shadowfork-flags-v2 shadowfork-cut-v1 {token}'\n"));
            assert_eq!(
                ensure_dogecoind_capabilities(&binary).unwrap().cut_tip_v1,
                expected
            );
        }
    }

    #[test]
    fn dogecoind_capabilities_report_snapshot_v3() {
        let text =
            |caps: &str| format!("Dogecoin Core Daemon\nShadow fork capabilities: {}\n", caps);
        let advertised = text("shadowfork-flags-v2 shadowfork-cut-v1 shadowfork-snapshot-v3");
        assert!(advertised_dogecoind_capabilities(&advertised).contains(&SNAPSHOT_CAPABILITY));
        for other in [
            "shadowfork-flags-v2 shadowfork-cut-v1",
            "shadowfork-flags-v2 shadowfork-cut-v1 shadowfork-snapshot-v30",
            "shadowfork-flags-v2 shadowfork-cut-v1 shadowfork-snapshot-v2",
        ] {
            assert!(
                !advertised_dogecoind_capabilities(&text(other)).contains(&SNAPSHOT_CAPABILITY),
                "{}",
                other
            );
        }
    }

    /// Replace a fake dogecoind at the same path, as an upgrade or downgrade in
    /// place would: the next check sees the new binary (no stale cache).
    #[test]
    fn dogecoind_capabilities_follow_binary_replaced_in_place() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let path = tempdir.path().join("dogecoind");
        let install = |caps: &str| {
            let staged = tempdir.path().join("dogecoind.new");
            write_executable(
                &staged,
                &format!("#!/bin/sh\necho 'Shadow fork capabilities: {}'\n", caps),
            );
            fs::rename(&staged, &path).expect("install");
        };
        let v3 = "shadowfork-flags-v2 shadowfork-cut-v1 shadowfork-snapshot-v3";
        let v2 = "shadowfork-flags-v2 shadowfork-cut-v1";

        install(v2);
        assert!(
            !ensure_dogecoind_capabilities(&path)
                .expect("caps")
                .snapshot_v3
        );
        install(v3);
        assert!(
            ensure_dogecoind_capabilities(&path)
                .expect("caps")
                .snapshot_v3
        );
        install(v2);
        assert!(
            !ensure_dogecoind_capabilities(&path)
                .expect("caps")
                .snapshot_v3
        );
        install("shadowfork-flags-v2");
        assert!(ensure_dogecoind_capabilities(&path).is_err());
    }

    #[test]
    fn snapshot_spawn_args_follow_binary_capability() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let mut config = test_config(tempdir.path().join("instances"));
        config.source.source_datadir = tempdir.path().join("source").join("testnet3");
        config.source.network = "test".to_string();

        assert_eq!(
            snapshot_spawn_args(
                &config,
                DogecoindCapabilities {
                    snapshot_v3: false,
                    cut_tip_v1: false
                }
            ),
            vec!["-shadowforkusesnapshot=0".to_string()]
        );
        assert_eq!(
            snapshot_spawn_args(
                &config,
                DogecoindCapabilities {
                    snapshot_v3: true,
                    cut_tip_v1: false
                }
            ),
            vec![format!(
                "-shadowforksnapshotroot={}",
                tempdir
                    .path()
                    .join("source")
                    .join("shadow-snapshots")
                    .display()
            )]
        );
        config.source.network = "bogus".to_string();
        assert!(snapshot_spawn_args(
            &config,
            DogecoindCapabilities {
                snapshot_v3: true,
                cut_tip_v1: false
            }
        )
        .is_empty());
    }
}
