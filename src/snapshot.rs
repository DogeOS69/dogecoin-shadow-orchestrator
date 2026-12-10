//! The dogecoind block-index snapshot: status checks and the `build-snapshot` subcommand.

use std::fs::{self, File};
use std::io::{self, Read};
use std::path::{Path as FsPath, PathBuf};
use std::process::Stdio;

use tracing::{info, warn};
use uuid::Uuid;

use crate::config::{default_network, Config};
use crate::dogecoind::{ensure_dogecoind_capabilities, SNAPSHOT_CAPABILITY};
use crate::source::source_base_datadir;

/// Block-index snapshot root of the source node, resolved the way dogecoind
/// resolves it for `-datadir=<base>`: the first existing `shadow-snapshots`
/// directory in the base datadir or its parent, else `<base>/shadow-snapshots`.
/// Instances read `<root>/<network>/blockindex.dat` in place (read-only, at
/// startup only), so it is shared rather than copied per instance.
pub(crate) fn source_snapshot_root(source_datadir: &FsPath, network: &str) -> Option<PathBuf> {
    let base = source_base_datadir(source_datadir, network)?;
    let candidates = [
        Some(base.join("shadow-snapshots")),
        base.parent().map(|parent| parent.join("shadow-snapshots")),
    ];
    Some(
        candidates
            .into_iter()
            .flatten()
            .find(|candidate| candidate.is_dir())
            .unwrap_or_else(|| base.join("shadow-snapshots")),
    )
}

/// Snapshot format dogecoind `shadowfork-snapshot-v3` reads.
const SNAPSHOT_FORMAT_VERSION: u32 = 3;
const SNAPSHOT_MAGIC: &[u8; 8] = b"sfblkidx";

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum SnapshotFileStatus {
    /// Header says format 3. Integrity and freshness are checked by dogecoind.
    Compatible,
    Missing,
    /// Readable but not a format-3 snapshot (`None`: not a snapshot at all).
    WrongFormat(Option<u32>),
    Unreadable(String),
}

/// Header compatibility check of a snapshot file (magic + format version). It
/// does not establish integrity or freshness: dogecoind checks those and falls
/// back to the normal block-index load when they don't hold.
pub(crate) fn snapshot_file_status(path: &FsPath) -> SnapshotFileStatus {
    let mut file = match File::open(path) {
        Ok(file) => file,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return SnapshotFileStatus::Missing,
        Err(e) => return SnapshotFileStatus::Unreadable(e.to_string()),
    };
    let mut header = [0u8; 12];
    if let Err(e) = file.read_exact(&mut header) {
        return if e.kind() == io::ErrorKind::UnexpectedEof {
            SnapshotFileStatus::WrongFormat(None)
        } else {
            SnapshotFileStatus::Unreadable(e.to_string())
        };
    }
    if &header[..8] != SNAPSHOT_MAGIC {
        return SnapshotFileStatus::WrongFormat(None);
    }
    let version = u32::from_le_bytes([header[8], header[9], header[10], header[11]]);
    if version == SNAPSHOT_FORMAT_VERSION {
        SnapshotFileStatus::Compatible
    } else {
        SnapshotFileStatus::WrongFormat(Some(version))
    }
}

/// Source snapshot file for this config, if the network has one.
fn source_snapshot_file(config: &Config) -> Option<PathBuf> {
    source_snapshot_root(&config.source_datadir, &config.network)
        .map(|root| root.join(&config.network).join("blockindex.dat"))
}

/// One log line per create saying whether the fork can start from the snapshot.
pub(crate) fn log_source_snapshot_status(config: &Config, instance_id: Uuid, use_snapshot: bool) {
    if !use_snapshot {
        info!(
            "Block-index snapshot disabled for instance {} by request",
            instance_id
        );
        return;
    }
    let Some(path) = source_snapshot_file(config) else {
        return;
    };
    let hint =
        "build one with `shadow-orchestrator build-snapshot` while the source node is stopped; \
                until then dogecoind uses the normal (slower) block-index load";
    match snapshot_file_status(&path) {
        SnapshotFileStatus::Compatible => info!(
            "Instance {} will load its block index with the snapshot {}",
            instance_id,
            path.display()
        ),
        SnapshotFileStatus::Missing => warn!(
            "No block-index snapshot at {} for instance {}; {}",
            path.display(),
            instance_id,
            hint
        ),
        SnapshotFileStatus::WrongFormat(version) => warn!(
            "Block-index snapshot {} is not format {} (found {:?}) and will be ignored for instance {}; {}",
            path.display(),
            SNAPSHOT_FORMAT_VERSION,
            version,
            instance_id,
            hint
        ),
        SnapshotFileStatus::Unreadable(e) => warn!(
            "Cannot read block-index snapshot {} for instance {}: {}; dogecoind will use the normal block-index load",
            path.display(),
            instance_id,
            e
        ),
    }
}

/// Arguments of `shadow-orchestrator build-snapshot`: only `--conf <path>`. No
/// pass-through: dogecoind takes the last occurrence of an option, so extra
/// arguments could silently change the datadir, network, root or mode.
fn parse_build_snapshot_args(args: &[String]) -> Result<Option<PathBuf>, String> {
    match args {
        [] => Ok(None),
        [flag, path] if flag == "--conf" && !path.is_empty() => Ok(Some(PathBuf::from(path))),
        _ => Err(
            "usage: shadow-orchestrator build-snapshot [--conf <source dogecoin.conf>]\n\
             Reads DOGECOIND_PATH, SOURCE_DATADIR and NETWORK from the environment. \
             The source node must be stopped."
                .to_string(),
        ),
    }
}

/// dogecoind arguments that build the source snapshot into `root`. Every
/// network selector is pinned so a conf file can't switch the chain.
fn build_snapshot_argv(
    base_datadir: &FsPath,
    network: &str,
    root: &FsPath,
    conf: Option<&FsPath>,
) -> Vec<String> {
    let mut argv = vec![format!("-datadir={}", base_datadir.display())];
    if let Some(conf) = conf {
        argv.push(format!("-conf={}", conf.display()));
    }
    argv.extend([
        "-shadowfork=0".to_string(),
        format!("-testnet={}", u8::from(network == "test")),
        format!("-regtest={}", u8::from(network == "regtest")),
        // Instances run with txindex=1; dogecoind refuses a changed txindex setting.
        "-txindex=1".to_string(),
        "-daemon=0".to_string(),
        "-server=0".to_string(),
        "-listen=0".to_string(),
        "-printtoconsole=1".to_string(),
        format!("-shadowforksnapshotroot={}", root.display()),
        "-buildshadowforksnapshot=1".to_string(),
    ]);
    argv
}

/// Build (or refresh) the source node's block-index snapshot with
/// `dogecoind -buildshadowforksnapshot`. Its normal chainstate open also
/// consumes the stopped source's WAL, avoiding recovery in every future copy.
/// The source node must be stopped:
/// dogecoind takes the datadir lock and refuses while the node runs. This never
/// stops or signals any process.
pub(crate) fn build_source_snapshot(
    dogecoind: &FsPath,
    source_datadir: &FsPath,
    network: &str,
    conf: Option<&FsPath>,
) -> anyhow::Result<PathBuf> {
    use std::os::unix::fs::MetadataExt;

    let base = source_base_datadir(source_datadir, network).ok_or_else(|| {
        anyhow::anyhow!(
            "NETWORK must be main, test or regtest (got {:?}) and SOURCE_DATADIR must have a parent",
            network
        )
    })?;
    let capabilities = ensure_dogecoind_capabilities(dogecoind)?;
    if !capabilities.snapshot_v3 {
        anyhow::bail!(
            "{} does not advertise {}; build dogecoind from DogeOS69/dogecoin feat/shadow \
             (with the v3 snapshot) and --enable-shadowfork",
            dogecoind.display(),
            SNAPSHOT_CAPABILITY
        );
    }
    let root = source_snapshot_root(source_datadir, network)
        .ok_or_else(|| anyhow::anyhow!("no snapshot root for network {}", network))?;
    fs::create_dir_all(&root)
        .map_err(|e| anyhow::anyhow!("cannot create {}: {}", root.display(), e))?;
    let output_path = root.join(network).join("blockindex.dat");

    // dogecoind replaces the file by renaming a unique temp file over it, so a
    // successful build always leaves a new inode. Holding the old file open
    // keeps its inode from being reused meanwhile.
    let previous = File::open(&output_path).ok();
    let previous_identity = previous
        .as_ref()
        .and_then(|file| file.metadata().ok())
        .map(|meta| (meta.dev(), meta.ino()));

    let argv = build_snapshot_argv(&base, network, &root, conf);
    info!("Running {} {}", dogecoind.display(), argv.join(" "));
    let output = std::process::Command::new(dogecoind)
        .args(&argv)
        .stdin(Stdio::null())
        .output()
        .map_err(|e| anyhow::anyhow!("cannot run {}: {}", dogecoind.display(), e))?;
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    for line in text.lines() {
        info!("dogecoind: {}", line);
    }
    if !output.status.success() {
        if text.contains("Cannot obtain a lock") {
            anyhow::bail!(
                "the source datadir {} is locked: the source node is running (or another process \
                 uses the datadir). Stop it first; this command never stops it",
                base.display()
            );
        }
        let tail: Vec<&str> = text.lines().rev().take(15).collect();
        anyhow::bail!(
            "dogecoind -buildshadowforksnapshot failed ({}):\n{}",
            output.status,
            tail.into_iter().rev().collect::<Vec<_>>().join("\n")
        );
    }

    let new_identity = fs::metadata(&output_path)
        .map(|meta| (meta.dev(), meta.ino()))
        .map_err(|e| {
            anyhow::anyhow!(
                "dogecoind exited without writing {}: {}",
                output_path.display(),
                e
            )
        })?;
    drop(previous);
    if previous_identity == Some(new_identity) {
        anyhow::bail!(
            "dogecoind exited successfully but {} was not replaced",
            output_path.display()
        );
    }
    match snapshot_file_status(&output_path) {
        SnapshotFileStatus::Compatible => Ok(output_path),
        status => anyhow::bail!(
            "{} is not a format {} snapshot after the build: {:?}",
            output_path.display(),
            SNAPSHOT_FORMAT_VERSION,
            status
        ),
    }
}

/// `shadow-orchestrator build-snapshot [--conf <path>]`: an explicit admin step,
/// run while the source node is stopped.
pub(crate) fn run_build_snapshot_command(args: &[String]) -> anyhow::Result<()> {
    let conf = parse_build_snapshot_args(args).map_err(anyhow::Error::msg)?;
    let dogecoind = PathBuf::from(
        std::env::var("DOGECOIND_PATH")
            .unwrap_or_else(|_| "/opt/dogecoin/bin/dogecoind".to_string()),
    );
    let source_datadir = PathBuf::from(
        std::env::var("SOURCE_DATADIR")
            .map_err(|_| anyhow::anyhow!("SOURCE_DATADIR is required"))?,
    );
    let network = default_network();
    let path = build_source_snapshot(&dogecoind, &source_datadir, &network, conf.as_deref())?;
    let size = fs::metadata(&path).map(|meta| meta.len()).unwrap_or(0);
    info!(
        "Block-index snapshot written: {} ({} bytes). Instances created from now on use it; \
         restart the source node.",
        path.display(),
        size
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::{Path as FsPath, PathBuf};

    use crate::dogecoind::SNAPSHOT_CAPABILITY;
    use crate::test_support::write_executable;

    #[test]
    fn source_snapshot_root_mirrors_dogecoind_resolution() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let top = tempdir.path().join("top");
        let base = top.join("dogecoin-data");
        fs::create_dir_all(base.join("testnet3")).expect("dirs");

        // Nothing exists yet: <base>/shadow-snapshots.
        assert_eq!(
            source_snapshot_root(&base.join("testnet3"), "test"),
            Some(base.join("shadow-snapshots"))
        );
        assert_eq!(
            source_snapshot_root(&base.join("regtest"), "regtest"),
            Some(base.join("shadow-snapshots"))
        );
        assert_eq!(
            source_snapshot_root(&base, "main"),
            Some(base.join("shadow-snapshots"))
        );
        // Only the parent has one: shared by sibling datadirs.
        fs::create_dir_all(top.join("shadow-snapshots")).expect("parent root");
        assert_eq!(
            source_snapshot_root(&base.join("testnet3"), "test"),
            Some(top.join("shadow-snapshots"))
        );
        // The base datadir's own root wins.
        fs::create_dir_all(base.join("shadow-snapshots")).expect("base root");
        assert_eq!(
            source_snapshot_root(&base.join("testnet3"), "test"),
            Some(base.join("shadow-snapshots"))
        );
        assert_eq!(source_snapshot_root(&base, "bogus"), None);
    }

    #[test]
    fn snapshot_file_status_checks_the_header_only() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let path = tempdir.path().join("blockindex.dat");
        assert_eq!(snapshot_file_status(&path), SnapshotFileStatus::Missing);

        let header = |version: u32| {
            let mut bytes = b"sfblkidx".to_vec();
            bytes.extend_from_slice(&version.to_le_bytes());
            bytes.extend_from_slice(&[0u8; 64]);
            bytes
        };
        fs::write(&path, header(3)).expect("write");
        assert_eq!(snapshot_file_status(&path), SnapshotFileStatus::Compatible);
        fs::write(&path, header(2)).expect("write");
        assert_eq!(
            snapshot_file_status(&path),
            SnapshotFileStatus::WrongFormat(Some(2))
        );
        fs::write(&path, b"sfblk").expect("write");
        assert_eq!(
            snapshot_file_status(&path),
            SnapshotFileStatus::WrongFormat(None)
        );
        fs::write(&path, b"not a snapshot at all").expect("write");
        assert_eq!(
            snapshot_file_status(&path),
            SnapshotFileStatus::WrongFormat(None)
        );
    }

    #[test]
    fn build_snapshot_args_accept_only_conf() {
        let args = |list: &[&str]| list.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert_eq!(parse_build_snapshot_args(&[]), Ok(None));
        assert_eq!(
            parse_build_snapshot_args(&args(&["--conf", "/config/dogecoin.conf"])),
            Ok(Some(PathBuf::from("/config/dogecoin.conf")))
        );
        for bad in [
            &["--conf"][..],
            &["--conf", ""],
            &["--conf", "/a", "--conf", "/b"],
            &["-datadir=/elsewhere"],
            &["-buildshadowforksnapshot=0"],
            &["-nobuildshadowforksnapshot"],
            &["--shadowforksnapshotroot=/x"],
            &["-daemon=1"],
            &["--", "-testnet=0"],
        ] {
            assert!(parse_build_snapshot_args(&args(bad)).is_err(), "{:?}", bad);
        }
    }

    #[test]
    fn build_snapshot_argv_pins_network_and_mode() {
        let base = FsPath::new("/data");
        let root = FsPath::new("/data/shadow-snapshots");
        let argv = build_snapshot_argv(base, "test", root, Some(FsPath::new("/config/d.conf")));
        assert_eq!(argv[0], "-datadir=/data");
        assert_eq!(argv[1], "-conf=/config/d.conf");
        for expected in [
            "-shadowfork=0",
            "-testnet=1",
            "-regtest=0",
            "-txindex=1",
            "-daemon=0",
            "-server=0",
            "-listen=0",
            "-shadowforksnapshotroot=/data/shadow-snapshots",
            "-buildshadowforksnapshot=1",
        ] {
            assert!(
                argv.iter().any(|arg| arg == expected),
                "{} in {:?}",
                expected,
                argv
            );
        }
        let main = build_snapshot_argv(base, "main", root, None);
        assert!(main.iter().any(|arg| arg == "-testnet=0"));
        assert!(main.iter().any(|arg| arg == "-regtest=0"));
        assert!(!main.iter().any(|arg| arg.starts_with("-conf=")));
        let regtest = build_snapshot_argv(base, "regtest", root, None);
        assert!(regtest.iter().any(|arg| arg == "-testnet=0"));
        assert!(regtest.iter().any(|arg| arg == "-regtest=1"));
    }

    /// Fake dogecoind for build_source_snapshot: `-version` prints $CAPS; a build
    /// run does what $MODE says.
    #[test]
    fn build_source_snapshot_checks_exit_identity_and_format() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let base = tempdir.path().join("base");
        fs::create_dir_all(base.join("regtest")).expect("source");
        let fake = tempdir.path().join("dogecoind");
        let mode_file = tempdir.path().join("mode");
        let caps_file = tempdir.path().join("caps");
        write_executable(
            &fake,
            &format!(
                r#"#!/bin/sh
if [ "$1" = "-version" ]; then echo "Shadow fork capabilities: $(cat {caps})"; exit 0; fi
root=""
for arg in "$@"; do case "$arg" in -shadowforksnapshotroot=*) root="${{arg#*=}}";; esac; done
out="$root/regtest/blockindex.dat"
case "$(cat {mode})" in
  v3) mkdir -p "$root/regtest"; printf 'sfblkidx\003\000\000\000' > "$out.tmp"; mv "$out.tmp" "$out";;
  v2) mkdir -p "$root/regtest"; printf 'sfblkidx\002\000\000\000' > "$out.tmp"; mv "$out.tmp" "$out";;
  noop) ;;
  locked) echo "Error: Cannot obtain a lock on data directory $root. Dogecoin Core is probably already running."; exit 1;;
  denied) echo "Error: Permission denied"; exit 1;;
esac
"#,
                caps = caps_file.display(),
                mode = mode_file.display()
            ),
        );
        let set = |caps: &str, mode: &str| {
            fs::write(&caps_file, caps).expect("caps");
            fs::write(&mode_file, mode).expect("mode");
        };
        let v3_caps = "shadowfork-flags-v2 shadowfork-cut-v1 shadowfork-snapshot-v3";
        let source = base.join("regtest");
        let build = || build_source_snapshot(&fake, &source, "regtest", None);

        set("shadowfork-flags-v2 shadowfork-cut-v1", "v3");
        let err = build().expect_err("binary without v3 refused");
        assert!(err.to_string().contains(SNAPSHOT_CAPABILITY), "{}", err);

        set(v3_caps, "locked");
        let err = build().expect_err("running source refused");
        assert!(err.to_string().contains("never stops it"), "{}", err);

        set(v3_caps, "denied");
        let err = build().expect_err("other failure");
        assert!(err.to_string().contains("Permission denied"), "{}", err);
        assert!(!err.to_string().contains("never stops it"), "{}", err);

        set(v3_caps, "v3");
        let path = build().expect("first build");
        assert_eq!(path, base.join("shadow-snapshots/regtest/blockindex.dat"));
        // A rebuild replaces the file; an exit without a new file is an error even
        // though a valid v3 file is already there.
        build().expect("rebuild");
        set(v3_caps, "noop");
        let err = build().expect_err("existing file is not a fresh build");
        assert!(err.to_string().contains("not replaced"), "{}", err);
        set(v3_caps, "v2");
        let err = build().expect_err("wrong format");
        assert!(err.to_string().contains("not a format 3"), "{}", err);

        let err = build_source_snapshot(&fake, &source, "bogus", None).expect_err("network");
        assert!(err.to_string().contains("NETWORK"), "{}", err);
    }
}
