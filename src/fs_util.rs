//! Private-file and atomic-write helpers shared by the conf writer, credentials and instance metadata.

/// Write `path` so a crash leaves either the old or the new content: temp file in
/// the same directory, fsync, rename, fsync the directory.
/// Create (or truncate) a file readable only by the orchestrator user (0600).
/// Used for files that hold RPC credentials (dogecoin.conf, instance.json).
fn private_file_create(path: &std::path::Path) -> std::io::Result<std::fs::File> {
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
    let file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(path)?;
    // `mode` only applies on creation; tighten a pre-existing file too.
    file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    Ok(file)
}

pub(crate) fn write_file_atomically(path: &std::path::Path, content: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    let dir = path.parent().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "path has no parent directory",
        )
    })?;
    let file_name = path.file_name().ok_or_else(|| {
        std::io::Error::new(std::io::ErrorKind::InvalidInput, "path has no file name")
    })?;
    // Unique per call, so concurrent writers of the same file never share
    // (and truncate) one temp file.
    static TMP_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let mut tmp_name = file_name.to_os_string();
    tmp_name.push(format!(
        ".tmp.{}.{}",
        std::process::id(),
        TMP_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    let tmp_path = dir.join(tmp_name);
    let result = (|| {
        {
            let mut file = private_file_create(&tmp_path)?;
            file.write_all(content)?;
            file.sync_all()?;
        }
        std::fs::rename(&tmp_path, path)?;
        std::fs::File::open(dir)?.sync_all()
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&tmp_path);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::os::unix::fs::PermissionsExt;
    use std::time::SystemTime;

    use uuid::Uuid;

    use crate::instance::persist_instance_metadata;
    use crate::test_support::test_instance;

    #[test]
    fn private_files_are_owner_only() {
        let dir = tempfile::tempdir().unwrap();
        let conf = dir.path().join("dogecoin.conf");
        fs::write(&conf, "old").unwrap();
        fs::set_permissions(&conf, std::fs::Permissions::from_mode(0o644)).unwrap();
        write_file_atomically(&conf, b"rpcpassword=x\n").unwrap();
        assert_eq!(
            fs::metadata(&conf).unwrap().permissions().mode() & 0o777,
            0o600
        );

        let instance = test_instance(
            Uuid::new_v4(),
            "x",
            dir.path().join("inst"),
            SystemTime::UNIX_EPOCH,
        );
        std::fs::create_dir_all(dir.path().join("inst")).unwrap();
        persist_instance_metadata(&instance).unwrap();
        let meta = dir.path().join("inst").join("instance.json");
        assert_eq!(
            fs::metadata(&meta).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }

    // ---------------------------------------------------------------------
    // HTTP-level tests
    // ---------------------------------------------------------------------

    #[test]
    fn atomic_writes_do_not_share_a_temp_file() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("instance.json");
        // A stale fixed-name temp path (here a directory) used to break
        // every later write.
        fs::create_dir_all(dir.path().join("instance.json.tmp")).unwrap();
        write_file_atomically(&target, b"one").unwrap();
        std::thread::scope(|scope| {
            for i in 0..8 {
                let target = &target;
                scope.spawn(move || {
                    write_file_atomically(target, format!("writer-{}", i).as_bytes()).unwrap()
                });
            }
        });
        assert!(fs::read_to_string(&target).unwrap().starts_with("writer-"));
        let leftovers: Vec<_> = fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
            .filter(|name| name.starts_with("instance.json.tmp."))
            .collect();
        assert!(leftovers.is_empty(), "{:?}", leftovers);
    }
}
