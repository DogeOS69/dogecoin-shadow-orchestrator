//! Append-only JSONL audit log of instance lifecycle and cleanup events.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path as FsPath, PathBuf};
use std::sync::Mutex;
use std::time::SystemTime;

use serde_json::json;
use tracing::warn;

use crate::config::Config;
use crate::instance::{PreparedVolumeInstanceState, ShadowInstance};

const AUDIT_DIR_NAME: &str = "audit";
const AUDIT_FILE_NAME: &str = "shadowfork-events.jsonl";
const MAX_AUDIT_TAIL_BYTES: usize = 16 * 1024 * 1024;
static AUDIT_APPEND_LOCK: Mutex<()> = Mutex::new(());
pub(crate) fn audit_log_path(config: &Config) -> PathBuf {
    config
        .instance
        .data_root
        .join(AUDIT_DIR_NAME)
        .join(AUDIT_FILE_NAME)
}

fn unix_timestamp_millis() -> u128 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|duration| duration.as_millis())
        .unwrap_or(0)
}

fn prepared_volume_audit_json(prepared: &PreparedVolumeInstanceState) -> serde_json::Value {
    json!({
        "namespace": prepared.namespace,
        "service_name": prepared.service_name,
        "pod_name": prepared.pod_name,
        "pvc_name": prepared.pvc_name,
        "pv_name": prepared.pv_name,
        "volume_id": prepared.volume_id,
        "availability_zone": prepared.availability_zone,
        "resource_scope": prepared.resource_scope,
        "base_height": prepared.base_height,
    })
}

pub(crate) fn instance_audit_json(instance: &ShadowInstance) -> serde_json::Value {
    json!({
        "id": instance.id,
        "name": instance.name,
        "backend": instance.backend,
        "requested_fork_height": instance.requested_fork_height,
        "fork_height": instance.fork_height,
        "rpc_port": instance.rpc_port,
        "p2p_port": instance.p2p_port,
        "rpc_host": instance.rpc_host,
        "status": instance.status,
        "prepared_volume": instance
            .prepared_volume
            .as_ref()
            .map(prepared_volume_audit_json),
    })
}

pub(crate) fn append_audit_event(config: &Config, mut event: serde_json::Value) {
    if let Some(object) = event.as_object_mut() {
        object.insert("ts_ms".to_string(), json!(unix_timestamp_millis()));
    }

    let path = audit_log_path(config);
    let result = (|| -> anyhow::Result<()> {
        let mut record = serde_json::to_vec(&event)?;
        record.push(b'\n');
        // Serialize the whole append, not the serializer's individual writes.
        let _guard = AUDIT_APPEND_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let mut file = OpenOptions::new().create(true).append(true).open(&path)?;
        file.write_all(&record)?;
        Ok(())
    })();

    if let Err(error) = result {
        warn!(
            "Failed to append shadowfork audit event to {}: {}",
            path.display(),
            error
        );
    }
}

pub(crate) fn read_recent_audit_events(
    path: &FsPath,
    limit: usize,
) -> io::Result<Vec<serde_json::Value>> {
    let mut file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    let mut cursor = file.metadata()?.len();
    let mut chunks = Vec::new();
    let mut newline_count = 0;
    let mut required_newlines = limit.saturating_add(1);
    let mut total = 0;
    // Read from the end so the request cost depends on the requested tail.
    // One extra newline lets us discard a partial first record/UTF-8 sequence.
    while cursor > 0 && newline_count < required_newlines {
        let size = cursor.min(8192) as usize;
        if total + size > MAX_AUDIT_TAIL_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "requested audit tail exceeds 16 MiB read budget",
            ));
        }
        cursor -= size as u64;
        file.seek(SeekFrom::Start(cursor))?;
        let mut chunk = vec![0; size];
        file.read_exact(&mut chunk)?;
        if chunks.is_empty() && chunk.last() != Some(&b'\n') {
            required_newlines = limit;
        }
        newline_count += chunk.iter().filter(|byte| **byte == b'\n').count();
        total += size;
        chunks.push(chunk);
    }
    let bytes: Vec<u8> = chunks.into_iter().rev().flatten().collect();
    let start = if cursor > 0 {
        bytes
            .iter()
            .position(|byte| *byte == b'\n')
            .map(|index| index + 1)
            .unwrap_or(bytes.len())
    } else {
        0
    };
    let raw = String::from_utf8_lossy(&bytes[start..]);
    let mut events: Vec<serde_json::Value> = raw
        .lines()
        .rev()
        .take(limit)
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect();
    events.reverse();
    Ok(events)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use std::fs::{self, File};
    use std::io::{self, Seek, SeekFrom, Write};

    use serde_json::json;

    use crate::test_support::test_config;

    #[test]
    fn concurrent_audit_events_remain_complete_jsonl_records() {
        let dir = tempfile::tempdir().unwrap();
        let config = test_config(dir.path().into());
        let barrier = std::sync::Barrier::new(8);
        std::thread::scope(|scope| {
            for writer in 0..8 {
                let config = &config;
                let barrier = &barrier;
                scope.spawn(move || {
                    barrier.wait();
                    for sequence in 0..50 {
                        append_audit_event(
                            config,
                            json!({"event":"concurrent", "writer":writer,
                            "sequence":sequence, "payload":"test".repeat(100)}),
                        );
                    }
                });
            }
        });
        let raw = fs::read_to_string(audit_log_path(&config)).unwrap();
        let mut seen = HashSet::new();
        for line in raw.lines() {
            let event: serde_json::Value = serde_json::from_str(line).expect("whole JSONL record");
            assert!(event["ts_ms"].is_number());
            assert!(seen.insert((
                event["writer"].as_u64().unwrap(),
                event["sequence"].as_u64().unwrap()
            )));
        }
        assert_eq!(seen.len(), 400);
    }

    #[test]
    fn audit_tail_reads_recent_records_without_loading_old_history() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("events.jsonl");
        assert!(read_recent_audit_events(&path, 1).unwrap().is_empty());
        let mut file = File::create(&path).unwrap();
        // A sparse, invalid historical prefix larger than the read budget must
        // not affect a small request for complete, valid recent records.
        file.write_all(&[0xff]).unwrap();
        file.set_len((MAX_AUDIT_TAIL_BYTES + 8192) as u64).unwrap();
        file.seek(SeekFrom::End(0)).unwrap();
        file.write_all(
            "\n{\"sequence\":1}\n{\"sequence\":2,\"name\":\"🐕\"}\n{\"sequence\":3}".as_bytes(),
        )
        .unwrap();
        assert_eq!(
            read_recent_audit_events(&path, 2).unwrap(),
            vec![json!({"sequence":2,"name":"🐕"}), json!({"sequence":3})]
        );
        file.write_all(b"\npartial-record").unwrap();
        assert_eq!(
            read_recent_audit_events(&path, 2).unwrap(),
            vec![json!({"sequence":3})]
        );
        file.set_len((MAX_AUDIT_TAIL_BYTES + 8192) as u64).unwrap();
        file.seek(SeekFrom::End(0)).unwrap();
        file.write_all(b"\n{\"sequence\":4}").unwrap();
        assert_eq!(
            read_recent_audit_events(&path, 1).unwrap(),
            vec![json!({"sequence":4})]
        );
    }

    #[test]
    fn audit_tail_rejects_oversized_record_with_bounded_read_budget() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("events.jsonl");
        File::create(&path)
            .unwrap()
            .set_len((MAX_AUDIT_TAIL_BYTES + 8192) as u64)
            .unwrap();
        assert_eq!(
            read_recent_audit_events(&path, 1).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }
}
