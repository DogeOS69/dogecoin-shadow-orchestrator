//! Instance lifecycle operations: deletion, bulk operations, cleanup, and orphan recovery.
//!
//! This module extracts instance lifecycle management from main.rs to:
//! - Enable bulk delete operations
//! - Support orphan recovery at startup
//! - Provide automatic cleanup of old failed instances

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use serde::{Deserialize, Serialize};
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::{AppState, Config, InstanceStatus, ShadowInstance};

// ============================================================================
// Metadata Persistence
// ============================================================================

const METADATA_FILE: &str = "metadata.json";

/// Persisted instance metadata for orphan recovery.
///
/// Written to `metadata.json` in the instance datadir after the instance
/// is fully initialized (status=Running). Enables reconstructing instance
/// state after orchestrator restart.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InstanceMetadata {
    pub name: String,
    pub fork_height: u64,
    pub rpc_port: u16,
    pub p2p_port: u16,
    pub rpc_user: String,
    pub rpc_password: String,
    pub pid: Option<u32>,
    pub created_at_secs: u64, // SystemTime as unix timestamp
}

impl InstanceMetadata {
    /// Create metadata from a running instance.
    pub fn from_instance(inst: &ShadowInstance) -> Self {
        Self {
            name: inst.name.clone(),
            fork_height: inst.fork_height,
            rpc_port: inst.rpc_port,
            p2p_port: inst.p2p_port,
            rpc_user: inst.rpc_user.clone(),
            rpc_password: inst.rpc_password.clone(),
            pid: inst.pid,
            created_at_secs: inst
                .created_at
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs(),
        }
    }

    /// Write metadata.json to instance datadir (atomic: temp + rename).
    pub fn save(&self, datadir: &Path) -> std::io::Result<()> {
        let target = datadir.join(METADATA_FILE);
        let temp = datadir.join(".metadata.json.tmp");

        let json = serde_json::to_string_pretty(self)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;

        std::fs::write(&temp, &json)?;
        if let Err(e) = std::fs::rename(&temp, &target) {
            // Log temp cleanup failure but prioritize returning the rename error
            if let Err(cleanup_err) = std::fs::remove_file(&temp) {
                warn!("Failed to clean up temp file {:?}: {}", temp, cleanup_err);
            }
            return Err(e);
        }
        Ok(())
    }

    /// Load metadata.json from instance datadir.
    pub fn load(datadir: &Path) -> std::io::Result<Self> {
        let path = datadir.join(METADATA_FILE);
        let content = std::fs::read_to_string(&path)?;
        serde_json::from_str(&content)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
    }
}

// ============================================================================
// Bulk Delete
// ============================================================================

/// Delete filter criteria (AND logic).
///
/// All specified criteria must match for an instance to be deleted.
/// Use `all=true` to delete all instances regardless of other filters.
#[derive(Debug, Clone, Default)]
pub struct DeleteFilter {
    pub older_than_hours: Option<u64>,
    pub status: Option<InstanceStatus>,
    pub all: bool,
}

impl DeleteFilter {
    /// Returns true if ANY filter criterion is set (safe to execute).
    ///
    /// Empty filters require explicit `all=true` to prevent accidental mass deletion.
    pub fn has_criteria(&self) -> bool {
        self.all || self.older_than_hours.is_some() || self.status.is_some()
    }

    /// Check if instance matches ALL filter criteria.
    pub fn matches(&self, instance: &ShadowInstance) -> bool {
        if self.all {
            return true; // `all` overrides other filters
        }

        let mut matches = true;

        if let Some(hours) = self.older_than_hours {
            let cutoff = hours
                .checked_mul(3600)
                .and_then(|secs| SystemTime::now().checked_sub(Duration::from_secs(secs)));
            // None if checked_mul overflowed (hours too large) or checked_sub
            // exceeded SystemTime range. Either way the cutoff is unreachable,
            // so treat as "match all" since every instance is older.
            matches = matches
                && cutoff.map_or(true, |cutoff| instance.created_at < cutoff);
        }

        if let Some(ref status) = self.status {
            matches = matches && instance.status == *status;
        }

        matches
    }
}

/// Result of bulk delete operation.
#[derive(Debug, Serialize)]
pub struct BulkDeleteResult {
    pub deleted: Vec<Uuid>,
    pub count: usize,
}

/// Errors that can occur during lifecycle operations.
#[derive(Debug)]
pub enum LifecycleError {
    NotFound(Uuid),
    StopFailed(String),
    IoError(std::io::Error),
}

/// Delete a single instance by ID.
///
/// Extracted from the delete_instance handler to enable reuse in bulk operations.
/// PRESERVES current behavior: logs errors but returns Ok on stop/cleanup failures.
pub async fn delete_instance_by_id(state: &Arc<AppState>, id: Uuid) -> Result<(), LifecycleError> {
    // Remove from map first
    let mut instance = {
        let mut instances = state.instances.write().await;
        instances
            .remove(&id)
            .ok_or(LifecycleError::NotFound(id))?
    };

    // Release ports
    state
        .release_ports(instance.rpc_port, instance.p2p_port)
        .await;

    // Stop process (log errors, don't fail - matches current behavior)
    if instance.pid.is_some() {
        if let Err(e) = crate::stop_instance_process(&state.config, &mut instance).await {
            warn!("Error stopping instance {}: {}", id, e);
        }
    }

    // Cleanup datadir with explicit logging
    // Check exists() first to match current behavior and avoid spurious warnings
    if instance.datadir.exists() {
        if let Err(e) = std::fs::remove_dir_all(&instance.datadir) {
            warn!(
                "Failed to remove datadir {:?}: {}",
                instance.datadir, e
            );
        }
    }

    info!(
        "Deleted shadow fork instance: {} ({})",
        instance.name, id
    );
    Ok(())
}

/// Delete multiple instances matching filter.
///
/// Best-effort: collects results, ignores individual failures.
/// Returns the list of successfully deleted instance IDs.
pub async fn delete_instances_bulk(
    state: &Arc<AppState>,
    filter: DeleteFilter,
) -> BulkDeleteResult {
    // Collect matching IDs first (don't hold lock during deletion)
    let ids_to_delete: Vec<Uuid> = {
        let instances = state.instances.read().await;
        instances
            .iter()
            .filter(|(_, inst)| filter.matches(inst))
            .map(|(id, _)| *id)
            .collect()
    };

    let mut deleted = Vec::new();

    for id in ids_to_delete {
        match delete_instance_by_id(state, id).await {
            Ok(()) => deleted.push(id),
            Err(LifecycleError::NotFound(_)) => {
                // Race condition: already deleted, skip
            }
            Err(e) => {
                warn!("Failed to delete instance {}: {:?}", id, e);
            }
        }
    }

    let count = deleted.len();
    BulkDeleteResult { deleted, count }
}

// ============================================================================
// Orphan Recovery (Linux-only: requires /proc)
// ============================================================================

/// Result of orphan scanning.
#[derive(Debug)]
pub struct OrphanedInstance {
    pub id: Uuid,
    pub datadir: PathBuf,
    pub metadata: Option<InstanceMetadata>,
    pub running_pid: Option<u32>,
}

/// Result of orphan recovery operation.
#[derive(Debug, Default)]
pub struct OrphanRecoveryResult {
    pub recovered: usize,
    pub cleaned: usize,
    pub errors: Vec<String>,
}

/// Check if a process is still running.
/// Linux-only: checks if /proc/{pid} exists.
fn is_process_running(pid: u32) -> bool {
    Path::new(&format!("/proc/{}", pid)).exists()
}

/// Wait for a process to terminate with timeout.
/// Returns true if process terminated, false if timeout.
/// Uses async sleep to avoid blocking the tokio runtime.
async fn wait_for_process_exit(pid: u32, timeout: Duration) -> bool {
    let start = std::time::Instant::now();
    let poll_interval = Duration::from_millis(100);

    while start.elapsed() < timeout {
        if !is_process_running(pid) {
            return true;
        }
        tokio::time::sleep(poll_interval).await;
    }
    false
}

/// Check if a PID is running dogecoind with the specified datadir.
/// Linux-only: reads /proc/{pid}/cmdline.
fn is_dogecoind_for_datadir(pid: u32, datadir: &Path) -> bool {
    let cmdline_path = format!("/proc/{}/cmdline", pid);
    match std::fs::read(&cmdline_path) {
        Ok(bytes) => {
            // cmdline is null-separated
            let cmdline = String::from_utf8_lossy(&bytes);
            cmdline.contains("dogecoind")
                && cmdline.contains(&datadir.to_string_lossy().to_string())
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
        Err(e) => {
            warn!("Failed to read /proc/{}/cmdline: {}", pid, e);
            false
        }
    }
}

/// Find running dogecoind process for a specific datadir.
/// Linux-only: scans /proc.
fn find_dogecoind_pid_for_datadir(datadir: &Path) -> Option<u32> {
    let proc = match std::fs::read_dir("/proc") {
        Ok(p) => p,
        Err(e) => {
            error!("Cannot read /proc: {} - orphan detection disabled", e);
            return None;
        }
    };

    let mut logged_proc_error = false;
    for entry_result in proc {
        let entry = match entry_result {
            Ok(e) => e,
            Err(e) => {
                if !logged_proc_error {
                    warn!("Error reading /proc entries (suppressing further errors): {}", e);
                    logged_proc_error = true;
                }
                continue;
            }
        };
        let name = entry.file_name();
        let name_str = name.to_string_lossy();

        // Only check numeric directories (PIDs)
        if let Ok(pid) = name_str.parse::<u32>() {
            if is_dogecoind_for_datadir(pid, datadir) {
                return Some(pid);
            }
        }
    }
    None
}

/// Scan data_root for orphaned instance directories.
pub fn scan_orphaned_datadirs(data_root: &Path) -> Vec<OrphanedInstance> {
    let mut orphans = Vec::new();

    let entries = match std::fs::read_dir(data_root) {
        Ok(e) => e,
        Err(e) => {
            warn!("Failed to read data_root {:?}: {}", data_root, e);
            return orphans;
        }
    };

    let mut logged_entry_error = false;
    for entry_result in entries {
        let entry = match entry_result {
            Ok(e) => e,
            Err(e) => {
                if !logged_entry_error {
                    warn!("Error reading entries in {:?} (suppressing further errors): {}", data_root, e);
                    logged_entry_error = true;
                }
                continue;
            }
        };
        let path = entry.path();

        // Only consider directories
        if !path.is_dir() {
            continue;
        }

        // Try to parse directory name as UUID
        let dir_name = entry.file_name();
        let id = match Uuid::parse_str(&dir_name.to_string_lossy()) {
            Ok(id) => id,
            Err(_) => continue, // Not a UUID, skip
        };

        // Try to load metadata
        let metadata = match InstanceMetadata::load(&path) {
            Ok(m) => Some(m),
            Err(e) => {
                warn!("Failed to load metadata from {:?}: {}", path, e);
                None
            }
        };

        // Check for running process
        let running_pid = find_dogecoind_pid_for_datadir(&path);

        orphans.push(OrphanedInstance {
            id,
            datadir: path,
            metadata,
            running_pid,
        });
    }

    orphans
}

/// Validate port is within configured range.
fn is_port_valid(port: u16, config: &Config) -> bool {
    let (start, end) = config.port_range;
    port >= start && port < end
}

/// Recover orphaned instances into the instance map.
///
/// Linux-only: requires /proc for process detection.
/// Called once at startup to re-adopt running instances from a previous
/// orchestrator session and clean up dead orphans.
pub async fn recover_orphaned_instances(state: &Arc<AppState>) -> OrphanRecoveryResult {
    let mut result = OrphanRecoveryResult::default();
    let orphans = scan_orphaned_datadirs(&state.config.data_root);

    for orphan in orphans {
        if let Some(pid) = orphan.running_pid {
            // Running process found - try to re-adopt
            if let Some(meta) = orphan.metadata {
                // Validate ports before accepting
                if !is_port_valid(meta.rpc_port, &state.config)
                    || !is_port_valid(meta.p2p_port, &state.config)
                {
                    result.errors.push(format!(
                        "Orphan {} has invalid ports ({}, {}), cleaning up",
                        orphan.id, meta.rpc_port, meta.p2p_port
                    ));
                    // Kill the process and wait for termination before cleanup
                    match nix::sys::signal::kill(
                        nix::unistd::Pid::from_raw(pid as i32),
                        nix::sys::signal::Signal::SIGTERM,
                    ) {
                        Ok(()) => info!("Sent SIGTERM to orphan pid {}", pid),
                        Err(nix::errno::Errno::ESRCH) => info!("Orphan pid {} already dead", pid),
                        Err(e) => {
                            error!("Failed to send SIGTERM to orphan pid {}: {}", pid, e);
                            result.errors.push(format!("Signal failed for {}: {}", orphan.id, e));
                        }
                    }
                    // Wait up to 10 seconds for graceful shutdown
                    if !wait_for_process_exit(pid, Duration::from_secs(10)).await {
                        // Force kill if SIGTERM didn't work
                        warn!("Process {} didn't terminate, sending SIGKILL", pid);
                        match nix::sys::signal::kill(
                            nix::unistd::Pid::from_raw(pid as i32),
                            nix::sys::signal::Signal::SIGKILL,
                        ) {
                            Ok(()) => info!("Sent SIGKILL to orphan pid {}", pid),
                            Err(nix::errno::Errno::ESRCH) => info!("Orphan pid {} already dead", pid),
                            Err(e) => {
                                error!("Failed to send SIGKILL to orphan pid {}: {}", pid, e);
                                result.errors.push(format!("SIGKILL failed for {}: {}", orphan.id, e));
                            }
                        }
                        // Brief wait for SIGKILL
                        wait_for_process_exit(pid, Duration::from_secs(2)).await;
                    }
                    match std::fs::remove_dir_all(&orphan.datadir) {
                        Ok(()) => {
                            result.cleaned += 1;
                            info!("Cleaned up orphan datadir: {:?}", orphan.datadir);
                        }
                        Err(e) => {
                            error!("Failed to remove orphan datadir {:?}: {}", orphan.datadir, e);
                            result.errors.push(format!("Cleanup failed for {}: {}", orphan.id, e));
                        }
                    }
                    continue;
                }

                // Reserve ports BEFORE inserting instance (check for conflicts)
                {
                    let mut ports = state.allocated_ports.write().await;
                    if ports.contains(&meta.rpc_port) || ports.contains(&meta.p2p_port) {
                        warn!(
                            "Orphan {} has port conflict (rpc:{}, p2p:{}), killing process {} and cleaning up",
                            orphan.id, meta.rpc_port, meta.p2p_port, pid
                        );
                        // Kill the conflicting process (with proper error handling)
                        match nix::sys::signal::kill(
                            nix::unistd::Pid::from_raw(pid as i32),
                            nix::sys::signal::Signal::SIGKILL,
                        ) {
                            Ok(()) => info!("Sent SIGKILL to conflicting orphan pid {}", pid),
                            Err(nix::errno::Errno::ESRCH) => info!("Conflicting orphan pid {} already dead", pid),
                            Err(e) => warn!("Failed to SIGKILL conflicting orphan pid {}: {}", pid, e),
                        }
                        // Wait for process to terminate before removing datadir
                        // Release the lock before async wait
                        drop(ports);
                        wait_for_process_exit(pid, Duration::from_secs(5)).await;
                        // Clean up datadir
                        if let Err(e) = std::fs::remove_dir_all(&orphan.datadir) {
                            warn!("Failed to remove conflicting orphan datadir {:?}: {}", orphan.datadir, e);
                        } else {
                            result.cleaned += 1;
                        }
                        result.errors.push(format!(
                            "Orphan {} ports ({}, {}) conflicted - killed pid {} and cleaned up",
                            orphan.id, meta.rpc_port, meta.p2p_port, pid
                        ));
                        continue;
                    }
                    ports.insert(meta.rpc_port);
                    ports.insert(meta.p2p_port);
                }

                let instance = ShadowInstance {
                    id: orphan.id,
                    name: meta.name.clone(),
                    fork_height: meta.fork_height,
                    rpc_port: meta.rpc_port,
                    p2p_port: meta.p2p_port,
                    datadir: orphan.datadir,
                    rpc_user: meta.rpc_user,
                    rpc_password: meta.rpc_password,
                    pid: Some(pid),
                    created_at: SystemTime::UNIX_EPOCH
                        + Duration::from_secs(meta.created_at_secs),
                    status: InstanceStatus::Running,
                };

                // Insert into instances map
                state.instances.write().await.insert(orphan.id, instance);

                info!(
                    "Recovered orphaned instance {} (pid {})",
                    orphan.id, pid
                );
                result.recovered += 1;
            } else {
                result.errors.push(format!(
                    "Missing metadata for running orphan {}, cannot recover",
                    orphan.id
                ));
                // Don't clean up - there's a running process we can't identify
            }
        } else {
            // No running process - clean up datadir
            info!("Cleaning up dead orphan {}", orphan.id);
            if let Err(e) = std::fs::remove_dir_all(&orphan.datadir) {
                result.errors.push(format!(
                    "Failed to remove {}: {}",
                    orphan.datadir.display(),
                    e
                ));
            } else {
                result.cleaned += 1;
            }
        }
    }

    result
}

// ============================================================================
// Background Cleanup Reaper
// ============================================================================

/// Background task: delete old Failed instances (hourly).
///
/// Runs every hour and deletes instances where:
/// - status == Failed
/// - created_at > 1 week ago
pub async fn cleanup_reaper(state: Arc<AppState>) {
    let mut interval = tokio::time::interval(Duration::from_secs(3600)); // 1 hour

    loop {
        interval.tick().await;

        let filter = DeleteFilter {
            older_than_hours: Some(24 * 7), // 1 week
            status: Some(InstanceStatus::Failed),
            all: false,
        };

        let result = delete_instances_bulk(&state, filter).await;

        if result.count > 0 {
            info!("Reaper cleaned {} old failed instances", result.count);
        }
    }
}

// ============================================================================
// Status Parsing Helper
// ============================================================================

/// Parse status string to InstanceStatus.
/// Returns None for unknown values (caller should reject with 400).
pub fn parse_status(s: &str) -> Option<InstanceStatus> {
    match s.to_lowercase().as_str() {
        "starting" => Some(InstanceStatus::Starting),
        "running" => Some(InstanceStatus::Running),
        "stopped" => Some(InstanceStatus::Stopped),
        "failed" => Some(InstanceStatus::Failed),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_delete_filter_has_criteria() {
        let empty = DeleteFilter::default();
        assert!(!empty.has_criteria());

        let with_hours = DeleteFilter {
            older_than_hours: Some(24),
            ..Default::default()
        };
        assert!(with_hours.has_criteria());

        let with_status = DeleteFilter {
            status: Some(InstanceStatus::Failed),
            ..Default::default()
        };
        assert!(with_status.has_criteria());

        let with_all = DeleteFilter {
            all: true,
            ..Default::default()
        };
        assert!(with_all.has_criteria());
    }

    #[test]
    fn test_parse_status() {
        assert_eq!(parse_status("running"), Some(InstanceStatus::Running));
        assert_eq!(parse_status("RUNNING"), Some(InstanceStatus::Running));
        assert_eq!(parse_status("Running"), Some(InstanceStatus::Running));
        assert_eq!(parse_status("failed"), Some(InstanceStatus::Failed));
        assert_eq!(parse_status("starting"), Some(InstanceStatus::Starting));
        assert_eq!(parse_status("stopped"), Some(InstanceStatus::Stopped));
        assert_eq!(parse_status("invalid"), None);
        assert_eq!(parse_status(""), None);
    }

    #[test]
    fn test_metadata_serialization_roundtrip() {
        let metadata = InstanceMetadata {
            name: "test-instance".to_string(),
            fork_height: 12345,
            rpc_port: 32000,
            p2p_port: 32001,
            rpc_user: "user".to_string(),
            rpc_password: "pass".to_string(),
            pid: Some(1234),
            created_at_secs: 1700000000,
        };

        let json = serde_json::to_string(&metadata).unwrap();
        let parsed: InstanceMetadata = serde_json::from_str(&json).unwrap();

        assert_eq!(metadata.name, parsed.name);
        assert_eq!(metadata.fork_height, parsed.fork_height);
        assert_eq!(metadata.rpc_port, parsed.rpc_port);
        assert_eq!(metadata.p2p_port, parsed.p2p_port);
        assert_eq!(metadata.pid, parsed.pid);
        assert_eq!(metadata.created_at_secs, parsed.created_at_secs);
    }

    /// Helper to create a test instance with specified age and status.
    fn make_test_instance(hours_old: u64, status: InstanceStatus) -> ShadowInstance {
        ShadowInstance {
            id: Uuid::new_v4(),
            name: "test".to_string(),
            fork_height: 1000,
            rpc_port: 32000,
            p2p_port: 32001,
            datadir: PathBuf::from("/tmp/test"),
            rpc_user: "user".to_string(),
            rpc_password: "pass".to_string(),
            pid: None,
            created_at: SystemTime::now() - Duration::from_secs(hours_old * 3600),
            status,
        }
    }

    #[test]
    fn test_delete_filter_matches_all() {
        let filter = DeleteFilter {
            all: true,
            ..Default::default()
        };

        // all=true should match any instance regardless of status or age
        let running = make_test_instance(1, InstanceStatus::Running);
        let failed = make_test_instance(100, InstanceStatus::Failed);
        let starting = make_test_instance(0, InstanceStatus::Starting);

        assert!(filter.matches(&running));
        assert!(filter.matches(&failed));
        assert!(filter.matches(&starting));
    }

    #[test]
    fn test_delete_filter_matches_status_only() {
        let filter = DeleteFilter {
            status: Some(InstanceStatus::Failed),
            ..Default::default()
        };

        let failed = make_test_instance(1, InstanceStatus::Failed);
        let running = make_test_instance(1, InstanceStatus::Running);
        let stopped = make_test_instance(1, InstanceStatus::Stopped);

        assert!(filter.matches(&failed));
        assert!(!filter.matches(&running));
        assert!(!filter.matches(&stopped));
    }

    #[test]
    fn test_delete_filter_matches_older_than_only() {
        let filter = DeleteFilter {
            older_than_hours: Some(24),
            ..Default::default()
        };

        let old = make_test_instance(48, InstanceStatus::Running); // 2 days old
        let recent = make_test_instance(12, InstanceStatus::Running); // 12 hours old
        // Use 23 hours to ensure it's clearly within the threshold
        // (boundary at exactly 24h has timing issues in tests)
        let just_under = make_test_instance(23, InstanceStatus::Running);

        assert!(filter.matches(&old));
        assert!(!filter.matches(&recent));
        assert!(!filter.matches(&just_under));
    }

    #[test]
    fn test_delete_filter_matches_and_logic() {
        // Both status AND older_than must match (AND logic)
        let filter = DeleteFilter {
            older_than_hours: Some(24),
            status: Some(InstanceStatus::Failed),
            all: false,
        };

        // Old + Failed = match
        let old_failed = make_test_instance(48, InstanceStatus::Failed);
        assert!(filter.matches(&old_failed));

        // Old + Running = no match (wrong status)
        let old_running = make_test_instance(48, InstanceStatus::Running);
        assert!(!filter.matches(&old_running));

        // Recent + Failed = no match (not old enough)
        let recent_failed = make_test_instance(12, InstanceStatus::Failed);
        assert!(!filter.matches(&recent_failed));

        // Recent + Running = no match (neither criterion)
        let recent_running = make_test_instance(12, InstanceStatus::Running);
        assert!(!filter.matches(&recent_running));
    }

    #[test]
    fn test_delete_filter_older_than_overflow_does_not_panic() {
        // u64::MAX hours should not panic due to overflow in hours * 3600
        // or underflow in SystemTime::now() - large_duration.
        let filter = DeleteFilter {
            older_than_hours: Some(u64::MAX),
            ..Default::default()
        };

        let instance = make_test_instance(1, InstanceStatus::Running);
        // With overflow protection, an absurdly large cutoff means
        // "match everything older than the dawn of time" — all instances match.
        assert!(filter.matches(&instance));
    }

    #[test]
    fn test_delete_filter_checked_sub_underflow_does_not_panic() {
        // u64::MAX / 3600 passes checked_mul (result fits u64) but the
        // resulting Duration (~1.8e19 seconds) exceeds SystemTime's i64
        // range, so checked_sub returns None. Exercises the fallback path.
        let filter = DeleteFilter {
            older_than_hours: Some(u64::MAX / 3600),
            ..Default::default()
        };

        let instance = make_test_instance(1, InstanceStatus::Running);
        // cutoff is None → map_or(true, ...) → matches everything.
        assert!(filter.matches(&instance));
    }

    #[test]
    fn test_delete_filter_empty_matches_all_but_rejected_by_has_criteria() {
        // An empty filter with no criteria matches everything at the filter level.
        // The protection is in `has_criteria()` which rejects API requests
        // without criteria - this prevents accidental mass deletion.
        let filter = DeleteFilter::default();

        // has_criteria() returns false for empty filter
        assert!(!filter.has_criteria());

        // But matches() returns true for any instance (vacuous truth)
        let running = make_test_instance(1, InstanceStatus::Running);
        let failed = make_test_instance(100, InstanceStatus::Failed);
        assert!(filter.matches(&running));
        assert!(filter.matches(&failed));
    }

    /// Helper to create a test Config with dummy values.
    fn make_test_config() -> crate::Config {
        crate::Config {
            bind_addr: "127.0.0.1:8080".to_string(),
            dogecoind_path: PathBuf::from("/usr/bin/dogecoind"),
            dogecoin_cli_path: PathBuf::from("/usr/bin/dogecoin-cli"),
            data_root: std::env::temp_dir().join("test-shadow-orchestrator"),
            testnet_rpc: crate::RpcConfig {
                host: "127.0.0.1".to_string(),
                port: 44555,
                user: "test".to_string(),
                password: "test".to_string(),
            },
            port_range: (32000, 32100),
            max_instances: 10,
            source_datadir: PathBuf::from("/tmp/testnet3"),
            api_key: None,
        }
    }

    #[tokio::test]
    async fn test_delete_instances_bulk_selection() {
        // Create test state with instances
        let config = make_test_config();
        let state = Arc::new(AppState::new(config));

        // Create test instances with different statuses and ages
        let old_failed = make_test_instance(48, InstanceStatus::Failed);
        let recent_failed = make_test_instance(12, InstanceStatus::Failed);
        let old_running = make_test_instance(48, InstanceStatus::Running);
        let recent_running = make_test_instance(12, InstanceStatus::Running);

        // Store IDs for verification
        let old_failed_id = old_failed.id;
        let recent_failed_id = recent_failed.id;
        let old_running_id = old_running.id;
        let recent_running_id = recent_running.id;

        // Populate the instances map
        {
            let mut instances = state.instances.write().await;
            instances.insert(old_failed.id, old_failed);
            instances.insert(recent_failed.id, recent_failed);
            instances.insert(old_running.id, old_running);
            instances.insert(recent_running.id, recent_running);
        }

        // Test: delete old failed instances (AND logic)
        let filter = DeleteFilter {
            older_than_hours: Some(24),
            status: Some(InstanceStatus::Failed),
            all: false,
        };

        let result = delete_instances_bulk(&state, filter).await;

        // Should only delete old_failed (old AND failed)
        assert_eq!(result.count, 1);
        assert!(result.deleted.contains(&old_failed_id));

        // Verify remaining instances
        let remaining: Vec<Uuid> = state.instances.read().await.keys().cloned().collect();
        assert_eq!(remaining.len(), 3);
        assert!(remaining.contains(&recent_failed_id));
        assert!(remaining.contains(&old_running_id));
        assert!(remaining.contains(&recent_running_id));

        // Test: delete all=true
        let filter_all = DeleteFilter {
            all: true,
            ..Default::default()
        };

        let result_all = delete_instances_bulk(&state, filter_all).await;
        assert_eq!(result_all.count, 3); // The 3 remaining

        // All instances should be gone
        assert!(state.instances.read().await.is_empty());
    }
}
