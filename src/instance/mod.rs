//! The shadow-fork instance model, its status and the on-disk `instance.json` metadata.

pub(crate) mod backend;
pub(crate) mod health;
pub(crate) mod lifecycle;
pub(crate) mod recovery;
pub(crate) mod state;
pub(crate) mod warm_pool;

use std::path::PathBuf;
use std::time::{Duration, SystemTime};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::config::InstanceBackend;
use crate::fs_util::write_file_atomically;
use crate::process::ChildSlot;

pub(crate) const WARM_INSTANCE_PREFIX: &str = "__warm-";
pub(crate) const WARM_INSTANCE_MARKER: &str = ".warm-pool";

/// What an in-flight lifecycle operation is doing to an instance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OwnerKind {
    Create,
    Start,
    Delete,
}

/// The lifecycle operation that currently owns an instance. While an owner is
/// set, only that operation may clean the instance up or remove it; a DELETE
/// that finds an owner marks the instance `Deleting` and leaves the cleanup to
/// it. `op` never changes during the operation (unlike `generation`), so a
/// panic supervisor can always recognise its own operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Owner {
    pub(crate) kind: OwnerKind,
    pub(crate) op: u64,
}

/// A running shadow fork instance
#[derive(Debug, Clone)]
pub struct ShadowInstance {
    pub id: Uuid,
    pub name: String,
    pub backend: InstanceBackend,
    pub requested_fork_height: Option<u64>,
    pub fork_height: u64,
    pub rpc_port: u16,
    pub p2p_port: u16,
    pub rpc_host: Option<String>,
    pub datadir: PathBuf,
    pub rpc_user: String,
    pub rpc_password: String,
    pub pid: ChildSlot,
    pub prepared_volume: Option<PreparedVolumeInstanceState>,
    pub health_degraded: bool,
    pub runtime_actual_height: Option<u64>,
    pub created_at: SystemTime,
    pub status: InstanceStatus,
    /// Bumped by every status transition. A writer that computed its update
    /// from an older copy (health monitor, forward resume) applies it only if
    /// the generation it read is still current. In memory only.
    pub(crate) generation: u64,
    /// DELETE retains its previous admission count instead of admitting new
    /// capacity. In memory only: recovery turns persisted Deleting into Failed.
    pub(crate) deleting_counted: bool,
    /// The in-flight create, start or delete that owns this instance, if any.
    pub(crate) owner: Option<Owner>,
    /// Consecutive failed prepared-volume health checks, counted under the
    /// same generation guard as the status. In memory only.
    pub(crate) health_failures: u8,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PreparedVolumeInstanceState {
    pub namespace: String,
    pub service_name: String,
    pub pod_name: String,
    pub pvc_name: String,
    pub pv_name: Option<String>,
    pub volume_id: Option<String>,
    #[serde(default)]
    pub availability_zone: Option<String>,
    #[serde(default)]
    pub resource_scope: Option<String>,
    pub base_height: Option<u64>,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct InstanceMetadata {
    version: u32,
    id: Uuid,
    name: String,
    backend: InstanceBackend,
    #[serde(default)]
    pub(crate) requested_fork_height: Option<u64>,
    pub(crate) fork_height: u64,
    rpc_port: u16,
    p2p_port: u16,
    rpc_host: Option<String>,
    rpc_user: String,
    rpc_password: String,
    created_at: u64,
    pub(crate) status: InstanceStatus,
    pub(crate) prepared_volume: Option<PreparedVolumeInstanceState>,
    #[serde(default)]
    health_degraded: bool,
    #[serde(default)]
    runtime_actual_height: Option<u64>,
}

impl From<&ShadowInstance> for InstanceMetadata {
    fn from(inst: &ShadowInstance) -> Self {
        Self {
            version: 1,
            id: inst.id,
            name: inst.name.clone(),
            backend: inst.backend,
            requested_fork_height: inst.requested_fork_height,
            fork_height: inst.fork_height,
            rpc_port: inst.rpc_port,
            p2p_port: inst.p2p_port,
            rpc_host: inst.rpc_host.clone(),
            rpc_user: inst.rpc_user.clone(),
            rpc_password: inst.rpc_password.clone(),
            created_at: inst
                .created_at
                .duration_since(SystemTime::UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0),
            status: inst.status,
            prepared_volume: inst.prepared_volume.clone(),
            health_degraded: inst.health_degraded,
            runtime_actual_height: inst.runtime_actual_height,
        }
    }
}

impl InstanceMetadata {
    pub(crate) fn into_instance(self, datadir: PathBuf) -> anyhow::Result<ShadowInstance> {
        if self.version != 1 {
            anyhow::bail!("unsupported instance metadata version {}", self.version);
        }
        Ok(ShadowInstance {
            id: self.id,
            name: self.name,
            backend: self.backend,
            requested_fork_height: self.requested_fork_height,
            fork_height: self.fork_height,
            rpc_port: self.rpc_port,
            p2p_port: self.p2p_port,
            rpc_host: self.rpc_host,
            datadir,
            rpc_user: self.rpc_user,
            rpc_password: self.rpc_password,
            pid: ChildSlot::default(),
            prepared_volume: self.prepared_volume,
            health_degraded: self.health_degraded,
            runtime_actual_height: self.runtime_actual_height,
            created_at: SystemTime::UNIX_EPOCH + Duration::from_secs(self.created_at),
            status: self.status,
            generation: 0,
            deleting_counted: false,
            owner: None,
            health_failures: 0,
        })
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum InstanceStatus {
    Starting,
    Running,
    /// A warm-pool slot (never in the instance table, never visible).
    Warm,
    Stopped,
    Failed,
    /// A delete is in progress: its cleanup has not finished yet. The instance
    /// keeps its name, ports and datadir until the cleanup owner removes it.
    Deleting,
}

impl ShadowInstance {
    pub(crate) fn counts_towards_instance_limit(&self) -> bool {
        matches!(
            self.status,
            InstanceStatus::Starting | InstanceStatus::Running
        ) || (self.status == InstanceStatus::Deleting && self.deleting_counted)
    }

    /// Record a status transition: bumps the generation so that writers
    /// holding an older copy can no longer apply their update.
    pub(crate) fn transition(&mut self, status: InstanceStatus) {
        if status == InstanceStatus::Deleting && self.status != InstanceStatus::Deleting {
            self.deleting_counted = self.counts_towards_instance_limit();
        }
        self.status = status;
        self.generation += 1;
    }
}

pub(crate) fn instance_age_secs(inst: &ShadowInstance, now: SystemTime) -> u64 {
    now.duration_since(inst.created_at)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

pub(crate) fn is_warm_name(name: &str) -> bool {
    name.starts_with(WARM_INSTANCE_PREFIX)
}

/// Write `instance.json`. The datadir must already exist: this never creates
/// it, so a late writer cannot bring back the datadir of a deleted instance
/// (which restart recovery would then resurrect).
pub(crate) fn persist_instance_metadata(inst: &ShadowInstance) -> anyhow::Result<()> {
    if !inst.datadir.is_dir() {
        anyhow::bail!(
            "datadir {} does not exist; not writing instance metadata",
            inst.datadir.display()
        );
    }
    let metadata = InstanceMetadata::from(inst);
    let bytes = serde_json::to_vec_pretty(&metadata)?;
    write_file_atomically(&inst.datadir.join("instance.json"), &bytes)?;
    #[cfg(test)]
    if FAIL_AFTER_RENAME.lock().unwrap().contains(&inst.datadir) {
        anyhow::bail!("injected directory sync failure after rename");
    }
    Ok(())
}

/// Test-only: datadirs whose metadata write fails after the rename (as a
/// failing directory fsync would): the new file is in place, but the caller
/// sees an error.
#[cfg(test)]
pub(crate) static FAIL_AFTER_RENAME: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashSet<PathBuf>>,
> = std::sync::LazyLock::new(Default::default);

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::time::SystemTime;

    use uuid::Uuid;

    use crate::instance::lifecycle::instance_write_unavailable;
    use crate::prepared_volume::runtime::prepared_runtime_status_for_height;
    use crate::test_support::recovered_prepared_instance;

    #[test]
    fn recovered_prepared_metadata_preserves_forward_import_target_after_disk_reload() {
        let id = Uuid::new_v4();
        let original = recovered_prepared_instance(
            id,
            "disk-recovered-forward",
            PathBuf::from("/tmp/original"),
            200,
            203,
            InstanceStatus::Starting,
        );
        let raw = serde_json::to_string(&InstanceMetadata::from(&original)).expect("metadata json");
        let metadata: InstanceMetadata = serde_json::from_str(&raw).expect("parse metadata");
        let rebuilt = metadata
            .into_instance(PathBuf::from("/tmp/rebuilt"))
            .expect("rebuilt instance");

        assert_eq!(rebuilt.requested_fork_height, Some(203));
        assert_eq!(
            rebuilt
                .prepared_volume
                .as_ref()
                .and_then(|prepared| prepared.base_height),
            Some(200)
        );
        let runtime = prepared_runtime_status_for_height(&rebuilt, 200).expect("runtime status");
        assert_eq!(runtime.status, InstanceStatus::Starting);
        assert_eq!(runtime.forward_import_target, Some(203));
    }

    #[test]
    fn recovered_prepared_metadata_preserves_degraded_health_after_disk_reload() {
        let id = Uuid::new_v4();
        let mut original = recovered_prepared_instance(
            id,
            "disk-recovered-degraded",
            PathBuf::from("/tmp/original"),
            200,
            200,
            InstanceStatus::Running,
        );
        original.health_degraded = true;
        original.runtime_actual_height = Some(199);

        let raw = serde_json::to_string(&InstanceMetadata::from(&original)).expect("metadata json");
        let metadata: InstanceMetadata = serde_json::from_str(&raw).expect("parse metadata");
        let rebuilt = metadata
            .into_instance(PathBuf::from("/tmp/rebuilt"))
            .expect("rebuilt instance");

        assert!(rebuilt.health_degraded);
        assert_eq!(rebuilt.runtime_actual_height, Some(199));
        let (_, code, _) =
            instance_write_unavailable(&rebuilt).expect("degraded instance should block writes");
        assert_eq!(code, "INSTANCE_DEGRADED");
    }

    #[test]
    fn legacy_metadata_without_degraded_fields_recovers_healthy() {
        let id = Uuid::new_v4();
        let raw = serde_json::json!({
            "version": 1,
            "id": id,
            "name": "legacy",
            "backend": "prepared_volume",
            "requested_fork_height": 200,
            "fork_height": 200,
            "rpc_port": 32000,
            "p2p_port": 32001,
            "rpc_host": "sf.default.svc.cluster.local",
            "rpc_user": "shadow",
            "rpc_password": "pw",
            "created_at": 1,
            "status": "running",
            "prepared_volume": null
        })
        .to_string();

        let metadata: InstanceMetadata = serde_json::from_str(&raw).expect("parse metadata");
        let rebuilt = metadata
            .into_instance(PathBuf::from("/tmp/rebuilt"))
            .expect("rebuilt instance");

        assert!(!rebuilt.health_degraded);
        assert_eq!(rebuilt.runtime_actual_height, None);
    }

    /// instance.json exactly as main (before the state-machine change) writes
    /// it still loads, and the new `deleting` status round-trips.
    #[test]
    fn instance_metadata_from_previous_release_still_loads() {
        let id = Uuid::new_v4();
        let raw = format!(
            r#"{{
  "version": 1,
  "id": "{id}",
  "name": "e2e-ci-0123abcd",
  "backend": "local_copy",
  "requested_fork_height": null,
  "fork_height": 6512345,
  "rpc_port": 32000,
  "p2p_port": 32001,
  "rpc_host": null,
  "rpc_user": "shadow",
  "rpc_password": "pw",
  "created_at": 1765000000,
  "status": "running",
  "prepared_volume": null,
  "health_degraded": false,
  "runtime_actual_height": null
}}"#
        );
        let metadata: InstanceMetadata = serde_json::from_str(&raw).expect("old metadata");
        let rebuilt = metadata
            .into_instance(PathBuf::from("/tmp/old"))
            .expect("rebuilt");
        assert_eq!(rebuilt.status, InstanceStatus::Running);
        assert_eq!(rebuilt.fork_height, 6512345);
        assert_eq!(rebuilt.generation, 0);
        assert!(rebuilt.owner.is_none());
        assert!(!rebuilt.pid.is_some());

        let mut deleting = rebuilt;
        deleting.status = InstanceStatus::Deleting;
        let raw = serde_json::to_string(&InstanceMetadata::from(&deleting)).unwrap();
        assert!(raw.contains(r#""status":"deleting""#), "{}", raw);
        let metadata: InstanceMetadata = serde_json::from_str(&raw).unwrap();
        assert_eq!(metadata.status, InstanceStatus::Deleting);
    }

    #[test]
    fn persist_never_creates_a_missing_datadir() {
        let dir = tempfile::tempdir().unwrap();
        let gone = dir.path().join("deleted");
        let instance = crate::test_support::test_instance(
            Uuid::new_v4(),
            "late-writer",
            gone.clone(),
            SystemTime::now(),
        );
        assert!(persist_instance_metadata(&instance).is_err());
        assert!(!gone.exists());
    }
}
