//! The shadow-fork instance model, its status and the on-disk `instance.json` metadata.

pub(crate) mod health;
pub(crate) mod lifecycle;
pub(crate) mod recovery;
pub(crate) mod state;
pub(crate) mod warm_pool;

use std::collections::HashMap;
use std::path::PathBuf;
use std::time::{Duration, SystemTime};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::config::InstanceBackend;
use crate::fs_util::write_file_atomically;
use crate::process::ChildPid;

pub(crate) const WARM_INSTANCE_PREFIX: &str = "__warm-";
pub(crate) const WARM_INSTANCE_MARKER: &str = ".warm-pool";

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
    pub pid: Option<ChildPid>,
    pub prepared_volume: Option<PreparedVolumeInstanceState>,
    pub health_degraded: bool,
    pub runtime_actual_height: Option<u64>,
    pub created_at: SystemTime,
    pub status: InstanceStatus,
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
            pid: None,
            prepared_volume: self.prepared_volume,
            health_degraded: self.health_degraded,
            runtime_actual_height: self.runtime_actual_height,
            created_at: SystemTime::UNIX_EPOCH + Duration::from_secs(self.created_at),
            status: self.status,
        })
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum InstanceStatus {
    Starting,
    Running,
    Warm,
    Stopped,
    Failed,
}

pub(crate) fn instance_age_secs(inst: &ShadowInstance, now: SystemTime) -> u64 {
    now.duration_since(inst.created_at)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

pub(crate) fn is_warm_instance(inst: &ShadowInstance) -> bool {
    inst.name.starts_with(WARM_INSTANCE_PREFIX)
}

pub(crate) fn visible_name_exists(
    instances: &HashMap<Uuid, ShadowInstance>,
    name: &str,
    exclude_id: Option<Uuid>,
) -> bool {
    instances
        .iter()
        .any(|(id, inst)| Some(*id) != exclude_id && !is_warm_instance(inst) && inst.name == name)
}

pub(crate) fn persist_instance_metadata(inst: &ShadowInstance) -> anyhow::Result<()> {
    std::fs::create_dir_all(&inst.datadir)?;
    let metadata = InstanceMetadata::from(inst);
    let bytes = serde_json::to_vec_pretty(&metadata)?;
    write_file_atomically(&inst.datadir.join("instance.json"), &bytes)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::path::PathBuf;
    use std::time::SystemTime;

    use uuid::Uuid;

    use crate::config::InstanceBackend;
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

    #[test]
    fn visible_name_exists_ignores_warm_instances_and_supports_exclusion() {
        let warm_id = Uuid::new_v4();
        let live_id = Uuid::new_v4();
        let mut instances = HashMap::new();

        instances.insert(
            warm_id,
            ShadowInstance {
                id: warm_id,
                name: format!("{}candidate", WARM_INSTANCE_PREFIX),
                backend: InstanceBackend::LocalCopy,
                requested_fork_height: None,
                fork_height: 123,
                rpc_port: 18443,
                p2p_port: 18444,
                rpc_host: None,
                datadir: PathBuf::from("/tmp/warm"),
                rpc_user: "shadow".to_string(),
                rpc_password: "shadow".to_string(),
                pid: None,
                prepared_volume: None,
                health_degraded: false,
                runtime_actual_height: None,
                created_at: SystemTime::UNIX_EPOCH,
                status: InstanceStatus::Warm,
            },
        );
        instances.insert(
            live_id,
            ShadowInstance {
                id: live_id,
                name: "claimed".to_string(),
                backend: InstanceBackend::LocalCopy,
                requested_fork_height: Some(123),
                fork_height: 123,
                rpc_port: 18445,
                p2p_port: 18446,
                rpc_host: None,
                datadir: PathBuf::from("/tmp/live"),
                rpc_user: "shadow".to_string(),
                rpc_password: "shadow".to_string(),
                pid: None,
                prepared_volume: None,
                health_degraded: false,
                runtime_actual_height: None,
                created_at: SystemTime::UNIX_EPOCH,
                status: InstanceStatus::Running,
            },
        );

        assert!(!visible_name_exists(&instances, "__warm-candidate", None));
        assert!(visible_name_exists(&instances, "claimed", None));
        assert!(!visible_name_exists(&instances, "claimed", Some(live_id)));
    }
}
