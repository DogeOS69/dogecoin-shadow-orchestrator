//! Request and response bodies of the HTTP API (the wire contract).

use std::time::SystemTime;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::config::{Config, InstanceBackend};
use crate::instance::{instance_age_secs, InstanceStatus, ShadowInstance};
use crate::rpc::rpc_http_url;

/// Instance info returned by API (without process handle)
#[derive(Debug, Serialize)]
pub struct InstanceInfo {
    pub id: Uuid,
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requested_fork_height: Option<u64>,
    pub fork_height: u64,
    #[serde(skip_serializing_if = "is_false")]
    pub health_degraded: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub actual_height: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prepared_base_height: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub forward_imported_blocks: Option<u64>,
    pub clamped_to_prepared_base: bool,
    pub rpc_port: u16,
    pub p2p_port: u16,
    pub rpc_url: String,
    pub rpc_user: String,
    pub rpc_password: String,
    pub status: InstanceStatus,
    pub created_at: u64,
    pub age_secs: u64,
    pub stale: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub warning: Option<String>,
}

fn is_false(value: &bool) -> bool {
    !*value
}

impl InstanceInfo {
    pub(crate) fn from_config(inst: &ShadowInstance, config: &Config) -> Self {
        InstanceInfo::new(
            inst,
            Some(config.maintenance.stale_instance_warning_age_secs),
            SystemTime::now(),
        )
    }

    fn new(inst: &ShadowInstance, stale_warning_age_secs: Option<u64>, now: SystemTime) -> Self {
        let prepared_base_height = inst
            .prepared_volume
            .as_ref()
            .and_then(|prepared| prepared.base_height);
        let clamped_to_prepared_base = matches!(
            (
                inst.backend,
                inst.requested_fork_height,
                prepared_base_height
            ),
            (InstanceBackend::PreparedVolume, Some(requested), Some(base))
                if requested > 0 && base > requested && inst.fork_height == base
        );
        let forward_imported_blocks = match (
            inst.backend,
            inst.requested_fork_height,
            prepared_base_height,
        ) {
            (InstanceBackend::PreparedVolume, Some(requested), Some(base))
                if requested > base && inst.fork_height >= requested =>
            {
                Some(requested - base)
            }
            _ => None,
        };
        let created_at = inst
            .created_at
            .duration_since(SystemTime::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let age_secs = instance_age_secs(inst, now);
        let stale = stale_warning_age_secs
            .map(|threshold| threshold > 0 && age_secs >= threshold)
            .unwrap_or(false);
        let warning = if stale {
            let threshold = stale_warning_age_secs.unwrap_or_default();
            Some(format!(
                "Shadowfork is {} seconds old, which exceeds the stale warning threshold of {} seconds. Delete it or exclude it from GC if it is still needed.",
                age_secs, threshold
            ))
        } else {
            None
        };
        Self {
            id: inst.id,
            name: inst.name.clone(),
            requested_fork_height: inst.requested_fork_height,
            fork_height: inst.fork_height,
            health_degraded: inst.health_degraded,
            actual_height: inst.runtime_actual_height,
            prepared_base_height,
            forward_imported_blocks,
            clamped_to_prepared_base,
            rpc_port: inst.rpc_port,
            p2p_port: inst.p2p_port,
            rpc_url: rpc_http_url(
                inst.rpc_host.as_deref().unwrap_or("127.0.0.1"),
                inst.rpc_port,
            ),
            rpc_user: inst.rpc_user.clone(),
            rpc_password: inst.rpc_password.clone(),
            status: inst.status,
            created_at,
            age_secs,
            stale,
            warning,
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct CreateInstanceRequest {
    /// Human-readable name for the instance
    pub name: String,

    /// Height at which to fork from the canonical chain
    /// If not specified, forks from current tip
    pub fork_height: Option<u64>,

    /// Use reflinks for immutable blk/rev files when supported. If omitted,
    /// DEFAULT_USE_REFLINKS controls behavior.
    pub use_reflinks: Option<bool>,

    /// Optional timeout, in seconds, for dogecoind startup during create.
    /// This covers RPC readiness and IBD completion. If omitted,
    /// INSTANCE_STARTUP_TIMEOUT_SECS controls behavior.
    pub startup_timeout_secs: Option<u64>,

    /// Per-create optimization opt-outs. Supported values:
    /// source_flush, snapshot, defer_chainstate_flush,
    /// fast_block_index_candidates, instant_mining, skip_rewind,
    /// suppress_ibd_logs, skip_versionbits_warnings.
    pub disabled_features: Option<Vec<String>>,
}

#[derive(Debug, Serialize)]
pub struct CreateInstanceResponse {
    pub instance: InstanceInfo,
}

// -----------------------------------------------------------------------------
// Request bounds
// -----------------------------------------------------------------------------

#[derive(Debug, Serialize)]
pub struct ListInstancesResponse {
    pub instances: Vec<InstanceInfo>,
}

#[derive(Debug, Deserialize)]
pub struct MineBlocksRequest {
    /// Number of blocks to mine
    #[serde(default = "default_one")]
    pub count: u32,

    /// Address to send coinbase rewards (optional, uses internal address if not specified)
    pub address: Option<String>,
}

fn default_one() -> u32 {
    1
}

#[derive(Debug, Serialize)]
pub struct MineBlocksResponse {
    pub block_hashes: Vec<String>,
}

fn default_step_count() -> u64 {
    1
}

#[derive(Debug, Deserialize)]
pub struct StepBlocksRequest {
    /// Number of blocks to import from source chain (default: 1, clamped to 1000)
    #[serde(default = "default_step_count")]
    pub count: u64,

    /// Target height (overrides count if provided, clamped to current + 1000)
    pub to_height: Option<u64>,
}

#[derive(Debug, Serialize)]
pub struct StepBlocksResponse {
    pub blocks_stepped: u64,
    pub new_height: u64,
    /// If stepping stopped early, the reason
    pub error: Option<String>,
}

// -----------------------------------------------------------------------------
// Reorg types
// -----------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
pub struct ReorgRequest {
    /// Roll back to this height (must be >= fork_height and < current_height)
    pub to_height: u64,

    /// If true, start with empty blocks (coinbase only, ignore drop_txids)
    #[serde(default)]
    pub drop_all: bool,

    /// TXIDs to exclude from re-mined blocks (ignored if drop_all is true)
    #[serde(default)]
    pub drop_txids: Vec<String>,

    /// Transactions to add to re-mined blocks
    #[serde(default)]
    pub add_txs: Vec<AddTxRequest>,

    /// Optional mining address (avoids wallet dependency if provided)
    pub mining_address: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct AddTxRequest {
    /// Raw transaction hex
    pub raw_tx: String,

    /// Which re-mined block to add this tx to (0 = first block after rollback)
    #[serde(default)]
    pub block_offset: i32,
}

#[derive(Debug, Serialize)]
pub struct ReorgResponse {
    /// Number of blocks rolled back
    pub rolled_back_blocks: u64,

    /// Re-mined blocks
    pub remined_blocks: Vec<ReminedBlock>,

    /// TXIDs that were dropped
    pub dropped_txids: Vec<String>,

    /// TXIDs that were added
    pub added_txids: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct ReminedBlock {
    pub height: u64,
    pub hash: String,
    pub tx_count: usize,
}

fn default_gc_dry_run() -> bool {
    true
}

fn default_gc_strict_exclude() -> bool {
    true
}

#[derive(Debug, Deserialize)]
pub struct GcInstancesRequest {
    /// Minimum age in seconds for GC candidates. Defaults to GC_DEFAULT_MIN_AGE_SECS.
    pub older_than_secs: Option<u64>,

    /// Maximum number of candidates to delete/report. Defaults to GC_DEFAULT_LIMIT.
    pub limit: Option<usize>,

    /// UUIDs or names to keep even when they are old enough for GC.
    #[serde(default)]
    pub exclude: Vec<String>,

    /// When true, only report what would be deleted. Defaults to true.
    #[serde(default = "default_gc_dry_run")]
    pub dry_run: bool,

    /// Required to apply a destructive GC request. Set to "apply" with dry_run=false.
    pub confirm: Option<String>,

    /// Reject apply requests when any exclude entry did not match a live candidate.
    #[serde(default = "default_gc_strict_exclude")]
    pub strict_exclude: bool,
}

#[derive(Debug, Deserialize)]
pub struct AuditQuery {
    pub limit: Option<usize>,
}

#[derive(Debug, Serialize, Clone)]
pub struct GcInstanceSummary {
    pub id: Uuid,
    pub name: String,
    pub status: InstanceStatus,
    pub created_at: u64,
    pub age_secs: u64,
}

impl GcInstanceSummary {
    pub(crate) fn from_instance(inst: &ShadowInstance, now: SystemTime) -> Self {
        Self {
            id: inst.id,
            name: inst.name.clone(),
            status: inst.status,
            created_at: inst
                .created_at
                .duration_since(SystemTime::UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0),
            age_secs: instance_age_secs(inst, now),
        }
    }
}

#[derive(Debug, Serialize)]
pub struct GcSkippedInstance {
    pub instance: GcInstanceSummary,
    pub reason: String,
}

#[derive(Debug, Serialize)]
pub struct GcFailedInstance {
    pub instance: GcInstanceSummary,
    pub error: String,
    pub code: String,
    pub tracked: bool,
    pub retryable: bool,
}

#[derive(Debug, Serialize)]
pub struct GcInstancesResponse {
    pub dry_run: bool,
    pub partial: bool,
    pub older_than_secs: u64,
    pub limit: usize,
    pub exclude: Vec<String>,
    pub unmatched_excludes: Vec<String>,
    pub candidates: Vec<GcInstanceSummary>,
    pub deleted: Vec<GcInstanceSummary>,
    pub skipped: Vec<GcSkippedInstance>,
    pub failed: Vec<GcFailedInstance>,
}

#[derive(Debug, Deserialize)]
pub struct SentinelSendRequest {
    pub txid: String,
    pub vout: u32,
    /// Single destination (ignored when `outputs` is set).
    #[serde(default)]
    pub to_address: String,
    pub amount_sat: Option<i64>,
    #[serde(default = "default_fee_sat")]
    pub fee_sat: i64,
    pub unlock: UnlockParams,
    /// Optional change address. When set, excess value (input − amount − fee) goes here
    /// instead of being burned as fee.
    pub change_address: Option<String>,
    /// Multiple outputs. When set, replaces to_address/amount_sat.
    /// Each entry is {address, amount_sat}. Fee = input − sum(outputs).
    #[serde(default)]
    pub outputs: Vec<SentinelOutput>,
}

#[derive(Debug, Deserialize)]
pub struct SentinelOutput {
    pub address: String,
    pub amount_sat: i64,
}

fn default_fee_sat() -> i64 {
    100_000_000
} // 1 DOGE

#[derive(Debug, Deserialize)]
#[serde(tag = "type")]
pub enum UnlockParams {
    #[serde(rename = "p2pkh")]
    P2PKH { pubkey: String },
    #[serde(rename = "p2pk")]
    P2PK,
    #[serde(rename = "multisig")]
    Multisig { m: usize },
    #[serde(rename = "p2sh-p2pkh")]
    P2SHP2PKH {
        pubkey: String,
        redeem_script: String,
    },
    #[serde(rename = "p2sh-multisig")]
    P2SHMultisig { m: usize, redeem_script: String },
}

#[derive(Debug, Serialize)]
pub struct SentinelSendResponse {
    pub txid: String,
    pub hex: String,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::time::{Duration, SystemTime};

    use uuid::Uuid;

    use crate::config::InstanceBackend;
    use crate::instance::{InstanceStatus, PreparedVolumeInstanceState, ShadowInstance};
    use crate::test_support::test_instance;

    #[test]
    fn instance_info_marks_stale_instances() {
        let id = Uuid::new_v4();
        let instance = test_instance(
            id,
            "old-fork",
            PathBuf::from("/tmp/old-fork"),
            SystemTime::UNIX_EPOCH,
        );

        let info = InstanceInfo::new(
            &instance,
            Some(60),
            SystemTime::UNIX_EPOCH + Duration::from_secs(61),
        );

        assert!(info.stale);
        assert_eq!(info.age_secs, 61);
        assert!(info
            .warning
            .expect("warning")
            .contains("stale warning threshold"));
    }

    #[test]
    fn gc_request_defaults_are_safe_for_empty_json() {
        let req: GcInstancesRequest = serde_json::from_str("{}").expect("gc request");
        assert_eq!(req.older_than_secs, None);
        assert_eq!(req.limit, None);
        assert!(req.exclude.is_empty());
        assert!(req.dry_run);
        assert_eq!(req.confirm, None);
        assert!(req.strict_exclude);
    }

    #[test]
    fn instance_info_reports_prepared_volume_clamp() {
        let mut instance = ShadowInstance {
            id: Uuid::new_v4(),
            name: "clamped-fork".to_string(),
            backend: InstanceBackend::PreparedVolume,
            requested_fork_height: Some(49_434_801),
            fork_height: 55_253_628,
            rpc_port: 18443,
            p2p_port: 18444,
            rpc_host: Some("clamped-fork.default.svc.cluster.local".to_string()),
            datadir: PathBuf::from("/tmp/clamped-fork"),
            rpc_user: "shadow".to_string(),
            rpc_password: "shadow".to_string(),
            pid: Default::default(),
            prepared_volume: Some(PreparedVolumeInstanceState {
                namespace: "default".to_string(),
                service_name: "sf-clamped-fork".to_string(),
                pod_name: "sf-clamped-fork".to_string(),
                pvc_name: "sf-clamped-fork".to_string(),
                pv_name: Some("sf-clamped-fork".to_string()),
                volume_id: Some("vol-123".to_string()),
                availability_zone: Some("us-east-1f".to_string()),
                resource_scope: Some("scope-a".to_string()),
                base_height: Some(55_253_628),
            }),
            health_degraded: false,
            runtime_actual_height: None,
            created_at: SystemTime::UNIX_EPOCH,
            status: InstanceStatus::Running,
            generation: 0,
            deleting_counted: false,
            owner: None,
            health_failures: 0,
        };

        let info = InstanceInfo::new(&instance, None, SystemTime::now());
        assert_eq!(info.requested_fork_height, Some(49_434_801));
        assert_eq!(info.fork_height, 55_253_628);
        assert_eq!(info.prepared_base_height, Some(55_253_628));
        assert_eq!(info.forward_imported_blocks, None);
        assert!(info.clamped_to_prepared_base);

        instance.requested_fork_height = Some(55_253_628);
        let exact_info = InstanceInfo::new(&instance, None, SystemTime::now());
        assert_eq!(exact_info.forward_imported_blocks, None);
        assert!(!exact_info.clamped_to_prepared_base);

        instance
            .prepared_volume
            .as_mut()
            .expect("prepared")
            .base_height = Some(55_253_600);
        instance.requested_fork_height = Some(55_253_628);
        instance.fork_height = 55_253_628;
        let forwarded_info = InstanceInfo::new(&instance, None, SystemTime::now());
        assert_eq!(forwarded_info.forward_imported_blocks, Some(28));
        assert!(!forwarded_info.clamped_to_prepared_base);

        instance.status = InstanceStatus::Starting;
        instance.requested_fork_height = Some(55_253_628);
        instance.fork_height = 55_253_610;
        let mid_import_info = InstanceInfo::new(&instance, None, SystemTime::now());
        assert_eq!(mid_import_info.forward_imported_blocks, None);
        assert!(!mid_import_info.clamped_to_prepared_base);

        instance.status = InstanceStatus::Running;
        instance.fork_height = 55_253_628;
        instance.backend = InstanceBackend::LocalCopy;
        instance.requested_fork_height = Some(49_434_801);
        let local_info = InstanceInfo::new(&instance, None, SystemTime::now());
        assert_eq!(local_info.forward_imported_blocks, None);
        assert!(!local_info.clamped_to_prepared_base);
    }

    #[test]
    fn instance_info_reports_degraded_actual_height_instead_of_stale_fork_height() {
        let mut instance = test_instance(
            Uuid::new_v4(),
            "degraded",
            PathBuf::from("/tmp/degraded"),
            SystemTime::now(),
        );
        instance.backend = InstanceBackend::PreparedVolume;
        instance.requested_fork_height = Some(203);
        instance.fork_height = 203;
        instance.health_degraded = true;
        instance.runtime_actual_height = Some(200);
        instance.prepared_volume = Some(PreparedVolumeInstanceState {
            namespace: "default".to_string(),
            service_name: "svc".to_string(),
            pod_name: "pod".to_string(),
            pvc_name: "pvc".to_string(),
            pv_name: Some("pv".to_string()),
            volume_id: Some("vol-123".to_string()),
            availability_zone: Some("us-east-1f".to_string()),
            resource_scope: Some("scope-a".to_string()),
            base_height: Some(200),
        });

        let info = InstanceInfo::new(&instance, None, SystemTime::now());

        assert_eq!(info.status, InstanceStatus::Running);
        assert!(info.health_degraded);
        assert_eq!(info.actual_height, Some(200));
        assert_eq!(info.fork_height, 203);
        assert_eq!(info.forward_imported_blocks, Some(3));
    }
}
