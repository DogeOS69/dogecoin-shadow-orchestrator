//! The warm pool: pre-started instances that a create can claim.

use std::fs;
use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use tracing::{info, warn};
use uuid::Uuid;

use crate::api::types::InstanceInfo;
use crate::config::{Config, InstanceBackend};
use crate::dogecoind::{ForkFeatures, ForkHeightMode};
use crate::instance::lifecycle::cleanup_instance;
use crate::instance::state::AppState;
use crate::instance::{
    is_warm_instance, visible_name_exists, InstanceStatus, ShadowInstance, WARM_INSTANCE_MARKER,
    WARM_INSTANCE_PREFIX,
};
use crate::local_copy::setup_instance;
use crate::rpc::query_testnet_rpc;
use crate::source::read_source_height_marker;

fn warm_claim_target_height(
    requested_fork_height: Option<u64>,
    marker_height: Option<u64>,
    source_height: Option<u64>,
) -> Option<u64> {
    requested_fork_height.or(source_height).or(marker_height)
}

fn warm_pool_initial_fork_height(config: &Config) -> u64 {
    match read_source_height_marker(config) {
        Ok(Some(height)) if height > 0 => {
            info!(
                "Warm pool using source height marker as initial fork height: {}",
                height
            );
            height
        }
        Ok(Some(_)) => {
            warn!("Ignoring zero source height marker for warm pool initial fork height");
            0
        }
        Ok(None) => {
            info!("Warm pool source height marker unavailable; using auto-height bootstrap");
            0
        }
        Err(e) => {
            warn!(
                "Failed to read source height marker for warm pool initial fork height; using auto-height bootstrap: {}",
                e
            );
            0
        }
    }
}

pub(crate) async fn try_claim_warm_instance(
    state: &Arc<AppState>,
    name: &str,
    requested_fork_height: Option<u64>,
    use_reflinks: Option<bool>,
    features: ForkFeatures,
    create_start: Instant,
) -> Result<Option<InstanceInfo>, ()> {
    if state.config.instance_backend != InstanceBackend::LocalCopy {
        return Ok(None);
    }
    // Preserve use_reflinks as an explicit bootstrap-mode test knob: only use
    // the warm pool when the request omits it or matches the default warm mode.
    if let Some(requested_reflinks) = use_reflinks {
        if requested_reflinks != state.config.default_use_reflinks {
            return Ok(None);
        }
    }
    if features.has_disabled_features() {
        return Ok(None);
    }

    let warm_claim_height = if let Some(fork_height) = requested_fork_height {
        Some(fork_height)
    } else {
        let marker_height = match read_source_height_marker(&state.config) {
            Ok(Some(marker_height)) if marker_height > 0 => Some(marker_height),
            Ok(Some(_)) | Ok(None) => None,
            Err(e) => {
                warn!(
                    "Failed to read source height marker while evaluating warm claim freshness: {}",
                    e
                );
                None
            }
        };

        let source_height = match query_testnet_rpc(&state.config, "getblockcount", &[]).await {
            Ok(height_str) => match height_str.trim().parse::<u64>() {
                Ok(source_height) => Some(source_height),
                Err(e) => {
                    warn!(
                        "Failed to parse source RPC height '{}' while evaluating warm claim freshness: {}",
                        height_str.trim(),
                        e
                    );
                    None
                }
            },
            Err(e) => {
                warn!(
                    "Failed to query source RPC height while evaluating warm claim freshness: {}",
                    e
                );
                None
            }
        };

        let warm_claim_height =
            warm_claim_target_height(requested_fork_height, marker_height, source_height);
        if warm_claim_height.is_none() {
            info!("Skipping warm claim because auto fork freshness could not be verified");
        }
        warm_claim_height
    };
    let Some(warm_claim_height) = warm_claim_height else {
        return Ok(None);
    };

    let mut instances = state.instances.write().await;
    if visible_name_exists(&instances, name, None) {
        return Err(());
    }

    let Some(warm_id) = instances
        .iter()
        .filter(|(_, inst)| is_warm_instance(inst))
        .filter(|(_, inst)| inst.status == InstanceStatus::Warm)
        .find_map(|(id, inst)| {
            if warm_claim_height == inst.fork_height {
                Some(*id)
            } else {
                None
            }
        })
    else {
        return Ok(None);
    };

    let Some(inst) = instances.get_mut(&warm_id) else {
        return Ok(None);
    };
    let old_name = inst.name.clone();
    inst.name = name.to_string();
    inst.requested_fork_height = requested_fork_height;
    inst.status = InstanceStatus::Running;
    inst.created_at = SystemTime::now();
    let marker_path = inst.datadir.join(WARM_INSTANCE_MARKER);
    if let Err(e) = fs::remove_file(&marker_path) {
        if e.kind() != io::ErrorKind::NotFound {
            warn!(
                "Failed to remove warm marker {} while claiming {}: {}",
                marker_path.display(),
                warm_id,
                e
            );
        }
    }

    let info = InstanceInfo::from_config(&*inst, &state.config);
    info!(
        "Claimed warm shadow fork instance: {} -> {} ({}) fork_height={} total_s={:.1}",
        old_name,
        info.name,
        info.id,
        info.fork_height,
        create_start.elapsed().as_secs_f64()
    );
    Ok(Some(info))
}

async fn cleanup_failed_warm_instances(state: &Arc<AppState>) {
    let failed: Vec<ShadowInstance> = {
        let mut instances = state.instances.write().await;
        let failed_ids: Vec<Uuid> = instances
            .iter()
            .filter(|(_, inst)| is_warm_instance(inst))
            .filter(|(_, inst)| inst.status == InstanceStatus::Failed)
            .map(|(id, _)| *id)
            .collect();

        failed_ids
            .into_iter()
            .filter_map(|id| instances.remove(&id))
            .collect()
    };

    for instance in failed {
        state
            .prepared_health_failures
            .write()
            .await
            .remove(&instance.id);
        cleanup_instance(state, instance.clone()).await;
        warn!(
            "Cleaned up failed warm shadow fork instance: {} ({})",
            instance.name, instance.id
        );
    }
}

async fn create_warm_instance(state: Arc<AppState>) -> anyhow::Result<()> {
    let _create_permit = state
        .create_semaphore
        .clone()
        .try_acquire_owned()
        .map_err(|_| anyhow::anyhow!("create already in progress"))?;

    {
        let instances = state.instances.read().await;
        if instances.len() >= state.config.max_instances {
            anyhow::bail!(
                "warm pool skipped because instance limit is full ({}/{})",
                instances.len(),
                state.config.max_instances
            );
        }
    }

    let (rpc_port, p2p_port) = state
        .allocate_ports()
        .await
        .ok_or_else(|| anyhow::anyhow!("no ports available for warm instance"))?;

    let id = Uuid::new_v4();
    let datadir = state.config.data_root.join(id.to_string());
    let warm_name = format!("{}{}", WARM_INSTANCE_PREFIX, &id.to_string()[..8]);
    let warm_fork_height = warm_pool_initial_fork_height(&state.config);
    fs::create_dir_all(&datadir)?;
    fs::write(datadir.join(WARM_INSTANCE_MARKER), b"warm\n")?;

    let instance = ShadowInstance {
        id,
        name: warm_name.clone(),
        backend: InstanceBackend::LocalCopy,
        requested_fork_height: None,
        fork_height: warm_fork_height,
        rpc_port,
        p2p_port,
        rpc_host: None,
        datadir: datadir.clone(),
        rpc_user: "shadow".to_string(),
        rpc_password: String::new(),
        pid: None,
        prepared_volume: None,
        health_degraded: false,
        runtime_actual_height: None,
        created_at: SystemTime::now(),
        status: InstanceStatus::Starting,
    };

    {
        let mut instances = state.instances.write().await;
        instances.insert(id, instance.clone());
    }

    let mut local_instance = instance;
    info!(
        "Warm pool create started: instance={} name={} fork_height={} use_reflinks={}",
        id, warm_name, warm_fork_height, state.config.default_use_reflinks
    );

    match setup_instance(
        &state.config,
        &mut local_instance,
        &datadir,
        state.config.default_use_reflinks,
        ForkHeightMode::AutoDetect,
        Duration::from_secs(state.config.instance_startup_timeout_secs),
        ForkFeatures::default(),
    )
    .await
    {
        Ok(bootstrap_height) => {
            local_instance.status = InstanceStatus::Warm;
            let mut instances = state.instances.write().await;
            if let std::collections::hash_map::Entry::Occupied(mut entry) = instances.entry(id) {
                entry.insert(local_instance.clone());
                info!(
                    "Warm pool instance ready: {} ({}) fork_height={} bootstrap_height={}",
                    local_instance.name,
                    local_instance.id,
                    local_instance.fork_height,
                    bootstrap_height
                );
            } else {
                drop(instances);
                cleanup_instance(&state, local_instance.clone()).await;
                warn!(
                    "Warm pool instance {} disappeared before ready; cleaned up",
                    id
                );
            }
            Ok(())
        }
        Err((msg, code)) => {
            state.instances.write().await.remove(&id);
            cleanup_instance(&state, local_instance.clone()).await;
            state.prepared_health_failures.write().await.remove(&id);
            anyhow::bail!("warm instance setup failed ({}): {}", code, msg);
        }
    }
}

pub(crate) async fn warm_pool_manager(state: Arc<AppState>) {
    if state.config.warm_pool_size == 0 {
        return;
    }
    if state.config.instance_backend != InstanceBackend::LocalCopy {
        info!(
            "Warm pool disabled for backend {:?}; set INSTANCE_BACKEND=local_copy to re-enable it",
            state.config.instance_backend
        );
        return;
    }

    info!(
        "Warm pool manager enabled: target={} max_instances={}",
        state.config.warm_pool_size, state.config.max_instances
    );

    let mut interval = tokio::time::interval(Duration::from_secs(15));
    loop {
        interval.tick().await;
        cleanup_failed_warm_instances(&state).await;

        let warm_count = {
            let instances = state.instances.read().await;
            instances
                .values()
                .filter(|inst| is_warm_instance(inst))
                .filter(|inst| {
                    matches!(inst.status, InstanceStatus::Starting | InstanceStatus::Warm)
                })
                .count()
        };

        let target = state.config.warm_pool_size.min(state.config.max_instances);
        if warm_count >= target {
            continue;
        }

        if let Err(e) = create_warm_instance(state.clone()).await {
            warn!("Warm pool fill skipped/failed: {}", e);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn warm_claim_target_height_prefers_requested_height() {
        assert_eq!(
            warm_claim_target_height(Some(50), Some(100), Some(200)),
            Some(50)
        );
    }

    #[test]
    fn warm_claim_target_height_prefers_live_source_for_auto_claims() {
        assert_eq!(
            warm_claim_target_height(None, Some(100), Some(200)),
            Some(200)
        );
    }

    #[test]
    fn warm_claim_target_height_falls_back_to_marker_when_rpc_unavailable() {
        assert_eq!(warm_claim_target_height(None, Some(100), None), Some(100));
        assert_eq!(warm_claim_target_height(None, None, None), None);
    }
}
