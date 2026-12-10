//! Closed backend dispatch for lifecycle I/O. Admission, ownership, publication
//! and resource removal stay in lifecycle.rs; backends cannot release a lease.
//!
//! There are exactly two built-in backends, already identified by the persisted
//! InstanceBackend tag. Enum dispatch keeps that exhaustive correspondence and
//! avoids a second registry or boxed async trait just to select these operations.

use std::sync::Arc;
use std::time::Duration;

use crate::config::{Config, InstanceBackend};
use crate::dogecoind::{ForkFeatures, ForkHeightMode};
use crate::instance::state::AppState;
use crate::instance::ShadowInstance;
use crate::local_copy::setup_instance;
use crate::prepared_volume::provisioner::{
    cleanup_prepared_volume_instance, prepared_forward_delta_error,
};
use crate::prepared_volume::setup::setup_instance_prepared_volume;

pub(crate) struct SetupOptions {
    pub use_reflinks: bool,
    pub fork_height_mode: ForkHeightMode,
    pub startup_timeout: Duration,
    pub features: ForkFeatures,
}

impl InstanceBackend {
    /// An early cost guard. The prepared runtime still verifies the actual base.
    pub(crate) fn preflight(
        self,
        config: &Config,
        fork_height: u64,
        source_height: Option<u64>,
    ) -> Option<(&'static str, String)> {
        match self {
            Self::LocalCopy => None,
            Self::PreparedVolume => config
                .prepared_volume
                .base_height
                .filter(|base| fork_height > *base)
                .and_then(|base| {
                    prepared_forward_delta_error(
                        fork_height,
                        base,
                        config.prepared_volume.max_forward_blocks,
                        source_height,
                    )
                }),
        }
    }

    pub(crate) async fn setup(
        self,
        state: &Arc<AppState>,
        instance: &mut ShadowInstance,
        options: SetupOptions,
    ) -> Result<u64, (String, &'static str)> {
        let datadir = instance.datadir.clone();
        match self {
            Self::LocalCopy => {
                setup_instance(
                    &state.config,
                    instance,
                    &datadir,
                    options.use_reflinks,
                    options.fork_height_mode,
                    options.startup_timeout,
                    options.features,
                )
                .await
            }
            Self::PreparedVolume => {
                setup_instance_prepared_volume(
                    Some(state),
                    &state.config,
                    instance,
                    &datadir,
                    options.fork_height_mode,
                    options.startup_timeout,
                    options.features,
                )
                .await
            }
        }
    }

    /// Cleans remote resources before the lifecycle owner stops any local child
    /// and removes the record. True retains an uncertain prepared create for retry.
    pub(crate) async fn cleanup(
        self,
        config: &Config,
        instance: &ShadowInstance,
        keep_after_backend: bool,
    ) -> anyhow::Result<bool> {
        match self {
            Self::LocalCopy => Ok(false),
            Self::PreparedVolume => {
                if instance.prepared_volume.is_some() {
                    cleanup_prepared_volume_instance(config, instance).await?;
                }
                Ok(keep_after_backend)
            }
        }
    }
}
