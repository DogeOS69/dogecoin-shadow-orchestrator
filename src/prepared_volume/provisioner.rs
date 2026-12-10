//! Driving the prepared-volume provisioner script: create/delete arguments, state file and cleanup.

use std::fs;
use std::path::{Path as FsPath, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use serde::Deserialize;
use serde_json::json;
use tokio::process::Command as TokioCommand;
use tracing::info;

use crate::audit::{append_audit_event, instance_audit_json};
use crate::config::Config;
use crate::dogecoind::ForkFeatures;
use crate::instance::{PreparedVolumeInstanceState, ShadowInstance};

pub(crate) const PREPARED_CREATE_UNCERTAIN: &str = "PREPARED_CREATE_UNCERTAIN";
pub(crate) const PREPARED_FORWARD_DELTA_TOO_LARGE: &str = "PREPARED_FORWARD_DELTA_TOO_LARGE";
const PREPARED_VOLUME_STATE_FILE: &str = "prepared-volume-state.json";

pub(crate) fn prepared_forward_delta_error(
    requested_height: u64,
    prepared_base_height: u64,
    max_forward_blocks: u64,
    source_height: Option<u64>,
) -> Option<(&'static str, String)> {
    let delta = requested_height.saturating_sub(prepared_base_height);
    if delta <= max_forward_blocks {
        return None;
    }

    let source_height_msg = source_height
        .map(|height| height.to_string())
        .unwrap_or_else(|| "unknown".to_string());
    Some((
        PREPARED_FORWARD_DELTA_TOO_LARGE,
        format!(
            "Requested fork_height {} is {} blocks above prepared snapshot base height {}, which exceeds PREPARED_VOLUME_MAX_FORWARD_BLOCKS={}. Current source height: {}. Rebuild the prepared snapshot closer to the requested height or raise the limit explicitly.",
            requested_height, delta, prepared_base_height, max_forward_blocks, source_height_msg
        ),
    ))
}

pub(crate) fn redacted_provisioner_args(args: &[String]) -> Vec<String> {
    let mut redacted = Vec::with_capacity(args.len());
    let mut redact_next = false;
    for arg in args {
        if redact_next {
            redacted.push("<redacted>".to_string());
            redact_next = false;
            continue;
        }
        redacted.push(arg.clone());
        if arg == "--rpc-password" {
            redact_next = true;
        }
    }
    redacted
}

pub(crate) fn prepared_volume_state_file_path(instance: &ShadowInstance) -> PathBuf {
    instance.datadir.join(PREPARED_VOLUME_STATE_FILE)
}

#[derive(Debug, Deserialize)]
pub(crate) struct PreparedVolumeCreateResponse {
    pub(crate) namespace: String,
    pub(crate) service_name: String,
    pub(crate) pod_name: String,
    pub(crate) pvc_name: String,
    pub(crate) pv_name: Option<String>,
    pub(crate) volume_id: Option<String>,
    pub(crate) availability_zone: Option<String>,
    pub(crate) resource_scope: Option<String>,
    pub(crate) rpc_host: String,
    pub(crate) base_height: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct PreparedVolumePartialState {
    namespace: Option<String>,
    service_name: Option<String>,
    pod_name: Option<String>,
    pvc_name: Option<String>,
    pv_name: Option<String>,
    volume_id: Option<String>,
    availability_zone: Option<String>,
    resource_scope: Option<String>,
    base_height: Option<u64>,
}

impl PreparedVolumePartialState {
    /// Fill `base` with every field the provisioner reported; fields it did
    /// not report keep their value in `base`. A partial report (e.g. the
    /// volume was created but the pod name is missing) therefore never loses
    /// what is known, above all the EBS `volume_id`.
    fn merge_onto(self, base: PreparedVolumeInstanceState) -> PreparedVolumeInstanceState {
        PreparedVolumeInstanceState {
            namespace: self.namespace.unwrap_or(base.namespace),
            service_name: self.service_name.unwrap_or(base.service_name),
            pod_name: self.pod_name.unwrap_or(base.pod_name),
            pvc_name: self.pvc_name.unwrap_or(base.pvc_name),
            pv_name: self.pv_name.or(base.pv_name),
            volume_id: self.volume_id.or(base.volume_id),
            availability_zone: self.availability_zone.or(base.availability_zone),
            resource_scope: self.resource_scope.or(base.resource_scope),
            base_height: self.base_height.or(base.base_height),
        }
    }
}

/// The state the cleanup should start from: what the instance already knows,
/// else the deterministic names the create would have used.
fn known_or_fallback_state(
    config: &Config,
    instance: &ShadowInstance,
) -> PreparedVolumeInstanceState {
    instance.prepared_volume.clone().unwrap_or_else(|| {
        let availability_zone = config
            .prepared_volume
            .availability_zone
            .as_deref()
            .unwrap_or_default();
        prepared_volume_fallback_state(config, instance, availability_zone)
    })
}

/// Read the provisioner state file and merge it onto `base`.
pub(crate) fn read_prepared_volume_state_file(
    instance: &ShadowInstance,
    base: PreparedVolumeInstanceState,
) -> Option<PreparedVolumeInstanceState> {
    let path = prepared_volume_state_file_path(instance);
    let raw = fs::read_to_string(path).ok()?;
    serde_json::from_str::<PreparedVolumePartialState>(&raw)
        .ok()
        .map(|partial| partial.merge_onto(base))
}

pub(crate) fn refresh_prepared_volume_state_from_file(
    config: &Config,
    instance: &mut ShadowInstance,
) -> bool {
    let base = known_or_fallback_state(config, instance);
    if let Some(state) = read_prepared_volume_state_file(instance, base) {
        assign_prepared_volume_state(instance, state);
        true
    } else {
        false
    }
}

/// Environment variable through which the provisioner receives the instance RPC
/// password (kept off its command line, which any local user can read).
const PROVISIONER_RPC_PASSWORD_ENV: &str = "PREPARED_VOLUME_RPC_PASSWORD";

/// Kills the provisioner's whole process group (the script and everything it
/// started: aws, kubectl, sleep loops) unless disarmed. Armed while the
/// provisioner runs, so a timeout, or the create being dropped, never leaves
/// its children running.
struct ProcessGroupGuard {
    pgid: Option<i32>,
}

impl ProcessGroupGuard {
    fn disarm(&mut self) {
        self.pgid = None;
    }
}

impl Drop for ProcessGroupGuard {
    fn drop(&mut self) {
        if let Some(pgid) = self.pgid {
            let _ = nix::sys::signal::killpg(
                nix::unistd::Pid::from_raw(pgid),
                nix::sys::signal::Signal::SIGKILL,
            );
        }
    }
}

pub(crate) async fn run_provisioner_command(
    provisioner: &PathBuf,
    args: &[String],
    rpc_password: Option<&str>,
    timeout: Duration,
) -> anyhow::Result<String> {
    let mut cmd = TokioCommand::new(provisioner);
    cmd.args(args);
    match rpc_password {
        Some(password) => cmd.env(PROVISIONER_RPC_PASSWORD_ENV, password),
        None => cmd.env_remove(PROVISIONER_RPC_PASSWORD_ENV),
    };
    cmd.stdout(Stdio::piped());
    cmd.stderr(Stdio::piped());
    cmd.kill_on_drop(true);
    // Own process group (pgid = the script's pid), so the group can be killed.
    cmd.process_group(0);
    let child = cmd.spawn()?;
    let mut group = ProcessGroupGuard {
        pgid: child.id().map(|pid| pid as i32),
    };
    let output = match tokio::time::timeout(timeout, child.wait_with_output()).await {
        Ok(output) => output?,
        Err(_) => anyhow::bail!("provisioner timed out after {:?}", timeout),
    };
    group.disarm();

    if !output.status.success() {
        anyhow::bail!(
            "provisioner failed with status {}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }

    let stderr = String::from_utf8_lossy(&output.stderr);
    if !stderr.trim().is_empty() {
        info!("prepared-volume provisioner: {}", stderr.trim());
    }
    Ok(String::from_utf8_lossy(&output.stdout).to_string())
}

pub(crate) fn chain_subdir_for_network(
    network: &str,
) -> Result<&'static str, (String, &'static str)> {
    match network {
        "test" => Ok("testnet3"),
        "main" => Ok(""),
        other => Err((
            format!(
                "prepared_volume backend supports only NETWORK=test or NETWORK=main, got '{}'",
                other
            ),
            "INTERNAL_ERROR",
        )),
    }
}

fn bool_flag(value: bool) -> String {
    if value { "1" } else { "0" }.to_string()
}

pub(crate) fn sanitize_k8s_name(input: &str) -> String {
    let mut output = String::new();
    let mut last_was_dash = false;
    for ch in input.chars() {
        let next = ch.to_ascii_lowercase();
        if next.is_ascii_alphanumeric() || next == '-' {
            output.push(next);
            last_was_dash = next == '-';
        } else if !last_was_dash {
            output.push('-');
            last_was_dash = true;
        }
    }
    output = output.trim_matches('-').to_string();
    if output.len() > 40 {
        output.truncate(40);
    }
    output
}

fn prepared_volume_safe_name(instance: &ShadowInstance) -> String {
    let id = instance.id.to_string();
    let prefix = &id[..8];
    let instance_name = if instance.name.is_empty() {
        "fork"
    } else {
        instance.name.as_str()
    };
    let safe_name = sanitize_k8s_name(&format!("sf-{}-{}", prefix, instance_name));
    if safe_name.is_empty() {
        sanitize_k8s_name(&format!("sf-{}", prefix))
    } else {
        safe_name
    }
}

pub(crate) fn prepared_volume_fallback_state(
    config: &Config,
    instance: &ShadowInstance,
    availability_zone: &str,
) -> PreparedVolumeInstanceState {
    let safe_name = prepared_volume_safe_name(instance);
    PreparedVolumeInstanceState {
        namespace: config.prepared_volume.namespace.clone(),
        service_name: format!("{}-svc", safe_name),
        pod_name: format!("{}-pod", safe_name),
        pvc_name: format!("{}-pvc", safe_name),
        pv_name: Some(format!("{}-pv", safe_name)),
        volume_id: None,
        availability_zone: (!availability_zone.is_empty()).then(|| availability_zone.to_string()),
        resource_scope: Some(config.prepared_volume.resource_scope.clone()),
        base_height: None,
    }
}

pub(crate) struct PreparedVolumeCreateOptions<'a> {
    pub(crate) snapshot_id: &'a str,
    pub(crate) availability_zone: &'a str,
    pub(crate) chain_subdir: &'a str,
    pub(crate) forward_loadblock_path: Option<&'a FsPath>,
    pub(crate) state_file_path: &'a FsPath,
    pub(crate) expected_base_height: Option<u64>,
}

pub(crate) fn prepared_volume_create_args(
    config: &Config,
    instance: &ShadowInstance,
    features: ForkFeatures,
    options: PreparedVolumeCreateOptions<'_>,
) -> Vec<String> {
    let mut args = vec![
        "create".to_string(),
        "--namespace".to_string(),
        config.prepared_volume.namespace.clone(),
        "--resource-scope".to_string(),
        config.prepared_volume.resource_scope.clone(),
        "--network".to_string(),
        config.source.network.clone(),
        "--prepared-snapshot-id".to_string(),
        options.snapshot_id.to_string(),
        "--availability-zone".to_string(),
        options.availability_zone.to_string(),
        "--storage-class".to_string(),
        config.prepared_volume.storage_class.clone(),
        "--volume-type".to_string(),
        config.prepared_volume.volume_type.clone(),
        "--iops".to_string(),
        config.prepared_volume.iops.to_string(),
        "--throughput".to_string(),
        config.prepared_volume.throughput.to_string(),
        "--instance-id".to_string(),
        instance.id.to_string(),
        "--instance-name".to_string(),
        instance.name.clone(),
        "--rpc-port".to_string(),
        instance.rpc_port.to_string(),
        "--p2p-port".to_string(),
        instance.p2p_port.to_string(),
        "--rpc-user".to_string(),
        instance.rpc_user.clone(),
        "--fork-height".to_string(),
        instance.fork_height.to_string(),
        "--dogecoin-image".to_string(),
        config.prepared_volume.image.clone(),
        "--dogecoind-bin".to_string(),
        config.prepared_volume.dogecoind_bin.clone(),
        "--dbcache".to_string(),
        config.instance.instance_dbcache_mb.to_string(),
        "--maxmempool".to_string(),
        config.instance.instance_maxmempool_mb.to_string(),
        "--rpc-workqueue".to_string(),
        config.instance.instance_rpc_workqueue.to_string(),
        "--rpc-threads".to_string(),
        config.instance.instance_rpc_threads.to_string(),
        "--use-snapshot".to_string(),
        bool_flag(features.use_snapshot),
        "--defer-chainstate-flush".to_string(),
        bool_flag(features.defer_chainstate_flush),
        "--fast-block-index-candidates".to_string(),
        bool_flag(features.fast_block_index_candidates),
        "--instant-mining".to_string(),
        bool_flag(features.instant_mining),
        "--suppress-ibd-logs".to_string(),
        bool_flag(features.suppress_ibd_logs),
        "--skip-versionbits-warnings".to_string(),
        bool_flag(features.skip_versionbits_warnings),
        "--startup-cut".to_string(),
        bool_flag(features.startup_cut),
        "--trust-startup-cut".to_string(),
        bool_flag(config.prepared_volume.trust_startup_cut),
        "--skip-wallet-rescan".to_string(),
        bool_flag(config.prepared_volume.skip_wallet_rescan),
        "--memory-only-wallet".to_string(),
        bool_flag(config.prepared_volume.memory_only_wallet),
        "--disable-wallet".to_string(),
        bool_flag(config.prepared_volume.disable_wallet),
        "--wallet-file".to_string(),
        config.prepared_volume.wallet_file.clone(),
        "--wallet-keypool".to_string(),
        config.prepared_volume.wallet_keypool.to_string(),
        "--chain-subdir".to_string(),
        options.chain_subdir.to_string(),
        "--state-file".to_string(),
        options.state_file_path.display().to_string(),
    ];
    if let Some(path) = options.forward_loadblock_path {
        args.extend([
            "--forward-loadblock-path".to_string(),
            path.display().to_string(),
        ]);
    }
    if let Some(height) = options.expected_base_height {
        args.extend(["--expected-base-height".to_string(), height.to_string()]);
    }
    if let Some(threads) = config.instance.shadowfork_scan_threads {
        args.extend(["--scan-threads".to_string(), threads.to_string()]);
    }
    if let Some(node_name) = &config.prepared_volume.node_name {
        args.extend(["--node-name".to_string(), node_name.clone()]);
    }
    args
}

pub(crate) fn parse_partial_prepared_volume_state(
    error: &anyhow::Error,
    base: PreparedVolumeInstanceState,
) -> Option<PreparedVolumeInstanceState> {
    error.to_string().lines().find_map(|line| {
        let (_, json) = line.split_once("PARTIAL_STATE_JSON=")?;
        serde_json::from_str::<PreparedVolumePartialState>(json)
            .ok()
            .map(|partial| partial.merge_onto(base.clone()))
    })
}

pub(crate) fn assign_prepared_volume_state(
    instance: &mut ShadowInstance,
    state: PreparedVolumeInstanceState,
) {
    instance.rpc_host = Some(format!(
        "{}.{}.svc.cluster.local",
        state.service_name, state.namespace
    ));
    instance.prepared_volume = Some(state);
}

pub(crate) fn prepared_volume_runtime_start_height(
    current_height: u64,
    requested_height: Option<u64>,
    prepared_base_height: Option<u64>,
) -> u64 {
    let Some(base) = prepared_base_height.filter(|base| *base > 0) else {
        return current_height;
    };

    match requested_height {
        Some(requested) if requested == base => requested,
        Some(_) | None => base,
    }
}

pub(crate) fn should_keep_prepared_volume_after_cleanup_success(
    code: &str,
    instance: &ShadowInstance,
) -> bool {
    code == PREPARED_CREATE_UNCERTAIN && instance.prepared_volume.is_some()
}

pub(crate) async fn cleanup_prepared_volume_instance(
    config: &Config,
    instance: &ShadowInstance,
) -> anyhow::Result<()> {
    let mut cleanup_instance = instance.clone();
    let refreshed_from_state_file =
        refresh_prepared_volume_state_from_file(config, &mut cleanup_instance);
    let args = prepared_volume_delete_args(config, &cleanup_instance);

    append_audit_event(
        config,
        json!({
            "event": "prepared_cleanup_started",
            "instance": instance_audit_json(&cleanup_instance),
            "state_file_refreshed": refreshed_from_state_file,
            "provisioner": config.prepared_volume.provisioner,
            "args": redacted_provisioner_args(&args),
        }),
    );

    let result = run_provisioner_command(
        &config.prepared_volume.provisioner,
        &args,
        None,
        Duration::from_secs(900),
    )
    .await;
    match &result {
        Ok(_) => append_audit_event(
            config,
            json!({
                "event": "prepared_cleanup_succeeded",
                "instance": instance_audit_json(&cleanup_instance),
                "state_file_refreshed": refreshed_from_state_file,
            }),
        ),
        Err(error) => append_audit_event(
            config,
            json!({
                "event": "prepared_cleanup_failed",
                "instance": instance_audit_json(&cleanup_instance),
                "state_file_refreshed": refreshed_from_state_file,
                "error": error.to_string(),
            }),
        ),
    }
    result.map(|_| ())
}

fn prepared_volume_delete_args(config: &Config, instance: &ShadowInstance) -> Vec<String> {
    let fallback;
    let prepared = if let Some(prepared) = instance.prepared_volume.as_ref() {
        prepared
    } else {
        let availability_zone = config
            .prepared_volume
            .availability_zone
            .as_deref()
            .unwrap_or_default();
        fallback = prepared_volume_fallback_state(config, instance, availability_zone);
        &fallback
    };
    let mut args = vec![
        "delete".to_string(),
        "--namespace".to_string(),
        prepared.namespace.clone(),
        "--instance-id".to_string(),
        instance.id.to_string(),
        "--service-name".to_string(),
        prepared.service_name.clone(),
        "--pod-name".to_string(),
        prepared.pod_name.clone(),
        "--pvc-name".to_string(),
        prepared.pvc_name.clone(),
    ];
    if let Some(pv_name) = &prepared.pv_name {
        args.extend(["--pv-name".to_string(), pv_name.clone()]);
    }
    if let Some(volume_id) = &prepared.volume_id {
        args.extend(["--volume-id".to_string(), volume_id.clone()]);
    }
    if let Some(availability_zone) = prepared
        .availability_zone
        .as_ref()
        .or(config.prepared_volume.availability_zone.as_ref())
    {
        args.extend(["--availability-zone".to_string(), availability_zone.clone()]);
    }
    if let Some(resource_scope) = &prepared.resource_scope {
        args.extend(["--resource-scope".to_string(), resource_scope.clone()]);
    } else {
        args.push("--legacy-unscoped-volume".to_string());
    }
    args
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::PathBuf;
    use std::time::SystemTime;

    use uuid::Uuid;

    use crate::api::rpc_proxy::RpcProxyPolicy;
    use crate::config::{
        default_bind_addr, default_gc_default_limit, default_gc_default_min_age_secs,
        default_instance_startup_timeout_secs, default_max_concurrent_creates,
        default_max_instances, default_port_range, default_recovery_auto_cleanup_stale,
        default_source_flush_before_copy, default_source_flush_timeout_secs,
        default_stale_instance_warning_age_secs, default_use_reflinks, default_warm_pool_size,
        Config, InstanceBackend, PreparedVolumeConfig, RpcConfig,
    };
    use crate::dogecoind::ForkFeatures;
    use crate::instance::{InstanceStatus, PreparedVolumeInstanceState, ShadowInstance};
    use crate::test_support::{test_config, test_instance, write_executable};

    fn arg_value<'a>(args: &'a [String], flag: &str) -> Option<&'a str> {
        args.iter()
            .position(|arg| arg == flag)
            .and_then(|idx| args.get(idx + 1))
            .map(String::as_str)
    }

    fn arg_value_strs<'a>(args: &'a [&str], flag: &str) -> Option<&'a str> {
        args.iter()
            .position(|arg| *arg == flag)
            .and_then(|idx| args.get(idx + 1))
            .copied()
    }

    #[test]
    fn prepared_volume_delete_args_preserve_scope_and_support_legacy_unscoped() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let mut config = test_config(tempdir.path().join("instances"));
        config.prepared_volume.availability_zone = Some("us-east-1f".to_string());
        let id = Uuid::new_v4();
        let mut instance = test_instance(
            id,
            "prepared",
            PathBuf::from("/tmp/prepared"),
            SystemTime::now(),
        );
        instance.backend = InstanceBackend::PreparedVolume;
        instance.prepared_volume = Some(PreparedVolumeInstanceState {
            namespace: "default".to_string(),
            service_name: "svc".to_string(),
            pod_name: "pod".to_string(),
            pvc_name: "pvc".to_string(),
            pv_name: Some("pv".to_string()),
            volume_id: Some("vol-123".to_string()),
            availability_zone: Some("us-east-1f".to_string()),
            resource_scope: Some("scope-a".to_string()),
            base_height: Some(123),
        });

        let scoped_args = prepared_volume_delete_args(&config, &instance);
        assert_eq!(arg_value(&scoped_args, "--resource-scope"), Some("scope-a"));
        assert_eq!(
            arg_value(&scoped_args, "--availability-zone"),
            Some("us-east-1f")
        );
        assert!(!scoped_args
            .iter()
            .any(|arg| arg == "--legacy-unscoped-volume"));

        instance
            .prepared_volume
            .as_mut()
            .expect("prepared")
            .resource_scope = None;
        instance
            .prepared_volume
            .as_mut()
            .expect("prepared")
            .availability_zone = None;
        let legacy_args = prepared_volume_delete_args(&config, &instance);
        assert_eq!(arg_value(&legacy_args, "--resource-scope"), None);
        assert_eq!(
            arg_value(&legacy_args, "--availability-zone"),
            Some("us-east-1f")
        );
        assert!(legacy_args
            .iter()
            .any(|arg| arg == "--legacy-unscoped-volume"));
    }

    #[test]
    fn prepared_volume_delete_args_fall_back_to_tag_scoped_cleanup() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let mut config = test_config(tempdir.path().join("instances"));
        config.prepared_volume.namespace = "shadowfork".to_string();
        config.prepared_volume.resource_scope = "scope-a".to_string();
        config.prepared_volume.availability_zone = Some("us-east-1f".to_string());
        let id = Uuid::parse_str("12345678-90ab-cdef-1234-567890abcdef").expect("uuid");
        let mut instance = test_instance(
            id,
            "orphan candidate",
            PathBuf::from("/tmp/prepared"),
            SystemTime::now(),
        );
        instance.backend = InstanceBackend::PreparedVolume;

        let args = prepared_volume_delete_args(&config, &instance);

        assert_eq!(args.first().map(String::as_str), Some("delete"));
        assert_eq!(arg_value(&args, "--namespace"), Some("shadowfork"));
        assert_eq!(
            arg_value(&args, "--instance-id"),
            Some("12345678-90ab-cdef-1234-567890abcdef")
        );
        assert_eq!(
            arg_value(&args, "--service-name"),
            Some("sf-12345678-orphan-candidate-svc")
        );
        assert_eq!(
            arg_value(&args, "--pod-name"),
            Some("sf-12345678-orphan-candidate-pod")
        );
        assert_eq!(
            arg_value(&args, "--pvc-name"),
            Some("sf-12345678-orphan-candidate-pvc")
        );
        assert_eq!(
            arg_value(&args, "--pv-name"),
            Some("sf-12345678-orphan-candidate-pv")
        );
        assert_eq!(arg_value(&args, "--resource-scope"), Some("scope-a"));
        assert_eq!(arg_value(&args, "--availability-zone"), Some("us-east-1f"));
        assert_eq!(arg_value(&args, "--volume-id"), None);
        assert!(!args.iter().any(|arg| arg == "--legacy-unscoped-volume"));
    }

    #[tokio::test]
    async fn cleanup_prepared_volume_refreshes_state_file_before_delete() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let provisioner = tempdir.path().join("capture-delete.sh");
        let captured_args = tempdir.path().join("captured-args.txt");
        write_executable(
            &provisioner,
            &format!(
                r#"#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "$@" >"{captured_args}"
"#,
                captured_args = captured_args.display(),
            ),
        );

        let mut config = test_config(tempdir.path().join("instances"));
        config.instance.instance_backend = InstanceBackend::PreparedVolume;
        config.prepared_volume.provisioner = provisioner;
        config.prepared_volume.namespace = "shadowfork".to_string();
        config.prepared_volume.resource_scope = "scope-a".to_string();
        config.prepared_volume.availability_zone = Some("us-east-1f".to_string());

        let id = Uuid::parse_str("12345678-90ab-cdef-1234-567890abcdef").expect("uuid");
        let datadir = tempdir.path().join("instances").join(id.to_string());
        fs::create_dir_all(&datadir).expect("datadir");
        let mut instance = test_instance(id, "state refresh", datadir.clone(), SystemTime::now());
        instance.backend = InstanceBackend::PreparedVolume;
        instance.prepared_volume = None;
        fs::write(
            prepared_volume_state_file_path(&instance),
            serde_json::json!({
                "namespace": "shadowfork",
                "service_name": "state-svc",
                "pod_name": "state-pod",
                "pvc_name": "state-pvc",
                "pv_name": "state-pv",
                "volume_id": "vol-from-state",
                "availability_zone": "us-east-1f",
                "resource_scope": "scope-a",
                "base_height": 123
            })
            .to_string(),
        )
        .expect("state file");

        cleanup_prepared_volume_instance(&config, &instance)
            .await
            .expect("cleanup");

        let captured = fs::read_to_string(captured_args).expect("captured args");
        let args: Vec<&str> = captured.lines().collect();
        assert_eq!(arg_value_strs(&args, "--service-name"), Some("state-svc"));
        assert_eq!(arg_value_strs(&args, "--pod-name"), Some("state-pod"));
        assert_eq!(arg_value_strs(&args, "--pvc-name"), Some("state-pvc"));
        assert_eq!(arg_value_strs(&args, "--pv-name"), Some("state-pv"));
        assert_eq!(arg_value_strs(&args, "--volume-id"), Some("vol-from-state"));
        assert_eq!(arg_value_strs(&args, "--resource-scope"), Some("scope-a"));
    }

    #[test]
    fn parse_partial_prepared_volume_state_from_provisioner_error() {
        let err = anyhow::anyhow!(
            "provisioner failed with status exit status: 1: create failed\nPARTIAL_STATE_JSON={}",
            serde_json::json!({
                "namespace": "default",
                "service_name": "svc",
                "pod_name": "pod",
                "pvc_name": "pvc",
                "pv_name": "pv",
                "volume_id": "vol-123",
                "availability_zone": "us-east-1f",
                "resource_scope": "scope-a",
                "rpc_host": "svc.default.svc.cluster.local"
            })
        );

        let base = PreparedVolumeInstanceState {
            namespace: "fallback-ns".to_string(),
            service_name: "fallback-svc".to_string(),
            pod_name: "fallback-pod".to_string(),
            pvc_name: "fallback-pvc".to_string(),
            pv_name: None,
            volume_id: None,
            availability_zone: None,
            resource_scope: None,
            base_height: Some(200),
        };
        let state = parse_partial_prepared_volume_state(&err, base).expect("partial state");
        assert_eq!(state.namespace, "default");
        assert_eq!(state.service_name, "svc");
        assert_eq!(state.volume_id.as_deref(), Some("vol-123"));
        assert_eq!(state.resource_scope.as_deref(), Some("scope-a"));
        assert_eq!(
            state.base_height,
            Some(200),
            "unreported fields keep the base"
        );
    }

    /// SM-2: a provisioner that created the volume and then failed before it
    /// reported the pod/PVC names must not lose the volume id: the partial
    /// report is merged onto the deterministic fallback names.
    #[test]
    fn partial_state_without_names_keeps_volume_id() {
        let err = anyhow::anyhow!(
            "provisioner failed\nPARTIAL_STATE_JSON={}",
            serde_json::json!({ "volume_id": "vol-orphan", "availability_zone": "us-east-1f" })
        );
        let base = PreparedVolumeInstanceState {
            namespace: "shadowfork".to_string(),
            service_name: "sf-x-svc".to_string(),
            pod_name: "sf-x-pod".to_string(),
            pvc_name: "sf-x-pvc".to_string(),
            pv_name: Some("sf-x-pv".to_string()),
            volume_id: None,
            availability_zone: None,
            resource_scope: Some("scope-a".to_string()),
            base_height: None,
        };
        let state = parse_partial_prepared_volume_state(&err, base).expect("partial state");
        assert_eq!(state.volume_id.as_deref(), Some("vol-orphan"));
        assert_eq!(state.pod_name, "sf-x-pod");
        assert_eq!(state.pvc_name, "sf-x-pvc");
        assert_eq!(state.resource_scope.as_deref(), Some("scope-a"));
    }

    #[test]
    fn prepared_volume_fallback_state_matches_provisioner_names() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let mut config = test_config(tempdir.path().join("instances"));
        config.prepared_volume.namespace = "shadowfork".to_string();
        config.prepared_volume.resource_scope = "scope-a".to_string();
        let id = Uuid::parse_str("12345678-90ab-cdef-1234-567890abcdef").expect("uuid");
        let instance = test_instance(
            id,
            "My Fork__Name!! With A Very Long Tail",
            PathBuf::from("/tmp/prepared"),
            SystemTime::now(),
        );

        let fallback = prepared_volume_fallback_state(&config, &instance, "us-east-1f");

        assert_eq!(fallback.namespace, "shadowfork");
        assert_eq!(
            fallback.service_name,
            "sf-12345678-my-fork-name-with-a-very-lon-svc"
        );
        assert_eq!(
            fallback.pod_name,
            "sf-12345678-my-fork-name-with-a-very-lon-pod"
        );
        assert_eq!(fallback.resource_scope.as_deref(), Some("scope-a"));
        assert_eq!(fallback.availability_zone.as_deref(), Some("us-east-1f"));
        assert_eq!(fallback.volume_id, None);
    }

    #[test]
    fn uncertain_prepared_create_requires_delayed_retry_metadata() {
        let id = Uuid::new_v4();
        let mut instance = test_instance(
            id,
            "prepared",
            PathBuf::from("/tmp/prepared"),
            SystemTime::now(),
        );
        instance.backend = InstanceBackend::PreparedVolume;

        assert!(!should_keep_prepared_volume_after_cleanup_success(
            PREPARED_CREATE_UNCERTAIN,
            &instance
        ));

        instance.prepared_volume = Some(PreparedVolumeInstanceState {
            namespace: "default".to_string(),
            service_name: "svc".to_string(),
            pod_name: "pod".to_string(),
            pvc_name: "pvc".to_string(),
            pv_name: Some("pv".to_string()),
            volume_id: None,
            availability_zone: Some("us-east-1f".to_string()),
            resource_scope: Some("scope-a".to_string()),
            base_height: None,
        });

        assert!(should_keep_prepared_volume_after_cleanup_success(
            PREPARED_CREATE_UNCERTAIN,
            &instance
        ));
        assert!(!should_keep_prepared_volume_after_cleanup_success(
            "BOOTSTRAP_FAILED",
            &instance
        ));
    }

    #[test]
    fn prepared_volume_create_args_include_trusted_startup_options() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let prepared_volume = PreparedVolumeConfig {
            namespace: "shadowfork".to_string(),
            resource_scope: "scope-a".to_string(),
            storage_class: "gp3".to_string(),
            image: "dogecoin:test".to_string(),
            dogecoind_bin: "/opt/dogecoin/bin/dogecoind".to_string(),
            volume_type: "gp3".to_string(),
            iops: 12345,
            throughput: 333,
            memory_only_wallet: true,
            trust_startup_cut: true,
            skip_wallet_rescan: false,
            disable_wallet: false,
            wallet_file: "trusted-wallet.dat".to_string(),
            wallet_keypool: 9,
            node_name: Some("node-a".to_string()),
            ..Default::default()
        };

        let config = Config {
            rpc_client: crate::rpc::rpc_http_client(),
            server: crate::config::ServerConfig {
                bind_addr: default_bind_addr(),
                api_key: None,
                allow_unauthenticated: true,
                rpc_proxy: RpcProxyPolicy::default(),
                allow_query_api_key: true,
                cors_allowed_origins: Vec::new(),
            },
            source: crate::config::SourceConfig {
                testnet_rpc: RpcConfig {
                    host: "127.0.0.1".to_string(),
                    port: 44555,
                    user: "user".to_string(),
                    password: "pass".to_string(),
                },
                source_datadir: tempdir.path().join("source"),
                network: "test".to_string(),
                source_height_marker: None,
                source_flush_before_copy: default_source_flush_before_copy(),
                source_flush_timeout_secs: default_source_flush_timeout_secs(),
            },
            instance: crate::config::InstanceConfig {
                dogecoind_path: PathBuf::from("/usr/local/bin/dogecoind"),
                dogecoin_cli_path: PathBuf::from("/usr/local/bin/dogecoin-cli"),
                data_root: tempdir.path().join("instances"),
                port_range: default_port_range(),
                max_instances: default_max_instances(),
                instance_backend: InstanceBackend::PreparedVolume,
                max_concurrent_creates: default_max_concurrent_creates(),
                default_use_reflinks: default_use_reflinks(),
                instance_dbcache_mb: 64,
                instance_maxmempool_mb: 32,
                instance_rpc_workqueue: 256,
                instance_rpc_threads: 8,
                shadowfork_scan_threads: Some(2),
                instance_startup_timeout_secs: default_instance_startup_timeout_secs(),
            },
            maintenance: crate::config::MaintenanceConfig {
                warm_pool_size: default_warm_pool_size(),
                stale_instance_warning_age_secs: default_stale_instance_warning_age_secs(),
                gc_default_min_age_secs: default_gc_default_min_age_secs(),
                gc_default_limit: default_gc_default_limit(),
                recovery_auto_cleanup_stale: default_recovery_auto_cleanup_stale(),
            },
            prepared_volume,
        };
        let instance = ShadowInstance {
            id: Uuid::nil(),
            name: "fork-a".to_string(),
            backend: InstanceBackend::PreparedVolume,
            requested_fork_height: Some(123),
            fork_height: 123,
            rpc_port: 18443,
            p2p_port: 18444,
            rpc_host: None,
            datadir: tempdir.path().join("instances").join("fork-a"),
            rpc_user: "shadow".to_string(),
            rpc_password: "secret".to_string(),
            pid: Default::default(),
            prepared_volume: None,
            health_degraded: false,
            runtime_actual_height: None,
            created_at: SystemTime::UNIX_EPOCH,
            status: InstanceStatus::Starting,
            generation: 0,
            deleting_counted: false,
            owner: None,
            health_failures: 0,
        };

        let args = prepared_volume_create_args(
            &config,
            &instance,
            ForkFeatures::default(),
            PreparedVolumeCreateOptions {
                snapshot_id: "snap-123",
                availability_zone: "us-west-2a",
                chain_subdir: "testnet3",
                forward_loadblock_path: Some(&tempdir.path().join("forward.dat")),
                state_file_path: &tempdir.path().join("prepared-state.json"),
                expected_base_height: Some(100),
            },
        );

        assert_eq!(arg_value(&args, "--namespace"), Some("shadowfork"));
        assert_eq!(arg_value(&args, "--resource-scope"), Some("scope-a"));
        assert_eq!(arg_value(&args, "--network"), Some("test"));
        assert_eq!(arg_value(&args, "--prepared-snapshot-id"), Some("snap-123"));
        assert_eq!(arg_value(&args, "--availability-zone"), Some("us-west-2a"));
        assert_eq!(arg_value(&args, "--storage-class"), Some("gp3"));
        assert_eq!(arg_value(&args, "--volume-type"), Some("gp3"));
        assert_eq!(arg_value(&args, "--iops"), Some("12345"));
        assert_eq!(arg_value(&args, "--throughput"), Some("333"));
        assert_eq!(
            arg_value(&args, "--instance-id"),
            Some("00000000-0000-0000-0000-000000000000")
        );
        assert_eq!(arg_value(&args, "--instance-name"), Some("fork-a"));
        assert_eq!(arg_value(&args, "--rpc-port"), Some("18443"));
        assert_eq!(arg_value(&args, "--p2p-port"), Some("18444"));
        assert_eq!(arg_value(&args, "--rpc-user"), Some("shadow"));
        // The password goes through PREPARED_VOLUME_RPC_PASSWORD, never argv.
        assert!(!args.iter().any(|arg| arg.contains("secret")));
        assert_eq!(arg_value(&args, "--rpc-password"), None);
        assert_eq!(arg_value(&args, "--fork-height"), Some("123"));
        assert_eq!(arg_value(&args, "--dogecoin-image"), Some("dogecoin:test"));
        assert_eq!(
            arg_value(&args, "--dogecoind-bin"),
            Some("/opt/dogecoin/bin/dogecoind")
        );
        assert_eq!(arg_value(&args, "--dbcache"), Some("64"));
        assert_eq!(arg_value(&args, "--maxmempool"), Some("32"));
        assert_eq!(arg_value(&args, "--rpc-workqueue"), Some("256"));
        assert_eq!(arg_value(&args, "--rpc-threads"), Some("8"));
        assert_eq!(arg_value(&args, "--use-snapshot"), Some("1"));
        assert_eq!(arg_value(&args, "--defer-chainstate-flush"), Some("1"));
        assert_eq!(arg_value(&args, "--fast-block-index-candidates"), Some("1"));
        assert_eq!(arg_value(&args, "--instant-mining"), Some("1"));
        assert_eq!(arg_value(&args, "--skip-rewind"), None);
        assert_eq!(arg_value(&args, "--suppress-ibd-logs"), Some("1"));
        assert_eq!(arg_value(&args, "--skip-versionbits-warnings"), Some("1"));
        assert_eq!(arg_value(&args, "--startup-cut"), Some("1"));
        assert_eq!(arg_value(&args, "--trust-startup-cut"), Some("1"));
        assert_eq!(arg_value(&args, "--memory-only-wallet"), Some("1"));
        assert_eq!(arg_value(&args, "--skip-wallet-rescan"), Some("0"));
        assert_eq!(arg_value(&args, "--scan-threads"), Some("2"));
        assert_eq!(arg_value(&args, "--disable-wallet"), Some("0"));
        assert_eq!(
            arg_value(&args, "--wallet-file"),
            Some("trusted-wallet.dat")
        );
        assert_eq!(arg_value(&args, "--wallet-keypool"), Some("9"));
        assert_eq!(arg_value(&args, "--node-name"), Some("node-a"));
        assert_eq!(arg_value(&args, "--chain-subdir"), Some("testnet3"));
        assert_eq!(
            arg_value(&args, "--forward-loadblock-path"),
            Some(tempdir.path().join("forward.dat").to_str().unwrap())
        );
        assert_eq!(
            arg_value(&args, "--state-file"),
            Some(tempdir.path().join("prepared-state.json").to_str().unwrap())
        );
        assert_eq!(arg_value(&args, "--expected-base-height"), Some("100"));

        let mut default_config = config.clone();
        default_config.prepared_volume = PreparedVolumeConfig {
            namespace: "shadowfork".to_string(),
            resource_scope: "scope-a".to_string(),
            storage_class: "gp3".to_string(),
            image: "dogecoin:test".to_string(),
            dogecoind_bin: "/opt/dogecoin/bin/dogecoind".to_string(),
            skip_wallet_rescan: true,
            memory_only_wallet: false,
            trust_startup_cut: false,
            disable_wallet: false,
            node_name: None,
            ..Default::default()
        };
        let default_args = prepared_volume_create_args(
            &default_config,
            &instance,
            ForkFeatures::default(),
            PreparedVolumeCreateOptions {
                snapshot_id: "snap-123",
                availability_zone: "us-west-2a",
                chain_subdir: "testnet3",
                forward_loadblock_path: None,
                state_file_path: &tempdir.path().join("prepared-state-default.json"),
                expected_base_height: None,
            },
        );

        assert_eq!(arg_value(&default_args, "--trust-startup-cut"), Some("0"));
        assert_eq!(arg_value(&default_args, "--memory-only-wallet"), Some("0"));
        assert_eq!(arg_value(&default_args, "--skip-wallet-rescan"), Some("1"));
        assert_eq!(arg_value(&default_args, "--disable-wallet"), Some("0"));
        assert_eq!(arg_value(&default_args, "--node-name"), None);
    }

    #[test]
    fn prepared_volume_script_renders_trusted_startup_conf_flags() {
        let script =
            fs::read_to_string("scripts/prepared_volume_instance.sh").expect("read provisioner");

        assert!(script.contains("shadowforktruststartupcut=${TRUST_STARTUP_CUT}"));
        assert!(script.contains("shadowforkmemoryonlywallet=${MEMORY_ONLY_WALLET}"));
        assert!(script.contains("shadowforkskipwalletrescan=${SKIP_WALLET_RESCAN}"));
        assert!(script.contains("starting at prepared base height"));
        assert!(script.contains("import source blocks forward"));
        assert!(script.contains("kubectl get volumeattachments"));
        assert!(script.contains("shadowfork-instance-id: \"${INSTANCE_ID}\""));
        assert!(script.contains("cleanup_all_resources"));
    }

    #[test]
    fn prepared_forward_delta_guard_allows_small_delta_and_rejects_large_delta() {
        assert_eq!(prepared_forward_delta_error(190, 200, 10, Some(220)), None);
        assert_eq!(prepared_forward_delta_error(200, 200, 10, Some(220)), None);
        assert_eq!(prepared_forward_delta_error(205, 200, 10, Some(210)), None);
        assert_eq!(prepared_forward_delta_error(210, 200, 10, Some(220)), None);
        assert_eq!(prepared_forward_delta_error(200, 200, 0, Some(220)), None);

        let (code, message) =
            prepared_forward_delta_error(201, 200, 0, Some(220)).expect("zero cap rejects");
        assert_eq!(code, PREPARED_FORWARD_DELTA_TOO_LARGE);
        assert!(message.contains("1 blocks above prepared snapshot base height 200"));
        assert!(message.contains("PREPARED_VOLUME_MAX_FORWARD_BLOCKS=0"));

        let (code, message) =
            prepared_forward_delta_error(220, 200, 10, Some(250)).expect("large delta");
        assert_eq!(code, PREPARED_FORWARD_DELTA_TOO_LARGE);
        assert!(message.contains("Requested fork_height 220"));
        assert!(message.contains("20 blocks above prepared snapshot base height 200"));
        assert!(message.contains("PREPARED_VOLUME_MAX_FORWARD_BLOCKS=10"));
        assert!(message.contains("Current source height: 250"));

        let (code, message) =
            prepared_forward_delta_error(211, 200, 10, Some(220)).expect("one over cap");
        assert_eq!(code, PREPARED_FORWARD_DELTA_TOO_LARGE);
        assert!(message.contains("11 blocks above prepared snapshot base height 200"));
    }

    #[test]
    fn prepared_volume_runtime_start_height_uses_base_for_non_exact_requests() {
        assert_eq!(
            prepared_volume_runtime_start_height(0, None, Some(200)),
            200
        );
        assert_eq!(
            prepared_volume_runtime_start_height(199, Some(199), Some(200)),
            200
        );
        assert_eq!(
            prepared_volume_runtime_start_height(200, Some(200), Some(200)),
            200
        );
        assert_eq!(
            prepared_volume_runtime_start_height(203, Some(203), Some(200)),
            200
        );
        assert_eq!(
            prepared_volume_runtime_start_height(203, Some(203), None),
            203
        );
    }

    /// SM-2: a provisioner that times out is killed together with the
    /// processes it started (its whole process group), not just the script.
    #[tokio::test]
    async fn provisioner_timeout_kills_its_children_too() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let script = tempdir.path().join("slow-provisioner.sh");
        let pidfile = tempdir.path().join("grandchild.pid");
        write_executable(
            &script,
            &format!(
                "#!/usr/bin/env bash\nsleep 30 &\necho $! > '{}'\nwait\n",
                pidfile.display()
            ),
        );
        let err =
            run_provisioner_command(&script, &[], None, std::time::Duration::from_millis(500))
                .await
                .expect_err("timeout");
        assert!(err.to_string().contains("timed out"), "{}", err);
        let pid: i32 = fs::read_to_string(&pidfile)
            .expect("pidfile")
            .trim()
            .parse()
            .expect("pid");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            // The grandchild is reparented to init (or a subreaper) and reaped
            // there; until then it is a zombie. Either way it no longer runs.
            let stat = fs::read_to_string(format!("/proc/{}/stat", pid));
            let gone = match stat {
                Err(_) => true,
                Ok(stat) => stat
                    .rsplit_once(") ")
                    .is_some_and(|(_, rest)| rest.starts_with('Z')),
            };
            if gone {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "grandchild {} still running",
                pid
            );
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
    }
}
