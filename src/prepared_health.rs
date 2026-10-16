//! Revalidate the proxy-to-pod-to-volume binding before clearing degradation.
//! Names alone are insufficient: a Service can select a different fork's pod.

use anyhow::{ensure, Context};
use serde_json::Value;

use crate::{kubectl_get_cluster_json, kubectl_get_json, resource_is_deleting, ShadowInstance};

pub(crate) async fn verify_backend(
    instance: &ShadowInstance,
    service: &Value,
    pod: &Value,
) -> anyhow::Result<()> {
    let prepared = instance
        .prepared_volume
        .as_ref()
        .context("missing prepared state")?;
    let pv_name = prepared.pv_name.as_deref().context("missing recorded PV")?;
    let (pvc, pv, endpoints) = tokio::try_join!(
        kubectl_get_json(&prepared.namespace, "pvc", &prepared.pvc_name),
        kubectl_get_cluster_json("pv", pv_name),
        kubectl_get_json(&prepared.namespace, "endpoints", &prepared.service_name),
    )?;
    verify_binding(
        instance,
        service,
        pod,
        &pvc.context("missing PVC")?,
        &pv.context("missing PV")?,
        &endpoints.context("missing RPC endpoints")?,
    )
}

fn verify_binding(
    instance: &ShadowInstance,
    service: &Value,
    pod: &Value,
    pvc: &Value,
    pv: &Value,
    endpoints: &Value,
) -> anyhow::Result<()> {
    let prepared = instance
        .prepared_volume
        .as_ref()
        .context("missing prepared state")?;
    let id = instance.id.to_string();
    for resource in [service, pod, pvc, pv] {
        ensure!(
            !resource_is_deleting(resource),
            "backend resource is deleting"
        );
        ensure!(
            resource
                .pointer("/metadata/labels/shadowfork-instance-id")
                .and_then(Value::as_str)
                == Some(id.as_str()),
            "backend resource belongs to another instance"
        );
    }
    let uid = pod
        .pointer("/metadata/uid")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .context("missing pod UID")?;
    let pvc_uid = pvc
        .pointer("/metadata/uid")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .context("missing PVC UID")?;
    ensure!(
        service
            .pointer("/spec/selector/shadowfork-instance-id")
            .and_then(Value::as_str)
            == Some(id.as_str()),
        "RPC service selector changed"
    );
    let expected_host = format!(
        "{}.{}.svc.cluster.local",
        prepared.service_name, prepared.namespace
    );
    ensure!(
        instance.rpc_host.as_deref() == Some(expected_host.as_str()),
        "RPC host changed"
    );
    ensure!(
        service
            .pointer("/spec/ports")
            .and_then(Value::as_array)
            .is_some_and(
                |ports| ports
                    .iter()
                    .any(|p| p.get("name").and_then(Value::as_str) == Some("rpc")
                        && p.get("port").and_then(Value::as_u64)
                            == Some(u64::from(instance.rpc_port))
                        && (p.get("targetPort").and_then(Value::as_str) == Some("rpc")
                            || p.get("targetPort").and_then(Value::as_u64)
                                == Some(u64::from(instance.rpc_port))))
            ),
        "RPC service port mapping changed"
    );
    let container = pod
        .pointer("/spec/containers")
        .and_then(Value::as_array)
        .and_then(|containers| {
            containers
                .iter()
                .find(|c| c.get("name").and_then(Value::as_str) == Some("dogecoind"))
        })
        .context("missing dogecoind container")?;
    ensure!(
        container
            .get("ports")
            .and_then(Value::as_array)
            .is_some_and(|ports| ports
                .iter()
                .any(|p| p.get("name").and_then(Value::as_str) == Some("rpc")
                    && p.get("containerPort").and_then(Value::as_u64)
                        == Some(u64::from(instance.rpc_port)))),
        "dogecoind RPC port changed"
    );
    let data_mount = container
        .get("volumeMounts")
        .and_then(Value::as_array)
        .and_then(|mounts| {
            mounts
                .iter()
                .find(|m| m.get("mountPath").and_then(Value::as_str) == Some("/data"))
        })
        .context("missing dogecoind data mount")?;
    ensure!(
        data_mount.get("subPath").is_none() && data_mount.get("subPathExpr").is_none(),
        "dogecoind data subpath changed"
    );
    let data_volume = data_mount
        .get("name")
        .and_then(Value::as_str)
        .context("missing data volume name")?;
    ensure!(
        pod.pointer("/spec/volumes")
            .and_then(Value::as_array)
            .is_some_and(
                |volumes| volumes.iter().any(|v| v.get("name").and_then(Value::as_str)
                    == Some(data_volume)
                    && v.pointer("/persistentVolumeClaim/claimName")
                        .and_then(Value::as_str)
                        == Some(prepared.pvc_name.as_str()))
            ),
        "pod no longer mounts recorded PVC"
    );
    ensure!(
        pvc.pointer("/spec/volumeName").and_then(Value::as_str) == prepared.pv_name.as_deref(),
        "PVC no longer binds recorded PV"
    );
    ensure!(
        pv.pointer("/spec/claimRef/uid").and_then(Value::as_str) == Some(pvc_uid),
        "PV no longer binds this PVC UID"
    );
    let volume_id = prepared
        .volume_id
        .as_deref()
        .filter(|s| !s.is_empty())
        .context("missing recorded volume")?;
    ensure!(
        pv.pointer("/spec/csi/volumeHandle").and_then(Value::as_str) == Some(volume_id),
        "backend volume changed"
    );
    let subsets = endpoints
        .get("subsets")
        .and_then(Value::as_array)
        .context("missing endpoints")?;
    ensure!(!subsets.is_empty(), "no ready RPC endpoint");
    let pod_ip = pod
        .pointer("/status/podIP")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .context("missing pod IP")?;
    for subset in subsets {
        let addresses = subset
            .get("addresses")
            .and_then(Value::as_array)
            .context("no ready RPC address")?;
        ensure!(!addresses.is_empty(), "no ready RPC address");
        for address in addresses {
            ensure!(
                address.pointer("/targetRef/uid").and_then(Value::as_str) == Some(uid)
                    && address.get("ip").and_then(Value::as_str) == Some(pod_ip),
                "RPC endpoint targets a different pod"
            );
        }
        ensure!(
            subset
                .get("ports")
                .and_then(Value::as_array)
                .is_some_and(|ports| ports
                    .iter()
                    .any(|p| p.get("name").and_then(Value::as_str) == Some("rpc")
                        && p.get("port").and_then(Value::as_u64)
                            == Some(u64::from(instance.rpc_port)))),
            "RPC endpoint port changed"
        );
    }
    Ok(())
}
