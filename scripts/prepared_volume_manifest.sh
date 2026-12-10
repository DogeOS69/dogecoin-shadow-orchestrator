#!/usr/bin/env bash
# Shared JSON manifests for the offline prepared-base/verification helpers.
# Source this file; it never performs cloud or Kubernetes operations itself.

PREPARED_HELPER_IMAGE="${PREPARED_HELPER_IMAGE:-debian:bookworm-slim@sha256:734a72b3d6142a71993b4bc580ca01d8ca687f77a2c422d96a961d3376b179bc}"
PREPARED_HELPER_UID="${PREPARED_HELPER_UID:-1000}"
PREPARED_HELPER_GID="${PREPARED_HELPER_GID:-1000}"

validate_prepared_helper() {
  [[ "$PREPARED_HELPER_IMAGE" =~ ^[A-Za-z0-9./:_-]+@sha256:[a-f0-9]{64}$ ]] || die "PREPARED_HELPER_IMAGE must be pinned by sha256 digest"
  [[ "$PREPARED_HELPER_UID" =~ ^[1-9][0-9]*$ && "$PREPARED_HELPER_GID" =~ ^[1-9][0-9]*$ ]] || die "PREPARED_HELPER_UID/GID must be positive non-root IDs"
  [[ "$NETWORK" == test || "$NETWORK" == main ]] || die "--network must be test or main"
}

prepared_helper_manifest() {
  local pv="$1" pvc="$2" pod="$3" volume="$4" size="$5" component="$6" source_pvc="${7:-}"
  jq -cn \
    --arg pv "$pv" --arg pvc "$pvc" --arg pod "$pod" --arg volume "$volume" \
    --arg storage "${size}Gi" --arg storage_class "$STORAGE_CLASS" \
    --arg node "$NODE_NAME" --arg namespace "$NAMESPACE" --arg component "$component" \
    --arg source "$source_pvc" --arg image "$PREPARED_HELPER_IMAGE" \
    --argjson uid "$PREPARED_HELPER_UID" --argjson gid "$PREPARED_HELPER_GID" '
    {"app.kubernetes.io/name":"dogecoin-shadowfork", "app.kubernetes.io/component":$component} as $labels |
    {apiVersion:"v1",kind:"List",items:[
      {apiVersion:"v1",kind:"PersistentVolume",metadata:{name:$pv,labels:$labels},spec:{
        capacity:{storage:$storage},volumeMode:"Filesystem",accessModes:["ReadWriteOnce"],
        persistentVolumeReclaimPolicy:"Retain",storageClassName:$storage_class,mountOptions:["nouuid"],
        csi:{driver:"ebs.csi.aws.com",fsType:"xfs",volumeHandle:$volume}}},
      {apiVersion:"v1",kind:"PersistentVolumeClaim",metadata:{name:$pvc,namespace:$namespace,labels:$labels},spec:{
        accessModes:["ReadWriteOnce"],resources:{requests:{storage:$storage}},
        storageClassName:$storage_class,volumeName:$pv}},
      {apiVersion:"v1",kind:"Pod",metadata:{name:$pod,namespace:$namespace,labels:$labels},spec:{
        restartPolicy:"Never",automountServiceAccountToken:false,
        nodeSelector:{"kubernetes.io/hostname":$node},
        securityContext:{runAsNonRoot:true,runAsUser:$uid,runAsGroup:$gid,seccompProfile:{type:"RuntimeDefault"}},
        containers:[{name:"helper",image:$image,command:["bash","-c","sleep 3600"],
          securityContext:{allowPrivilegeEscalation:false,readOnlyRootFilesystem:true,capabilities:{drop:["ALL"]}},
          volumeMounts:(if $source == "" then [{name:"data",mountPath:"/data",readOnly:true}] else
            [{name:"src",mountPath:"/src",readOnly:true},{name:"data",mountPath:"/dst"}] end)}],
        volumes:([{name:"data",persistentVolumeClaim:{claimName:$pvc}}] +
          if $source == "" then [] else [{name:"src",persistentVolumeClaim:{claimName:$source}}] end)
      }}]}'
}
