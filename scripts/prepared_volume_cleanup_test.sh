#!/usr/bin/env bash
# Cleanup paths of the prepared-volume scripts, with fake aws/kubectl on PATH:
# - prepared_volume_instance.sh delete with no EBS volume must not query or
#   delete an empty volume id;
# - prepare_shadowfork_base.sh must wait for its volume to detach before
#   deleting it on failure, and say so when it never does.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

fail() { echo "FAIL: $*" >&2; exit 1; }

mkdir -p "$WORK/bin"
# describe-volumes --volume-ids answers from $WORK/states (one state per call,
# the last one repeats); "notfound" means the volume does not exist.
cat > "$WORK/bin/aws" <<EOF
#!/usr/bin/env bash
printf 'aws' >> "$WORK/calls.log"; printf ' [%s]' "\$@" >> "$WORK/calls.log"; echo >> "$WORK/calls.log"
args="\$*"
case "\$args" in
  *create-volume*) printf '{"VolumeId":"vol-prep","Size":10}\n' ;;
  *" wait "*) exit 0 ;;
  *describe-volumes*--volume-ids*)
    state="\$(head -n1 "$WORK/states")"
    if [[ \$(wc -l < "$WORK/states") -gt 1 ]]; then sed -i 1d "$WORK/states"; fi
    if [[ "\$state" == notfound ]]; then
      echo "An error occurred (InvalidVolume.NotFound)" >&2; exit 255
    fi
    echo "\$state" ;;
  *describe-volumes*) exit 0 ;;
  *) exit 0 ;;
esac
EOF
cat > "$WORK/bin/kubectl" <<EOF
#!/usr/bin/env bash
echo "kubectl \$*" >> "$WORK/calls.log"
case " \$* " in
  *" apply "*) cat > /dev/null; exit 1 ;;
  *" delete "*) exit 0 ;;
  *" -o json "*) echo '{"items":[]}' ;;
  *) for last; do :; done; echo "Error from server (NotFound): \"\$last\" not found" >&2; exit 1 ;;
esac
EOF
chmod +x "$WORK/bin/aws" "$WORK/bin/kubectl"

# --- prepared_volume_instance.sh delete with no volume ----------------------
echo notfound > "$WORK/states"
: > "$WORK/calls.log"
PATH="$WORK/bin:$PATH" timeout 60 bash "$ROOT/scripts/prepared_volume_instance.sh" delete \
  --namespace test --availability-zone us-east-1a --resource-scope scope-test \
  --instance-id 01234567-89ab-cdef-0123-456789abcdef >"$WORK/delete.out" 2>&1 \
  || { cat "$WORK/delete.out" >&2; fail "delete without volumes failed"; }
grep -q -- '--volume-ids\] \[\]' "$WORK/calls.log" \
  && { cat "$WORK/calls.log" >&2; fail "describe/delete called with an empty volume id"; }
grep -q 'delete-volume' "$WORK/calls.log" && fail "delete-volume called with no volume"

# --- prepare_shadowfork_base.sh failure cleanup ----------------------------
run_prepare() {
  : > "$WORK/calls.log"
  PATH="$WORK/bin:$PATH" PREPARED_CLEANUP_POLL_SECONDS=0 PREPARED_CLEANUP_POLL_ATTEMPTS=5 \
    timeout 60 bash "$ROOT/scripts/prepare_shadowfork_base.sh" \
    --source-pvc src --source-snapshot-id snap-src --availability-zone us-east-1a \
    --node-name node-test --prepared-name cleanuptest >"$WORK/prepare.out" 2>&1
}

# Still attached twice, then available: deleted only once available.
printf 'in-use\nin-use\navailable\n' > "$WORK/states"
if run_prepare; then fail "prepare succeeded although kubectl apply failed"; fi
grep -q 'delete-volume' "$WORK/calls.log" || { cat "$WORK/calls.log" >&2; fail "volume was not deleted"; }
[[ "$(grep -c -- 'describe-volumes\] \[--volume-ids' "$WORK/calls.log")" == 3 ]] \
  || { cat "$WORK/calls.log" >&2; fail "expected three state polls before delete"; }
[[ "$(grep -n 'delete-volume' "$WORK/calls.log" | cut -d: -f1)" -gt \
   "$(grep -n -- 'describe-volumes\] \[--volume-ids' "$WORK/calls.log" | tail -n1 | cut -d: -f1)" ]] \
  || fail "delete-volume ran before the volume was available"

# Never detaches: no delete, and the leak is reported.
printf 'in-use\n' > "$WORK/states"
if run_prepare; then fail "prepare succeeded although kubectl apply failed"; fi
grep -q 'delete-volume' "$WORK/calls.log" && fail "deleted a volume that never detached"
grep -q 'may have leaked' "$WORK/prepare.out" || { cat "$WORK/prepare.out" >&2; fail "leak not reported"; }

# Already gone: nothing to delete.
echo notfound > "$WORK/states"
if run_prepare; then fail "prepare succeeded although kubectl apply failed"; fi
grep -q 'delete-volume' "$WORK/calls.log" && fail "deleted a volume that does not exist"
grep -q 'may have leaked' "$WORK/prepare.out" && fail "reported a leak for a missing volume"

echo "prepared_volume_cleanup_test: ok"
