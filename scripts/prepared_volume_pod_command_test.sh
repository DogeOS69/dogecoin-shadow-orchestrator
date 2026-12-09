#!/usr/bin/env bash
# Renders the real prepared-volume pod manifest (fake aws/kubectl on PATH),
# extracts the dogecoind container command and runs it against temporary data
# directories with a fake dogecoind. Checks the generated dogecoin.conf, the
# refusal of volumes started by the older runtime, and the binary capability check.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

fail() { echo "FAIL: $*" >&2; exit 1; }

mkdir -p "$WORK/bin"
cat > "$WORK/bin/aws" <<'EOF'
#!/usr/bin/env bash
args="$*"
case "$args" in
  *create-volume*) printf '{"VolumeId":"vol-test","Size":10}\n' ;;
  *" wait "*) exit 0 ;;
  *describe-volumes*--volume-ids*) echo "An error occurred (InvalidVolume.NotFound)" >&2; exit 255 ;;
  *describe-volumes*) exit 0 ;;
  *) exit 0 ;;
esac
EOF
cat > "$WORK/bin/kubectl" <<EOF
#!/usr/bin/env bash
case " \$* " in
  *" apply "*) cat >> "$WORK/manifests.yaml" ;;
  *" wait "*) exit 0 ;;
  *" delete "*) exit 0 ;;
  *" exec "*) exit 1 ;;
  *) for last; do :; done; echo "Error from server (NotFound): \"\$last\" not found" >&2; exit 1 ;;
esac
EOF
chmod +x "$WORK/bin/aws" "$WORK/bin/kubectl"

PATH="$WORK/bin:$PATH" timeout 120 bash "$ROOT/scripts/prepared_volume_instance.sh" create \
  --namespace test --network test --prepared-snapshot-id snap-test \
  --availability-zone us-east-1a --node-name node-test --resource-scope scope-test \
  --instance-id 01234567-89ab-cdef-0123-456789abcdef --instance-name podtest \
  --rpc-port 18332 --p2p-port 18333 --rpc-user shadow --rpc-password secret \
  --fork-height 150 --dogecoin-image dogecoin:test --dogecoind-bin __DOGECOIND__ \
  --chain-subdir "" --state-file "$WORK/state.json" >/dev/null 2>"$WORK/create.err" || true
[[ -s "$WORK/manifests.yaml" ]] || { cat "$WORK/create.err" >&2; fail "no manifest captured"; }

# The container command is the block scalar after "- |" under "command:".
python3 - "$WORK/manifests.yaml" "$WORK/pod-command.sh" <<'EOF'
import sys
lines = open(sys.argv[1]).read().splitlines()
start = next(i for i, l in enumerate(lines) if l.strip() == "- |" and "command:" in "".join(lines[max(0, i - 4):i]))
indent = None
body = []
for line in lines[start + 1:]:
    if line.strip() == "":
        body.append("")
        continue
    cur = len(line) - len(line.lstrip())
    if indent is None:
        indent = cur
    if cur < indent:
        break
    body.append(line[indent:])
open(sys.argv[2], "w").write("\n".join(body) + "\n")
EOF
grep -q 'shadowforkheight' "$WORK/pod-command.sh" || fail "extracted pod command has no shadowforkheight"
grep -q 'skiprewind' "$WORK/pod-command.sh" && fail "pod command still writes shadowforkskiprewind"

# Fake dogecoind: -version prints capabilities from $CAPS; otherwise records that it ran.
cat > "$WORK/dogecoind" <<'EOF'
#!/usr/bin/env bash
if [[ "${1:-}" == "-version" ]]; then
  echo "Dogecoin Core Daemon version test"
  [[ -n "${CAPS:-}" ]] && echo "Shadow fork capabilities: ${CAPS}"
  exit 0
fi
echo "started $*" > "${RUN_MARKER}"
EOF
chmod +x "$WORK/dogecoind"

# Run the pod command with /data mapped to a scratch dir.
run_pod() {
  local data="$1"
  sed -e "s#/data#${data}#g" -e "s#__DOGECOIND__#${WORK}/dogecoind#g" "$WORK/pod-command.sh" > "$WORK/run.sh"
  RUN_MARKER="$data/ran" bash "$WORK/run.sh" > "$data/pod.out" 2>&1
}

new_volume() {
  local data="$WORK/$1"
  mkdir -p "$data/blocks" "$data/chainstate"
  printf '{"height": %s}\n' "${2:-150}" > "$data/shadowfork-base.json"
  printf '%s\n' "$data"
}

export CAPS="shadowfork-flags-v2 shadowfork-cut-v1"

# Fresh volume: conf written for the new binary, dogecoind started.
d="$(new_volume fresh)"
run_pod "$d" || { cat "$d/pod.out" >&2; fail "fresh volume did not start"; }
[[ -f "$d/ran" ]] || fail "fresh volume: dogecoind not executed"
conf="$d/dogecoin.conf"
head -n1 "$conf" | grep -qxF '# shadow-orchestrator-config-version=2' || fail "marker is not the first line"
grep -qx 'shadowfork=1' "$conf" || fail "missing shadowfork=1"
grep -qx 'shadowforkheight=150' "$conf" || fail "missing shadowforkheight=150"
grep -qx 'shadowforkusesnapshot=0' "$conf" || fail "snapshot not off by default"
grep -q 'skiprewind' "$conf" && fail "conf still has skiprewind"

# Restart of a volume this runtime started: allowed.
rm -f "$d/ran"
run_pod "$d" || { cat "$d/pod.out" >&2; fail "v2 restart refused"; }
[[ -f "$d/ran" ]] || fail "v2 restart: dogecoind not executed"

# Volume carrying the source node's own conf (no runtime header): allowed.
d="$(new_volume sourceconf)"
printf 'testnet=1\nrpcuser=x\n' > "$d/dogecoin.conf"
run_pod "$d" || { cat "$d/pod.out" >&2; fail "source conf refused"; }

# Volumes started by the older runtime (ordinary and trusted cuts): refused, conf untouched.
for kind in ordinary trusted; do
  d="$(new_volume "legacy-$kind")"
  {
    echo '# Shadow fork configuration (auto-generated)'
    echo 'shadowfork=150'
    [[ "$kind" == trusted ]] && echo 'shadowforktruststartupcut=1'
    echo 'shadowforkskiprewind=1'
  } > "$d/dogecoin.conf"
  cp "$d/dogecoin.conf" "$d/conf.before"
  if run_pod "$d"; then fail "legacy $kind volume was started"; fi
  [[ -f "$d/ran" ]] && fail "legacy $kind volume: dogecoind executed"
  grep -q 'older shadow fork runtime' "$d/pod.out" || fail "legacy $kind: missing refusal message"
  cmp -s "$d/dogecoin.conf" "$d/conf.before" || fail "legacy $kind: conf was rewritten"
done

# Binary without the cut capability: refused before exec.
d="$(new_volume oldbinary)"
if CAPS="shadowfork-flags-v2" run_pod "$d"; then fail "binary without shadowfork-cut-v1 was started"; fi
[[ -f "$d/ran" ]] && fail "old binary executed"
grep -q 'shadowfork-cut-v1' "$d/pod.out" || fail "missing capability message"

# No usable base height: no shadowforkheight line (fork at the loaded tip).
d="$(new_volume noheight)"
rm -f "$d/shadowfork-base.json"
sed -i 's/^requested_height="150"/requested_height="0"/' "$WORK/pod-command.sh"
run_pod "$d" || { cat "$d/pod.out" >&2; fail "no-height volume did not start"; }
grep -q '^shadowforkheight=' "$d/dogecoin.conf" && fail "shadowforkheight written without a base height"

echo "prepared_volume_pod_command_test: ok"
