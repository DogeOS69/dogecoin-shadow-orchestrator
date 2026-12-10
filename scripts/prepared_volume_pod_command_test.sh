#!/usr/bin/env bash
# Renders the real prepared-volume pod manifest (fake aws/kubectl on PATH),
# extracts the dogecoind container command and runs it against temporary data
# directories with a fake dogecoind. Checks the generated dogecoin.conf, the
# refusal of volumes started by the older runtime, the binary capability check and
# the block-index snapshot gate (on by default, off for binaries without v3).
set -euo pipefail
unset SHADOWFORK_SCAN_THREADS

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

fail() { echo "FAIL: $*" >&2; exit 1; }

mkdir -p "$WORK/bin"
cat > "$WORK/bin/aws" <<EOF
#!/usr/bin/env bash
printf 'aws' >> "$WORK/calls.log"; printf ' [%s]' "\$@" >> "$WORK/calls.log"; echo >> "$WORK/calls.log"
args="\$*"
case "\$args" in
  *create-volume*) printf '{"VolumeId":"vol-test","Size":10}\n' ;;
  *" wait "*) exit 0 ;;
  *describe-volumes*--volume-ids*) echo "An error occurred (InvalidVolume.NotFound)" >&2; exit 255 ;;
  *describe-volumes*) exit 0 ;;
  *) exit 0 ;;
esac
EOF
cat > "$WORK/bin/kubectl" <<EOF
#!/usr/bin/env bash
echo "kubectl \$*" >> "$WORK/calls.log"
case " \$* " in
  *" apply "*) cat >> "$WORK/manifests.yaml" ;;
  *" wait "*) exit 0 ;;
  *" delete "*) exit 0 ;;
  *" exec "*) exit 1 ;;
  *) for last; do :; done; echo "Error from server (NotFound): \"\$last\" not found" >&2; exit 1 ;;
esac
EOF
chmod +x "$WORK/bin/aws" "$WORK/bin/kubectl"

# Create arguments as the orchestrator passes them; "$@" overrides individual options.
run_create() {
  PATH="$WORK/bin:$PATH" PREPARED_VOLUME_RPC_PASSWORD="${RPC_PASSWORD_ENV-secret}" timeout 120 \
    bash "$ROOT/scripts/prepared_volume_instance.sh" create \
    --namespace test --network test --prepared-snapshot-id snap-test \
    --availability-zone us-east-1a --node-name node-test --resource-scope scope-test \
    --instance-id 01234567-89ab-cdef-0123-456789abcdef --instance-name podtest \
    --rpc-port 18332 --p2p-port 18333 --rpc-user shadow \
    --fork-height 150 --dogecoin-image dogecoin:test --dogecoind-bin __DOGECOIND__ \
    --chain-subdir "" --state-file "$WORK/state.json" "$@"
}

# Hostile or malformed values are refused before any aws/kubectl call.
reject_case() {
  local label="$1"; shift
  : > "$WORK/calls.log"
  if run_create "$@" >/dev/null 2>"$WORK/reject.err"; then fail "$label: accepted"; fi
  grep -q 'invalid\|required' "$WORK/reject.err" || { cat "$WORK/reject.err" >&2; fail "$label: no validation error"; }
  [[ ! -s "$WORK/calls.log" ]] || { cat "$WORK/calls.log" >&2; fail "$label: aws/kubectl called"; }
}
reject_case "tag injection in name" --instance-name 'x},{Key=Owner,Value=evil'
reject_case "newline in name" --instance-name $'x\nspec: evil'
reject_case "internal warm prefix" --instance-name '__warm-x'
reject_case "non-numeric port" --rpc-port '18332; reboot'
reject_case "yaml in image" --dogecoin-image $'dogecoin:test\n  evil: 1'
reject_case "shell in node name" --node-name 'node$(id)'
reject_case "shell in wallet file" --wallet-file 'w;id'
reject_case "bad flag" --use-snapshot 2
for bad in 0 65 -1 two $'2\nshadowfork=0'; do
  reject_case "bad scan threads" --scan-threads "$bad"
done
reject_case "bad network" --network 'test"'
RPC_PASSWORD_ENV='pa ss' reject_case "space in password"
RPC_PASSWORD_ENV='' reject_case "missing password"

: > "$WORK/calls.log"
run_create --scan-threads 2 >/dev/null 2>"$WORK/create.err" || true
[[ -s "$WORK/manifests.yaml" ]] || { cat "$WORK/create.err" >&2; fail "no manifest captured"; }
# Tags go to AWS as JSON, so a value can never add or change other tags.
grep -q 'tag-specifications\] \[\[{"ResourceType":"volume","Tags":\[{"Key":"Name","Value":"podtest"}' "$WORK/calls.log" \
  || { cat "$WORK/calls.log" >&2; fail "tag specification is not the expected JSON"; }
grep -q 'secret' "$WORK/calls.log" && fail "RPC password reached an aws/kubectl argument"

# The container command is the block scalar after "- |" under "command:".
extract_pod_command() {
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
}
extract_pod_command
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

export CAPS="shadowfork-flags-v2 shadowfork-cut-v1 shadowfork-snapshot-v3"

# Fresh volume: conf written for the new binary, dogecoind started.
d="$(new_volume fresh)"
run_pod "$d" || { cat "$d/pod.out" >&2; fail "fresh volume did not start"; }
[[ -f "$d/ran" ]] || fail "fresh volume: dogecoind not executed"
conf="$d/dogecoin.conf"
head -n1 "$conf" | grep -qxF '# shadow-orchestrator-config-version=2' || fail "marker is not the first line"
grep -qx 'shadowfork=1' "$conf" || fail "missing shadowfork=1"
grep -qx 'shadowforkheight=150' "$conf" || fail "missing shadowforkheight=150"
grep -qx 'shadowforkusesnapshot=1' "$conf" || fail "snapshot not on by default"
grep -qx 'shadowforkscanthreads=2' "$conf" || fail "missing scan thread cap"
grep -q -- '-shadowforksnapshotroot=.*/shadow-snapshots' "$d/ran" || fail "v3 binary: no snapshot root argument"
grep -q -- '-shadowforkusesnapshot=0' "$d/ran" && fail "v3 binary: snapshot turned off"
grep -q 'skiprewind' "$conf" && fail "conf still has skiprewind"
[[ "$(stat -c %a "$conf")" == 600 ]] || fail "fresh conf mode is $(stat -c %a "$conf"), want 600"

# Restart of a volume this runtime started: allowed.
rm -f "$d/ran"
run_pod "$d" || { cat "$d/pod.out" >&2; fail "v2 restart refused"; }
[[ -f "$d/ran" ]] || fail "v2 restart: dogecoind not executed"

# Volume carrying the source node's own conf (no runtime header): allowed.
d="$(new_volume sourceconf)"
printf 'testnet=1\nrpcuser=x\n' > "$d/dogecoin.conf"
chmod 644 "$d/dogecoin.conf"
run_pod "$d" || { cat "$d/pod.out" >&2; fail "source conf refused"; }
[[ "$(stat -c %a "$d/dogecoin.conf")" == 600 ]] || fail "rewritten conf mode is not 600"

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

# Binary with the cut capabilities but without shadowfork-snapshot-v3: started,
# with the snapshot forced off on the command line.
d="$(new_volume nov3)"
CAPS="shadowfork-flags-v2 shadowfork-cut-v1" run_pod "$d" || { cat "$d/pod.out" >&2; fail "binary without v3 refused"; }
grep -q -- '-shadowforkusesnapshot=0' "$d/ran" || fail "binary without v3: snapshot not forced off"
grep -q '^shadowforkscanthreads=' "$d/dogecoin.conf" && fail "non-v3 binary received scan thread flag"
grep -q -- '-shadowforksnapshotroot' "$d/ran" && fail "binary without v3: got a snapshot root"
grep -q 'does not advertise shadowfork-snapshot-v3' "$d/pod.out" || fail "binary without v3: no message"

# No usable base height: old binaries omit the cut, with one warning.
d="$(new_volume noheight)"
rm -f "$d/shadowfork-base.json"
sed -i 's/^requested_height="150"/requested_height="0"/' "$WORK/pod-command.sh"
run_pod "$d" || { cat "$d/pod.out" >&2; fail "no-height volume did not start"; }
grep -q '^shadowforkheight=' "$d/dogecoin.conf" && fail "shadowforkheight written without a base height"
[[ "$(grep -c 'does not advertise shadowfork-cut-tip-v1' "$d/pod.out")" == 1 ]] || fail "missing fallback warning"
# A binary with the tip-cut token records the loaded tip on the same start.
d="$(new_volume noheight-tip)"
rm -f "$d/shadowfork-base.json"
CAPS="$CAPS shadowfork-cut-tip-v1" run_pod "$d" || fail "tip-cut volume did not start"
grep -qx 'shadowforkheight=tip' "$d/dogecoin.conf" || fail "missing tip cut"
CAPS="$CAPS shadowfork-cut-tip-v1" run_pod "$d" || fail "tip-cut restart failed"
grep -qx 'shadowforkheight=tip' "$d/dogecoin.conf" || fail "restart lost tip cut"

# --use-snapshot 0 (disabled_features: ["snapshot"]): conf off, no override needed.
: > "$WORK/manifests.yaml"
run_create --use-snapshot 0 >/dev/null 2>"$WORK/create.err" || true
grep -q 'shadowforkusesnapshot=0' "$WORK/manifests.yaml" || { cat "$WORK/create.err" >&2; fail "--use-snapshot 0 not in the conf"; }

extract_pod_command
d="$(new_volume unset-scan-threads)"
run_pod "$d" || { cat "$d/pod.out" >&2; fail "unset scan threads failed"; }
grep -q '^shadowforkscanthreads=' "$d/dogecoin.conf" && fail "unset cap wrote scan thread flag"

# The format-3 header check in the prepared-base scripts: all 12 header bytes.
for script in prepare_shadowfork_base.sh verify_shadowfork_prepared_snapshot.sh; do
  check="$(grep -F '7366626c6b69647803000000' "$ROOT/scripts/$script")" || fail "$script: no header check"
  var="$(sed -E 's/.*od -An -tx1 -N12 "\$([a-z_]+)".*/\1/' <<<"$check")"
  run_check() { bash -c "${var}=\"\$1\"; ${check} exit 1; fi" _ "$1" >/dev/null 2>&1; }
  printf 'sfblkidx\003\000\000\000rest' > "$WORK/hdr"; run_check "$WORK/hdr" || fail "$script: v3 header refused"
  for bad in 'sfblkidx\002\000\000\000rest' 'sfblkidx\003' 'sfblkidx\003\000\000' 'sfblkidy\003\000\000\000rest' ''; do
    printf "$bad" > "$WORK/hdr"
    if run_check "$WORK/hdr"; then fail "$script: accepted header '$bad'"; fi
  done
done

echo "prepared_volume_pod_command_test: ok"
