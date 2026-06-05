#!/usr/bin/env bash
set -euo pipefail

select_base_height() {
  # Keep this test copy in sync with the pod startup selector in scripts/prepared_volume_instance.sh.
  local data_dir="$1"
  local requested_height="$2"
  local expected_base_height="${3:-}"
  local forward_loadblock_required="${4:-0}"
  local base_height="${requested_height}"
  local meta_height=""
  local requires_meta_height=0

  if [[ -z "${requested_height}" || "${requested_height}" == "0" || -n "${expected_base_height}" || "${forward_loadblock_required}" == "1" ]]; then
    requires_meta_height=1
  fi

  if [[ -f "${data_dir}/shadowfork-base.json" ]]; then
    meta_height="$(grep -o '"height"[[:space:]]*:[[:space:]]*[0-9]\+' "${data_dir}/shadowfork-base.json" | head -n1 | sed -E 's/[^0-9]//g' || true)"
    if [[ -z "${meta_height}" || "${meta_height}" == "0" || ! "${meta_height}" =~ ^[0-9]+$ ]]; then
      if [[ "${requires_meta_height}" == "1" ]]; then
        echo "Invalid prepared snapshot metadata: ${data_dir}/shadowfork-base.json must contain a positive integer height for auto-height, expected-base, or forward-import startup." >&2
      fi
      meta_height=""
    fi
  fi
  if [[ -n "${expected_base_height}" && "${meta_height:-}" != "${expected_base_height}" ]]; then
    echo "Prepared snapshot base height ${meta_height:-missing} does not match expected ${expected_base_height}; waiting for orchestrator cleanup." >&2
  fi
  if [[ -z "${base_height}" || "${base_height}" == "0" ]]; then
    base_height="${meta_height:-0}"
  elif [[ "${requested_height}" =~ ^[0-9]+$ && "${meta_height:-}" =~ ^[0-9]+$ && "${meta_height}" != "0" ]] && (( requested_height < meta_height )); then
    echo "Requested fork height ${requested_height} is below prepared base height ${meta_height}; starting at prepared base height." >&2
    base_height="${meta_height}"
  elif [[ "${requested_height}" =~ ^[0-9]+$ && "${meta_height:-}" =~ ^[0-9]+$ && "${meta_height}" != "0" ]] && (( requested_height > meta_height )); then
    echo "Requested fork height ${requested_height} is above prepared base height ${meta_height}; starting at prepared base so the orchestrator can import source blocks forward." >&2
    base_height="${meta_height}"
  fi
  printf '%s\n' "${base_height}"
}

probe_reported_base_height() {
  # Keep this test copy in sync with the post-start base-height probe in scripts/prepared_volume_instance.sh.
  local data_dir="$1"
  local requested_height="$2"
  local expected_base_height="${3:-}"
  local forward_loadblock_required="${4:-0}"
  local requires_meta_height=0
  local base_height=""

  if [[ -z "${requested_height}" || "${requested_height}" == "0" || -n "${expected_base_height}" || "${forward_loadblock_required}" == "1" ]]; then
    requires_meta_height=1
  fi

  if [[ ! -f "${data_dir}/shadowfork-base.json" ]]; then
    if [[ "${requires_meta_height}" == "1" ]]; then
      echo "Invalid prepared snapshot metadata: ${data_dir}/shadowfork-base.json must contain a positive integer height for auto-height, expected-base, or forward-import startup." >&2
      return 1
    fi
    return 0
  fi
  base_height="$(grep -o '"height"[[:space:]]*:[[:space:]]*[0-9]\+' "${data_dir}/shadowfork-base.json" | head -n1 | sed -E 's/[^0-9]//g' || true)"
  if [[ -z "${base_height}" || "${base_height}" == "0" || ! "${base_height}" =~ ^[0-9]+$ ]]; then
    if [[ "${requires_meta_height}" == "1" ]]; then
      echo "Invalid prepared snapshot metadata: ${data_dir}/shadowfork-base.json must contain a positive integer height for auto-height, expected-base, or forward-import startup." >&2
    fi
    return 0
  fi
  printf '%s\n' "${base_height}"
}

assert_eq() {
  local actual="$1"
  local expected="$2"
  local label="$3"
  if [[ "${actual}" != "${expected}" ]]; then
    echo "${label}: got ${actual}, expected ${expected}" >&2
    exit 1
  fi
}

tmp="$(mktemp -d)"
trap 'rm -rf "${tmp}"' EXIT

printf '{"height":200}\n' >"${tmp}/shadowfork-base.json"
assert_eq "$(select_base_height "${tmp}" 199 2>/dev/null)" "200" "below-base request clamps to base"
assert_eq "$(select_base_height "${tmp}" 205 2>/dev/null)" "200" "above-base request starts at base"
assert_eq "$(select_base_height "${tmp}" 200 2>/dev/null)" "200" "exact-base request starts at base"
assert_eq "$(select_base_height "${tmp}" 205 200 1 2>/dev/null)" "200" "forward import requires matching base"
assert_eq "$(select_base_height "${tmp}" 205 201 1 2>/dev/null)" "200" "forward import mismatch waits at probed base"
assert_eq "$(probe_reported_base_height "${tmp}" 200 2>/dev/null)" "200" "post-start probe reports numeric base"
assert_eq "$(probe_reported_base_height "${tmp}" 205 201 1 2>/dev/null)" "200" "post-start probe reports mismatched base for Rust cleanup"

printf '{"height":0}\n' >"${tmp}/shadowfork-base.json"
assert_eq "$(select_base_height "${tmp}" 200 2>/dev/null)" "200" "explicit height works with metadata-less snapshot"
assert_eq "$(probe_reported_base_height "${tmp}" 200 2>/dev/null)" "" "post-start probe accepts optional zero metadata"
assert_eq "$(select_base_height "${tmp}" 0 2>"${tmp}/err")" "0" "zero metadata leaves auto height for Rust validation"
grep -q "Invalid prepared snapshot metadata" "${tmp}/err"
assert_eq "$(probe_reported_base_height "${tmp}" 0 2>"${tmp}/err")" "" "post-start zero metadata probe reports null for Rust validation"
grep -q "Invalid prepared snapshot metadata" "${tmp}/err"
assert_eq "$(select_base_height "${tmp}" 200 200 2>"${tmp}/err")" "200" "expected-base zero metadata waits for Rust validation"
grep -q "Invalid prepared snapshot metadata" "${tmp}/err"

printf '{"height":"not-a-number"}\n' >"${tmp}/shadowfork-base.json"
assert_eq "$(select_base_height "${tmp}" 200 2>/dev/null)" "200" "explicit height works with non-numeric metadata"
assert_eq "$(probe_reported_base_height "${tmp}" 200 2>/dev/null)" "" "post-start probe accepts optional non-numeric metadata"
assert_eq "$(select_base_height "${tmp}" 200 "" 1 2>"${tmp}/err")" "200" "non-numeric metadata waits for Rust validation"
grep -q "Invalid prepared snapshot metadata" "${tmp}/err"
assert_eq "$(probe_reported_base_height "${tmp}" 200 "" 1 2>"${tmp}/err")" "" "post-start non-numeric metadata reports null for Rust validation"
grep -q "Invalid prepared snapshot metadata" "${tmp}/err"

rm -f "${tmp}/shadowfork-base.json"
assert_eq "$(select_base_height "${tmp}" 0 2>/dev/null)" "0" "missing metadata keeps auto height empty"
assert_eq "$(probe_reported_base_height "${tmp}" 200 2>/dev/null)" "" "post-start probe accepts missing metadata for explicit height"
assert_eq "$(probe_reported_base_height "${tmp}" 0 2>/dev/null)" "" "post-start probe reports null metadata for Rust validation"

echo "prepared volume height selection tests passed"
