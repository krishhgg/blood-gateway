#!/usr/bin/env bash
set -euo pipefail

# Verifies that gw.redact.RedactedPayload and gw.core.AttemptPipelineState are sealed against
# external construction and field tampering while the exact same probe setup compiles cleanly
# when using public constructors and accessors.
repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cf_dir="${repo_root}/tests/compile_fail"

tmp_dir="$(mktemp -d "${TMPDIR:-/tmp}/blood-redact-cf.XXXXXX")"
trap 'rm -rf "$tmp_dir"' EXIT

mkdir -p "${tmp_dir}/probe/src"
cp -R "${repo_root}/pkg" "${tmp_dir}/pkg"
cp -R "${repo_root}/app" "${tmp_dir}/app"
cp -R "${repo_root}/bench" "${tmp_dir}/bench"
cp "${repo_root}/package.lock" "${tmp_dir}/package.lock"
awk '
    /members: \[/ { print; print "        \"probe\""; next }
    { print }
' "${repo_root}/workspace.blood" > "${tmp_dir}/workspace.blood"

cat > "${tmp_dir}/probe/package.blood" <<'EOF'
Package {
    name: "gw.compile_fail_probe"
    version: "0.1.0"
    src: "src"
    caps: []
    deps: [
        Dep { name: "gw.core" }
        Dep { name: "gw.config" }
        Dep { name: "gw.redact" }
    ]
}
EOF

run_probe() {
    local fixture="$1"
    cp "${cf_dir}/${fixture}" "${tmp_dir}/probe/src/probe.blood"
    (
        cd "${tmp_dir}"
        BLOOD_OFFLINE=1 blood check --db "${tmp_dir}/.blood-store" 2>&1
    )
}

assert_compile_fail() {
    local label="$1"
    local fixture="$2"
    local expected_diag="$3"
    echo "=== ${label} ==="
    set +e
    local out
    out="$(run_probe "$fixture")"
    local rc=$?
    set -e
    printf '%s\n' "$out"
    if [ "$rc" -eq 0 ]; then
        echo "FAIL: ${label} unexpectedly compiled!" >&2
        exit 1
    fi
    if ! printf '%s\n' "$out" | grep -Fq "$expected_diag" \
        || ! printf '%s\n' "$out" | grep -Fq "sealed to its own package and namespace"; then
        echo "FAIL: ${label} failed, but NOT due to expected private sealing (${expected_diag})!" >&2
        exit 1
    fi
}

echo "=== 1. Positive control (external consumer via gw.redact.Redactor + AttemptPipelineState.new) ==="
set +e
pos_out="$(run_probe redacted_payload_positive.blood)"
pos_rc=$?
set -e
printf '%s\n' "$pos_out"
if [ "$pos_rc" -ne 0 ]; then
    echo "FAIL: positive control failed with exit code ${pos_rc}!" >&2
    exit "$pos_rc"
fi

assert_compile_fail \
    "2. Negative compile-fail (external struct literal construction of RedactedPayload)" \
    redacted_payload_external_construct.blood \
    "rejected privacy_violation"

assert_compile_fail \
    "3. Negative compile-fail (external field mutation of RedactedPayload.text)" \
    redacted_payload_field_access.blood \
    "rejected sealed_field_write"

assert_compile_fail \
    "4. Negative compile-fail (external field mutation of RedactedPayload.stage)" \
    redacted_payload_stage_mutate.blood \
    "rejected sealed_field_write"

assert_compile_fail \
    "5. Negative compile-fail (external struct literal construction of AttemptPipelineState)" \
    attempt_pipeline_external_construct.blood \
    "rejected privacy_violation"

echo "PASS: RedactedPayload and AttemptPipelineState seals verified (positive control compiled; all 4 bypass attempts rejected on private sealing)."
