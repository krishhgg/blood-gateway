#!/usr/bin/env bash
set -euo pipefail

# Verifies that gw.redact.RedactedPayload is sealed against external construction and field
# tampering while the exact same probe setup compiles cleanly when using gw.redact.Redactor.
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

echo "=== 1. Positive control (external consumer via gw.redact.Redactor) ==="
set +e
pos_out="$(run_probe redacted_payload_positive.blood)"
pos_rc=$?
set -e
printf '%s\n' "$pos_out"
if [ "$pos_rc" -ne 0 ]; then
    echo "FAIL: positive control failed with exit code ${pos_rc}!" >&2
    exit "$pos_rc"
fi

echo "=== 2. Negative compile-fail (external struct literal construction of RedactedPayload) ==="
set +e
neg1_out="$(run_probe redacted_payload_external_construct.blood)"
neg1_rc=$?
set -e
printf '%s\n' "$neg1_out"
if [ "$neg1_rc" -eq 0 ]; then
    echo "FAIL: external struct literal construction of RedactedPayload unexpectedly compiled!" >&2
    exit 1
fi
if ! printf '%s\n' "$neg1_out" | grep -Fq "rejected privacy_violation" \
    || ! printf '%s\n' "$neg1_out" | grep -Fq "sealed to its own package and namespace"; then
    echo "FAIL: external construction failed, but NOT due to private struct literal sealing!" >&2
    exit 1
fi

echo "=== 3. Negative compile-fail (external field mutation of RedactedPayload.text) ==="
set +e
neg2_out="$(run_probe redacted_payload_field_access.blood)"
neg2_rc=$?
set -e
printf '%s\n' "$neg2_out"
if [ "$neg2_rc" -eq 0 ]; then
    echo "FAIL: external mutation of RedactedPayload.text unexpectedly compiled!" >&2
    exit 1
fi
if ! printf '%s\n' "$neg2_out" | grep -Fq "rejected sealed_field_write" \
    || ! printf '%s\n' "$neg2_out" | grep -Fq "sealed to its own package and namespace"; then
    echo "FAIL: external mutation failed, but NOT due to private field sealing!" >&2
    exit 1
fi

echo "PASS: RedactedPayload seal verified (positive control compiled; both bypass attempts rejected on private field visibility)."
