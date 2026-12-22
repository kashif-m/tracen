#!/usr/bin/env bash
set -euo pipefail

revision="$(bash scripts/source-revision.sh)"
out="$PWD/target/conformance-ts"
mkdir -p "$out"
# build.rs watches this path. A unique directory forces fresh emission even
# if Cargo has cached the previous build and its .ts files disappeared.
work="$(mktemp -d "$out/run.XXXXXXXX")"
trap 'rm -rf -- "$work"' EXIT
report="$work/policy-report.json"
TRACEN_REVISION="$revision" TRACEN_POLICY_REPORT="$report" TRACEN_CONFORMANCE_TS_DIR="$work" \
    cargo test --locked --manifest-path crates/tracen_pack/tests/fixtures/generated-packs/Cargo.toml
test -s "$report" || { echo "Missing exhaustive policy run" >&2; exit 1; }
for contract in "$work"/{hydration,sleep,survey}{Api,Domain,Dsl,PackCoreApi,PackCoreDomain}Contract.ts "$work/enum-wire-check.ts"; do
    test -s "$contract" || { echo "Missing generated contract: $contract" >&2; exit 1; }
done
"$1" --strict --noEmit --skipLibCheck --target ES2020 --moduleResolution node "$work"/*.ts
after="$(bash scripts/source-revision.sh)"
[[ "$revision" == "$after" ]] || { echo "Source changed during conformance" >&2; exit 1; }
mv "$work"/*.ts "$out/"
mv "$report" "$out/policy-report.json"
cat "$out/policy-report.json"
