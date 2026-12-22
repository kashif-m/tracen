#!/usr/bin/env bash
set -euo pipefail
root="$(pwd)"
compiler="${1:-lean}"
toolchain="$(cat proofs/lean-toolchain)"
cached="$root/target/lean-${toolchain##*:v}/bin/lean"
if [[ "$compiler" == lean && -x "$cached" ]] && ! command -v lean >/dev/null; then
    compiler="$cached"
fi
case "$compiler" in
    /*|lean) ;;
    *) compiler="$root/$compiler" ;;
esac
(cd proofs && "$compiler" --version) | grep -F "version ${toolchain##*:v},"
mkdir -p target/proofs
work="$(mktemp -d "$root/target/proofs/run.XXXXXXXX")"
file="$work/Observed.lean"
TRACEN_LEAN_EVIDENCE="$work/Evidence.lean" cargo test --locked \
    --manifest-path crates/tracen_pack/tests/fixtures/generated-packs/Cargo.toml \
    survey::tests::approved_policies -- --exact
{
    echo 'import Lean'
    cat crates/tracen_verify/src/Policy.lean
    echo
    cat "$work/Evidence.lean"
    echo
    cat proofs/Required.lean.in
} > "$file"

check_lean() {
    (cd proofs && "$compiler" -DwarningAsError=true "$1")
}

# Only report the count emitted by a successful Lean run.
check_lean "$file" > "$work/checked.log" 2>&1 || { cat "$work/checked.log" >&2; exit 1; }
count="$(sed -n 's/^Observation count: //p' "$work/checked.log")"
[[ "$count" =~ ^[1-9][0-9]*$ ]] || { echo "Missing Lean observation count" >&2; exit 1; }

expect_rejection() {
    local name="$1" reason="$2" edit="$3"
    sed "$edit" "$file" > "$work/$name.lean"
    if check_lean "$work/$name.lean" > "$work/$name.log" 2>&1; then
        echo "Lean unexpectedly accepted $name" >&2
        exit 1
    fi
    grep -Fq "$reason" "$work/$name.log" || { cat "$work/$name.log" >&2; exit 1; }
}

expect_rejection MissingTheorem any_positive \
    's/^theorem any_positive /theorem removed_numeric_proof /'
expect_rejection CorruptField fieldsAgree \
    's/(false, false, false, false, 0)/(false, false, false, false, 1)/'
expect_rejection RepeatedField fieldsComplete \
    's/(false, false, false, true, 0)/(false, false, false, false, 0)/'
expect_rejection CorruptNumeric numericAgree \
    's/\[false, false\], false/[false, false], true/'
# Commented rows still exist in the file but are absent from Lean's table.
expect_rejection SuppressedNumeric numericComplete \
    's|^(".*|/- & -/|'
expect_rejection RepeatedNumeric numericComplete \
    's/\[false, true\], true/[true, true], true/'
cp "$file" target/proofs/Observed.lean
echo "Lean checked three theorems and $count observations, and rejected all six negative controls."
