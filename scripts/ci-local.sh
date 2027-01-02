#!/bin/sh
# SPDX-License-Identifier: AGPL-3.0-only
#
# ci-local.sh [NAME...]
#
# The whole gate: formatting, clippy, tests, the checks for the browser and the comparison of the changed libraries, each in
# its own target directory so that they run at the same time. With names, only those: fmt, clippy, test, wasm, page, vendor.
# Exits nonzero if any of them fails.
set -u
cd "$(dirname "$0")/.." || exit 1
[ -n "${IN_NIX_SHELL:-}" ] || exec nix develop -c "$0" "$@"

[ $# -gt 0 ] || set -- fmt clippy test wasm page vendor
for name; do
    case $name in fmt | clippy | test | wasm | page | vendor) ;; *) echo "there is no check named '$name'" >&2; exit 2 ;; esac
done
wanted=" $* "

target=${CARGO_TARGET_DIR:-$PWD/target}
logs=$(mktemp -d) || exit 1
trap 'rm -r -- "$logs"' EXIT

run() {
    name=$1
    shift
    case $wanted in *" $name "*) ;; *) return ;; esac
    CARGO_TARGET_DIR=$target/ci-$name CARGO_BUILD_JOBS=4 "$@" >"$logs/$name" 2>&1
    echo $? >"$logs/$name.exit"
}

run fmt cargo fmt --check &
run clippy cargo clippy --locked --workspace --all-targets -- -D warnings &
run test cargo test --locked --workspace &
run wasm cargo check --locked -p galtcore --target wasm32-unknown-unknown &
# Its shell has a C compiler for the browser.
run page nix develop .#web -c cargo clippy --locked -p galtweb --target wasm32-unknown-unknown -- -D warnings &
run vendor scripts/vendor.sh &
wait

failed=0
for name in $wanted; do
    code=$(cat "$logs/$name.exit")
    echo "$name: exit $code"
    [ "$code" -eq 0 ] || { failed=1; cat "$logs/$name"; }
done
exit $failed
