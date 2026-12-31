#!/bin/sh
# SPDX-License-Identifier: AGPL-3.0-only
#
# sim.sh SCENARIO [--seed N] [--out DIR]
#
# Runs one named scenario (links, pairs, control, small, tree, base, vanish, leeches, farther, hostile, hostile-top,
# ways, outage, nat, phone, narrow, ports, web-pairs, web, web-hostile, web-crowd, web-full, web-play, web-phone, web-touch, web-slow, web-outage, web-far, web-server,
# server-crowd, server-abuse) on a simulated network, without root.
# Those that begin with web run real browsers, which come with a dev shell of their own. Exits 0 if it went as it must,
# 1 if it did not, 2 if the run is invalid.
set -eu
[ $# -ge 1 ] || { echo "usage: $0 SCENARIO [--seed N] [--out DIR]" >&2; exit 2; }
cd "$(dirname "$0")/.."
target=${CARGO_TARGET_DIR:-$PWD/target}
case $1 in
    web*)
        command -v firefox >/dev/null && command -v wasm-bindgen >/dev/null ||
            exec nix develop .#browsers -c "scripts/sim.sh" "$@"
        scripts/build-page.sh "$target/page"
        ;;
    *) [ -n "${IN_NIX_SHELL:-}" ] || exec nix develop -c "scripts/sim.sh" "$@" ;;
esac

cargo build --locked --release -p galtcli -p galtserver -p galtsim
exec "$target/release/galtsim" --galt "$target/release/galt" --page "$target/page" "$@"
