#!/bin/sh
# SPDX-License-Identifier: AGPL-3.0-only
#
# sim.sh SCENARIO [--seed N] [--out DIR]
#
# Runs one named scenario (links, pairs, control, small, tree, base, vanish, leeches, hostile, hostile-top, nat, phone)
# on a simulated network, without root. Exits 0 if it went as it must, 1 if it did not, 2 if the run is invalid.
set -eu
[ $# -ge 1 ] || { echo "usage: $0 SCENARIO [--seed N] [--out DIR]" >&2; exit 2; }
cd "$(dirname "$0")/.."
[ -n "${IN_NIX_SHELL:-}" ] || exec nix develop -c "scripts/sim.sh" "$@"

target=${CARGO_TARGET_DIR:-$PWD/target}
cargo build --locked --release -p galtcli -p galtsim
exec "$target/release/galtsim" --galt "$target/release/galt" "$@"
