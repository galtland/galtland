#!/bin/sh
# SPDX-License-Identifier: AGPL-3.0-only
#
# Builds galt for 64-bit ARM Linux. Not part of ci-local.sh: the first run downloads a cross compiler.
set -eu
cd "$(dirname "$0")/.."
target=${CARGO_TARGET_DIR:-$PWD/target}
CARGO_TARGET_DIR=$target nix develop .#arm64 -c \
    cargo build --locked --release -p galtcli --target aarch64-unknown-linux-gnu
echo "$target/aarch64-unknown-linux-gnu/release/galt"
