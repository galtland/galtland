#!/bin/sh
# SPDX-License-Identifier: AGPL-3.0-only
#
# Builds the web page into a folder that any web server can serve: target/page, or the one given.
set -eu
cd "$(dirname "$0")/.."
command -v wasm-bindgen >/dev/null && command -v python3 >/dev/null || exec nix develop .#web -c "$0" "$@"

target=${CARGO_TARGET_DIR:-$PWD/target}
page=${1:-$target/page}
cargo build --locked --profile web -p galtweb --target wasm32-unknown-unknown
mkdir -p "$page"
wasm-bindgen --target web --no-typescript --out-dir "$page" "$target/wasm32-unknown-unknown/web/galtweb.wasm"
wasm-opt -Os -o "$page/galtweb_bg.wasm" "$page/galtweb_bg.wasm"
cp galtweb/www/* "$page"
python3 scripts/licenses.py galtweb wasm32-unknown-unknown > "$page/licenses.txt"
for file in "$page"/*; do
    echo "$(gzip -9c "$file" | wc -c) bytes compressed: $file"
done
