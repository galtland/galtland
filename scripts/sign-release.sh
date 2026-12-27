#!/bin/sh
# SPDX-License-Identifier: AGPL-3.0-only
#
# Signs the files that people download, and writes their checksums.
#
#   nix build .#galt && mkdir release && cp result/* release && scripts/sign-release.sh KEY release
#
# KEY is an SSH key only for this: ssh-keygen -t ed25519 -C galtland -f KEY
# README.md says how people check a file, and has the place for the public half.
set -eu

[ $# = 2 ] || { echo "usage: $0 KEY FOLDER" >&2; exit 2; }
key=$(realpath -e "$1")
cd "$2"

# Everything in the folder is for the public, so it has what one build made and nothing else: no key, and no older file.
[ "$(echo $(ls -A))" = "galt-aarch64-linux.tar.gz galt-x86_64-linux.tar.gz" ] ||
    { echo "$2 has to hold the two archives of a build and nothing else" >&2; exit 2; }

# All or nothing, so that it can be tried again.
trap 'rm -f SHA256SUMS galt-*.tar.gz.sig' EXIT
sha256sum galt-*.tar.gz >SHA256SUMS
for file in galt-*.tar.gz; do
    ssh-keygen -Y sign -f "$key" -n file "$file"
done
trap - EXIT
