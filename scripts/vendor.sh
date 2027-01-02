#!/bin/sh
# SPDX-License-Identifier: AGPL-3.0-only
#
# vendor.sh [--write]
#
# Cargo does not check the libraries in vendor/ against anything. This compares them with the files on crates.io, and fails
# if vendor/NAME.patch does not say exactly how they differ: every line of text, which files are left out or are only ours,
# which are links or can be run, and the hash of what is not text. After a change on purpose, --write writes that file anew.
set -eu
cd "$(dirname "$0")/.."
here=$PWD
export LC_ALL=C GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1
new=$(mktemp -d)
trap 'rm -r -- "$new"' EXIT
mkdir "$new/published" "$new/vendor"

# The sums are those that Cargo.lock has for the published versions.
while read -r name version sum; do
    url=https://static.crates.io/crates/$name/$name-$version.crate
    curl --fail --silent --show-error --location --retry 3 --max-time 60 --output "$new/$name.crate" "$url"
    echo "$sum  $new/$name.crate" | sha256sum --quiet --check
    mkdir "$new/published/$name"
    tar -xzf "$new/$name.crate" -C "$new/published/$name" --strip-components=1
    cp -R -P "vendor/$name" "$new/vendor/$name"
    cd "$new"
    # Of what is left out, such as the examples, the names are enough.
    (cd "published/$name" && find . ! -type d | sort) | while read -r file; do
        if [ ! -e "vendor/$name/$file" ] && [ ! -L "vendor/$name/$file" ]; then
            echo "Left out: ${file#./}"
            rm "published/$name/$file"
        fi
    done >"$name.patch"
    code=0
    git diff --no-index --no-prefix --no-renames --no-color --no-ext-diff --no-textconv --full-index \
        "published/$name" "vendor/$name" >>"$name.patch" || code=$?
    [ "$code" -le 1 ]
    cd "$here"
    if [ "${1:-}" = --write ]; then
        cp "$new/$name.patch" "vendor/$name.patch"
    elif ! diff -u "vendor/$name.patch" "$new/$name.patch"; then
        echo "vendor/$name.patch does not say how vendor/$name differs from $name $version" >&2
        exit 1
    fi
done <<'END'
dcsctp 0.1.18 4dfcd59db998bb8dfba4238b5c71390a52389714b1d108a9f8cfb163dca671de
iroh 1.7.0 1a77268a1eee8cc08d4379f5ec1fb141ed801e8d3b002cd2eaa339505dcb0359
END
