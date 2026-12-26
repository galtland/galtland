#!/bin/sh
# SPDX-License-Identifier: AGPL-3.0-only
#
# install.sh HOST   Sets up the galt-server in this folder as a service, or updates the one that runs. If the new version
#                   does not work, the one before runs again.
# install.sh back   Goes back to the version before. Once more goes forward again.
#
# Neither touches /etc/galt-server.toml, if it is there, nor the certificate in /var/lib/galt-server.
set -eu

top=/opt/galt-server
config=/etc/galt-server.toml
unit=/etc/systemd/system/galt-server.service

fail() { echo "$*" >&2; exit 1; }
[ $# -eq 1 ] || fail "usage: $0 HOST, or: $0 back"
[ "$(id -u)" -eq 0 ] || fail "This needs root: sudo $0 $1"
[ -d /run/systemd/system ] || fail "This computer does not run systemd."
# The service, which has a user of its own, has to read what this writes.
umask 022
# Whoever stops this in the middle, or loses the connection, would leave a version that nobody knows to work.
trap '' HUP INT QUIT TERM

version_of() { basename "$(readlink "$top/$1")"; }

content_of() { (cd "$1" && find . -type f -exec sha256sum {} + | sort | sha256sum); }

# Points a name at a version, from one moment to the next.
point() {
    ln -sfn "versions/$2" "$top/$1.new"
    mv -T "$top/$1.new" "$top/$1"
}

restart() {
    systemctl daemon-reload
    systemctl enable --quiet galt-server
    systemctl restart galt-server
}

# Whether the service is well within a minute. The first certificate takes a while.
is_well() {
    tries=0
    until "$top/current/galt-server" health >/dev/null 2>&1; do
        tries=$((tries + 1))
        [ "$tries" -lt 60 ] || return 1
        sleep 1
    done
}

if [ "$1" = back ]; then
    [ -L "$top/previous" ] || fail "There is no version before this one."
    before=$(version_of previous)
    [ -d "$top/versions/$before" ] || fail "Version $before is not here any more."
    point previous "$(version_of current)"
    point current "$before"
    restart && is_well || fail "Version $(version_of current) runs again, but it is not well: sudo journalctl -u galt-server"
    echo "Version $(version_of current) runs again."
    exit
fi

here=$(cd "$(dirname "$0")" && pwd -P)
version=$("$here/galt-server" --version | cut -d ' ' -f 2)
[ -n "$version" ] || fail "$here/galt-server does not run on this computer."
mkdir -p "$top/versions"
if [ -d "$top/versions/$version" ]; then
    [ "$(content_of "$here")" = "$(content_of "$top/versions/$version")" ] ||
        fail "Something else is already installed as version $version."
else
    rm -rf "$top/versions/new"
    cp -R "$here" "$top/versions/new"
    chown -R 0:0 "$top/versions/new"
    chmod -R u=rwX,go=rX "$top/versions/new"
    mv -T "$top/versions/new" "$top/versions/$version"
fi
if [ ! -e "$config" ]; then
    while IFS= read -r line; do
        case $line in
            host*) echo "host = \"$1\"" ;;
            *) printf '%s\n' "$line" ;;
        esac
    done <"$here/galt-server.toml" >"$config"
fi

grep -qxF "host = \"$1\"" "$config" || fail "$config does not say host = \"$1\". Change it there first."

before=
[ ! -L "$top/current" ] || before=$(version_of current)
[ "$before" != "$version" ] || before=
point current "$version"
ln -sfn "$top/current/galt-server.service" "$unit"
if restart && is_well; then
    [ -z "$before" ] || point previous "$before"
    echo "Version $version runs. From another computer, this tries every part of it: galt-server check $1"
elif [ "$before" ]; then
    point current "$before"
    restart || true
    # It can be the one from before too, if somebody went back from it and now tries again.
    [ ! -L "$top/previous" ] || [ "$(version_of previous)" != "$version" ] || rm -- "$top/previous"
    rm -r -- "$top/versions/$version"
    fail "Version $version does not work here, so $before runs again. The log says more: sudo journalctl -u galt-server"
else
    fail "Version $version runs, but it is not well yet. It needs the name $1 to lead here, and TCP port 443 to be open. It keeps trying. The log says more: sudo journalctl -u galt-server"
fi

# Only this version and the one before are of use.
for old in "$top"/versions/*; do
    case ${old##*/} in
        "$(version_of current)") ;;
        *) [ -L "$top/previous" ] && [ "${old##*/}" = "$(version_of previous)" ] || rm -r -- "$old" ;;
    esac
done
