# SPDX-License-Identifier: AGPL-3.0-only
#
# Runs as root on a clean machine. A person downloads galt, follows README.md word for word, streams, and is watched.
# /copied has the three files as if they were just downloaded, and what stands in for the rest of the world: the server,
# the encoder and the browser.
set -eux
host=live.galtland.network
ip=$(hostname -I | cut -d ' ' -f 1)
echo "$ip $host" >>/etc/hosts
useradd --create-home --shell /bin/bash person
home=/home/person

# What must fail does not stop `set -e` by itself.
fails() { if "$@"; then exit 1; fi; }
# Runs a file with commands as the person, in a folder.
person() { runuser -u person -- env HOME=$home sh -euxc "cd $1 && . $2"; }

: somebody runs a server
printf '%s\n' "host = \"$host\"" 'page = "/copied/server/page"' '[certificate]' 'chain = "/copied/server.pem"' \
    'key = "/copied/server.key"' >server.toml
systemd-run --unit=galt-server /copied/server/galt-server run "$PWD/server.toml"

: the commands of the instructions, each block in a file
awk '/^```sh$/ { file = "/tmp/block" ++n; next } /^```$/ { file = "" } file { print >file }' /copied/README.md
# These files are signed with a key for this test, in place of the one that the README has.
sed -i "s|^echo 'galtland .*'|echo 'galtland $(cut -d ' ' -f 1,2 /copied/key.pub)'|" /tmp/block1
grep -qF "$(cut -d ' ' -f 2 /copied/key.pub)" /tmp/block1
# Only that the certificate comes from no public authority has to be said.
sed -i "s|galt publish|& --relay-ca /copied/ca.der|" /tmp/block3
grep -F relay-ca /tmp/block3
echo 'sha256sum --check --ignore-missing SHA256SUMS' >/tmp/checksums
grep -qFf /tmp/checksums /copied/README.md
chmod a+r /tmp/block* /tmp/checksums

: a file that somebody changed, or signed with another key, is noticed
mkdir $home/changed $home/other
cp /copied/download/* $home/changed
cp /copied/download/* $home/other
printf x >>$home/changed/galt-x86_64-linux.tar.gz
cp /copied/other.sig $home/other/galt-x86_64-linux.tar.gz.sig
chown -R person $home
fails person $home/changed /tmp/block1
fails person $home/changed /tmp/checksums
fails person $home/other /tmp/block1

: check it, unpack it, and start
begun=$(date +%s%N)
mkdir $home/download
cp /copied/download/* $home/download
chown -R person $home/download
person $home/download /tmp/block1 | tee /tmp/said
grep -F 'Good "file" signature for galtland' /tmp/said
person $home/download /tmp/checksums
person $home/download /tmp/block2
person $home/download/galt /tmp/block3 >/tmp/links 2>/tmp/guide &
timeout 60 sh -c 'until grep -q "Start Streaming" /tmp/guide; do sleep 0.1; done'
cat /tmp/guide /tmp/links

: enter in the encoder what it says, and stream
entry() { sed -n "s/^ *$1: *//p" /tmp/guide; }
bitrate=$(entry Bitrate | cut -d ' ' -f 1)
interval=$(entry 'Keyframe Interval' | cut -d ' ' -f 1)
systemd-run --unit=encoder /copied/bin/ffmpeg -v error -re -f lavfi -i testsrc2=size=1280x720:rate=30 \
    -f lavfi -i sine -c:v libx264 -preset veryfast -b:v "${bitrate}k" -g $((interval * 30)) -pix_fmt yuv420p \
    -c:a aac -f flv "$(entry Server)/$(entry 'Stream Key')"

: somebody opens the link
runuser -u person -- env HOME=$home /copied/bin/watch "$(grep ^https: /tmp/links)" /tmp/picture.png
echo "from the first command to a watched stream: $((($(date +%s%N) - begun) / 1000000)) ms"
cp /tmp/picture.png /results
cat /tmp/guide
fails systemctl is-failed encoder

: what decodes for people with galt is locked in on this kernel too, although that knows less of Landlock
uname -r
echo mine >$home/diary
mkdir /tmp/bin
cat >/tmp/bin/mpv <<'END'
#!/usr/bin/python3
import os, socket
for name, attempt in {
    "read": lambda: open("/home/person/diary").read(),
    "write": lambda: open("/home/person/new", "w"),
    "cut": lambda: os.truncate("/home/person/diary", 0),
    "empty": lambda: os.open("/tmp/bin/mpv", os.O_RDONLY | os.O_TRUNC),
    "open up": lambda: os.chmod("/home/person/diary", 0o777),
    "connect": lambda: socket.socket(socket.AF_UNIX),
}.items():
    try:
        attempt()
        print(name, "worked")
    except PermissionError:
        print(name, "refused")
END
chmod -R a+rx /tmp/bin
chown person $home/diary /tmp/bin/mpv
decode() { runuser -u person -- env PATH="$1" $home/download/galt/galt decode; }
decode /tmp/bin </dev/null | tee /tmp/tried
[ "$(grep -c refused /tmp/tried)" = 6 ]
fails grep worked /tmp/tried
/copied/bin/ffmpeg -v error -f lavfi -i testsrc2 -t 1 -c:v libx264 -pix_fmt yuv420p -f flv /tmp/clip.flv
decode /copied/bin </tmp/clip.flv >/tmp/raw
[ "$(head -c 14 /tmp/raw)" = nut/multimedia ]
[ "$(wc -c </tmp/raw)" -gt 1000000 ]
