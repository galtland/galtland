# SPDX-License-Identifier: AGPL-3.0-only
#
# Runs as root on a clean machine, where everything it needs lies in /copied. docs/server.md has the same steps.
set -eux
host=live.example.org
galt=/opt/galt-server/current/galt-server
data=/var/lib/galt-server
cd /root

# In place of the internet: DNS, and an authority. Only for that does the configuration need more than a name.
ip=$(hostname -I | cut -d ' ' -f 1)
echo "$ip $host" >>/etc/hosts
echo "127.0.0.1 acme.test" >>/etc/hosts
systemd-run --unit=pebble --setenv=PEBBLE_VA_NOSLEEP=1 /copied/pebble -config /copied/pebble.json
printf '%s\n' "host = \"$host\"" "[certificate]" 'directory = "https://acme.test:14000/dir"' \
    'authority = "/etc/authority.pem"' >/etc/galt-server.toml
cp /copied/ca.cert.pem /etc/authority.pem

is_version() { $galt health | grep -F "\"version\":\"$1\""; }
# `set -e` does not notice when something that must fail does not.
fails() { if "$@"; then exit 1; fi; }
state() { sha256sum "$data"/* /etc/galt-server.toml; }

: set up, by somebody who lets nobody else read their files
umask 077
tar -xzf /copied/galt-server.tar.gz
./galt-server/install.sh $host
first=$(galt-server/galt-server --version | cut -d ' ' -f 2)
is_version "$first"
python3 -c 'import ssl, urllib.request as r
print(r.urlopen("https://acme.test:15000/roots/0", context=ssl.create_default_context(cafile="/etc/authority.pem")).read().decode())' >root.pem
./galt-server/galt-server check $host --authority root.pem
systemctl is-enabled galt-server
[ "$(ps -o user= -C galt-server)" != root ]
ps -o user=,rss=,args= -C galt-server
systemd-analyze security --no-pager galt-server | tail -n 1
state >before
cat before

: update
/copied/next/install.sh $host
is_version next
state | diff before -
./galt-server/galt-server check $host --authority root.pem

: and back
/opt/galt-server/current/install.sh back
is_version "$first"
state | diff before -
./galt-server/galt-server check $host --authority root.pem

: a version that does not work leaves the one before in place
fails /copied/broken/install.sh $host
is_version "$first"
state | diff before -
fails ls /opt/galt-server/versions/broken
/opt/galt-server/current/install.sh back
is_version next

: nor does it when it is the version from before, and then there is none to go back to
cat >"/opt/galt-server/versions/$first/galt-server" <<END
#!/bin/sh
[ "\$1" = --version ] && echo "galt-server $first"
END
: which is not what is in this folder any more
fails ./galt-server/install.sh $host
is_version next
cp "/opt/galt-server/versions/$first/galt-server" galt-server/
fails ./galt-server/install.sh $host
is_version next
fails /opt/galt-server/current/install.sh back
is_version next

: nor one whose program does not even start
chmod a-x galt-server/galt-server
fails sh ./galt-server/install.sh $host
[ -x $galt ]
is_version next

: another name has to be meant
fails /copied/next/install.sh other.example.org

: nobody is in the log
journalctl --no-pager -u galt-server | tee log
fails grep -F -e "$ip" -e 127.0.0.1 log
