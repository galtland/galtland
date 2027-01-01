# A server of our own

`galt-server` is one small program that a broadcast needs besides the people who watch it. It introduces them to each
other, tells them their own address, and serves the web page. With one or more of them, nobody else's server takes part.

- [Set it up](#set-it-up), [use it](#use-it), [watch over it](#watch-over-it), [update it and go
  back](#update-it-and-go-back)
- [What it learns](#what-it-learns), [its limits](#limits), [how it is built](#how-it-is-built)
- [What was measured](#measured-results)

## Set it up

You need a computer with a public IPv4 address and systemd, such as the smallest rented virtual server: 2 cores and 2 GB
of memory are plenty. You also need a domain name that leads to it. These ports have to be open:

| Port | What for |
|---|---|
| 443 TCP | the page, introductions, and getting a certificate |
| 80 TCP | the way to the page, and a test that nodes do in hotel networks |
| 7842 UDP | tells nodes their address |
| 3478 UDP | tells browsers their address (STUN) |

### On Debian, Ubuntu, Fedora and the like

There are no finished downloads. On your own computer, with [Nix](https://nixos.org/download/), build an archive from
this repository and copy it over:

```sh
nix build .#server-archive
scp -L result live.example.org:galt-server.tar.gz
```

Then on the server:

```sh
tar -xzf galt-server.tar.gz
sudo ./galt-server/install.sh live.example.org
```

It copies the folder to `/opt/galt-server/versions`, writes `/etc/galt-server.toml` if there is none, and starts the
service. A minute later at most it says whether all is well. The program is for x86-64 and needs no libraries.

### On NixOS

```nix
{
  inputs.galtland.url = "git+https://...";   # this repository
  # and in the configuration of the computer:
  imports = [ galtland.nixosModules.server ];
  services.galt-server.enable = true;
  services.galt-server.settings.host = "live.example.org";
}
```

It is the same unit, and it opens the ports of the firewall.

### Does it work?

This tries every part from any computer, and says which one does not answer:

```sh
result/galt-server check live.example.org       # from nix build .#server
```

The configuration needs nothing but the name. [packaging/galt-server.toml](../packaging/galt-server.toml) explains the
rest. After a change: `sudo systemctl restart galt-server`. Nobody who watches notices, see
[below](#when-a-server-fails).

## Use it

```sh
galt publish --server live.example.org
```

The link that this prints names the server, so whoever watches with `galt` needs nothing else. It also prints an address
like `https://live.example.org/#...` for browsers, and serves them, unless it gets `--no-browsers`.

`--server` can be given up to three times, and then there is one such address for each. A broadcast goes on when one of
them fails. For the page to know the others too, each server names them in its configuration:

```toml
other_servers = ["live.example.net"]
```

Whoever says `--server` or `--relay` when watching contacts only those, whatever the link says. `--relay URL` adds a
plain relay of iroh, without the page.

### When a server fails

- **Who watches keeps the stream**, as long as their connection lasts. It never came from the server.
- **Who comes** is introduced by another server. For a few seconds after the failure it can take a little longer.
- **Nodes** notice after a second and move to another server. By itself iroh would take up to 50 seconds.
- **A page** that is open goes on, and finds other gateways through the other servers. But the address of a server that
  is gone opens nothing. Give people both.

With a single server, connections that are there can go on without it. Whoever loses theirs may have to wait. Until it
is back, the page does not open, nobody is introduced, and `galt publish` waits for it before it prints links. Only
somebody with `galt` whom the publisher's network lets in directly still gets in.

### Public servers, and what is the default

A publisher who names none with `--server` or `--relay` uses `live.galtland.network`, which is `PUBLIC_SERVER` in
`galtcli/src/main.rs`. Their links name it, so whoever watches needs to know nothing. A link that names no server means
the public relays of the iroh project, and there is no page for browsers then. To take those out altogether:

1. `Relays::public()` in `galtcli/src/relays.rs` is the only place that names them for nodes. Links from then on would
   not have to name the new ones, but **versions before and after would not find each other** without `--server`.
2. The page does the same for an empty list, in `Watch::new` in `galtweb/src/page.rs`. A page that `galt-server` serves
   always has its own list.

A server can also offer them beside itself, with `other_relays` in its configuration. Then the publisher has to name the
same ones with `--relay`.

## Watch over it

```sh
curl https://live.example.org/healthz        # for a monitor: 200 if all is well, or else 503 and why
galt-server health                           # on the server itself: the numbers too
sudo journalctl -u galt-server
```

On the server the program is `/opt/galt-server/current/galt-server`, or `galt-server` on NixOS. There, and wherever the
configuration is not `/etc/galt-server.toml`, tell `health` with `--port` where the server speaks HTTP. Its numbers say how many
are connected, how many bytes were passed on, and how often each limit turned somebody away. They name nobody. If
`limited` grows on a normal day, that limit is too low.

`/healthz` turns to 503 when a certificate could not be renewed. With one from Let's Encrypt that is weeks before the old
one ends, so there is time. Certificates from files are read again at least every hour. They are trouble when only a sixth
of their time is left, when they do not count yet or any more, and when they cannot be read or do not fit their key.
While the files hold nothing that counts, the server goes on with what it read before. It does not start with files that
it cannot read or that do not fit. The dates are those of the server's own certificate, not of others in the file.
Whether browsers trust it is for `galt-server check` to say.

The log has a few lines for each start and each certificate, and no address.

## Update it and go back

On Debian and the like, build and copy the new archive as above, and do the same step again:

```sh
sudo ./galt-server/install.sh live.example.org
```

If the new version does not start or is not well within a minute, the script puts the one before back by itself. To go
back later:

```sh
sudo /opt/galt-server/current/install.sh back
```

Once more goes forward again. Neither touches the configuration, nor the certificate in `/var/lib/galt-server`, which is
all that the server stores. The step cannot be stopped in the middle, except by a power cut. A version that does not know a setting ignores it and says so in the log, so a configuration
for the newer one does not stop the older one. The version before is kept, and older ones are removed.

On NixOS it is `nixos-rebuild switch`, and `nixos-rebuild switch --rollback` to go back.

To switch it off, so that it stays off after a restart, and on again with the same certificate:

```sh
sudo systemctl disable --now galt-server
sudo /opt/galt-server/current/install.sh live.example.org
```

It does not update by itself. Whoever could make it do so could run anything on every server.

## What it learns

**It never has media, and cannot read what it passes on.** That is encrypted from node to node, and from browser to
gateway. It holds in memory who is connected now, and writes no address anywhere.

To look for a problem, `log_addresses_until` in the configuration makes the log name the address of every connection
until that time. It has to be less than a week away.

**A hostile owner** could change the program, and nobody would see it from outside. Then they could learn, and keep:

- the address of everybody who opens the page, publishes or watches with this server, and when;
- the public key of each node, which is new each time that a node starts, or a page is opened;
- who asks for whom, and so which addresses belong to one broadcast. Not its name or link: browsers do not send what
  follows the `#`, and the introduction is encrypted;
- roughly how many people watch.

They could also refuse people, or tell them a wrong address, so that they find no path.

**The page is worth more than all of that.** Whoever serves it decides what it does. A changed page can show anything,
and tell somebody who watches what. Those who watch with `galt` do not depend on it: they check the publisher's
signature themselves. So open the page only from a server whose owner you trust.

The company that rents out the computer, and whoever controls the domain name, can do what the owner can.

## Limits

It is open to everybody, and asks nobody who they are. So it limits what an address can take, and what all can take
together. An IPv6 address counts with all others that have the same first 56 bits, and those with the same first 48 bits
get at most four times as much together.

| | One address | All together | Setting |
|---|---|---|---|
| Connections that are open | 512 | 10,000 | `open_each`, `open_all` |
| New ones | 400, then 10/s | 4,000, then 400/s | `new_each`, `new_all` |
| Bytes passed on | 6 MB, then 20 kB/s | 64 MB, then 4 MB/s | `relayed_each`, `relayed_all` |
| The same to one receiver | 600 kB, then 4 kB/s | | `relayed_to_one` |
| Bytes of the page | 100 MB, then 1 MB/s | 1 GB, then 10 MB/s | `page_each`, `page_all` |
| Open questions for the own address (QUIC) | 512 | 10,000 | `discovery_open_each`, `discovery_open_all` |
| New ones | 400, then 10/s | 4,000, then 400/s | `discovery_new_each`, `discovery_new_all` |
| Answers to STUN | 200, then 10/s | 10,000, then 2,000/s | `stun_each`, `stun_all` |

When few connections are left, one address gets an eighth of those, and four in any case. So it takes many addresses to
keep others out. A connection over HTTP or HTTPS ends after 200 requests or five minutes, unless it becomes one to the relay.

Who sends too much through the relay is not cut off: the server reads no more from them until they may send again. The same
happens to everybody when all together send too much. If that delays the signs of life for too long, a connection can
still end, and iroh tries to connect again. What is too much for one receiver gets lost instead. So somebody who floods a gateway with introductions cannot make the
gateway's answers to everybody else wait for that limit.

A viewer needs about 130 kB of introductions, both ways, in its first minutes, and in a browser 1.1 MB for the page. The
limits for one address leave room for many who share one: 20 viewers who came from one home within six seconds needed
between 1.4 and 6.2 MB. A larger burst from one address may have to wait. An example: in each of five tests, 28 viewers
came with `galt` from one address to one publisher within a minute. Nearly all had the first frame after 1 to 3 seconds.
Three, each among the last two of its test, had it after about 6 seconds, after about 7, or not before the test was
over. In all five tests together the server dropped 458 messages because of `relayed_to_one`, and none because of
another limit. How many viewers fit depends on how much of the introductions goes through the server. Whoever expects
many people in one building can raise that limit, but then more of a flood from one address reaches the receiver too. If
somebody there abuses the server, all who share the address can feel it.

**Media does not fit through** at a useful rate: after 6 MB, an address gets 160 kbit/s. The server cannot tell media
from an introduction, since both are encrypted. What keeps it out is that nodes and gateways refuse to carry any on a
relayed path, and for programs that do not, the limit of bytes. A node that finds no direct path says so, as before.

**Port 3478 answers only STUN.** There is no TURN, so nobody can have the server send anything on to an address of their
choice.

**An answer to STUN has 32 bytes for a question of 20 or more.** Whoever forges the address of somebody else makes the
server send them at most 200 such answers at once and then ten per second.

**What the limits do not stop:** somebody with several addresses can use up what is there for all together. With the
limits above it takes so many:

| | IPv4 addresses | IPv6 networks of 48 bits |
|---|---|---|
| The bytes of the page, at once and for as long as they go on | 10 | 3 |
| New connections, at once | 10 | 3 |
| New connections, for as long as they go on | 40 | 10 |
| Bytes passed on, at once | 11 | 3 |
| Bytes passed on, for as long as they go on | 200 | 50 |

Then nobody new gets in, or only slowly. Those who watch keep their stream, which does not come through the server, but may
have to wait if they lose it. More traffic than the line of the server carries stops it too, as any server.

Fewer are enough against one broadcast. A node answers an introduction with up to three times as much, and has 6 MB for
all of its answers. A single address cannot use that up. About ten that flood one publisher or gateway can, and then that
one answers newcomers late or not at all.

A node has 64 places for connections that are being set up directly, and 64 for those that come through a server. When all
of a kind are taken, a newcomer gets the oldest place of whoever has the most, unless it has as many itself. For direct
ones that is an address, or all IPv6 addresses with the same first 56 bits. So somebody who takes all direct places keeps
out only those who share the address. Through a server a node sees keys instead, and anybody can have many of those. There
a flood from one address can keep newcomers waiting. The server slows it down: by default, it passes on 600 kB at once from
one address to one receiver, and then 4 kB/s.

## How it is built

One program from the parts of iroh's own relay, version 1.7: its protocol, its register of who is connected, and the
code that passes messages on. iroh's finished relay program does not fit, because it needs port 443 for itself, limits
only single connections, and its log names addresses. New are the limits, the page, STUN beside it, and the
configuration.

It speaks only the newest version of the relay protocol, in which a client signs for which relay it is. `galt` and the
page speak it. A program with an older iroh gets a refusal.

Certificates come from Let's Encrypt over port 443 (ACME with TLS-ALPN-01), and are renewed by themselves. The name has
to lead to the server before it starts, or else it tries again and again, more and more slowly. `[certificate]` in the
configuration names files instead, which the server reads again at least every hour.

**Such a key has to be readable for the service**, which has a user of its own, and by nobody else. Give the key and the
folders above it a group (`chgrp`, mode 0640 for the key, 0750 for the folders). Then `sudo systemctl edit galt-server`
and add `[Service]` and `SupplementaryGroups=` with that group. On NixOS, set
`systemd.services.galt-server.serviceConfig.SupplementaryGroups`.

The service runs as a user of its own that exists only while it runs. It may listen on ports below 1024 and nothing
else, sees no home folders or devices, writes only to `/var/lib/galt-server`, and gets at most 1.5 GB of memory.

The page is read once at the start and served from memory. Only the files that belong to it are served, by name,
whatever else is in the folder. Its headers let it open HTTP and WebSocket connections only to this server and to those in
its settings. The video comes over WebRTC, which no such header covers.

## Measured results

All of it with the server as it is, on one computer without the internet. One run of each on 2026-12-26, with [simulated
home connections](swarm.md#measured-results), and with virtual machines for the setup. **At that time no such server
had run in public, and none had a certificate from a public authority.**

### Only this server, and it fails

`web-server` has two servers and no others, three gateways, four viewers with `galt` and six browsers. They watch while
one server is killed, then a gateway, and then the other server. Two more viewers and four browsers come in the seconds
after each kill. Median, then the worst:

| | Limit | Browsers | Nodes |
|---|---|---|---|
| First frame | 5 s | 2.6 s, 3.3 s | 2.2 s, 3.6 s |
| First frame of whoever comes at once after a server is gone | 10 s | 2.9 s and 3.3 s | |
| Longest time without a frame, nothing wrong | | 77 ms, 82 ms | 80 ms, 91 ms |
| The same when the first server is killed | 1 s | 80 ms, 87 ms | 83 ms, 115 ms |
| The same when the second one is killed | 1 s | 72 ms, 83 ms | 81 ms, 124 ms |
| The same when their gateway is killed | 5 s | 2.9 s, 3.1 s | 70 ms, 125 ms |
| Frames in time | 99.9% | | 100%, 100% |
| Bytes through the servers for each 100 of video | 0.13 | 0.04 | |

The page that the server itself serves played in Chromium and in Firefox, and went on for two minutes through all of
that. The scenarios of [swarm.md](swarm.md) and [browser.md](browser.md) that need a relay now have this server in its
place. All 22 of those documents ran once with it as it is, and passed.

### 200 viewers within a minute

In `server-crowd` 200 viewers in ten homes come at random moments of one minute and stay for half a minute more. Each
also loads the page and asks for its address once, as a browser does.

| | |
|---|---|
| First frame: median, 95% within, worst | 2.2 s, 3.1 s, 3.5 s |
| Viewers with 99.9% of the frames in time | 200 of 200 |
| Processor, mean and the most in one second | 7% and 21% of one core |
| Memory, before and at most | 25 MB and 50 MB |
| Received, and the most in one second | 50 MB, 2.0 MB |
| Sent, and the most in one second | 282 MB, 11.4 MB |
| of that, the page | 228 MB |
| of that, introductions | 26 MB, so 129 kB for each viewer |
| Turned away or slowed down by a limit | nobody |

So a server with 100 Mbit/s is held up by the page before anything else. 10,000 at once, the limit, would need about
1.3 GB if memory grows as it does here. That is reckoned and not measured.

**The publisher needs no setting for that any more.** When it promised all of its 10 Mbit/s to 27 children, its
introductions found no room, and 70 of the 200 never got in. Now [it finds out what its line
carries](swarm.md#the-tree). This publisher assumes 12 Mbit/s, which is more than its line has.

### Somebody abuses it

In `server-abuse` one address sends as much as it can to 20 receivers over 20 connections for 40 seconds. Then another
one sends the publisher the first packet of a connection, again and again, for 80 seconds.

| | |
|---|---|
| Media that got through | 6 MB in the first seconds, then 156 kbit/s |
| Four viewers who watched meanwhile | 99.9% of the frames in time, each |
| First frame of the five who came during the first attack | 2.0 s in the median, 2.7 s at worst |
| First frame of the five who came during the second | 2.1 s, 2.5 s |

Without the limits of bytes, 9.1 Mbit/s of media got through, and nobody new got in during the second attack.

### Setting it up, updating, going back

`nix flake check` does what this page says on clean machines without the internet: Debian 12 with 2 cores and 2 GB, and
NixOS. A test authority (pebble) stands in for Let's Encrypt, and the machine is told where the names lead.

| | Debian | NixOS |
|---|---|---|
| Set up with the steps above, and `galt-server check` finds every part working | yes | yes |
| Update in one step, back in one step, the same certificate and account | yes | yes |
| The configuration is untouched | yes | part of the system |
| A version that does not start: the one before runs again by itself | yes | not tested |
| No address in the log | yes | not tested |

The service took 25 MB of memory there. `systemd-analyze security` gives it 1.4, where 10 is the worst.

### What was not tested

- Let's Encrypt itself, a real domain, IPv6, and other hosts than x86-64.
- More than 200 viewers, and an attack from many addresses.
- A server that runs for weeks, and the renewal of a certificate in that time.
