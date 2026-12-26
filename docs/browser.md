# Watching in a browser

How a web page gets a broadcast from ordinary galtland nodes and checks it, what that protects against, and what was
measured. **There is no player yet.** The page receives the stream, checks every frame and counts them. It shows no
picture and plays no sound.

The words of [the swarm](swarm.md#terms) apply here too. In addition:

- **Gateway**: a node with the option `--browsers`, which also serves browsers.
- **Helper**: a gateway with a public address, which tells browsers their own address.

## Try it

A gateway is any `galt` node with `--browsers`:

```sh
cargo run --release --bin galt -- publish --rtmp --browsers=0
cargo run --release --bin galt -- relay 'galt:...' --upload-kbit 60000 --browsers
```

Each prints a line `for browsers: ...` with a link. Build the page and serve the folder with any web server:

```sh
scripts/build-page.sh             # writes target/page
```

Open the page and paste the link, or open `http://localhost:PORT/#LINK`. Browsers send what follows the `#` to nobody.
If the nodes use relays of their own, list the same ones in `relays.json` in that folder, as in
`["https://relay.example/"]`. An empty list means the public relays of the iroh project.

- `--browsers=N` serves N browsers at most, and never more than 32. A browser takes one of the node's slots.
- `--browsers` alone keeps two slots for other nodes and gives browsers the rest, so that the tree can still grow.
- `--browsers=0` serves none and only tells browsers of gateways. That is the right choice for a publisher.
- Without the option a node does not offer the protocol for browsers at all.

**At least one gateway needs a public address**, or browsers reach nobody behind a home router. See [router
pairs](#router-pairs).

## How it works

1. **Introduction.** The page contains iroh, compiled to WebAssembly. In a browser iroh can only talk through relays.
   The page asks a gateway of its link for the broadcast, with ALPN `galtland/browser/1`. The gateway says whether it
   has a slot, what time it is, who the helpers are, and names up to eight other gateways that have a slot.
2. **Connection.** The page and the gateway exchange the descriptions of a WebRTC connection through the relay. Each
   names the certificate of its side. Then both send packets to each other, and one reliable data channel opens on the
   direct path. The page closes its connection to the relay.
3. **Stream.** The browser says which frame it lacks, or that it has none. The gateway sends frames as they come, each
   as the same signed 113-byte header and payload as between nodes, in messages of up to 16 KiB. The browser confirms
   what it took in. A gateway never has more than 4 MiB under way.
4. **Checks.** The page hands every message to `galtcore`, the same code that nodes use, compiled to WebAssembly. There
   is no second implementation of signatures, frames or bounds.

**No server of a third party is added.** The usual way for a browser to learn its own address is a public STUN server.
Here helpers answer that question. A gateway learns its own address from the relay that it uses anyway. There is no
TURN, so no server ever forwards media.

**Leaving and finding.** After one second without a new frame a browser asks three gateways at once, one from its link
and two that it heard of. It keeps listening to the old one meanwhile and goes on at the frame it lacks. A gateway that
sends anything invalid is left at once and never asked again. The one exception is a frame that is too old, since that
happens to an honest gateway when the device was asleep. A gateway without a stream of its own offers no slot.

**Phones.** Nothing polls. The page runs when a message comes, and one timer is set for the time when something would be
overdue. It keeps no frame after checking it.

### What a gateway allows a browser

| What | Limit |
|---|---|
| Browsers served at once | `--browsers`, 32 at most |
| Browsers still finding a path | 16, for 8 seconds each. They take no slot |
| Introductions at once | bounded, with 10 messages and 10 seconds each |
| Offers, which cost a signature each | 30 per second |
| Data sent but not confirmed | 4 MiB, and then the browser has 8 seconds |
| Data waiting in a connection's queue | 64 KiB |
| Packets read | 60,000 per second, and for each browser 100 per second plus one for each packet sent to it |
| Messages from a browser | two kinds, of fixed length. Any other ends the connection |

One task does all of this, so browsers together never use more than one core of a gateway.

## What this does not protect against

**A page proves nothing about whoever serves it.** The page is a folder of files. Whoever serves it can change it, and
then it can show anything, accept forged frames, or tell somebody who watches what. That also holds for a page served by
a gateway, however honest the stream is. The checks protect you only if you trust where the page came from. There is no
public address for the page yet.

**A hostile gateway** cannot make an honest page accept an altered, forged, reordered or repeated frame. It can:

- send nothing, too little or too late. The browser leaves it after a second and may ask it again later;
- leave out some groups and send the rest. The browser does not notice that as a fault;
- hold the stream back by up to about four seconds before the browser looks for another gateway;
- see the browser's IP address and for how long it watches, and name other hostile gateways. It cannot crowd out those
  in the link, which are asked in turn;
- as a helper, tell the browser a wrong address. Then the browser finds no path to gateways behind home routers;
- as a gateway that is named to browsers, make them send a few small connection checks to addresses that it chooses.

**A hostile browser** cannot make a gateway read anything unbounded, exceed the limits above, or bar another peer, and a
gateway never bars anybody for what a browser did. It can:

- spoil one attempt of somebody else to connect, if it can forge sender addresses and guess the port of that browser at
  the right moment. The page tries again from another port;
- take slots. Keys are free, so one attacker can be many browsers, and hold every slot of a gateway for as long as it
  really receives the stream. Slots for nodes are not affected;
- fill the places for browsers that are still finding a path, so that others have to try again;
- make the gateway send a few connection checks to addresses that it names;
- cost the relay traffic with introductions, 5 to 11 MB in 24 seconds in the runs below.

**A relay** sees the addresses of browsers and gateways, and who asks for whom. It cannot read or change what they say,
since both sides know the other's certificate only through the encrypted introduction.

## Measured results

`scripts/sim.sh web-pairs`, `web` and `web-hostile` run real, headless Chromium 138 and Firefox 140 inside the simulated
networks, each on a device behind its own router and link. The stream is 4 Mbit/s of payload at 30 frames per second,
generated. The relay is one of the simulation, and nothing outside is contacted.

In `web` a publisher that serves no browsers, three gateways and ten browsers are behind home routers, except that four
of the browsers are behind carrier-grade NAT. A fourth gateway has a public address and one slot, and serves as helper.
Links have 10 to 40 ms of delay each way for gateways and 10 to 50 ms for browsers. The four have the phone-class link
of `phone`: 60 ms and 1% loss. Two of those also get only a quarter of one core for the whole browser. These two are
reported but not judged for time. After 15 seconds the busiest gateway falls silent, and 12 seconds later the next one
is killed. In `web-hostile` two gateways cheat instead, one of which forges a frame and the other alters a message now
and then, and all browsers start at one of these. Then an attacker turns on the helper: some of it takes the stream
without confirming it, some makes offers and stays away, and some floods the socket. An eleventh browser joins in the
middle of that and knows only the gateway under attack.

### Acceptance

| Check | Limit | Result |
|---|---|---|
| First verified frame, gateway behind a home router | 5 s | 3.0 s median, 4.5 s worst of 48 |
| Media through a relay | none | none. In the steady time the relay carried 0.003 to 0.2% of what browsers got, all of it introductions |
| Altered or forged frames | none taken, gateway left | in 6 of 6 runs |
| Gateway silent or killed, another one there | 5 s without a frame | 2.8 s median, 4.7 s worst of 55 |
| Checking 4 Mbit/s | 10% of a core | 0.9% median, 1.7% worst |
| What the page loads | 3 MB compressed | 1.11 MB |

`web` and `web-hostile` each passed with seeds 1, 2 and 3, twice. Between the two rounds only one thing changed: the
gateway now checks who an address belongs to. The figures cover both rounds and are from `web` unless the row says
otherwise. Shares of a core vary by a factor of two with how busy the machine is, so read them as an upper limit. An
introduction costs about 50 kB at the relay. The 0.2% came in a run in which one browser asked three gateways anew
during the steady time.

| Seconds, median / worst | Chromium, home | Firefox, home | Chromium, carrier | Firefox, carrier |
|---|---|---|---|---|
| First frame | 2.5 / 3.3 | 3.2 / 3.6 | 3.6 / 4.0 | 4.0 / 4.5 |
| Longest gap after losing the gateway | 2.5 / 3.1 | 2.9 / 3.2 | 4.0 / 4.7 | 3.8 / 4.5 |
| Longest gap otherwise | 0.12 / 0.12 | 0.13 / 0.15 | 0.31 / 0.46 | 0.34 / 0.49 |

The first frame counts from the start of loading the page. About 1 to 1.8 seconds of that is the browser getting the
page ready, 0.8 to 1.5 the relay and the introduction, and 0.7 to 1.5 the direct connection.

In `web-hostile` the browser that joined during the attack had its first frame after 2.9 to 4.0 seconds. The other
browsers went on without a gap over 0.5 seconds. The attacked gateway used 19 to 33% of a core and 39 MB at most, and
turned the attacker away 145 to 277 times.

### Cost in a browser

| While watching | Chromium | Firefox | Chromium, quarter of a core | Firefox, quarter of a core |
|---|---|---|---|---|
| Checking, % of a core, median / worst | 0.9 / 1.6 | 1.0 / 1.7 | 1.0 / 1.6 | 2.5 / 10.3 |
| Whole browser, % of a core | 8 | 10 | 10 | 15 |
| Times the page runs, per second | 34 | 34 | 34 | 36 |
| Wakeups of all its processes, per second | 1800 to 2400 | 3600 to 4700 | 2400 | 4200 |
| Memory at its peak, MB, median / worst | 234 / 632 | 437 / 620 | 233 / 243 | 424 / 433 |
| First frame, s, median / worst | | | 5.2 / 5.7 | 9.1 / 12.4 |

The figures are medians of six runs, and the checking time of a throttled browser includes the time for which it was
stopped, so that it overstates the work. In one run the slowed Firefox got 24 frames per second instead of 30, with a
gap of 2.2 seconds. All others kept up. Memory includes files that the system cached for the browser. That most likely
explains the two peaks above 600 MB, which only the first browser of each kind reached, in one run. The page runs once
for each frame, and for little else. The many wakeups are within the browsers, mostly for the network packets, and a
page cannot change them. **This is no real phone**: a quarter of a fast core stands in for one, and nothing here
measures a battery.

A gateway used about 2 to 3% of a core for each browser and 27 MB of memory at most.

### Router pairs

From the start of loading the page to the first frame, seconds, median of four runs and both browsers. "No" means that
it never worked, in any run. No pair worked only sometimes.

| Gateway, browser | Public | Home | Carrier-grade NAT | Symmetric NAT | No UDP |
|---|---|---|---|---|---|
| Public | 2.6 | 3.5 | 3.0 | 2.8 | no |
| Home | 3.1 | 3.4 | 3.3 | no | no |
| Carrier-grade NAT | 2.8 | 3.7 | 3.0 | no | no |
| Symmetric NAT | 3.2 | no | no | no | no |
| No UDP | no | no | no | no | no |

These are the same pairs that work between two nodes. **Without a helper only the first row works**, for a browser
cannot learn its own address then, and does not tell the page the one that it has.

One of the four runs failed. Three Firefox browsers took 5.4 to 6.6 seconds, all of which started at the same moment as
13 others. In its repeat, which also recorded when the page was ready, that alone took up to 3.0 seconds on the busy
machine, and the rest 2.6 at most.

### Runs that failed on the way

The figures above are from the third and fourth acceptance rounds of `web`. The first failed with one of its three seeds
and the second with two. In all, 14 of the 23 runs of `web` before the third round failed, 2 of 3 of `web-hostile`, and
the first one of `web-pairs`. Three more runs of `web` never started, because of mistakes in the scenario. What they
showed:

- **Browsers dropped by mistake.** A gateway reads up to 32 packets in one go, but its encryption library gave up on a
  connection with 30 unread ones. It happened in nearly every run and caused gaps of up to 7.5 seconds.
- **Gateways that did not know their address** for up to 15 seconds. The relay may clear a certain bit in QUIC packets,
  and the gateway took those for something else. No browser found a home gateway until then: first frames after 18.5 s.
- **Chromium could not use a gateway with a public address**, since that gateway also named itself as helper.
- **Honest gateways were barred** by a browser that was slow or had slept.
- **Bad choices after a loss.** Browsers turned to gateways that were full, or had just lost the stream themselves.
- **A new browser profile.** Chromium makes a certificate database before the very first secure connection of a profile,
  which took up to a second here. The simulator now supplies the empty database that a used browser has. Without it, the
  first frame of a Chromium on a phone-class link came after 5.2 to 5.6 seconds in three of the runs.
- Adding a node to a running simulated network can cut off others. All nodes are now added first.

### What it costs `galt`

A node without `--browsers` offers no protocol for browsers and opens no socket for them. The program itself grew:

| `galt` | Before | Now |
|---|---|---|
| Size without debug information, MB | 16.6 | 19.2 |
| Size as built, with line tables, MB | 93.6 | 107.6 |
| Clean release build, s, one after the other on the same machine | 65.8 | 68.2 |
| Processor time of that build, s | 434 | 477 |

The scenarios for nodes, with nobody using a browser. The limits are those of [the swarm](swarm.md#measured-results).
These runs came one change before the final program, and that change concerns only the socket for browsers:

| Scenario | Seeds 1, 2, 3 | Full stream | 95% of frames within, s |
|---|---|---|---|
| `nat` | pass, pass, pass | 20 of 20 | 0.62, 1.06, 0.92 |
| `base` | pass, pass, pass | 50 of 50 | 1.48, 1.45, 1.27 |
| `hostile` | pass, pass, pass | 45 of 45 | 1.99, 1.66, 1.35 |
| `phone` | **fail, fail, fail** | 20 of 20 | 1.06, 1.01, 1.13 |

Each failed run of `phone` missed one limit that is [known to be missed at times](swarm.md#phones): a phone sent 5.2% of
the payload instead of 5%, and twice a viewer without children used more than 5% of a core, 6.2% at worst. To see
whether this version made that worse, the last version without browsers and the final one then ran in turn, with seeds 1
to 3, twice. The final one passed all six runs. The other passed four, and twice missed the limit of 3 seconds after a
change of networks, with 3.6 and 3.2. A viewer without children used 1.8 to 3.3% of a core with the final version, and
1.8 to 2.9% with the other. So there is no sign that it got worse, and the limits are still missed at times.

## What was not tested

- Safari and other browsers on WebKit, any browser on a real phone, and mobile networks.
- The public relays, and gateways and browsers in different real networks.
- IPv6. The socket for browsers uses IPv4 only.
- More than 11 browsers at once, and more than 10 at one gateway.
- A page that is hidden. Browsers slow down its timers, so it may notice a lost gateway later.
