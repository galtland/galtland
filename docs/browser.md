# Watching in a browser

How a web page plays a broadcast that it gets from ordinary galtland nodes, what that protects against, and what was
measured. The page checks every frame before it plays it. Only one real phone tried it, see [what was not
tested](#what-was-not-tested).

The words of [the swarm](swarm.md#terms) apply here too. In addition:

- **Gateway**: a node with the option `--browsers`, which also serves browsers.
- **Open gateway**: one that anybody can send packets to, because it has a public address or its router opened a port.
- **Helper**: who tells a browser its own address. Every open gateway does, and so do STUN servers if the page names
  any.

## Try it

A gateway is any `galt` node with `--browsers`, the publisher included. One that names a server is one by itself, unless
it gets `--no-browsers`:

```sh
galt publish --server live.example.org
galt relay 'galt:...' --upload-kbit 60000 --browsers
```

Each prints the whole address of the page on [the server](server.md) that is named. A publisher who names none takes
`live.galtland.network`. Without any server, as with `--relay`, `--browsers` prints what belongs behind the address of the
page, `#...`. Then build the page and serve the folder with any web server:

```sh
scripts/build-page.sh             # writes target/page
```

Open `http://localhost:PORT/#...`. Browsers send what follows the `#` to nobody.
On any host but `localhost` the page needs HTTPS.

- `--browsers=N` serves N browsers at most, and never more than 32. A browser takes one of the node's slots.
- `--browsers` alone gives browsers all slots that nodes leave. If browsers have them all, nodes that come later still
  get half of them, rounded down and at most two, and a browser goes elsewhere for each, so that the tree can still
  grow. If there is only one slot, they get none.
- `--browsers=0` serves none and only tells browsers of gateways. That is the right choice for a publisher with little
  upload.
- Without browsers a node does not offer the protocol for browsers at all, and asks its router for nothing.

### Settings of the page

Whoever serves the page can change `settings.json` in that folder. `galt-server` makes this file itself, with the servers
of its configuration.

```json
{ "relays": ["https://relay.example/"], "stun": ["stun.example:3478"] }
```

Both lists are empty at first. `relays` has to be the list that the nodes use. If one of those is gone, the page finds
gateways through the others. Empty means the public relays of the iroh project. `stun` names servers that tell browsers
their own address, for broadcasts without any open gateway. **Each of them learns the address of everybody who opens the
page to watch**, and when. The page then says so.

## Getting to a broadcast from a home

Behind most routers a browser has to know its own public address, or it finds no path to a gateway behind another
router. Somebody outside has to tell it. There are three ways, and none needs a server that galtland adds:

1. **The router opens a port.** A gateway asks its own router for that over UPnP or NAT-PMP, and over PCP if neither
   works. It keeps the port open while it runs and closes it in the end. This makes it an open gateway, which any
   browser that can send UDP reaches directly, and which helps browsers to reach the others. A gateway believes its
   router only if the relay sees it at the same address. Otherwise there is a second router in front, as with
   carrier-grade NAT, and the port leads nowhere.
2. **Some gateway has a public address.** It helps all the others.
3. **The page names STUN servers.**

`--no-port-mapping` turns the first way off. Then nothing is asked of the router.

| | Who learns the address of a browser |
|---|---|
| Always | the relay, the gateways that the browser asks, and whoever serves the page |
| An open gateway helps | that gateway too, even if the browser takes nothing from it |
| STUN servers in the settings | those servers too |

What an open port means for the one who runs the gateway: the UDP port leads only to the socket for browsers, not to the
rest of the computer. The port stays open until its time is over, two hours at most, with nobody behind it, if `galt` is
killed or the network goes away first, and with routers that ignore the request to close it. miniupnpd 2.3.7 on nftables
is one of those over NAT-PMP. When the way out was gone, or changed, `galt` asks again, for a router that started anew
has forgotten the port.

## How it works

1. **Introduction.** The page contains iroh, compiled to WebAssembly. In a browser iroh can only talk through relays.
   The page asks a gateway of its link for the broadcast, with ALPN `galtland/browser/2`. The gateway says whether it
   has a slot, what time it is, who the helpers are, and names up to eight other gateways that have a slot.
   The page dials only the relay that the link names, and has iroh measure none.
2. **Connection.** The page and the gateway exchange the descriptions of a WebRTC connection through the relay. Each
   names the certificate of its side. A page that knows a STUN server sends its own together with the first question,
   since it needs nothing from the answer for that. Then both send packets to each other, and one reliable data channel
   opens on the direct path. The page closes its connection to the relay two seconds later, in case it needs another gateway at once.
3. **Stream.** A browser that comes back says which frame it lacks, or that it has none that can still be seen in time.
   A new one asked for the stream with its description, so it begins as soon as the channel is open. The gateway
   sends frames as they come, each as the same signed 113-byte header and payload as between nodes, in messages of up to
   16 KiB. The browser confirms what it took in. A gateway never has more than 2 MiB of the stream under way to a browser.
4. **Checks.** The page hands every message to `galtcore`, the same code that nodes use, compiled to WebAssembly. There
   is no second implementation of signatures, frames or bounds.
5. **Player.** `galtcore` puts the frames in order, as for `galt play`. The page packs them into fragmented MP4 and
   gives them to the browser's own player through Media Source Extensions, or `ManagedMediaSource` where there is only
   that, as on iPhones. Nothing is encoded again.

There is no TURN, so no server ever forwards media.

### What the viewer gets

- **Behind the publisher** by about 1.2 to 1.5 seconds. The page begins with one second in its buffer, and adds a
  quarter for each stop, up to 1.5. It plays 5% faster or slower to stay there, and leaves some out when it is three
  quarters of a second further behind. A slow picture, such as a
  slide, comes only when the next one does, so with those it is behind by the time between two of them as well.
- **A lost group.** The page waits 1.5 seconds for what is missing and then goes on at the next key frame. The time of a
  whole group that is lost is left out, and a shorter hole shows as a picture that stands still.
- **Memory.** At most 16 MB of frames wait for something before them. The browser keeps up to ten seconds of what was
  played.
- **A button** when the browser wants somebody to press one before it plays sound, or reports a pause that did not come
  from the page's own button. In the full screen of an iPhone it is not visible: leave that to press it.
- **A plain message** when nobody answers, everybody is full, there is a path but the broadcast does not start, the
  network or the browser itself lets nothing through, a clock is wrong, the connection is too slow, the link is wrong,
  everybody it knows sent what it does not understand, or the browser cannot play this.
- **A clock that is wrong.** If nothing comes, and whoever passes the broadcast on says that this device's clock is wrong,
  the page asks the server it comes from. If that answers within two seconds, with the usual `Date` header, and its time is
  certainly another one too, the page tries that one. `Date` has only whole seconds, so with a clock that is wrong by
  about two seconds and a slow answer this can take several tries, ten seconds apart. The page says that a clock seems to
  be wrong for as long as nothing helps. The device may not be so wrong that the browser refuses a certificate.
- **Another network.** The browser says that there is a network again, and Chrome and its relatives on Android also that a
  phone changed between mobile data and Wi-Fi. If nothing comes any more after that, the page soon asks for what is missing
  over the new network, while what is there already plays on. Without such a word it notices after 6 seconds without a
  frame, if it knows nobody else to ask.
- **Nobody watching.** After ten seconds in the background without sound, paused, or before the first press, the page
  leaves its gateway and downloads nothing. It goes on with what is live when somebody comes back, if the
  broadcast is still on. If it ended before the page left, the last seconds are still there. **A tab in the
  background that can be heard goes on and takes its 4 Mbit/s**, picture included, since the two are one stream.
- **A connection slower than the stream.** See [below](#a-connection-that-is-too-slow).

### A connection that is too slow

A gateway always lets at least 100 packets be on the way to a browser, about 120 kB, however many losses there are. On a
long route that is less than the stream needs: 2.8 Mbit/s with 330 ms there and back. So once the first packets arrived,
it lets twice the stream's bytes of one round trip be on the way there. The round trip is measured when the connection
is made, and counts as half a second at most. On a line slower than the stream they wait in front of it, and everything
else on that line waits behind them.

A phone's line often holds packets back for a while and then lets them through at once, or loses all of them for a
moment. The gateway takes everything on the way for lost, and repeats it, only when nothing new was confirmed for at
least three of the round trips measured at the start, and for 400 ms at least. A longer pause still has that effect.
After that it sends a single packet until one is confirmed. The pauses between them grow up to one second, or up to the
time that the round trips measured since ask for, whichever is longer. Up to 0.1.13 they grew on, and a browser
whose line was back had to wait for the end of it. The library for this, dcsctp, did not get going again after
two such pauses in a row, so `galt` carries [a changed copy](../vendor/README.md). These are simulations of 30 to 60
seconds of a stream of 4 Mbit/s between two ends of the gateway's own code, without a browser or a player. They show how
late the bytes arrive, compared to when they were made:

| Line | Before the last two changes | Now |
|---|---|---|
| 390 ms there and back, holds everything back for 0.5 s every 2 s | up to 6.0 s late | up to 1.1 s |
| 390 ms there and back, holds everything back for 2 s every 10 s | up to 6.4 s late | up to 4.5 s |
| 330 ms there and back, loses everything for 0.8 s every 10 s | up to 2.5 s late | up to 2.3 s |
| 330 ms there and back, loses 1.5% | up to 0.9 s late | up to 1.2 s |

If too little arrives in time, the page finds out, stops, and says "Your connection is too slow for this broadcast now, or
whoever passes it on is." In the runs [below](#a-line-of-3-mbits) that took 17 seconds. Then it downloads nothing for half
a minute and tries again by itself, or at once when somebody presses "Try again". Each time that the connection is too
slow again it waits twice as long, and after six tries, about half an hour in all, it leaves it to the button. With a
stream of 4 Mbit/s, tries on a line that never gets faster take about 50 MB together. If the last try began more than five
minutes before, it counts from the beginning. A try that finds nobody goes on looking, as when the page opens. The page
does not try while it is paused or waits for somebody to press Play, nor in a tab in the background, unless the broadcast
could be heard before and the sound is still on. There is one quality, so it has nothing smaller to offer.

### Leaving and finding

After one second without a frame that it can use, a browser asks three gateways at once, one from its link and two that
it heard of. It keeps listening to the old one meanwhile and goes on at the frame it lacks. A gateway that sends
anything invalid is left at once and never asked again, whoever names it. The exceptions are frames that seem too old or
from the future, since that happens to an honest gateway when the device was asleep or its clock is wrong. A gateway
without a stream of its own offers no slot.

If an attempt with a gateway fails, it asks that one again after a second, then after two, and so on up to 30 seconds. In
the five minutes after the last frame that came in time this pause is 2 seconds at most, since a publisher whose router
starts again is mostly back by then. The next attempt can still be later, for example while others are under way, and
after a [connection that is too slow](#a-connection-that-is-too-slow) the page waits for 30 seconds or more. That wait
counts towards the five minutes, and does not end them. The attempt itself takes time as well: up to 6 seconds without an
answer, 6 more after a greeting until the channel opens, and 6 more until something comes through it.

**A gateway is judged by what can be played.** Only the next frame in order counts, and only in time. One that leaves
out groups, or the rest of each, therefore looks as if it sent nothing, and the browser goes on with another. Besides,
over each eight seconds nine tenths of the time have to be playable. If not, another gateway gets five seconds to do
better. If the next eight seconds are no better, the way to the browser itself is too slow, and the page stops and says
so. The eight seconds begin anew with a new gateway, which is not to blame for what the one before held back. They do
not if frames came late, since the way may be to blame for that. An honest gateway on a link that loses packets sends
everything a little later, so it keeps its browsers.

**Many fake gateways.** Keys are free, so one attacker can announce any number. A gateway remembers 64 others. When
there are more, whichever source has the most loses its oldest, and a source is an IP address, or with IPv6 the network
of 56 bits around it, from which the announcement came directly. All that came only through a relay count as one source.
When it names some to a browser, every source gets its turn before any gets another. So to be named as often as the
honest ones, an attacker needs about as many sources as they have: an IPv4 address or a whole IPv6 network for each. And
a browser always asks those of its link in turn with the others.

### What a gateway allows a browser

| What | Limit |
|---|---|
| Browsers served at once | `--browsers`, 32 at most |
| Browsers still finding a path | 128, for 8 seconds each. They take no slot. One more takes the place of the oldest at the address that has the most |
| Introductions at once | 64, with 10 messages and 10 seconds each. One more ends the oldest |
| Offers | 100 per second. The handshake, which costs a few signatures, comes later, and only if there is a slot for that address |
| Data of the stream sent to a browser but not confirmed | 2 MiB. A browser that owes a confirmation, one for every 128 KiB, for 8 seconds has to leave |
| Data waiting in a connection's queue | 64 KiB |
| Packets read | 60,000 per second, and for each browser 100 per second plus one for each packet sent to it |
| Messages from a browser | two kinds, of fixed length. Any other ends the connection |

**Who gets a slot.** When all are taken, somebody new gets the slot of another browser if that one's address has at
least two more than the address of the new one. The address with the most slots gives one up, and the last to come
leaves. Keys are free, and addresses are not. There is no fixed number for each address, because many honest people
share the one of their carrier: they can fill a gateway that nobody else wants.

A gateway knows an address only from packets that came directly, and only once the other side answered from there.
Nothing that comes through a relay shows it. Until then all browsers count as one address. That is why somebody behind a
shared address can be told that there is a slot, and then not get it. The page goes on with another gateway, as with any
that fails.

One task does all of this, so browsers together never use more than one core of a gateway.

## What this does not protect against

**A page proves nothing about whoever serves it.** The page is a folder of files. Whoever serves it can change it, and
then it can show anything, accept forged frames, or tell somebody who watches what. That also holds for a page served by
a gateway, however honest the stream is. The checks protect you only if you trust where the page came from. There is no
public address for the page yet.

**A hostile publisher** decides what is shown. Its media reaches the browser's decoders. The page checks the sizes and
the order, and refuses pictures larger than 33 million pixels, but not what is inside a picture.

**A hostile gateway** cannot make an honest page accept an altered, forged, reordered or repeated frame. It can:

- send nothing, too little or too late. The browser leaves it after a second and may ask it again later;
- hold the stream back by up to about four seconds before the browser looks for another gateway;
- see the browser's IP address and for how long it watches, and name other hostile gateways. It cannot crowd out those
  in the link, which are asked in turn;
- as a helper, tell the browser a wrong address. Then the browser finds no path to gateways behind home routers. The
  publisher names only helpers with a public address that answered it within the last 75 seconds, where
  198.18.0.0/15, for tests of networks, counts as public. Gateways and pages that heard of one keep using it until they
  hear from somebody again. The publisher does not name a helper that it cannot reach over UDP itself, even if viewers
  could;
- as a gateway that is named to browsers, make them send a few small connection checks, or requests for their own address,
  to addresses that it chooses.

If the browser hears of nobody but hostile gateways, it shows a message and no picture.

**A hostile browser** cannot make a gateway read anything unbounded, exceed the limits above, or bar another peer, and a
gateway never bars anybody for what a browser did. It can:

- spoil one attempt of somebody else to connect, if it can forge sender addresses and guess the port of that browser at
  the right moment. The page tries again from another port;
- take slots that nobody else wants, for as long as it takes in at least a little of the stream every few seconds. Up to
  0.1.14 it could also ask for a part that never comes, or take in nothing more and only answer the checks of the path,
  and keep the slot at next to no cost. Now it loses the slot when new groups have come for 8 seconds and nothing could
  be sent to it. Of a longer pause between two groups only 2 seconds count, so nobody goes for an outage. An honest
  browser can also lose its slot if its line takes nothing in for so long. It then connects again. One attacker can be
  many browsers, but each newcomer from another address takes a slot from it until it has only one. To hold all slots
  against them it needs as many addresses as there are slots. Nodes still get [what `--browsers` keeps for
  them](#try-it);
- make somebody leave who shares an address with others that watch at the same gateway: each address that it has gets a
  slot from the address with the most. Whoever leaves goes on with another gateway;
- hide a gateway. One without a free slot is not named to other browsers, even if it would make room for them. Those
  with a link to it still get in;
- make others try again to find a path, if it makes far more than 100 offers or introductions a second. A relay does not
  say from where these come. [A server of our own](server.md#limits) limits them for each address, but the public relays
  may not;
- make the gateway send connection checks to up to 16 addresses that it names for each connection;
- make a publisher send up to 10 packets of 48 bytes in each tenth of a second to public addresses that it announces as
  helpers. While it does, honest helpers may have to wait for a later announcement until they are named;
- keep others from learning their address from a gateway for a while, with more than about 500 requests a second. More are
  not answered, so that the answers take about 250 kbit/s of the upload at most;
- cost the relay traffic with introductions, 5 to 11 MB in 24 seconds in the runs below.

**A relay** sees the addresses of browsers and gateways, and who asks for whom. It cannot read or change what they say,
since both sides know the other's certificate only through the encrypted introduction.

**Somebody else on the gateway's home network** can ask the router to close the port or to point it elsewhere, as for
any program that uses these protocols. Then browsers lose that gateway until it asks again.

## Measured results

Real, headless Chromium 138 and Firefox 140 run inside simulated networks, each on a device behind its own router and
link. The stream has 4 Mbit/s at 30 frames per second. The relay and the routers are part of the simulation, and nothing
outside is contacted. "In time" means within three seconds of publishing.

### Acceptance

| Check | Limit | Result | Holds |
|---|---|---|---|
| Chromium and Firefox on a computer, 10 minutes from OBS | picture and sound, 99.9% of frames in time, no stop over 2 s | 100%, at most 1.03 s, sound within 14 ms of the picture | yes, [after a failed run](#playing) |
| Limits of a phone: quarter speed, 20 Mbit/s, 1% loss, carrier-grade NAT | plays on, 95% in time | 100%, at most 2.3 s without a new picture, but [Firefox shows half of them](#on-a-phones-link-with-little-processor) | yes |
| What a viewer receives | 1.2 times the payload | 1.085 to 1.089 | yes |
| Memory over 30 minutes | stops growing | +0.3% and +2.8% in the last ten minutes | yes |
| First verified frame, gateway behind a home router | 5 s | 2.8 s median, 4.4 s worst | yes |
| A gateway is lost while another is there | 5 s without a frame | 2.8 s median, 4.4 s worst | yes |
| Forged, altered or withheld frames | none taken, gateway left | in 3 of 3 runs | yes |
| Media through a relay | none | none, 0.13% of the traffic at most, all of it introductions | yes |
| Checking 4 Mbit/s | 10% of a core | 2.1% worst | yes |
| What the page loads | 3 MB compressed | 1.14 MB | yes |
| WebKit for Linux | tried and reported | [cannot connect](#what-was-not-tested) | - |
| Android's emulator with Chrome | no stop over 2 s | [not run](#what-was-not-tested) | open |
| [Two real networks](#between-a-home-and-a-data-centre), 10 minutes | direct, 99.9% in time | direct, 100% of 47,107 frames | yes |

### The first picture, from far away

Between a home and a data centre the first picture took 7 to 8 s, and the simulator showed 2.8 s. It had left out what is far away.
`web-far` has it: names of relays that lead to stand-ins 60, 100 and 700 ms away and to one that never answers, a page
that looks them up, two browsers at home and two on a phone's link, and five rounds with new browsers. Seconds from the
start of loading to the first picture, 20 starts each, seed 201, one after the other on 2026-12-27:

| | Median | 95% within | Worst |
|---|---|---|---|
| The program and the page before | 4.2 | 6.1 | 6.3 |
| Now | 2.9 | 4.8 | 5.2 |
| Aim | | 5 | |

At home it takes 2.1 to 2.9 s now, and on a phone's link 3.2 to 5.2 s. Of that, 0.4 to 0.8 s pass before the first line of
the page's script runs, 1.0 to 1.9 s (2.6 and 3.1 s in two starts) until the browser knows its own address and asks for
the stream, 0.3 to 0.6 s more until the publisher has answered over the relay, and 0.3 to 1.2 s until a direct way
carries the first frame.

**The aim is met narrowly, and not always.** On the same day, on a busier computer and before the last of the changes,
five runs had 95% within 5.4 to 10.5 s or left up to 3 of 20 without a picture for 12 s. Most of these had lost one packet
of DNS, which Linux asks for again only after 5 s, and the page cannot change that. Once a Chromium on a phone's link took
5.1 s to reach the publisher, for a reason that was not found. Nobody has measured the new version over the real internet.

### The version that can be installed

One run of each scenario on 2026-12-27, seed 201. All passed: `web`, `web-hostile`, `web-crowd`, `web-pairs`, `web-play`,
`web-phone`, `web-touch`, `web-slow`, `web-server`, `web-far` and `ports`.

| | First frame, median / worst | Otherwise |
|---|---|---|
| `web` | 2.5 / 8.5 s, the worst with a quarter of a core | 0.014% of the traffic through relays |
| `web-hostile` | 2.3 / 8.1 s, the same | |
| `web-crowd` | 2.4 / 2.5 s | both people who came later got the stream |
| `web-pairs` | 2.3 / 3.2 s | the same pairs as [below](#router-pairs) |
| `web-play` | 1.5 / 1.6 s | 100% in time, longest stop 0.09 s, 1.15 to 1.23 s behind the publisher |
| `web-phone` | 4.1 / 6.6 s | |
| `web-server` | 2.0 / 4.2 s | both servers killed in turn |

A router that opens ports did so after 1.1 s over UPnP, 1.6 s over NAT-PMP and 5.1 s over PCP, and again after a new start
of the router in 12.4, 14.3 and 3.1 s in one run of `ports`. `galt` said each time what it asked for and what came of it.

### Playing

`scripts/sim.sh web-play` streams a generated clip with picture and sound, and compares what the browser shows and plays
with the clip. Each picture carries its number, and each second begins with a beep. The publisher is at home and serves
the browsers itself, through a port that its router opened. Nobody has a public address.

| Run | Browser | In time | Pictures shown | From a file | Longest stop | Behind the publisher | Sound after picture | Received per payload | Memory, first and last minute |
|---|---|---|---|---|---|---|---|---|---|
| 30 min, OBS (pass) | Chromium | 100.00% | 100.0% | 100.0% | 0.90 s | 1.23 s | -2 ms | 1.085 | 244, 272 MB (+0.3%) |
| 30 min, OBS (pass) | Firefox | 100.00% | 80.0% | 81.2% | 1.03 s | 1.18 s | +12 ms | 1.085 | 425, 421 MB (+2.8%) |
| 10 min, OBS (fail) | Chromium | 100.00% | 100.0% | 100.0% | 0.05 s | 1.18 s | -14 ms | 1.085 | 257, 283 MB (-0.4%) |
| 10 min, OBS (fail) | Firefox | 100.00% | 79.7% | 80.9% | 0.40 s | 1.39 s | -12 ms | 1.085 | 438, 418 MB (-2.4%) |
| 10 min, OBS (pass) | Chromium | 100.00% | 100.0% | 100.0% | 0.42 s | 1.19 s | -9 ms | 1.085 | 257, 288 MB (-0.0%) |
| 10 min, OBS (pass) | Firefox | 100.00% | 79.8% | 81.3% | 1.03 s | 1.22 s | -12 ms | 1.085 | 440, 399 MB (-3.4%) |
| 1 min, seed 1 (pass) | Chromium | 100.00% | 99.8% | 100.0% | 0.84 s | 1.21 s | +12 ms | 1.088 | 256, 246 MB (+3.0%) |
| 1 min, seed 1 (pass) | Firefox | 100.00% | 79.7% | 81.3% | 0.56 s | 1.28 s | +1 ms | 1.088 | 429, 451 MB (+5.3%) |
| 1 min, seed 2 (pass) | Chromium | 100.00% | 99.8% | 100.0% | 1.01 s | 1.24 s | -10 ms | 1.088 | 256, 262 MB (+7.1%) |
| 1 min, seed 2 (pass) | Firefox | 100.00% | 80.4% | 81.5% | 0.65 s | 1.27 s | +16 ms | 1.088 | 425, 450 MB (+5.0%) |
| 1 min, seed 3 (pass) | Chromium | 100.00% | 99.8% | 100.0% | 0.96 s | 1.22 s | +4 ms | 1.088 | 255, 244 MB (+3.1%) |
| 1 min, seed 3 (pass) | Firefox | 100.00% | 79.6% | 81.3% | 0.88 s | 1.25 s | +8 ms | 1.088 | 433, 452 MB (+5.2%) |

A browser on a computer has to show as many pictures as when it plays the same clip from a file, less ten percent.
Firefox leaves out about a fifth of them even then, since it draws without a graphics card here. "Sound" is how much
later than its picture a beep is heard, less the same from a file. No picture came out of order. The longest stop is the
first picture in almost every run, which stands until there is a second in the buffer. After that none stood for longer
than 0.17 s in the runs of 10 and 30 minutes. What memory did in one minute says little.

One run of ten minutes failed. All its figures here were within their limits, but in 18 of 397 pictures the piece that
is compared was further from the clip than allowed. The browsers had shown exactly what OBS sent. OBS mixes in RGB,
which smooths the edges between colors, and the comparison did not allow for that. It does now, with the same limit. Two
more runs ended without a result when the machine took the simulator's limits away, and were repeated.

Memory in the run of 30 minutes, all processes of the browser together, median of each five minutes. The mean of the
last ten may be 5% above the ten before at most:

| MB | 0-5 | 5-10 | 10-15 | 15-20 | 20-25 | 25-30 | Most | Last ten minutes |
|---|---|---|---|---|---|---|---|---|
| Chromium | 264 | 273 | 274 | 272 | 274 | 272 | 295 | +0.3% |
| Firefox | 429 | 400 | 414 | 409 | 421 | 424 | 459 | +2.8% |

Chromium stays where it is. Firefox goes up and down by about as much as it rose, so half an hour does not show whether
it would rise further.

### Between a home and a data centre

On 2026-12-26 OBS and the publisher ran in a home, behind its router, and a headless Chromium on a computer in a data
centre, which has a public address of its own. The browser learned its address from two public STUN servers, no router was
asked for a port, and iroh's public relays made the introduction. The stream took the direct path over the internet.

| 10 minutes | |
|---|---|
| Frames in time | 47,107 of 47,107, 0.14 s after publishing in the median, 1.09 s at worst |
| Pictures shown in time | 18,132 of 18,132, 1.46 s behind the publisher in the median |
| Longest stop of the picture | 0.86 s |
| First verified frame | 6.8 s after the page was opened, 7.9 s in two shorter runs. The simulator has 2.8 s |
| Received per payload | 1.085 |

It shows one good home connection, and says nothing about other routers or crowds. A browser behind a router of its own is
harder to reach, and that was only simulated.

**The first two attempts failed.** Both computers were also on the same VPN, so there were two paths. The gateway
listened to a browser only on the one that the gateway had chosen, and Chromium sent by the other. Now a gateway hears a
browser on every path from which it sent a valid check. No simulated browser had two paths. A test of the gateway has
them now.

### On a phone's link, with little processor

`web-phone`: 20 Mbit/s down, 60 ms of delay each way and 1% loss, behind carrier-grade NAT. Quarter speed was tried in
two ways: a quarter of one core for the whole browser, decoder included, and a Chromium whose page is slowed down four
times. Five minutes each, seeds 1, 2 and 3. The limits were 95% in time and that it plays on.

| Seed | Browser | In time | Shown in time | Pictures shown | Stops | Longest stop | Of one core | Received per payload |
|---|---|---|---|---|---|---|---|---|
| 1 (pass) | Chromium, quarter of a core | 100.00% | 100.00% | 97% | 1 | 0.7 s | 22% | 1.088 |
| 1 (pass) | Firefox, quarter of a core | 100.00% | 100.00% | 45% | 34 | 2.3 s | 26% | 1.089 |
| 1 (pass) | Chromium, page slowed four times | 100.00% | 100.00% | 100% | 2 | 0.9 s | 98% | 1.089 |
| 2 (pass) | Chromium, quarter of a core | 100.00% | 100.00% | 96% | 2 | 1.0 s | 23% | 1.088 |
| 2 (pass) | Firefox, quarter of a core | 100.00% | 100.00% | 46% | 17 | 1.0 s | 26% | 1.089 |
| 2 (pass) | Chromium, page slowed four times | 100.00% | 100.00% | 100% | 2 | 0.9 s | 99% | 1.089 |
| 3 (pass) | Chromium, quarter of a core | 100.00% | 100.00% | 97% | 1 | 0.9 s | 22% | 1.088 |
| 3 (pass) | Firefox, quarter of a core | 100.00% | 100.00% | 47% | 30 | 1.4 s | 26% | 1.089 |
| 3 (pass) | Chromium, page slowed four times | 100.00% | 100.00% | 100% | 2 | 0.9 s | 98% | 1.088 |

All of it came in time, and all that was shown was shown in time. With a quarter of a core Firefox leaves out half of
the pictures and stops again and again, though not for long. A real phone has a chip that decodes, which leaves much
more of its processor. So the quarter of a core is harder than that, and the slowed page is easier.

### By touch, in the background, and after a break

`web-touch` is Chromium with a phone's screen. Seconds until a live picture moves again, median and worst of three runs:

| After | Seconds |
|---|---|
| Another tab, with sound | 0.4 / 0.4 |
| Another tab, without sound | 2.1 / 2.1 |
| A line broken for 3 seconds | 5.4 / 5.5 |
| A locked phone | 2.6 / 2.8 |
| A pause | 0.4 / 0.4 |
| The button to begin was pressed | 1.1 / 1.1 |
| The phone was turned | 0.4 / 0.4 |

Ten seconds after the tab went to the background without sound, or the phone was locked, nothing was downloaded. With
sound the stream went on. All buttons were on the screen and at least 44 points high, upright and sideways.

### A full gateway

`web-full`: a publisher streams a clip and serves 32 browsers, the most it takes. 31 of them are stand-ins, which take
and confirm the stream and show nothing. The last is Chromium with the real page. What counts is every frame of all
groups that the publisher logged from beginning to end within 30 seconds. Three runs without fault on 2027-01-01, with
commit f017c01, built like the files that people download. It has the change of 0.1.13 that matters here, but not its
last repairs of the page and the gateway:

| | Limit | Seeds 3, 11, 12 |
|---|---|---|
| Browsers served, and lost meanwhile | 32, 0 | 32, 0 in each |
| Frames that each stand-in got, compared by a hash of their content | all | all 2,260 in each |
| Frames that Chromium got within 3 s of publishing | 99.9% | 100% in each |
| 95% of them within | | 0.14, 0.17, 0.19 s |
| First frame in Chromium | 10 s | 1.3, 1.4, 1.3 s |
| Pictures shown | 29 per second | 30.0 in each |
| Longest stop | 2 s | 0.03, 0.05, 0.05 s |
| Sent by the publisher | | 136 Mbit/s in each |
| Processor and memory of the publisher | | 15, 18, 19% of a core, 31 to 35 MB |

Few home lines have so much upload.

Of all eleven ordinary runs of it that day, with seeds 3, 11, 12 and 14 on a busy computer, eight were without fault, at
15 to 20% of a core. The other three had seed 3, which was without fault in four. The stand-ins all share one thread,
unlike real viewers. If other programs keep it from the processor for too long, it loses packets, and the publisher
leaves stand-ins that make no progress for eight seconds. In one of the three the stand-ins waited for a processor for
0.66 seconds of each second on average, and 16 were left. In another it was 0.74 in the worst eight seconds, and none
was left, but some missed frames. In the third, 6 were left, and the reason is not known. When the stand-ins were held
back on purpose for eight seconds, for 185 of every 200 ms, all of four runs failed, and so did four of 0.1.12 with only
the repair below. In all of the eleven, Chromium got every frame within those 3 seconds.

0.1.12 needed 74 to 82% of a core for this, since a library wrote every packet as text for a log that nobody asked for.
Nine runs with its files and seed 14: in seven the publisher left 2 to 19 stand-ins within those 30 seconds, in one only
27 had a slot at their beginning, and one was without fault. With that repair alone, in turn with four of them on the
same computer, four of four were.

### The publisher was offline

`web-outage`: the publisher's line is dead for one and for three minutes while Chromium and Firefox watch. From when the
line is back until the picture moves again, nobody touching anything, on 2026-12-30 and 31:

| Offline for | Before 0.1.9, one run | 0.1.9, five runs | 0.1.10, five runs |
|---|---|---|---|
| 1 minute | 4.0 and 4.3 s | 3.5 to 10.3 s | 3.7 to 5.1 s |
| 3 minutes | 26.0 and 26.0 s | 2.1 to 11.3 s | 3.7 to 6.3 s |

The publisher can be reached 1.5 to 4 seconds after its line is back. If an attempt of the page ends just before, the
page pauses first. Before 0.1.9 it did so for up to 30 seconds, in 0.1.9 for 5, and now for 2. The line drops all packets
here. The router and the source of the stream keep running, unlike in some real outages.

Since 0.1.14 there is also an outage of 4 seconds. On 2027-01-02, in three runs each with both browsers, the picture was
back 4.0 to 4.3 seconds after the line with 0.1.13, and 0.7 to 1.0 seconds with a build on the way to 0.1.14, which has
the shorter pauses between [repeats](#a-connection-that-is-too-slow). How much there is to gain depends on when the pause
under way would have ended.

### A line of 3 Mbit/s

`web-slow`: a line slower than the 4 Mbit/s stream. Chromium has it for itself, and Firefox shares it with a large
download.

| Median of runs / worst | Chromium alone | Firefox beside a download |
|---|---|---|
| Told that the connection is too slow, after, s | 17.3 / 17.3 | 16.6 / 17.0 |
| Stops until then | 4 / 5 | 9 / 9 |
| Longest of them, s | 3.6 / 3.9 | 3.6 / 3.6 |
| Round trip before, ms | 60 / 121 | 223 / 267 |
| Round trip while watching, ms | 266 / 270 | 265 / 270 |
| Round trip afterwards, ms | 60 / 61 | 223 / 263 |
| The other download before, Mbit/s |  | 2.8 |
| The other download while watching, Mbit/s |  | 0.3 |
| The other download afterwards, Mbit/s |  | 2.9 |
| Stream received after the message, kbit/s | 0 | 0 |

So a page on a line that is too slow takes most of it for about a quarter of a minute, and nothing afterwards until it
tries again. Until then the picture stops several times. Then the page says why. These runs are from before the page
tried again by itself. Since then the scenario also makes the line of Chromium faster, and the picture has to come back
without anybody's help.

### Finding, losing and attacking gateways

In `web` a publisher that serves no browsers, three gateways and ten browsers are behind home routers, except that four
of the browsers are behind carrier-grade NAT. A fourth gateway has a public address and one slot, and serves as helper.
Links have 10 to 40 ms of delay each way for gateways and 10 to 50 ms for browsers. The four have the link of
`web-phone`, and two of those also get only a quarter of one core. These two are reported but not judged for time. After
15 seconds the busiest gateway falls silent, and 12 seconds later the next one is killed.

In `web-hostile` three gateways cheat instead. One forges frames, one alters messages, and one holds back every fourth
group and the end of each other. A fourth is honest and loses 2% of its packets. All browsers start at one that cheats.
Then an attacker turns on the helper: some of it takes the stream without confirming it, some makes offers and stays
away, and some floods the socket. An eleventh browser joins in the middle of that and knows only the gateway under
attack.

In `web-crowd` one computer with one address is 50 browsers at a gateway with a public address and four slots. Whoever
of them finds a slot watches as a viewer does, and all others offer and stay away, again and again. After twelve seconds
Chromium comes, and 20 seconds later Firefox, each from a home of its own. **Both watched in each of 5 runs, at 30
frames per second, after 3.2 seconds in the median and 4.1 at worst.** The limit is 10 seconds. The gateway took 11% of
a core and 38 MB at most. With the version before, which had no limit for an address, neither got a frame.

The runs of the present version, on 2026-12-26. In the one that failed, a browser on a phone's link needed 5.3 seconds,
2.6 of them for the first answer through the relay. That is the [rare defect](#runs-with-other-seeds) known before, and
still open:

| Scenario | Passed | Limits missed |
|---|---|---|
| `ports` | 3 of 3 | none |
| `web` | 2 of 3 | seed 1: first frame within 5 s |
| `web-hostile` | 3 of 3 | none |
| `web-crowd` | 5 of 5 | none |
| `web-pairs` | 3 of 3 | none |
| `web-play` | 3 of 3 | none |
| `web-phone` | 3 of 3 | none |
| `web-touch` | 3 of 3 | none |
| `web-slow` | 3 of 3 | none |

In `web-hostile` no browser stayed longer than 9.0 seconds with gateways that cheat. The limit is 16, since the page
judges a gateway every 8 seconds and leaves it after twice that at the latest. The figures below are from the version
before.

| Check | Limit | `web` | `web-hostile` |
|---|---|---|---|
| Runs that passed | all | 3 of 3 | 3 of 3 |
| First verified frame, s | 5 | 2.8 / 4.4 | 2.6 / 3.7 |
| Gap after a gateway was lost, or found to cheat, s | 5 | 2.8 / 4.4 | 0.3 / 0.5 |
| Longest gap while browsers settle, s | 5 | 0.1 / 0.5 | 1.4 / 2.6 |
| Longest gap in the steady time, s | | 0.12 / 0.49 | 0.27 / 0.52 |
| Relayed in the steady time, of what browsers got | none of it media | 0.030% at most | 0.131% at most |
| Checking, of a core | 10% | 0.7 / 1.0% | 1.6 / 2.1% |
| Memory of a gateway, MB | 128 | 27 | 40 |

| `web`, seconds, median / worst | Chromium, home | Firefox, home | Chromium, carrier | Firefox, carrier |
|---|---|---|---|---|
| First frame | 2.1 / 2.8 | 2.9 / 3.2 | 3.4 / 4.4 | 3.7 / 4.1 |
| Longest gap after losing the gateway | 2.5 / 3.4 | 2.9 / 3.1 | 4.0 / 4.4 | 3.5 / 4.1 |
| Longest gap otherwise | 0.11 / 0.13 | 0.12 / 0.13 | 0.32 / 0.32 | 0.38 / 0.49 |

### Router pairs

`web-pairs` tries every pair of these routers with both browsers. From the start of loading the page to the first frame,
seconds, median of 3 runs. "No" means that it never worked, in any run. No pair worked only sometimes. A run counts as
passed if the pairs of public and home routers with somebody who helps, and a router that opened a port with every
browser that can send UDP, had a frame within 5 seconds, if under 500 kB went through the relay in every network, and if
the computer kept up. When the other pairs had their first frame is only reported.

With an open gateway that helps, or with STUN servers in the settings of the page:

| Gateway, browser | Public | Home | Carrier-grade NAT | Symmetric NAT | No UDP |
|---|---|---|---|---|---|
| Public | 2.5 | 3.1 | 2.7 | 2.5 | no |
| Home | 3.0 | 2.9 | 2.9 | no | no |
| Carrier-grade NAT | 2.5 | 3.4 | 3.0 | no | no |
| Symmetric NAT | 2.4 | no | no | no | no |
| No UDP | no | no | no | no | no |

These are the same pairs that work between two nodes. The rows for home and carrier-grade NAT were also tried with STUN
servers of the settings in place of a helper: the same pairs worked, in 2.1 to 4.1 s.

**With nobody who helps**, a gateway with a public address and one whose router opened a port reach every browser that
can send UDP, and all others reach nobody. For a browser does not know its own address then, and does not tell the page
the one that it has.

| Gateway, browser | Public | Home | Carrier-grade NAT | Symmetric NAT | No UDP |
|---|---|---|---|---|---|
| Public | 2.4 | 3.2 | 2.8 | 2.4 | no |
| Home, router opened a port | 2.9 | 2.9 | 2.9 | 2.5 | no |
| Home | no | no | no | no | no |
| Carrier-grade NAT | no | no | no | no | no |
| Symmetric NAT | no | no | no | no | no |
| No UDP | no | no | no | no | no |

### A router that opens ports

`ports` runs miniupnpd, which many real routers have, as the router of a home, with one protocol at a time. Seconds
until anybody could reach the gateway, median and worst
of 3 runs:

| Protocol, median / worst | Open after the start | Open again after the router started anew |
|---|---|---|
| UPnP | 1.2 / 1.2 | 15.0 / 18.1 |
| NAT-PMP | 1.6 / 1.6 | 12.5 / 14.0 |
| PCP | 5.2 / 5.2 | 3.1 / 3.1 |

Without browsers, and with `--no-port-mapping`, no port was ever opened. Nor was one left at the end.

### Cost in a browser

| While watching in `web`, median / worst | Chromium | Firefox | Chromium, quarter of a core | Firefox, quarter of a core |
|---|---|---|---|---|
| Checking, % of a core | 0.7 / 0.8 | 0.8 / 1.0 | 0.7 / 0.7 | 0.7 / 0.8 |
| Whole browser, % of a core | 7 / 9 | 8 / 11 | 8 / 9 | 13 / 15 |
| Wakeups of all its processes, per second | 2008 / 2549 | 3846 / 4632 | 2468 / 2528 | 4814 / 4938 |
| Memory at its peak, MB | 236 / 577 | 438 / 558 | 244 / 247 | 414 / 426 |
| First frame, s | 2.2 / 4.4 | 3.0 / 4.1 | 6.0 / 6.0 | 9.1 / 9.5 |
| Frames per second | 30.0 / 29.9 | 30.0 / 29.7 | 30.1 / 29.7 | 31.1 / 30.5 |

### Runs with other seeds

The version with the repair for two paths ran once more with seeds that nobody had used before: `web` and `web-pairs` 54,
and `web-play`, `web-phone`, `web-touch`, `web-slow` and `ports` 51 all passed. `web-hostile` passed two of four runs, 54
and 55. The other two, both with seed 54, failed one check each:

- **Nobody stays with a hostile gateway.** A browser with a quarter of a core could not keep up, tried the gateway that
  holds frames back, left it after 3.4 seconds and stayed with an honest one. The check counts every frame after a
  certain moment, and this visit crossed it. Since then the check is how long anybody stays.
- **First frame within 5 s.** One browser on a phone-class link needed 6.9 s, 3.8 of them to open its connection. That
  is rare: 1 of 42 connections in these runs took over 2 seconds, and 2 of 120 before the repair, 3.9 s at worst. Lost
  packets of the handshake are the likely cause. **This is an open defect.**

### Runs that failed on the way

The figures above are of all runs with the final version. Before it, these failed, of those that ran to a verdict:

| | `web` | `web-hostile` | `web-pairs` | `web-play` | `web-phone` | `web-touch` | `ports` |
|---|---|---|---|---|---|---|---|
| Before there was a player | 14 of 29 | 2 of 9 | 2 of 6 | | | | |
| With the player | none of 4 | 7 of 14 | none of 1 | 5 of 8 | 1 of 2 | 2 of 4 | 10 of 11 |

Two more runs of `web-play` were invalid, since OBS took the whole machine. OBS draws with two threads since then.

What they showed, beside mistakes in the scenarios themselves:

- **Browsers dropped by mistake.** A gateway reads up to 32 packets in one go, but its encryption library gave up on a
  connection with 30 unread ones. It caused gaps of up to 7.5 seconds.
- **Gateways that did not know their address** for up to 15 seconds. The relay may clear a certain bit in QUIC packets,
  and the gateway took those for something else. No browser found a home gateway until then.
- **Chromium could not use a gateway with a public address**, since that gateway also named itself as helper.
- **Honest gateways were barred or left** for what others did: by a browser that was slow or had slept, or after a
  hostile gateway had held frames back. At worst the page said that the connection was too slow, on a line that was fast
  enough.
- **Bad choices after a loss.** Browsers turned to gateways that were full, or had just lost the stream themselves.
- **Ports of the router.** The library that asks for them did not notice a router that started anew, and changed the
  port with each renewal over PCP.
- **Seconds behind for minutes** after a pause or a short break of the line.
- **A new browser profile.** Chromium makes a certificate database before the very first secure connection of a profile,
  which took up to a second here. The simulator supplies the empty database that a used browser has.

### What it costs `galt`

A node that serves no browsers offers no protocol for browsers, opens no socket for them and asks no router for anything.
The program itself grew:

| `galt` | Before browsers | Now |
|---|---|---|
| Size without debug information, MB | 16.6 | 20.8 |
| Size as built, with line tables, MB | 93.6 | 116.1 |

The first gateway for browsers brought 2.6 MB of the 4.2. The rest came since, with the library that asks routers. In
one round on a day when the machine was slower, a clean release build took 65.8 s without browsers and 68.2 s with the
first gateway. In another round it took 52.7 s with the first gateway and 62.0 s now, and 361 and 443 s of processor
time.

The scenarios for nodes, with nobody using a browser. The limits are those of [the swarm](swarm.md#measured-results):

| Scenario | Verdicts, seeds 1, 2, 3 | Full stream | Delay of 95% of frames, s | Limits missed |
|---|---|---|---|---|
| `nat` | pass, pass, pass | 20 of 20, 20 of 20, 20 of 20 | 0.97, 0.84, 0.90 | none |
| `phone` | pass, pass, fail | 20 of 20, 20 of 20, 20 of 20 | 0.89, 1.08, 1.16 | seed 3: a viewer without children takes at most 5% of a core and 64 MB |
| `base` | pass, pass, pass | 50 of 50, 50 of 50, 50 of 50 | 1.10, 1.37, 1.29 | none |
| `vanish` | pass, pass, pass | 44 of 44, 44 of 44, 44 of 44 | 1.72, 2.10, 3.04 | none |
| `leeches` | pass, pass, pass | 50 of 50, 50 of 50, 50 of 50 | 1.20, 1.11, 1.53 | none |
| `hostile` | pass, fail, pass | 45 of 45, 45 of 45, 45 of 45 | 1.95, 1.74, 1.58 | seed 2: every hostile peer had children to attack; seed 2: nobody kept a peer that sent a bad frame |
| `hostile-top` | fail, fail, fail | 42 of 45, 34 of 45, 42 of 45 | 2.94, 3.80, 3.09 | seed 1: full stream; seed 2: full stream; seed 3: full stream |
| `small` | pass, pass, pass | 2 of 2, 2 of 2, 2 of 2 | 0.15, 0.17, 0.13 | none |
| `tree` | pass, pass, pass | 6 of 6, 6 of 6, 6 of 6 | 0.57, 0.48, 0.51 | none |
| `control` | pass, pass, pass | 0 of 50, 0 of 50, 0 of 50 | missing, missing, missing | none |
| `links` | pass, pass, pass |  |  | none |
| `pairs` | pass, pass, pass |  |  | none |

- **`phone`**: one viewer without children used 5.03% of a core. This limit is [known to be missed at
  times](swarm.md#phones). In turn with the version before, on seeds 3, 1, 2 and 3 again, that one passed all four runs
  with 4.8% at worst, and this one failed one with 5.2%. Over all viewers of these runs the mean was 4.7 and 4.9%, and
  single runs were between 3.5 and 5.7% with either. So there is no sign of a difference.
- **`hostile`**: with seed 2 one of the five attackers had no child when it turned, so that its attack was not tried,
  which counts as a failure. Nobody kept a hostile peer, and no bad frame was played. The same seed passed three more
  times.
- **`hostile-top`** did not always pass then. [It does since](swarm.md#attackers-next-to-the-publisher). To see whether
  it got worse, three programs ran in turn, three times with each seed: the one before browsers passed 4 of 9 runs, with
  16 of 45 viewers at worst, the one with the first gateway 3 of 9 with 37 at worst, and this one 7 of 9 with 33 at
  worst. In three more runs of this one, one passed, and the worst had 14.

## IPv6

The socket for browsers uses IPv4 only. IPv6 would help most where a carrier shares one IPv4 address among many, but it
is no small change. It takes:

- a second socket, or one for both, and a second question to the relay about its public address;
- answers to STUN requests over IPv6, and helpers that give one address of each kind;
- both kinds of address in the link, in announcements and in the description of a connection, where the code now takes
  only IPv4, and limits on how many a side may name;
- an opening in the router's firewall instead of a mapping, which only PCP and some UPnP routers offer;
- a simulated network with both, to test what happens when one of them is broken.

A browser on a network with only IPv6 cannot watch now, unless its provider translates addresses.

## What was not tested

- **Only one real phone**, with Android, for about ten minutes on 2026-12-27, and no battery. With version 0.1.1 Chrome
  played over mobile data for 20 seconds, about nine seconds behind. With versions in between the page gave up after 25 and
  99 seconds. Since the [last changes](#a-connection-that-is-too-slow) it played for four and a half minutes, until it was
  closed. The line held packets back for 0.25 to 0.7 seconds 28 times, and nothing was repeated for that. The publisher
  measured this. How far behind the picture was is not known.
  On the Wi-Fi of the publisher no packet of Chrome arrived there, though others did. Vanadium showed nothing on any
  network. It is said to block direct connections unless told otherwise, and Chromium with that setting fails in the
  same way.
- **No real iPhone.** On 2026-12-28 the public page of version 0.1.2 ran in Apple's simulator, with the publisher on the
  same Mac. In an app with nothing but a web view, a simulated iPhone 16 Pro with iOS 18.5 and an iPhone 17 Pro with iOS
  26.5 played for over a minute after Play was pressed by a script. In an earlier run, on the second, something paused the
  picture after five seconds, and the page did not notice. What it was is not known. Now the page offers Play again. In
  the simulated Safari itself the page connected and offered Play, but nobody pressed it with success there. Sound was not
  measured, and neither was any network but the Mac's own.
- **Safari on a Mac**, 27.0.1 and 27.2, played the same page for 20 seconds at a time, the first picture after 2.8 to 4.4
  seconds. Over the internet it played from some rented Macs and not from others, whose network let nothing through.
  WebKitGTK 2.54.3, the build of WebKit for Linux, is not Safari. The one of nixpkgs has no WebRTC, so the page says there
  that this browser cannot show the broadcast.
- **Chrome on Android in a simulation.** The emulator comes only with the Android SDK, whose license somebody has to accept, and an
  image of the system with Chrome comes under Google's terms too. With both, it should be possible to try the page there
  without an account.
- Two real homes, each behind its own router. Also more than one pair of real networks, and Firefox between them.
- Real home routers. Ports were opened only by miniupnpd, on a simulated router.
- IPv6. The socket for browsers uses IPv4 only.
- More than 11 real browsers at once. Of the [32 at one gateway](#a-full-gateway) 31 were stand-ins.
- Browsers with their own power saving, which may stop a page in the background altogether.