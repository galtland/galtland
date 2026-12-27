# galtland

galtland is an experiment in peer-to-peer live streaming: viewers carry a signed stream to each other, without
trusting each other. It is a research prototype. Do not rely on it for anything.

You stream from OBS, share a link, and others watch it in a window. Viewers on ordinary connections and behind home
routers pass the stream on among themselves, so the publisher uploads it only two or three times. How well that works
was measured mostly on a simulated network, and between two real homes. It runs on Linux, and viewers can also watch in
a browser. The page is made for phones too, but **no real phone has tried it yet**. There is no app for phones, no
discovery, recording or payment.

## Stream from OBS

You need [Nix](https://nixos.org/download/) with flakes, and OBS. In this repository:

```sh
nix develop
cargo run --release --bin galt -- publish --rtmp --key ~/my-channel.key
```

It prints the link to share, and the server and stream key to enter in OBS under Settings > Stream, with the service
"Custom...". Then open Settings > Output, choose the Output Mode "Advanced", and set the Keyframe Interval to 1 s. Press
Start Streaming.

The link stays the same when OBS stops and starts again. With `--key FILE` the stream key does too, even after a restart
of `galt`. The video has to be H.264 and the audio AAC, which are the defaults of OBS. `galt` says so if something does
not fit. Say `--bitrate` if you send more than 4 Mbit/s, and `--upload-kbit` if you can upload more or less than 12
Mbit/s.

Without `--rtmp`, `publish` sends a generated test signal without a picture.

## Watch

```sh
nix develop
cargo run --release --bin galt -- play 'galt:...'
```

A window opens with the first picture. Close it to stop. `galt` shows the picture with `mpv`, which the dev shell brings
along.

A viewer that says how much it can upload also passes the stream on to others. `watch` does the same without a window
and prints how many frames arrived in time, and `relay` only passes on:

```sh
cargo run --release --bin galt -- play 'galt:...' --upload-kbit 10000
cargo run --release --bin galt -- watch 'galt:...'
cargo run --release --bin galt -- relay 'galt:...' --upload-kbit 10000
```

The link contains the publisher's IP addresses, and nodes that serve or watch the same stream see each other's.

### Behind home routers

Nodes find each other through relay servers, by default the public ones of the iroh project. Those only introduce
nodes: they see addresses, and video never goes through them. Many networks then allow a direct
connection. If yours allows none, `galt` says so and exits.

`--server HOST` uses [a server of your own](#a-server-of-your-own) instead, and the link says so to everybody else.
`--no-relay` contacts none, for nodes with public addresses or on one network. The clocks of all computers must be
right to about 2 seconds.

### In a browser

```sh
cargo run --release --bin galt -- publish --rtmp --browsers=2
scripts/build-page.sh      # writes the page to target/page, for any web server
```

`--browsers` lets any node serve browsers too, and prints a link for the page. The page takes the stream straight from
such nodes over WebRTC, checks every frame, and plays it in the browser's own player. It uses the same relays to meet
them, and no other servers.

**With `--browsers`, `galt` asks your router to open one UDP port**, so that browsers get through without anybody's
public address, and closes it when it stops. `--no-port-mapping` turns that off. Whoever passes the stream to a browser
sees its IP address. Trust the page only as far as whoever serves it: see [docs/browser.md](docs/browser.md).

### A server of your own

```sh
nix build .#server-archive      # a program for any Linux with systemd, the page, and what installs both
```

`galt-server` introduces nodes and browsers to each other and serves the page, so that a broadcast needs nobody else's
servers. It never has media, limits what each address may take, and writes no address down. A small virtual server and a
domain name are enough. A broadcast can name up to three, and goes on when one of them fails. Updating it is one step,
and so is going back. [docs/server.md](docs/server.md) says how to set it up, what its owner could learn, and what was
measured. **No such server runs in public yet.**

## Layout

- `galtcore`: identifiers, signing, wire and media formats, and per-peer checks. No I/O, and it builds for
  `wasm32-unknown-unknown`.
- `galtcli`: the `galt` program and its networking, on [iroh](https://github.com/n0-computer/iroh).
- `galtweb`: the web page and its player, with `galtcore` and iroh compiled to WebAssembly.
- `galtserver`: the `galt-server` program. `packaging` has its service, and tests of it on virtual machines.
- `galtsim`: runs real `galt` processes and browsers on a simulated network and judges what they measured. It needs
  unprivileged user namespaces, not root.
- [docs/media.md](docs/media.md): what is taken from OBS, the media format, the player, and what a hostile publisher can
  do.
- [docs/browser.md](docs/browser.md): watching in a browser: how it works, what a hostile gateway, browser or page can
  do, and measured results.
- [docs/server.md](docs/server.md): a server of your own.
- [docs/swarm.md](docs/swarm.md): the protocol, what it protects against, what it does not, and measured results.

## Development

Everything runs in the Nix dev shell:

```sh
nix develop
scripts/ci-local.sh        # formatting, clippy, tests and the checks for the browser
scripts/sim.sh links       # do the simulated links limit rate, delay and loss?
scripts/sim.sh control     # 50 viewers on one publisher: must fail to get the full stream
scripts/sim.sh small       # 2 viewers on one publisher: must get it in time
scripts/sim.sh tree        # 6 viewers that serve each other: a quick check
scripts/sim.sh base        # 50 viewers that serve each other
scripts/sim.sh vanish      # nodes with children fall silent, first one and then five at once
scripts/sim.sh leeches     # 10 of 50 cannot upload, and join first
scripts/sim.sh farther     # routes get 100 ms longer in mid-stream
scripts/sim.sh hostile     # 5 of 50 alter, reorder, replay, forge or withhold frames
scripts/sim.sh hostile-top # the same with two of them next to the publisher
scripts/sim.sh pairs       # which routers let two nodes connect directly, and how fast?
scripts/sim.sh nat         # 20 viewers behind home, carrier-grade and symmetric NAT
scripts/sim.sh phone       # the same with six phone-class viewers, one of which changes networks
scripts/sim.sh narrow      # a publisher whose line carries less than it assumes
scripts/sim.sh web         # 10 real browsers behind routers, while two of their gateways vanish
scripts/sim.sh web-hostile # the same with gateways that cheat, and browsers that attack
scripts/sim.sh web-crowd   # one address with 50 browsers at a gateway with 4 slots, and people who come later
scripts/sim.sh web-pairs   # which routers let a browser reach a gateway?
scripts/sim.sh web-play    # do browsers show the right pictures in time, with the sound that belongs to them?
scripts/sim.sh web-phone   # the same on a phone's link with a quarter of the speed
scripts/sim.sh web-touch   # a phone's screen: touch, turning, another tab, a locked phone, a line that breaks
scripts/sim.sh web-slow    # a line slower than the stream, and what else is on it
scripts/sim.sh web-far     # the first picture, over relays as far away as the public ones
scripts/sim.sh ports       # does a router open its port, and close it in the end?
scripts/sim.sh web-server  # two servers of our own, killed in turn while people watch
scripts/sim.sh server-crowd # 200 viewers come to a server within a minute
scripts/sim.sh server-abuse # somebody sends media through a server, and floods a node with introductions
nix flake check            # sets the server up on virtual machines, updates it and goes back
scripts/check-arm64.sh     # builds galt for 64-bit ARM Linux
```

Those with browsers fetch Chromium and Firefox from nixpkgs first. `web-pairs` takes four minutes, and the others up to
three. A scenario prints a verdict and writes its measurements to `results/` as JSON. Run one at a time on a quiet
machine: a run is invalid if the simulator itself fell behind. `phone` and most of those with browsers use cgroups,
which works without root in a unit of your own: `systemd-run --user --pty -d -p Delegate=yes scripts/sim.sh phone`.

## The 2022 code

galtland began in 2022 as a libp2p application with desktop and browser frontends. That code was replaced, not
ported. It is kept on the branch `archive/2022`.

## License

AGPL-3.0-only. See [LICENSE](LICENSE).
