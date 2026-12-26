# galtland

galtland is an experiment in peer-to-peer live streaming: viewers carry a signed stream to each other, without
trusting each other. It is a research prototype. Do not rely on it for anything.

You stream from OBS, share a link, and others watch it in a window. Viewers on ordinary connections and behind home
routers pass the stream on among themselves, so the publisher uploads it only two or three times. How well that works
was measured mostly on a simulated network, and between two real homes. It runs on Linux. There is no app for phones, no
discovery, recording or payment. A web page can already receive a stream and check every frame, but **it has no player
yet**.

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

`--relay URL` names relays of your own. A node contacts no others, so all nodes of a broadcast need the same list.
`--no-relay` contacts none, for nodes with public addresses or on one network. The clocks of all computers must be
right to about 2 seconds.

### In a browser, without a player so far

```sh
cargo run --release --bin galt -- relay 'galt:...' --upload-kbit 60000 --browsers
scripts/build-page.sh      # writes the page to target/page, for any web server
```

`--browsers` lets a node serve browsers too, and prints a link for the page. The page takes the stream straight from
such nodes over WebRTC. It uses the same relays to meet them, and no other servers. One of the nodes needs a public
address. Trust the page only as far as whoever serves it: see [docs/browser.md](docs/browser.md).

## Layout

- `galtcore`: identifiers, signing, wire and media formats, and per-peer checks. No I/O, and it builds for
  `wasm32-unknown-unknown`.
- `galtcli`: the `galt` program and its networking, on [iroh](https://github.com/n0-computer/iroh).
- `galtweb`: the web page, with `galtcore` and iroh compiled to WebAssembly.
- `galtsim`: runs real `galt` processes and browsers on a simulated network and judges what they measured. It needs
  unprivileged user namespaces, not root.
- [docs/media.md](docs/media.md): what is taken from OBS, the media format, the player, and what a hostile publisher can
  do.
- [docs/browser.md](docs/browser.md): watching in a browser: how it works, what a hostile gateway, browser or page can
  do, and measured results.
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
scripts/sim.sh hostile     # 5 of 50 alter, reorder, replay, forge or withhold frames
scripts/sim.sh hostile-top # the same with two of them next to the publisher: does not always pass yet
scripts/sim.sh pairs       # which routers let two nodes connect directly, and how fast?
scripts/sim.sh nat         # 20 viewers behind home, carrier-grade and symmetric NAT
scripts/sim.sh phone       # the same with six phone-class viewers, one of which changes networks
scripts/sim.sh web         # 10 real browsers behind routers, while two of their gateways vanish
scripts/sim.sh web-hostile # the same with gateways that cheat, and browsers that attack
scripts/sim.sh web-pairs   # which routers let a browser reach a gateway?
scripts/check-arm64.sh     # builds galt for 64-bit ARM Linux
```

The three with browsers fetch Chromium and Firefox from nixpkgs first, and `web-pairs` takes four minutes. A scenario
takes up to two minutes otherwise, prints a verdict and writes its measurements to `results/` as JSON. Run one at a
time on a quiet machine: a run is invalid if the simulator itself fell behind. `phone` limits processor and memory
through cgroups, which works without root in a unit of your own: `systemd-run --user --pty -d scripts/sim.sh phone`.

## The 2022 code

galtland began in 2022 as a libp2p application with desktop and browser frontends. That code was replaced, not
ported. It is kept on the branch `archive/2022`.

## License

AGPL-3.0-only. See [LICENSE](LICENSE).
