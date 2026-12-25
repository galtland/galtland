# galtland

galtland is an experiment in peer-to-peer live streaming: viewers carry a signed stream to each other, without
trusting each other. It is a research prototype. Do not rely on it for anything.

The current milestone asks one question by measurement: can viewers on ordinary connections relay a live stream among
themselves on a simulated network? There is no camera, codec, player, browser support, NAT traversal, discovery or
payment yet. The media is a generated test signal.

## Layout

- `galtcore`: identifiers, signing, wire format and per-peer checks. No I/O, and it builds for
  `wasm32-unknown-unknown`.
- `galtcli`: the `galt` program and its networking, on [iroh](https://github.com/n0-computer/iroh).
- `galtsim`: runs real `galt` processes on a simulated network and judges what they measured. It needs unprivileged
  user namespaces, not root.
- [docs/swarm.md](docs/swarm.md): the protocol, what it protects against, what it does not, and measured results.

## Try it

Publish a generated 4 Mbit/s test signal. The first line printed is a link:

```sh
nix develop
cargo run --release --bin galt -- publish
```

Watch it from another terminal, or from another machine that can reach the publisher directly:

```sh
cargo run --release --bin galt -- watch 'galt:...'
```

A viewer that says how much it can upload also passes the stream on to others. A relay does the same without playing:

```sh
cargo run --release --bin galt -- watch 'galt:...' --upload-kbit 10000
cargo run --release --bin galt -- relay 'galt:...' --upload-kbit 10000
```

The link contains the publisher's IP addresses, and nodes that serve or watch the same stream see each other's.

## Development

Everything runs in the Nix dev shell:

```sh
nix develop
scripts/ci-local.sh        # formatting, clippy, tests and the wasm check
scripts/sim.sh links       # do the simulated links limit rate, delay and loss?
scripts/sim.sh control     # 50 viewers on one publisher: must fail to get the full stream
scripts/sim.sh small       # 2 viewers on one publisher: must get it in time
scripts/sim.sh tree        # 6 viewers that serve each other: a quick check
scripts/sim.sh base        # 50 viewers that serve each other
scripts/sim.sh vanish      # nodes with children fall silent, first one and then five at once
scripts/sim.sh leeches     # 10 of 50 cannot upload, and join first
scripts/sim.sh hostile     # 5 of 50 alter, reorder, replay, forge or withhold frames
scripts/sim.sh hostile-top # the same with two of them next to the publisher: does not always pass yet
```

A scenario takes about 80 seconds, prints a verdict and writes its measurements to `results/` as JSON. Run one at a
time on a quiet machine: a run is invalid if the simulator itself fell behind.

## The 2022 code

galtland began in 2022 as a libp2p application with desktop and browser frontends. That code was replaced, not
ported. It is kept on the branch `archive/2022`.

## License

AGPL-3.0-only. See [LICENSE](LICENSE).
