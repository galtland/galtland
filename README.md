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

The link contains the publisher's IP addresses, and a publisher sees the address of every viewer.

## Development

Everything runs in the Nix dev shell:

```sh
nix develop
scripts/ci-local.sh   # formatting, clippy, tests and the wasm check
```

## The 2022 code

galtland began in 2022 as a libp2p application with desktop and browser frontends. That code was replaced, not
ported. It is kept on the branch `archive/2022`.

## License

AGPL-3.0-only. See [LICENSE](LICENSE).
