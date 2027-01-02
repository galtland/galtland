# Development

## Layout

- `galtcore`: identifiers, signing, wire and media formats, and per-peer checks. No I/O, and it builds for
  `wasm32-unknown-unknown`.
- `galtcli`: the `galt` program and its networking, on [iroh](https://github.com/n0-computer/iroh).
- `galtweb`: the web page and its player, with `galtcore` and iroh compiled to WebAssembly.
- `galtserver`: the `galt-server` program. `packaging` has its service, and tests of it on virtual machines.
- `vendor`: dcsctp 0.1.18 and iroh 1.7.0, each with [a change of ours](../vendor/README.md).
- `galtsim`: runs real `galt` processes and browsers on a simulated network and judges what they measured. It needs
  unprivileged user namespaces, not root.

## Commands

Everything runs in the Nix dev shell:

```sh
nix develop
scripts/ci-local.sh        # formatting, clippy, tests, the browser, and the changed libraries
scripts/ci-local.sh fmt    # only one of them: fmt, clippy, test, wasm, page or vendor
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
scripts/sim.sh web-full    # a gateway with 32 browsers, the most it takes, one of them real
scripts/sim.sh web-pairs   # which routers let a browser reach a gateway?
scripts/sim.sh web-play    # do browsers show the right pictures in time, with the sound that belongs to them?
scripts/sim.sh web-phone   # the same on a phone's link with a quarter of the speed
scripts/sim.sh web-touch   # a phone's screen: touch, turning, another tab, a locked phone, a line that breaks
scripts/sim.sh web-slow    # a line slower than the stream, and what else is on it
scripts/sim.sh web-outage  # the publisher is offline for seconds or minutes while people watch in a browser
scripts/sim.sh web-far     # the first picture, over relays as far away as the public ones
scripts/sim.sh outage      # a line that is dead for up to a minute, and who comes just after
scripts/sim.sh ports       # does a router open its port, and close it in the end?
scripts/sim.sh web-server  # two servers of our own, killed in turn while people watch
scripts/sim.sh server-crowd # 200 viewers come to a server within a minute
scripts/sim.sh server-abuse # somebody sends media through a server, and floods a node with introductions
nix flake check            # follows the README on a clean virtual machine, and sets the server up on others
```

Those with browsers fetch Chromium and Firefox from nixpkgs first. `web-pairs` takes four minutes, and the others up to
three. A scenario prints a verdict and writes its measurements to `results/` as JSON. Run one at a time on a quiet
machine: a run is invalid if the simulator itself fell behind, and `web-full` also if it failed and its stand-ins waited
for a processor for more than half a second of each second, all their threads together, in some stretch of eight seconds
or a little more. `phone` and most of those with browsers use cgroups, which works without root in a unit of your own:
`systemd-run --user --pty -d -p Delegate=yes scripts/sim.sh phone`.

`vendor` downloads the published versions of the two libraries in `vendor/` from crates.io.

GitHub runs the parts of `scripts/ci-local.sh` for the last commit of a push to `master`, and for a pull request as it
would be merged, unless it was told to skip them or waits for an approval. The simulations do not run there.

## Try it

Two `galt` on one computer, without any server or router. The signal is generated:

```sh
cargo run --release --bin galt -- publish --test-signal --no-relay --bind 127.0.0.1:0
cargo run --release --bin galt -- watch 'galt:...' --no-relay --bind 127.0.0.1:0
```

`watch` is `play` without a window. It prints how many frames arrived in time.

## Make a release

Anybody can build the files that people download, on any x86-64 computer with Nix, and gets the same bytes from the same commit:

```sh
# One archive for each kind of processor, in a new folder.
nix build .#galt && mkdir release && cp result/* release && scripts/sign-release.sh KEY release
```

`KEY` is an SSH key that signs nothing else: `ssh-keygen -t ed25519 -C galtland -f KEY`. It stays away from the internet,
and from the computer that builds. The script writes `SHA256SUMS` and one `.sig` for each archive.

Each archive has the program and `LICENSES.txt`, with the licenses of galtland and of everything by others in it. The page
has its own at `/licenses.txt`. `scripts/licenses.py` prints them from the locked sources.

The two archives, their signatures and `SHA256SUMS` go into a release on GitHub, where [README.md](../README.md) sends
people. The README has the public key because whoever replaces a file could replace a key beside it as well.

A signature says who made a file, not how old it is. `./galt --version` prints the commit.

## The first stream on a clean machine

`nix build .#checks.x86_64-linux.first-stream -L` starts Debian 12 as Debian makes it, without internet. An ordinary user
there checks the download, runs the commands of the README as they stand, enters into an encoder what `galt` says, and
somebody opens the link in Chromium. A changed file, and one signed with another key, are refused. Put in for the real
world: a throwaway key, a server with a certificate of its own, `ffmpeg` for OBS, and names in a file for DNS.

From the first command to five seconds of picture this took 24 s. A person takes longer, so their time is counted from
the steps, on 2026-12-27:

| Step | How it is counted | Seconds |
|---|---|---|
| Read the README up to the stream | 415 words, 200 a minute | 125 |
| Read what `galt` says | 184 words | 55 |
| Download the archive, its signature and `SHA256SUMS` | 3 times 10 s, and 9 MB at 10 Mbit/s | 38 |
| Check, unpack and start | 4 commands to copy, paste and look at, 20 s each | 80 |
| Fill in OBS | 2 pages of the settings and 6 values, 10 s each | 80 |
| Start streaming, copy the link and send it | | 30 |
| The other person opens it | | 10 |
| What the machine needs | as above | 24 |
| **Together** | | **442, or 7.4 minutes** |

The aim is 10 minutes. The other 2.6 are for installing OBS, if it is not there: that was not tried, and on a slow line
it takes longer. Somebody has to run a server already. No person has tried any of this yet.

## The 2022 code

galtland began in 2022 as a libp2p application with desktop and browser frontends. That code was replaced, not
ported. It is kept on the branch `archive/2022`.
