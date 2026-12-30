# Changed libraries

## dcsctp

The sources of [dcsctp](https://github.com/webrtc/dcsctp) 0.1.18 as published on crates.io, without its examples and
project files, under its own license, [Apache-2.0](dcsctp/LICENSE). Every change of ours is marked with "Changed for
galtland":

- `handle_sack` in `src/tx/retransmission_queue.rs`: when new data is confirmed, the window rises to `cwnd_mtus_min` at
  least.
- The description of that option in `src/api/mod.rs`, and two tests, which set it to 1.

After a timeout, the published version sends one packet and doubles the window with each round trip, up to half of what
it was before. A second timeout before that leaves a limit of four packets, and beyond it the window grows by one packet
per round trip. A stream of 4 Mbit/s on a route of 330 ms there and back needs about 140, so it does not get going again
until a loss is noticed, after which `cwnd_mtus_min` holds. In simulations it was up to 20 s late after everything was
lost for 0.8 s.

The change is ours alone. It can go once a published version does the same.

## iroh

The sources of [iroh](https://github.com/n0-computer/iroh) 1.7.0 as published on crates.io, without its examples, tests
and project files, under its own licenses, [MIT](iroh/LICENSE-MIT) or [Apache-2.0](iroh/LICENSE-APACHE), and
[BSD-3-Clause](iroh/LICENSE-BSD3) for some parts. Our change is marked with "Changed for galtland":

- `build_backoff` in `src/socket/transports/relay/actor.rs`: the pause between two attempts to reach a relay grows to 3
  seconds at most, and some random time on top. In the published version it is 16.

After an outage of a minute nobody new could find a node before that pause was over, up to half a minute after the line
was back: see [the measurements](../docs/swarm.md#a-line-that-is-dead-for-a-while). There is no way to end it from
outside. The change can go once a published version tries again as soon as the network is back, which is
[issue 4690](https://github.com/n0-computer/iroh/issues/4690) there.
