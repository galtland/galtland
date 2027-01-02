# Changed libraries

`musl` has only the license of the C library that Rust puts into `galt` and `galt-server`, and in `NOTICES` what single
files of its sources say about their authors, for x86-64 and 64-bit ARM.

`dcsctp.patch` and `iroh.patch` say how the two differ from the published versions. `scripts/vendor.sh` downloads those,
checks their sums, and fails if the patches say anything else than what it finds. It compares text by the line and other
files by their hash, also the files that only we have, and which are links or can be run. It is part of the gate. After a
change on purpose, `scripts/vendor.sh --write` writes both anew. So a changed file in `dcsctp` or `iroh` also shows in
these files, or in the script. Whether such a change is good only a review can say. What else decides what is built, such
as `musl`, `Cargo.toml` and `Cargo.lock`, is not compared.

## dcsctp

The sources of [dcsctp](https://github.com/webrtc/dcsctp) 0.1.18 as published on crates.io, without its examples and
project files, under its own license, [Apache-2.0](dcsctp/LICENSE). Every change of ours is marked with "Changed for
galtland":

- `handle_sack` in `src/tx/retransmission_queue.rs`: when new data is confirmed, the window rises to `cwnd_mtus_min` at
  least.
- The description of that option in `src/api/mod.rs`, and two tests, which set it to 1.
- `get_backoff_duration` in `src/timer.rs`: a limit on the pause between repeats never makes it shorter than without any
  backoff.
- `log_packet` in `src/lib.rs`: a packet is written as text only if somebody wants that log.

After a timeout, the published version sends one packet and doubles the window with each round trip, up to half of what
it was before. A second timeout before that leaves a limit of four packets, and beyond it the window grows by one packet
per round trip. A stream of 4 Mbit/s on a route of 330 ms there and back needs about 140, so it does not get going again
until a loss is noticed, after which `cwnd_mtus_min` holds. In simulations it was up to 20 s late after everything was
lost for 0.8 s.

The published version writes every packet as text, byte by byte, before it asks whether anybody logs it. That took nine
tenths of the processor time at both ends of a connection, without the sending itself.

The published version also applies `max_timer_backoff_duration` to the first repeat. If that limit is shorter than the
time after which an answer is overdue, as measured so far, it repeats what is only late, and takes it for lost. Here the
pause is never shorter than that time.

These changes are ours alone. They can go once a published version does the same.

## iroh

The sources of [iroh](https://github.com/n0-computer/iroh) 1.7.0 as published on crates.io, without its examples, its
two standalone tests and project files, under its own licenses, [MIT](iroh/LICENSE-MIT) or
[Apache-2.0](iroh/LICENSE-APACHE), and [BSD-3-Clause](iroh/LICENSE-BSD3) for some parts. Our changes are marked with
"Changed for galtland":

- `build_backoff` in `src/socket/transports/relay/actor.rs`: the pause after a failed attempt to reach a relay
  grows to 3 seconds, and up to as much again at random. In the published version it grows to 16.
- `handle_connection_close` and `trigger_holepunching` in `src/socket/remote_map/remote_state.rs`: when the connection
  that made the last attempt to find a direct path is closed, the pause after that attempt ends. If no connection that
  is left has the selected direct path, one of those that this side opened makes an attempt at once, or else the next
  one does. Until then only the connection that made the last attempt makes more of them. Closed ones make none.

Whoever can only find a node through its relay has to wait until the first of these pauses is over. In five simulations
with the published version somebody new came 3 seconds after a line that was dead for a minute was back, and waited 11 to
30 seconds for the first frame. With the first change it was less: see
[the measurements](../docs/swarm.md#a-line-that-is-dead-for-a-while). There is no way to end the pause from outside.

The price is that a node asks more often for as long as a relay does not answer or refuses it, about 800 times an hour
instead of 150 if each attempt fails at once. This is true of the public relays as well. This change can go once a
published version tries again as soon as the network is back, which is
[issue 4690](https://github.com/n0-computer/iroh/issues/4690) there.

The published version leaves 5 seconds between two attempts to find a direct path to the same node, unless one of the two
has a new address. It chooses a path anew when the last connection is closed, and if the relay then answers faster than
the other node, the next connection begins without a direct one and has to wait for the rest of the 5 seconds. So whoever
gave up on a first connection, because the line was dead for a moment, can be without a direct path on the next one too.
We saw that once at a real line: a viewer waited 9 seconds for the stream, and a browser next to it 6.
