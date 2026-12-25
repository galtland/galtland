# The swarm

How galtland nodes pass a signed live stream to each other, what that protects against, and what was measured. This
describes direct connections, one hop from publisher to viewer. Relaying between viewers comes next.

## Terms

- **Channel**: an Ed25519 key pair that signs media. It is unrelated to the key that identifies a node.
- **Broadcast**: one run of a channel. Its id always exceeds those of earlier runs.
- **Frame**: one unit of media, with a track, group number, frame number, publisher timestamp and payload.
- **Group**: consecutive frames that start where a viewer can join. One second long.

## Protocol

Nodes talk over [iroh](https://github.com/n0-computer/iroh) QUIC connections with ALPN `galtland/swarm/1`. They use
only the addresses they are given: no relay servers and no address lookup.

A **link** names the channel, the broadcast, one node that serves it, and that node's addresses.

1. The child opens a bidirectional stream and asks for a channel, broadcast and track. It may name the first group it
   needs, so that a reconnecting viewer can fill its gap.
2. The parent accepts or refuses.
3. The parent opens one unidirectional stream per group: the track and group number, then frames in order. Each frame
   is a 113-byte header followed by its payload.

A new viewer starts at the first frame of the newest group. A parent holds the five newest groups. When a group leaves
that window, the parent resets every stream still carrying it. A slow viewer therefore loses whole groups and never
delays another viewer.

### Signatures

The publisher signs each frame. The signed message has only fixed-width fields, so no two frames share an encoding:

| Field | Bytes |
|---|---|
| Label `galtland frame v1` and a zero byte | 18 |
| Channel | 32 |
| Broadcast | 8 |
| Track | 1 |
| Group | 8 |
| Frame | 4 |
| Timestamp, microseconds since the Unix epoch | 8 |
| Flags | 1 |
| Payload length | 4 |
| BLAKE3 hash of the payload | 32 |

The flags mark the last frame of a group and of the broadcast. A viewer can thus tell a finished stream from a peer
that stopped sending. Channel, broadcast and track are not repeated in each header. The viewer checks every signature
against the ones it asked for.

## What a node checks

It verifies the header's signature before it allocates memory for the payload, and the payload's hash before it plays
or stores the frame. Any of these ends the connection and bars the peer for the broadcast:

- a bad signature, or a payload that does not match its hash;
- a frame out of order, a group sent twice, or a group more than 16 behind the newest;
- a payload over 1 MiB, more than 1024 frames in a group, or a control message over 1 KiB;
- a stream finished before the group's signed last frame. An honest parent resets what it does not complete;
- a frame from the future, or one too old to be live;
- a malformed message, or a stream the protocol does not provide for.

A frame is live if its timestamp is at most 8 seconds old. Clocks may be up to 2 seconds away from the publisher's, so
a node accepts timestamps from 10 seconds ago to 2 seconds ahead. A node whose clock is further off rejects every
honest peer.

## What this does not protect against

- **Withholding.** A peer can send nothing, or skip groups. The viewer notices but has nobody else to ask yet.
- **Delay.** A peer can hold live media back by up to 10 seconds.
- **New identities.** Endpoint keys are free, so a barred peer can return under another key.
- **A dishonest publisher.** The signature proves who published a frame, not that it is true or harmless.
- **Exposure of addresses.** Peers see each other's IP addresses, and a link contains the publisher's.
- **Reading.** Connections are encrypted, but every node that carries a stream can watch it.

## Congestion control

Both of the QUIC library's controllers that were tried fell short on an access link that loses 0.5% of its packets.
Nodes use CUBIC but pass a loss on to it only when more than 2% of recent bytes were lost. See the results below.

## Measured results

`scripts/sim.sh SCENARIO` runs real `galt` processes, each in its own network namespace behind its own limited link.
The stream is 4 Mbit/s of payload at 30 frames per second, with a first frame four times the size of the others. The
publisher sends at most 12 Mbit/s. Viewers have 20 Mbit/s down, 10 Mbit/s up and 10 to 50 ms of delay each way, and a
quarter of them (rounded up) lose 0.5% of packets in each direction. Links queue up to 200 ms.

A viewer has the full stream if every frame published in a 60 second window arrives, verified, within 5 seconds. The
window opens once every viewer has its first frame, or 10 seconds after the last one started. A missing frame counts as
infinitely late in the delay quantiles. Upload comes from the publisher's network interface counters.

All results are for seed 1, on 2026-12-25.

| Scenario | Expected | Viewers with full stream | Delay, median / 95th percentile / worst | Publisher upload |
|---|---|---|---|---|
| `control`: 50 viewers on the publisher | fail | 0 of 50 | most frames never arrive | 12.00 Mbit/s |
| `small`: 2 viewers on the publisher | pass | 2 of 2 | 0.07 s / 0.18 s / 1.44 s | 8.65 Mbit/s, 2.16 times the payload |

In `control` the best viewer got 1.6% of the frames in time. The publisher's link was full for the whole window, which
shows that the simulated limit is real and is what stops the stream.

The `links` scenario measures the simulated links with plain UDP:

| Property | Set | Measured |
|---|---|---|
| Upload limit | 12 Mbit/s | 12.01 Mbit/s |
| Download limit | 20 Mbit/s | 20.01 Mbit/s |
| One-way delay | 50 ms | 50.08 ms |
| Loss | 0.5% | 0.51% |
| Interface counter over bytes received | 1 | 1.0000 |

The `small` scenario also decided the congestion controller:

| Controller | Full stream | 95th percentile delay |
|---|---|---|
| CUBIC, the library's default | 1 of 2; the lossy viewer got 1197 of 1800 frames | none, over 5% of frames missing |
| BBRv3 | 2 of 2 | 1.74 s |
| CUBIC that ignores loss up to 2% | 2 of 2 | 0.18 s (0.15 s in an earlier run) |

## What was not tested

- Relaying, vanished parents and peers that withhold: the next step.
- NAT traversal and real networks. Everything here ran on simulated links on one machine, with one shared clock.
- How fairly the congestion controller shares a link with other traffic.
