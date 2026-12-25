# The swarm

How galtland nodes pass a signed live stream to each other, what that protects against, and what was measured.

## Terms

- **Channel**: an Ed25519 key pair that signs media. It is unrelated to the key that identifies a node.
- **Broadcast**: one run of a channel. Its id always exceeds those of earlier runs.
- **Frame**: one unit of media, with a track, group number, frame number, publisher timestamp and payload.
- **Group**: consecutive frames that start where a viewer can join. One second long.
- **Node**: the publisher, a viewer or a relay. A relay is a viewer that does not play.
- **Parent** and **child**: a node takes the stream from its parent and sends it to its children.
- **Slot**: room for one child.

## Protocol

Nodes talk over [iroh](https://github.com/n0-computer/iroh) QUIC connections with ALPN `galtland/swarm/2`. They use
only the addresses they are given: no relay servers and no address lookup.

A **link** names the channel, the broadcast, its bitrate, the publisher's node and that node's addresses.

1. The child opens a bidirectional stream and sends a **request**: which channel, broadcast and track it wants,
   whether it wants the stream now or a standby, how many children it can serve, and which peers were of no use to it.
   It names the first frame it lacks, so that a new parent can fill the hole the old one left.
2. The parent answers with a **notice**: accepted, accepted for a group a second or two from now, ready as a standby,
   refused, or unknown broadcast. A notice names the nodes from the publisher to the sender (the **path**) and up to
   eight other nodes to ask.
3. Five times a second, and whenever its path changes, a node tells its children, and those it stands by for, its path
   and its **progress**: how far it has the stream without a hole, on the publisher's clock.
4. The parent opens one unidirectional stream per group: the track, the group number and the first frame's number,
   then frames in order. Each frame is a 113-byte header followed by its payload. A parent sends frames as they arrive.

A new viewer starts at the first frame of a group, the newest one if that has just begun or else the next. A node holds
the 16 newest groups at most, and drops one 5 seconds after it was published. It then resets every stream still
carrying it. A slow viewer therefore loses whole groups and never delays another.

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

## The tree

Every node applies these rules on its own. Nobody sees the whole tree.

- **Capacity.** The upload a node is told to give decides its slots: one for each copy of the stream that fits with
  room for overhead. At 12 or 10 Mbit/s that is two copies of a 4 Mbit/s stream. A node without a free slot, or
  without live frames of its own, refuses.
- **Referral.** A refusal names children of the node that can serve others, and the node's own standbys, which hang from
  another branch. The caller asks those, then theirs, and starts again from the publisher when it runs out. If it has no
  parent, it asks the standbys first.
- **Leeches.** A newcomer that can serve others takes the slot of a child that cannot. The old child gets its last
  groups from the node while it moves below the newcomer, which holds a slot for it.
- **Standbys.** A node keeps two other nodes connected that have a free slot. They do not depend on each other, on its
  parent (unless that is the publisher) or on the node itself.
- **Switching.** A node leaves a parent that has sent nothing for 0.6 seconds. One that is there but brings no new frame
  is left after 0.7 seconds if it is a child of the publisher, which always has the stream, and otherwise 1.2 seconds
  after it first says that it has more than the node. A parent that has nothing new either is itself looking for one.
  It keeps its children for 2.4 seconds, and may take new ones, because the tree heals faster if only the node next to
  the fault moves.
- **Where to.** A node without a parent turns to the standby that is furthest ahead, or to one that waits like itself.
  It also leaves a working parent for a standby whose progress stays more than a second ahead of its own, and moves back
  if that one does not deliver. So a parent that is slow, or keeps back some of the frames, is left as well. If everyone
  is late, nobody moves.
- **No loops.** A node refuses a peer that is on its own path, and leaves a parent whose path contains the node.
- **Failures.** A node that failed is left alone for 1 second, then 2, 4 and so on up to a minute. For the publisher
  the limit is 8 seconds. A peer that takes a child and sends it nothing starts at 16 seconds.
- **Accusations.** A request names peers that the caller barred, and children of the publisher that brought it nothing.
  It also names peers that failed it or led nowhere, if the caller has had no new frame for 5 seconds and can serve
  others. Who is a child of the publisher, a node learns from the publisher as well, since a liar may hide it.
- **Slots of the accused.** A node gives a child's slot to a caller that accuses it if a second peer does too. If the
  caller is accused itself, others have 0.6 seconds to come first. Both accusers and the accused have then used up their
  word at this node, so none of them can win a slot there by accusing again. The accused is cut off at once and told to
  move to the caller, so a false accusation costs it a level and not the stream.
- **Claiming a slot.** A node whose parent failed next to the publisher goes to the publisher before anything else. It
  waits there for up to 2.5 seconds after its last frame, as long as the publisher still names a peer that it accuses.

What a peer says about its path, capacity, progress or children is never verified. A lie can cost a node time. It
cannot make the node accept a bad frame, and only new verified frames keep a parent.

## What a node checks

It verifies the header's signature before it allocates memory for the payload, and the payload's hash before it plays
or stores the frame. Any of these ends the connection and bars the peer for the broadcast:

- a bad signature, or a payload that does not match its hash;
- a frame out of order, or a group sent twice on one connection;
- a payload over 1 MiB, more than 1024 frames in a group, or a control message over 2 KiB;
- a stream finished before the group's signed last frame;
- a frame too old to be live;
- a malformed message, or a stream the protocol does not provide for.

Barring a peer ends every connection with it, in both directions.

A frame is live if its timestamp is at most 8 seconds old. Clocks may be up to 2 seconds away from the publisher's, so
a node accepts timestamps from 10 seconds ago to 2 seconds ahead. A node whose clock is further off rejects every
honest peer.

### Never barred for what another peer did

A node passes on what it gets from others, so a hostile parent could try to make its children look hostile to theirs.

| What the parent does | What an honest node does | What its child sees |
|---|---|---|
| Holds frames until just before they expire | Sends nothing older than 5 seconds by its own clock. Two clocks may differ by 4 seconds, and 1 second is left for the way | A reset stream |
| Vanishes in the middle of a group | Asks the next parent for the rest and continues the same stream. Otherwise resets it | The whole group once, or a reset stream |
| Sends a group again after a switch | Takes each frame once, over all connections | The group once |
| Sends a frame that is only just not in the future | Passes it on | A frame from the future if its clock is slower. It ignores the group and bars nobody, since only the publisher signs timestamps |

A stream or connection that ends early for any other reason is no violation either: honest nodes crash and leave.

## What this does not protect against

- **Withholding.** A peer can take a child and send nothing, or only a part. The child leaves it, but nothing proves the
  fault, so it is at most avoided for a while and never barred. If the child has no standby that is ahead, what was
  withheld stays lost.
- **Attackers next to the publisher.** The publisher has two slots. If hostile peers hold both, everyone depends on
  them until one of the publisher's slots is won back, and frames may get too old meanwhile. The tests of the
  decision logic replay an attack by 5 of 50 nodes on 200 simulated trees. Frames were lost in at most 5% of them,
  mostly those where attackers sat next to the publisher.
- **Delay.** A peer can hold live media back by seconds. A node moves only once a standby is a second ahead.
- **False accusations.** They can push a node down the tree, once per accuser at each parent.
- **Referral to strangers.** A referral may name any address. Nodes will send a few connection attempts there.
- **New identities.** Endpoint keys are free, so a barred peer can return under another key, and one attacker can be
  many peers. Nothing here limits how much of the tree it takes.
- **A dishonest publisher.** The signature proves who published a frame, not that it is true or harmless.
- **Exposure of addresses.** Peers see each other's IP addresses, nodes pass on those of their children, and a link
  contains the publisher's.
- **Reading.** Connections are encrypted, but every node that carries a stream can watch it.

## Congestion control

Both of the QUIC library's controllers that were tried fell short on an access link that loses 0.5% of its packets.
Nodes use CUBIC but pass a loss on to it only when more than 2% of recent bytes were lost. See the results below.

This can be unfair to other traffic. On a congested link that loses less than 2%, ordinary connections slow down and
galtland does not, so it can take more than its share. This was not measured. The rate is bounded only by the stream
itself, times the number of children.

A connection starts with a window of 128 KiB, since a node takes a child only if it has the upload for it.

## Measured results

`scripts/sim.sh SCENARIO` runs real `galt` processes, each in its own network namespace behind its own limited link.
The stream is 4 Mbit/s of payload at 30 frames per second, with a first frame four times the size of the others. The
publisher sends at most 12 Mbit/s. Viewers have 20 Mbit/s down, 10 Mbit/s up and 10 to 50 ms of delay each way, and a
quarter of them (rounded up) lose 0.5% of packets in each direction. Links queue up to 200 ms. Viewers without upload to
give have 1 Mbit/s up, for acknowledgements. Nodes reach each other through one router that limits nothing.

A viewer has the full stream if every frame published in a 60 second window arrives, verified, within 5 seconds. The
window opens once every viewer has its first frame, or 10 seconds after the last one started. A missing frame counts as
infinitely late in the delay quantiles. Upload comes from the publisher's network interface counters.

### Acceptance

Measured on 2026-12-25.

| Scenario | Requirement | Median of three seeds | Worst | Met |
|---|---|---|---|---|
| `base`: 50 viewers, all serve | All get the full stream | 50 of 50 | 50 of 50 | yes |
| `base` | Publisher uploads at most 3 times the payload | 2.13 | 2.13 | yes |
| `base` | 95% of all frames within 2 s | 1.39 s | 1.39 s | yes |
| `vanish`: a node with 2 or more children goes silent | No node below it has a gap over 2 s | 0.94 s | 0.97 s | yes |
| `vanish`: 5 such nodes at once | Reported only | 1.09 s | 1.73 s | - |
| `hostile`: 5 of 50 attack | Honest viewers get the full stream | 45 of 45 | 45 of 45 | yes |
| `hostile` | Bad frames used by an honest node | 0 | 0 | yes |
| `hostile` | Children that kept a peer after it attacked them | 0 | 0 | yes |
| `leeches`: 10 of 50 have no upload and join first | All get the full stream | 50 of 50 | 50 of 50 | yes |
| `control`: 50 viewers on the publisher | Must fail | 0 of 50 | 0 of 50 | yes |
| `small`: 2 viewers on the publisher | Full stream, 95% within 2 s | 0.14 s | 0.14 s | yes |

These are the results of the second round. **In the first round, 2 of 18 runs failed.** `vanish` with seed 2 had a gap
of 2.20 s, and in `leeches` with seed 2 one viewer missed 4 frames. The simulator was changed before the second round:

- Nodes used to write their logs to disk from the task that forwards media, and the disk of the test machine was
  overloaded. In the failed `vanish` run the publisher froze for 1.74 and 1.34 seconds while viewers joined. In the
  failed `leeches` run many nodes froze together for 0.35 seconds shortly before the loss. Logs now go to memory first.
- A run in which the publisher froze for over half a second is now invalid. The failed `vanish` run would have been,
  and the failed `leeches` run would not. That the pause caused its loss is likely but not proven.

The code of the nodes was the same in both rounds.

Second round, every run:

| Scenario | Seed | Result | Viewers with full stream | Delay, median / p95 / worst, s | Upload over payload | Host load |
|---|---|---|---|---|---|---|
| `base` | 1 | pass | 50 of 50 | 0.72 / 1.37 / 2.19 | 2.13 | 5.11 |
| `base` | 2 | pass | 50 of 50 | 0.79 / 1.39 / 2.30 | 2.13 | 8.00 |
| `base` | 3 | pass | 50 of 50 | 0.74 / 1.39 / 2.35 | 2.13 | 12.21 |
| `vanish` | 1 | pass | 44 of 44 | 0.68 / 1.42 / 3.28 | 2.13 | 13.28 |
| `vanish` | 2 | pass | 41 of 44 | 0.99 / 2.88 / missing | 2.10 | 17.20 |
| `vanish` | 3 | pass | 44 of 44 | 0.68 / 1.34 / 2.87 | 2.13 | 14.73 |
| `leeches` | 1 | pass | 50 of 50 | 0.56 / 0.99 / 2.11 | 2.13 | 16.77 |
| `leeches` | 2 | pass | 50 of 50 | 0.59 / 1.29 / 2.12 | 2.13 | 17.06 |
| `leeches` | 3 | pass | 50 of 50 | 0.79 / 1.49 / 2.73 | 2.13 | 16.75 |
| `hostile` | 1 | pass | 45 of 45 | 0.81 / 1.54 / 3.91 | 2.13 | 11.53 |
| `hostile` | 2 | pass | 45 of 45 | 1.00 / 1.98 / 3.71 | 2.13 | 16.29 |
| `hostile` | 3 | pass | 45 of 45 | 0.76 / 1.54 / 3.14 | 2.13 | 15.20 |
| `control` | 1 | pass | 0 of 50 | missing / missing / missing | 3.00 | 10.44 |
| `control` | 2 | pass | 0 of 50 | missing / missing / missing | 3.00 | 17.87 |
| `control` | 3 | pass | 0 of 50 | missing / missing / missing | 3.00 | 10.81 |
| `small` | 1 | pass | 2 of 2 | 0.08 / 0.14 / 0.34 | 2.14 | 9.80 |
| `small` | 2 | pass | 2 of 2 | 0.07 / 0.14 / 0.24 | 2.14 | 17.12 |
| `small` | 3 | pass | 2 of 2 | 0.07 / 0.13 / 0.24 | 2.14 | 9.39 |

First round, every run:

| Scenario | Seed | Result | Viewers with full stream | Delay, median / p95 / worst, s | Upload over payload | Host load |
|---|---|---|---|---|---|---|
| `base` | 1 | pass | 50 of 50 | 0.74 / 1.40 / 2.38 | 2.13 | 17.55 |
| `base` | 2 | pass | 50 of 50 | 0.78 / 1.34 / 2.45 | 2.13 | 11.20 |
| `base` | 3 | pass | 50 of 50 | 0.60 / 1.48 / 2.56 | 2.13 | 4.21 |
| `vanish` | 1 | pass | 44 of 44 | 0.64 / 1.28 / 3.16 | 2.13 | 16.70 |
| `vanish` | 2 | fail | 31 of 44 | 1.92 / 3.88 / missing | 2.14 | 11.27 |
| `vanish` | 3 | pass | 19 of 44 | 0.93 / 4.09 / missing | 2.12 | 7.48 |
| `leeches` | 1 | pass | 50 of 50 | 0.55 / 1.12 / 2.24 | 2.13 | 17.88 |
| `leeches` | 2 | fail | 49 of 50 | 0.65 / 1.90 / missing | 2.13 | 9.10 |
| `leeches` | 3 | pass | 50 of 50 | 0.80 / 1.42 / 2.27 | 2.13 | 8.21 |
| `hostile` | 1 | pass | 45 of 45 | 1.23 / 2.32 / 3.45 | 2.14 | 17.94 |
| `hostile` | 2 | pass | 45 of 45 | 0.85 / 1.83 / 3.71 | 2.13 | 13.20 |
| `hostile` | 3 | pass | 45 of 45 | 0.64 / 1.39 / 3.62 | 2.13 | 6.38 |
| `control` | 1 | pass | 0 of 50 | missing / missing / missing | 3.00 | 16.13 |
| `control` | 2 | pass | 0 of 50 | missing / missing / missing | 3.00 | 7.32 |
| `control` | 3 | pass | 0 of 50 | missing / missing / missing | 3.00 | 6.34 |
| `small` | 1 | pass | 2 of 2 | 0.08 / 0.14 / 0.25 | 2.14 | 13.45 |
| `small` | 2 | pass | 2 of 2 | 0.07 / 0.14 / 0.34 | 2.14 | 4.29 |
| `small` | 3 | pass | 2 of 2 | 0.07 / 0.13 / 0.24 | 2.14 | 3.99 |

Longest frame gap of the nodes below the silent ones, median / worst in seconds:

| Round | Seed | One node silent | Five more nodes silent |
|---|---|---|---|
| second | 1 | 0.93 / 0.97 | 0.90 / 1.09 |
| second | 2 | 0.78 / 0.94 | 0.86 / 1.73 |
| second | 3 | 0.77 / 0.94 | 0.74 / 0.98 |
| first | 1 | 0.83 / 0.85 | 0.81 / 2.25 |
| first | 2 | 0.93 / 2.20 | 0.92 / 2.21 |
| first | 3 | 0.75 / 0.81 | 1.58 / 4.44 |

A gap counts the time without a new frame and the longest run of frames that never came. In `vanish`, the full stream
and the delay are not required, because the nodes that fall silent take frames with them.

In `hostile`, five of the nodes that have children turn on them 5 seconds into the window: one each alters, reorders,
replays, forges or withholds frames. In the second round they attacked 36 children. Of those, 28 barred the attacker,
and 7 left the one that only withholds. One had left just before the bad frame arrived.

In `control` the best viewer got 1.2% of the frames in time, and the publisher's link was full at 12.00 Mbit/s for the
whole window. So the simulated limit is real and is what stops the stream.

### Delay by distance from the publisher

All three `base` runs of the second round. The median viewer at each distance, then the worst:

| Nodes to the publisher | Viewers | First frame after, s | Median delay, s | p95 delay, s |
|---|---|---|---|---|
| 1 | 6 | 0.88 / 1.12 | 0.06 | 0.13 / 0.19 |
| 2 | 12 | 0.70 / 1.37 | 0.23 | 0.47 / 0.53 |
| 3 | 24 | 1.27 / 1.95 | 0.52 | 0.80 / 0.96 |
| 4 | 48 | 1.66 / 2.91 | 0.80 | 1.16 / 1.51 |
| 5 | 52 | 1.97 / 3.28 | 1.00 | 1.42 / 1.66 |
| 6 | 8 | 2.66 / 3.31 | 1.30 | 1.76 / 1.85 |

Each step costs about 0.25 seconds. Part of it is the way, 20 to 100 ms. Most of the rest is the large first frame,
which a node with two children sends twice over a link that is already 88% full. Extrapolated,
a node seven or more steps away would get over 5% of its frames later than 2 seconds.

### Simulated links

The `links` scenario measures them with plain UDP:

| Property | Set | Measured |
|---|---|---|
| Upload limit | 12 Mbit/s | 12.01 Mbit/s |
| Download limit | 20 Mbit/s | 20.01 Mbit/s |
| One-way delay | 50 ms | 50.02 ms |
| Loss | 0.5% | 0.49% |
| Interface counter over bytes received | 1 | 1.0000 |

### Choice of congestion controller

Measured with `small` and one seed, before nodes served each other:

| Controller | Full stream | 95th percentile delay |
|---|---|---|
| CUBIC, the library's default | 1 of 2; the lossy viewer got 1197 of 1800 frames | none, over 5% of frames missing |
| BBRv3 | 2 of 2 | 1.74 s |
| CUBIC that ignores loss up to 2% | 2 of 2 | 0.18 s (0.15 s in an earlier run) |

## What was not tested

- NAT traversal and real networks. Everything here ran on simulated links on one machine, with one shared clock and
  over IPv4.
- How fairly the congestion controller shares a link with other traffic.
- More than 50 viewers, viewers that keep coming and going, and links whose capacity changes.
- More than 5 attackers, or attackers that work together.
