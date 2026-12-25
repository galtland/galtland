# The swarm

How galtland nodes pass a signed live stream to each other, what that protects against, and what was measured.

## Terms

- **Channel**: an Ed25519 key pair that signs media. It is unrelated to the key that identifies a node.
- **Broadcast**: one run of a channel. Its id always exceeds those of earlier runs.
- **Frame**: one unit of media, with a track, group number, frame number, publisher timestamp and payload.
- **Group**: consecutive frames that start where a viewer can join. One second long.
- **Part**: five consecutive frames of a group, or fewer at its end. Each part travels on its own.
- **Node**: the publisher, a viewer or a relay. A relay is a viewer that does not play.
- **Parent** and **child**: a node takes the stream from its parent and sends it to its children.
- **Slot**: room for one child.

## Protocol

Nodes talk over [iroh](https://github.com/n0-computer/iroh) QUIC connections with ALPN `galtland/swarm/3`. They use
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
4. The parent opens one unidirectional stream for each part of a group: the track, the group number and the first
   frame's number, then the frames of that part in order. Each frame is a 113-byte header followed by its payload. A
   parent sends frames as they arrive. Parts start at frames 0, 5, 10 and so on. Only the first part of a group that a
   new parent continues may start in between, at the frame the child asked for.

A new viewer starts at the first frame of a group, the newest one if that has just begun or else the next.

A parent resets the stream of a part when the first frame in it is 5 seconds old. At 30 frames per second every frame
thus has at least 4.87 seconds to arrive. Older parts are sent before newer ones. Parts can overtake each other on the
way, so the child puts them in order again. If one was reset, the frames after it in that group are of no use, and the
child stops their streams. A slow viewer therefore loses the ends of groups and never delays another.

A node holds the 16 newest groups at most, and drops one when its newest frame is 5 seconds old. A peer can have 64
streams open on a connection, enough for 5 seconds of 60 frames per second, and 20 MB on them that were not read yet.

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
- a frame out of order, or a part of a group sent twice on one connection;
- a payload over 1 MiB, more than 1024 frames in a group, or a control message over 2 KiB;
- a stream finished before the last frame of its part;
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
| Holds frames until just before they expire | Sends nothing older than 5 seconds by its own clock, and resets a stream when its oldest frame reaches that age. Two clocks may differ by 4 seconds, and 1 second is left for the way | A reset stream |
| Vanishes in the middle of a group | Asks the next parent for the rest and continues the same stream. Otherwise resets it | The whole group once, or a reset stream |
| Sends a part again after a switch | Takes each frame once, over all connections | The group once |
| Sends a frame that is only just not in the future | Passes it on | A frame from the future if its clock is slower. It ignores the group and bars nobody, since only the publisher signs timestamps |

A stream or connection that ends early for any other reason is no violation either: honest nodes crash and leave.

## What this does not protect against

- **Withholding.** A peer can take a child and send nothing, or only a part. The child leaves it, but nothing proves the
  fault, so it is at most avoided for a while and never barred. If the child has no standby that is ahead, what was
  withheld stays lost.
- **Attackers next to the publisher.** The publisher has two slots. If hostile peers hold both, everyone depends on
  them until the slots are won back, which takes up to about 2 seconds. Some viewers further down then fall more than 5
  seconds behind and lose frames. This is an open defect: see [Attackers next to the
  publisher](#attackers-next-to-the-publisher).
- **Delay.** A peer can hold live media back by seconds. A node moves only once a standby is a second ahead.
- **False accusations.** Two liars can push a node down by a level, once. In the tests of the decision logic one or two
  liars cost nobody a frame. Five that work together do cost frames, for 5 to 25 seconds in all, until nobody believes
  them any more. The publisher cannot tell two liars from the two children of a hostile node.
- **Referral to strangers.** A referral may name any address. Nodes will send a few connection attempts there.
- **New identities.** Endpoint keys are free, so a barred peer can return under another key, and one attacker can be
  many peers. Nothing here limits how much of the tree it takes.
- **A dishonest publisher.** The signature proves who published a frame, not that it is true or harmless.
- **Exposure of addresses.** Peers see each other's IP addresses, nodes pass on those of their children and standbys,
  and a link contains the publisher's.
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

Measured on 2026-12-25. `hostile-top` is `hostile` with two of the five attackers in the publisher's slots, one of them
the one that withholds everything. It ran with ten seeds, `hostile` with four, `base`, `vanish` and `leeches` with
three, and `control` and `small` with one, having passed with three before.

| Scenario | Requirement | Median | Worst | Met |
|---|---|---|---|---|
| `base`: 50 viewers, all serve | All get the full stream | 50 of 50 | 50 of 50 | yes |
| `base` | Publisher uploads at most 3 times the payload | 2.13 | 2.13 | yes |
| `base` | 95% of all frames within 2 s | 1.33 s | 1.40 s | yes |
| `vanish`: a node with 2 or more children goes silent | No node below it has a gap over 2 s | 0.91 s | 1.02 s | yes |
| `vanish`: 5 such nodes at once | Reported only | 1.72 s | 1.98 s | - |
| `hostile`: 5 of 50 attack | Honest viewers get the full stream | 45 of 45 | 45 of 45 | yes |
| `hostile-top` | Honest viewers get the full stream | 45 of 45 | 36 of 45 | **no, 4 of 10 runs failed** |
| `hostile` and `hostile-top` | Bad frames used by an honest node | 0 | 0 | yes |
| `hostile` and `hostile-top` | Children that kept a peer after it attacked them | 0 | 0 | yes |
| `leeches`: 10 of 50 have no upload and join first | All get the full stream | 50 of 50 | 50 of 50 | yes |
| `control`: 50 viewers on the publisher | Must fail | 0 of 50 | - | yes |
| `small`: 2 viewers on the publisher | Full stream, 95% within 2 s | 0.14 s | - | yes |

Every run. The same seed does not give the same tree, since that depends on timing.

| Scenario | Seed | Result | Viewers with full stream | Delay, median / p95 / worst, s | Upload over payload | Host load |
|---|---|---|---|---|---|---|
| `hostile-top` | 1 | fail | 37 of 45 | 0.80 / 3.49 / missing | 2.16 | 16.44 |
| `base` | 1 | pass | 50 of 50 | 0.64 / 1.33 / 2.60 | 2.13 | 9.69 |
| `hostile-top` | 2 | fail | 44 of 45 | 1.00 / 2.64 / 5.01 | 2.17 | 7.55 |
| `hostile` | 1 | pass | 45 of 45 | 0.82 / 1.68 / 2.70 | 2.16 | 10.13 |
| `hostile-top` | 3 | pass | 45 of 45 | 0.68 / 2.28 / 4.10 | 2.18 | 17.10 |
| `vanish` | 1 | pass | 44 of 44 | 0.74 / 1.60 / 3.36 | 2.13 | 10.00 |
| `hostile-top` | 4 | pass | 45 of 45 | 0.64 / 2.36 / 3.85 | 2.16 | 15.35 |
| `leeches` | 1 | pass | 50 of 50 | 0.57 / 1.12 / 2.43 | 2.13 | 17.05 |
| `hostile-top` | 5 | pass | 45 of 45 | 0.74 / 2.61 / 4.12 | 2.16 | 12.85 |
| `hostile` | 2 | pass | 45 of 45 | 0.88 / 1.70 / 2.99 | 2.13 | 17.94 |
| `hostile-top` | 6 | pass | 45 of 45 | 1.05 / 2.71 / 4.61 | 2.17 | 11.31 |
| `base` | 2 | pass | 50 of 50 | 0.65 / 1.23 / 2.28 | 2.12 | 11.31 |
| `hostile-top` | 7 | pass | 45 of 45 | 1.28 / 2.91 / 4.95 | 2.16 | 15.71 |
| `vanish` | 2 | pass | 44 of 44 | 0.93 / 1.99 / 3.37 | 1.70 | 17.32 |
| `leeches` | 2 | pass | 50 of 50 | 0.72 / 1.63 / 2.70 | 2.13 | 8.52 |
| `hostile-top` | 8 | pass | 45 of 45 | 0.65 / 2.34 / 3.91 | 2.16 | 10.70 |
| `hostile` | 3 | pass | 45 of 45 | 0.69 / 1.37 / 3.53 | 2.13 | 15.02 |
| `base` | 3 | pass | 50 of 50 | 0.70 / 1.40 / 2.55 | 2.13 | 11.60 |
| `hostile-top` | 9 | fail | 36 of 45 | 0.87 / 3.40 / missing | 2.16 | 10.85 |
| `vanish` | 3 | pass | 44 of 44 | 0.78 / 1.84 / 3.11 | 2.15 | 9.54 |
| `leeches` | 3 | pass | 50 of 50 | 0.86 / 1.53 / 3.03 | 2.13 | 10.54 |
| `hostile-top` | 10 | fail | 42 of 45 | 1.28 / 3.52 / missing | 2.17 | 10.32 |
| `hostile` | 6 | pass | 45 of 45 | 0.82 / 1.73 / 3.39 | 2.14 | 12.18 |
| `control` | 1 | pass | 0 of 50 | missing / missing / missing | 3.00 | 10.83 |
| `small` | 1 | pass | 2 of 2 | 0.08 / 0.14 / 0.24 | 2.14 | 7.67 |

Longest frame gap of the nodes below the silent ones in `vanish`, median / worst in seconds:

| Seed | One node silent | Five more nodes silent |
|---|---|---|
| 1 | 0.80 / 1.02 | 0.71 / 1.98 |
| 2 | 0.61 / 0.89 | 0.79 / 1.16 |
| 3 | 0.73 / 0.91 | 0.77 / 1.72 |

A gap counts the time without a new frame and the longest run of frames that never came. In `vanish`, the full stream
and the delay are not required, because the nodes that fall silent take frames with them.

In `hostile`, five of the nodes that have children turn on them 5 seconds into the window: one each alters, reorders,
replays, forges or withholds frames. In the four runs they attacked 41 children. Of those, 32 barred the attacker and
9 left it.

In `control` the publisher's link was full at 12 Mbit/s for the whole window. So the simulated limit is real and is what
stops the stream.

### Attackers next to the publisher

**This is an open defect: `hostile-top` failed in 4 of its 10 runs.** Its history in short:

| Version | Runs in which all 45 honest viewers got the full stream |
|---|---|
| Before accusations decided about slots | 0 of 3: only 1, 0 and 0 viewers did. `hostile` with seed 6 failed as well |
| With the rules for accusations and slots above | 6 of 10, and 3 of 10 when repeated in turn with the version below |
| With groups sent in parts, during development | 1 of 5: 45, 36, 38, 44 and 44 viewers |
| With groups sent in parts, acceptance | 6 of 10 |

So the passes alone do not show that parts help. What they change shows in the single viewers. A group used to be reset
as a whole when its first frame was 5 seconds old. The first failures lost 330 frames that way, all at the ends of
groups and 4.0 to 4.8 seconds old. Now a frame is given up 4.87 seconds after its publication at the earliest. Viewers
of `hostile-top` that lost a frame, by the furthest that they fell behind in the 20 seconds after the attack:

| Furthest behind | Whole groups expire, 20 runs | Parts expire, 15 runs |
|---|---|---|
| Under 4.0 s | 6 of 785 | 0 of 543 |
| 4.0 to 4.4 s | 25 of 68 | 2 of 58 |
| 4.4 to 4.8 s | 21 of 26 | 3 of 29 |
| Over 4.8 s | 21 of 21 | 34 of 45 |

Frames are now lost because they really are 5 seconds late, and no deadline can help with that. Why some are:

- An attacker loses its slot 0.7 to 2.1 seconds after the attack begins, 1.6 in the median. Until then nobody below it
  gets anything.
- Four to six branches of the tree then compete for the two slots. In the ten acceptance runs 19 branches won one and
  30 did not. Those without attach to the ends of the others. Of the viewers in the first kind 2 of 190 lost frames, in
  the second 19 of 260.
- A viewer is 0.9 seconds behind before the attack in the median, and 1.5 at the 90th percentile. In the failed runs the
  worst viewers then fell 4.8 to 6.9 seconds behind.
- A node with two children uses 88% of its upload, so a branch makes up only 0.14 to 0.21 seconds per second.

What the two remaining ideas would have to achieve. Neither was tried.

- **In general**: no viewer may fall more than 4.8 seconds behind. The worst one has to gain 2.1 seconds.
- **A spare slot at the publisher.** Two copies take 8.6 of its 12 Mbit/s. What is left carries 78% of a third, so a
  third child would fall behind by 0.22 seconds per second. That is bearable for a few seconds only. One spare slot also
  serves only one of about three branches that go without. A slot for all five would take 21.6 Mbit/s. And even
  with that, 2 of the 4 failed runs would have failed, because a viewer in a branch with a slot lost frames too.
- **Two parents at once.** Every path begins at one of the publisher's two children, and here both are hostile. A second
  parent therefore brings nothing until a slot is won back. It would have to come with more than two children of the
  publisher, for example four that get half of the stream each, at the same upload. Attackers in two of the four slots
  must then not hold the same half. A viewer that loses one half needs 2.2 Mbit/s more from its other parent, which has
  1.4 to spare.

The tests of the decision logic replay the attack on simulated trees, with every pair of behaviours in the publisher's
slots. None of the 440 trees in the test loses a frame. On 1760 others, not used while the rules were written, 12 did.
In 10 of those it was a single node, which searched for too long. With a third attacker right below the publisher's
children it was 22 of 1600. These tests send frames without the losses and streams of a real link, so they are more
favourable than the simulator.

### Earlier acceptance rounds

| Round | Runs | Failed |
|---|---|---|
| First | 18: three seeds of each scenario except `hostile-top` | `vanish` seed 2, with a gap of 2.20 s. `leeches` seed 2, where one viewer missed 4 frames |
| Second, same nodes, simulator changed | the same 18 | none |
| Review | `hostile` and `vanish` with seed 6 | `hostile`: none of 45 viewers got the full stream |
| Accusations decide about slots | 15 of the scenarios above, 10 of `hostile-top` | `hostile-top` four times, with 36, 41, 43 and 39 of 45 viewers |

Between the first two rounds, logs moved from disk to memory, because a busy disk had stopped nodes for up to 1.74
seconds. Since then a run in which the publisher freezes for over half a second is invalid. The failed `vanish` run
would have been, and the failed `leeches` run would not. That the pause caused its loss is likely but not proven.

In every passed round the median of `base` was 2.13 times the payload in upload, and 95% of frames came within 1.23 to
1.48 seconds. The longest gap below one silent node was 0.97 seconds. Below five it was 2.28 seconds, but
4.44 in the first round and 7.35 in the review.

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
- More than 5 attackers. Attackers that accuse honest nodes together were tested only in the decision logic.
