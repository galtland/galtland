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
  them until the slots are won back, which takes up to about 2 seconds. Some viewers further down then still lose the
  ends of a few groups. This is an open defect: see [Attackers next to the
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
the one that withholds everything. The other scenarios ran with three seeds, `hostile` with four, and `control` and
`small` with one, having passed with three before.

| Scenario | Requirement | Median | Worst | Met |
|---|---|---|---|---|
| `base`: 50 viewers, all serve | All get the full stream | 50 of 50 | 50 of 50 | yes |
| `base` | Publisher uploads at most 3 times the payload | 2.13 | 2.13 | yes |
| `base` | 95% of all frames within 2 s | 1.37 s | 1.43 s | yes |
| `vanish`: a node with 2 or more children goes silent | No node below it has a gap over 2 s | 0.83 s | 0.83 s | yes |
| `vanish`: 5 such nodes at once | Reported only | 2.12 s | 2.28 s | - |
| `hostile`: 5 of 50 attack | Honest viewers get the full stream | 45 of 45 | 45 of 45 | yes |
| `hostile-top`, ten runs | Honest viewers get the full stream | 45 of 45 | 36 of 45 | **no, 4 of 10 runs failed** |
| `hostile` and `hostile-top` | Bad frames used by an honest node | 0 | 0 | yes |
| `hostile` and `hostile-top` | Children that kept a peer after it attacked them | 0 | 0 | yes |
| `leeches`: 10 of 50 have no upload and join first | All get the full stream | 50 of 50 | 50 of 50 | yes |
| `control`: 50 viewers on the publisher | Must fail | 0 of 50 | - | yes |
| `small`: 2 viewers on the publisher | Full stream, 95% within 2 s | 0.15 s | - | yes |

Every run. The last five repeat `hostile-top` with the same programs, to see how often it fails. The same seed does not
give the same tree, since that depends on timing.

| Scenario | Seed | Result | Viewers with full stream | Delay, median / p95 / worst, s | Upload over payload | Host load |
|---|---|---|---|---|---|---|
| `hostile` | 6 | pass | 45 of 45 | 0.63 / 1.52 / 3.20 | 2.14 | 17.58 |
| `hostile-top` | 1 | pass | 45 of 45 | 0.82 / 2.24 / 3.67 | 2.16 | 11.21 |
| `base` | 1 | pass | 50 of 50 | 0.75 / 1.43 / 2.50 | 2.13 | 10.12 |
| `vanish` | 1 | pass | 44 of 44 | 0.78 / 1.62 / 3.26 | 2.13 | 6.20 |
| `leeches` | 1 | pass | 50 of 50 | 0.53 / 1.14 / 2.00 | 2.13 | 3.79 |
| `hostile` | 1 | pass | 45 of 45 | 0.96 / 1.97 / 3.95 | 2.14 | 3.08 |
| `hostile-top` | 2 | pass | 45 of 45 | 0.98 / 2.15 / 4.34 | 2.17 | 3.03 |
| `base` | 2 | pass | 50 of 50 | 0.73 / 1.23 / 2.20 | 2.13 | 4.05 |
| `vanish` | 2 | pass | 44 of 44 | 0.78 / 1.75 / 3.77 | 2.14 | 3.94 |
| `leeches` | 2 | pass | 50 of 50 | 0.58 / 1.10 / 2.35 | 2.13 | 5.87 |
| `hostile` | 2 | pass | 45 of 45 | 0.80 / 1.71 / 3.28 | 2.13 | 5.79 |
| `hostile-top` | 3 | pass | 45 of 45 | 0.77 / 2.19 / 4.11 | 2.17 | 9.18 |
| `base` | 3 | pass | 50 of 50 | 0.65 / 1.37 / 2.42 | 2.13 | 9.09 |
| `vanish` | 3 | pass | 44 of 44 | 0.80 / 1.88 / 3.63 | 2.13 | 5.14 |
| `leeches` | 3 | pass | 50 of 50 | 0.86 / 1.46 / 2.69 | 2.13 | 5.19 |
| `hostile` | 3 | pass | 45 of 45 | 0.70 / 1.33 / 2.77 | 2.13 | 6.60 |
| `hostile-top` | 4 | pass | 45 of 45 | 0.88 / 2.06 / 3.89 | 2.16 | 11.86 |
| `hostile-top` | 5 | fail | 36 of 45 | 0.61 / 2.82 / missing | 2.17 | 12.66 |
| `control` | 1 | pass | 0 of 50 | missing / missing / missing | 3.00 | 12.80 |
| `small` | 1 | pass | 2 of 2 | 0.08 / 0.15 / 0.30 | 2.14 | 5.05 |
| `hostile-top` | 1 | fail | 41 of 45 | 0.72 / 2.51 / missing | 2.16 | 7.51 |
| `hostile-top` | 2 | fail | 43 of 45 | 1.02 / 2.69 / missing | 2.17 | 6.56 |
| `hostile-top` | 3 | fail | 39 of 45 | 1.10 / 2.67 / missing | 2.16 | 7.81 |
| `hostile-top` | 4 | pass | 45 of 45 | 0.85 / 2.36 / 3.98 | 2.16 | 5.18 |
| `hostile-top` | 5 | pass | 45 of 45 | 0.76 / 2.98 / 4.25 | 2.21 | 4.74 |

Longest frame gap of the nodes below the silent ones in `vanish`, median / worst in seconds:

| Seed | One node silent | Five more nodes silent |
|---|---|---|
| 1 | 0.70 / 0.83 | 0.91 / 2.28 |
| 2 | 0.83 / 0.83 | 1.13 / 2.12 |
| 3 | 0.66 / 0.82 | 1.32 / 1.84 |

Below five silent nodes the worst gap was 1.09, 1.73 and 0.98 seconds in the round before, so it became longer. A node
now waits longer for a parent that is itself without the stream. No viewer lost a frame in these three runs, however.

A gap counts the time without a new frame and the longest run of frames that never came. In `vanish`, the full stream
and the delay are not required, because the nodes that fall silent take frames with them.

In `hostile`, five of the nodes that have children turn on them 5 seconds into the window: one each alters, reorders,
replays, forges or withholds frames. In the four runs they attacked 46 children. Of those, 34 barred the attacker and
12 left it.

In `control` the publisher's link was full at 12 Mbit/s for the whole window. So the simulated limit is real and is what
stops the stream.

### Attackers next to the publisher

**An earlier version failed `hostile` with seed 6: none of the 45 honest viewers got the full stream.** The median delay
was 3.21 s, and the publisher sent 2.38 times the payload. Two of the five attackers sat in the publisher's slots. The
one that forged frames was replaced. It then accused its successor, which had done nothing, and had the slot back 6
seconds later. Nobody accused the one that withheld everything, because a node only did so after 5 seconds without a
frame, and none waited that long at a stretch. In `hostile-top` that version gave 1, 0 and 0 of 45 viewers the full
stream. The rules for accusations and slots above are the answer to this.

What is left:

- Attackers lose the slots 0.5 to 2.2 seconds after they turn, and in these ten runs none got one back.
- In the four failed runs, 4, 2, 6 and 9 viewers lost between 1 and 44 of 1800 frames each. All of them were the last
  frames of groups published within 9 seconds of the attack.
- A group's stream is reset when its first frame is 5 seconds old, so its last frames get only about 4 seconds. Sending
  them for longer could get an honest node barred, as explained above.
- A node with two children already uses 88% of its upload. By calculation it can make up only about 0.14 seconds of
  delay per second, so a branch that fell 2 seconds behind stays behind for many seconds. Every further gap adds to
  that.
- Two hostile children of the publisher leave four branches for two slots. The other two end up at the bottom of the
  tree.

Better choices of parent do not remove these limits. What might: two parents at once, a spare slot at the publisher, or
a deadline for parts of a group rather than the whole. None of them has been tried.

`hostile-top` ran on every version of the rules while they were being written. Honest viewers with the full stream,
of 45:

| Version | Seed 1 | Seed 2 | Seed 3 | Seed 4 | Seed 5 |
|---|---|---|---|---|---|
| Before the fix | 1 | 0 | 0 | | |
| 1 | 27 | 36 | 41 | | |
| 2 | 42 | 45 | 45 | 34, machine disturbed | |
| 3 | 45 | | | 42 | 22 |
| 3 again | 45 | 45 | 45 | | 44 |
| 4 | 25 | 16 | 42 | 23 | 38 |
| 4 again | 21 | 14 | 31 | | 45 |
| 5 | 45 | 40 | 43 | 35 | 44 |
| 6, the final rules | 45 | 24 | 45 | 45 | 45 |
| Final code | 45 | 45 | 45 | 45 | 36 |
| Final code again | 41 | 43 | 39 | 45 | 45 |

`hostile` with seed 6 gave 43 with version 1 and 45 with version 2. With seed 1, version 2 gave 45.

The tests of the decision logic replay the attack on simulated trees, with every pair of behaviours in the publisher's
slots. In a first form of this test, 187 of 220 trees lost frames under the old rules. With the new ones none of the
440 in the test does. On 1760 others, not used while the rules were written, 12 did. In 10 of those it was a single
node, which searched for too long. With a third attacker right below the publisher's children it was 22 of 1600. These
tests send frames without the losses and the group streams of a real link, so they are more favourable than the
simulator.

### Rounds before that fix

There were two rounds of 18 runs. **In the first, 2 of 18 failed.** `vanish` with seed 2 had a gap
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

The review then ran `hostile` with seed 6, which failed as described above, and `vanish` with seed 6. That passed: the
longest gap below one silent node was 0.90 s, and below five it was 7.35 s.

### Delay by distance from the publisher

All three `base` runs of the second round before the fix. The median viewer at each distance, then the worst:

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
