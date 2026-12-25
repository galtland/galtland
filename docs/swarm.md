# The swarm

How galtland nodes pass a signed live stream to each other, what that protects against, and what was measured.

## Terms

- **Channel**: an Ed25519 key pair that signs media. It is unrelated to the key that identifies a node.
- **Broadcast**: one run of a channel. Its id always exceeds those of earlier runs.
- **Frame**: one unit of media, with a track, group number, frame number, publisher timestamp and payload.
- **Group**: consecutive frames that start where a viewer can join. One second long in the test signal, and as long as
  the key frames are apart in [video](media.md), 2 seconds at most.
- **Part**: five consecutive frames of a group, or fewer at its end. Each part travels on its own.
- **Node**: the publisher, a viewer or a relay node (`galt relay`), which is a viewer that does not play.
- **Relay server**, or **relay** for short: a public server that introduces nodes to each other. It is no node, and it
  gets no media.
- **Direct path**: packets go from one node to the other without a relay server.
- **Parent** and **child**: a node takes the stream from its parent and sends it to its children.
- **Slot**: room for one child.

## Protocol

Nodes talk over [iroh](https://github.com/n0-computer/iroh) QUIC connections with ALPN `galtland/swarm/4`. They use
only the addresses they are given and the relays in their own list. There is no address lookup.

A **link** names the channel, the broadcast, its bitrate, the publisher's node, that node's relay and its addresses.
Links and nodes of earlier versions are not supported.

1. The child opens a bidirectional stream and sends a **request**: which channel, broadcast and track it wants,
   whether it wants the stream now or a standby, how many children it can serve, and which peers were of no use to it.
   It names the first frame it lacks, so that a new parent can fill the hole the old one left. It also names its relay
   and its **reach**, see [Home routers](#home-routers).
2. The parent answers with a **notice**: accepted, accepted for a group a second or two from now, ready as a standby,
   refused, or unknown broadcast. A notice names the nodes from the publisher to the sender (the **path**) and up to
   eight other nodes to ask, each with its relay and addresses. It also carries the sender's clock.
3. Five times a second, and whenever its path changes, a node tells its children, and those it stands by for, its path
   and its **progress**: how far it has the stream without a hole, on the publisher's clock.
4. The parent opens one unidirectional stream for each part of a group: the track, the group number and the first
   frame's number, then the frames of that part in order. Each frame is a 113-byte header followed by its payload. A
   parent sends frames as they arrive. Parts start at frames 0, 5, 10 and so on. Only the first part of a group that a
   new parent continues may start in between, at the frame the child asked for.

A new viewer starts at the first frame of a group: the newest one if that has just begun, or if the next would be more
than about a second away, and otherwise the next.

A parent resets the stream of a part when the first frame in it is 5 seconds old. At 30 frames per second every frame
thus has at least 4.87 seconds to arrive. Older parts are sent before newer ones. Parts can overtake each other on the
way, so the child puts them in order again. If one was reset, the frames after it in that group are of no use, and the
child stops their streams. A slow viewer therefore loses the ends of groups and never delays another.

A node holds the 16 newest groups at most, and drops one when its newest frame is 5 seconds old. A peer can have 128
streams open on a connection, enough for 5 seconds of 60 pictures and 47 pieces of sound per second, and 20 MB on them
that were not read yet.

### Home routers

A home router lets a packet in only if it answers one that went out. Two nodes behind such routers have to send to
each other at the same time, and to do so they must first learn each other's public address. A relay server passes those
messages on. Then both send, and the connection moves to the direct path. The iroh library does this part.

- **A node's own list.** A node contacts only the relays in its list: those given with `--relay`, or the public ones of
  the iroh project. Links and referrals name a relay by the first 8 bytes of the BLAKE3 hash of its URL. A node looks
  that up in its list and ignores what it does not find. So nobody can make it connect to a server of their choice.
- **No media through relays.** Over a relayed connection a node only asks whether there is a slot, which reserves
  nothing. It asks for the stream once the path is direct. The parent waits for the direct path as well before it
  sends, and either side ends the session when it no longer is. A standby counts once its path is direct.
- **Reach.** A node learns from the relays how others see it. It is **open** if its public address is its own,
  **confined** if its router uses another port for each destination (symmetric NAT), and **usual** otherwise. A confined
  node can have a direct path only to an open one. Nodes do not refer it to others, and it serves nobody.
- **Asking early.** Finding all this out takes 3 seconds if one of the relays is slow. A node waits 0.7 seconds for it
  and then asks for the stream. What it learns later it tells its parent, which names it to others.
- **Refused through a relay.** A node that was refused before there was a direct path keeps the connection for up to 1.5
  seconds, until there is one. iroh looks for a path to the same node only every 5 seconds, so without this the next
  requests to that node had no chance.
- **Slots for confined nodes.** Each node remembers the last six open nodes that asked it for something, and names those
  to confined ones. An open viewer gives a confined node the slot of a child that can go elsewhere. The publisher makes
  no such exception.
- **No way through.** A node that had no direct path to anybody for 30 seconds says so and exits with an error. That
  also happens if everyone it asks is too busy to answer.

The time limits come from the [measured router pairs](#router-pairs):

| Limit | Value | Measured |
|---|---|---|
| Answer to a request through a relay | 3 s | 0.6 s to 1.1 s with a round trip of 240 ms and 1% loss, 0.5 s more for another relay, a second more after a loss |
| The same for a node that lost its parent | 1.5 s | as above, without the loss |
| From that answer to a direct path | 2 s | 0.2 to 0.7 s, 0.9 s at worst |
| Connecting without a relay | 1.5 s, or 0.9 s without a parent | unchanged from before |

**Another network.** If a node loses its parent and standbys within a second, it takes this for a change of its own
network. It then asks its old parent first, which still has a slot for it, and waits up to 3 seconds because it has to
reach its relay again first.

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
- **Leeches.** A newcomer that can serve others takes the slot of a child that cannot, unless that child is confined.
  The old child gets its last groups from the node while it moves below the newcomer, which holds a slot for it.
- **Standbys.** A node keeps two other nodes connected that have a free slot. They do not depend on each other, on its
  parent (unless that is the publisher) or on the node itself. A node that shares nothing asks four others at a time for
  them, and then pauses, for 2 seconds at first and up to 32. In a full tree the search would never end otherwise, since
  each refusal names more nodes to ask. A confined node does not pause, because few others can serve it.
- **Switching.** A node leaves a parent that has sent nothing for 0.6 seconds. One that is there but brings no new frame
  is left after 0.7 seconds if it is a child of the publisher, which always has the stream, and otherwise 1.2 seconds
  after it first says that it has more than the node. A parent that has nothing new either is itself looking for one.
  It keeps its children for 2.4 seconds, and may take new ones, because the tree heals faster if only the node next to
  the fault moves.
- **Where to.** A node without a parent turns to the standby that is furthest ahead, or to one that waits like itself.
  It also leaves a working parent for a standby whose progress stays more than a second ahead of its own, and moves back
  if that one does not deliver. In its first second a new parent is not left for this reason, and in its first 3 by a
  node that shares nothing: whoever moves is late and first has to catch up, and each move costs a phone data. So a
  parent that is slow, or keeps back some of the frames, is left as well. If everyone is late, nobody moves.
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
- **Silent children.** If a node itself has heard nothing for 0.6 seconds from a child that a caller accuses, not even
  an acknowledgement, then the child is gone and its slot is free at once. That takes no second accuser. Without this,
  the only child of a publisher with one slot blocked it for 3 seconds after a crash.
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
a node accepts timestamps from 10 seconds ago to 2 seconds ahead.

A node whose clock is further off would reject every honest peer. The first answer of each parent therefore carries its
clock. If the publisher's differs by more than 1.75 seconds, whatever the time on the way, the node says by how much its
clock is wrong and exits. It does so before it reads any media, so it bars nobody. Only the publisher's clock counts,
because frames are judged by it and another peer could lie. A node reads the system's clock once, at its start, so
setting the clock during a broadcast changes nothing.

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
  and a link contains the publisher's. A relay sees the address of every node that uses it, and who asks for whom.
- **False reach.** Anyone can claim to be open or confined. Someone who claims to be confined takes a slot at an open
  viewer from another child, who has to move. Someone who claims to be open is named to confined nodes, which then lose
  time with them. The publisher gives nobody a slot for such a claim.
- **Relays that fail or refuse.** Without a relay, nodes behind home routers cannot find each other. A relay can drop
  introductions for some nodes. It cannot read or change what the nodes say.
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

In `nat` and `phone` each node has a router of its own, and there are two relay servers, 10 and 30 ms away. The
publisher is behind a home router. Of the 20 viewers 12 are behind home routers, 4 behind carrier-grade NAT, 2 behind
symmetric NAT, and 2 have public addresses. In `phone`, 6 are phone-class, behind carrier-grade NAT, and the home
routers are 10. A phone has 20 Mbit/s down, 5 up, 60 ms of delay and 1% loss in each direction, and shares nothing. It
gets a quarter of one core and 128 MB, enforced by the kernel through cgroups, without root. The other scenarios run
without relays.

A viewer has the full stream if every frame published in a 60 second window arrives, verified, within 5 seconds. The
window opens once every viewer has its first frame, or 10 seconds after the last one started. A missing frame counts as
infinitely late in the delay quantiles. Upload comes from the publisher's network interface counters.

### Acceptance

Measured on 2026-12-25 with three seeds of each scenario. `hostile-top` is `hostile` with two of the five attackers in
the publisher's slots, one of them the one that withholds everything.

| Scenario | Requirement | Median | Worst | Met |
|---|---|---|---|---|
| `pairs`: home and home, home and public | Connect directly | all | all | yes |
| `nat`: 20 viewers behind routers | All that can reach some node directly get the full stream | 20 of 20 | 20 of 20 | yes |
| `nat` | 95% of all frames within 2 s | 0.82 s | 0.93 s | yes |
| `nat`: a node with 2 or more children goes silent | No node below it has a gap over 2 s | 1.21 s | 1.54 s | yes |
| `nat` and `phone` | [No media through a relay](#what-the-relays-carried) | none | none | yes |
| `phone`: 6 of the 20 are phones | All get the full stream | 20 of 20 | 20 of 20 | yes |
| `phone` | 95% of all frames within 2 s | 1.05 s | 1.13 s | yes |
| `phone`: a viewer that shares nothing | Receives at most 1.15 times the payload | 1.075 | 1.085 | yes |
| `phone`: a viewer that shares nothing | Sends at most 5% of the payload | 3.6% | 3.9% | yes |
| `phone`: one phone gets another network | Goes on by itself, with a gap of at most 3 s | 2.17 s | 2.28 s | yes |
| `phone`: a viewer without children | At most 5% of one core | 3.0% | 3.8% | yes |
| `phone`: a viewer without children | At most 64 MB of memory | 19.6 MB | 21.3 MB | yes |
| `base`: 50 viewers, all serve | All get the full stream | 50 of 50 | 50 of 50 | yes |
| `base` | Publisher uploads at most 3 times the payload | 2.13 | 2.13 | yes |
| `base` | 95% of all frames within 2 s | 1.34 s | 1.34 s | yes |
| `vanish`: a node with 2 or more children goes silent | No node below it has a gap over 2 s | 0.80 s | 1.22 s | yes |
| `vanish`: 5 such nodes at once | Reported only | 2.08 s | 2.26 s | - |
| `hostile`: 5 of 50 attack | Honest viewers get the full stream | 45 of 45 | 45 of 45 | yes |
| `hostile-top` | Reported only: honest viewers with the full stream | 45 of 45 | 43 of 45 | **1 of 3 runs failed** |
| `hostile` and `hostile-top` | Bad frames used by an honest node | 0 | 0 | yes |
| `hostile` and `hostile-top` | Children that kept a peer after it attacked them | 0 | 0 | yes |
| `leeches`: 10 of 50 have no upload and join first | All get the full stream | 50 of 50 | 50 of 50 | yes |
| `control`: 50 viewers on the publisher | Must fail | 0 of 50 | 0 of 50 | yes |
| `small`: 2 viewers on the publisher | Full stream, 95% within 2 s | 0.15 s | 0.15 s | yes |

The median and worst are over the three runs, each with its worst viewer for gaps and use of resources.

Every run. The same seed does not give the same tree, since that depends on timing.

| Scenario | Seed | Result | Viewers with full stream | Delay, median / p95 / worst, s | Upload over payload | Host load |
|---|---|---|---|---|---|---|
| `nat` | 1 | pass | 20 of 20 | 0.38 / 0.72 / 1.30 | 2.13 | 9.84 |
| `nat` | 2 | pass | 20 of 20 | 0.41 / 0.82 / 1.22 | 2.13 | 16.03 |
| `nat` | 3 | pass | 20 of 20 | 0.42 / 0.93 / 2.22 | 2.14 | 12.99 |
| `phone` | 1 | pass | 20 of 20 | 0.40 / 1.05 / 1.79 | 2.15 | 4.25 |
| `phone` | 2 | pass | 20 of 20 | 0.42 / 0.99 / 1.83 | 2.13 | 17.76 |
| `phone` | 3 | pass | 20 of 20 | 0.51 / 1.13 / 1.82 | 2.14 | 16.28 |
| `base` | 1 | pass | 50 of 50 | 0.65 / 1.34 / 2.54 | 2.13 | 7.51 |
| `base` | 2 | pass | 50 of 50 | 0.70 / 1.29 / 2.01 | 2.13 | 17.43 |
| `base` | 3 | pass | 50 of 50 | 0.65 / 1.34 / 2.69 | 2.13 | 15.81 |
| `vanish` | 1 | pass | 44 of 44 | 0.67 / 1.38 / 2.65 | 2.13 | 16.13 |
| `vanish` | 2 | pass | 39 of 44 | 1.01 / 3.61 / missing | 1.73 | 17.35 |
| `vanish` | 3 | pass | 44 of 44 | 0.91 / 2.68 / 4.05 | 2.16 | 8.22 |
| `leeches` | 1 | pass | 50 of 50 | 0.53 / 1.15 / 2.32 | 2.13 | 11.51 |
| `leeches` | 2 | pass | 50 of 50 | 0.69 / 1.22 / 2.15 | 2.12 | 17.37 |
| `leeches` | 3 | pass | 50 of 50 | 0.78 / 1.44 / 2.71 | 2.13 | 16.39 |
| `hostile` | 1 | pass | 45 of 45 | 0.69 / 1.58 / 3.92 | 2.14 | 8.02 |
| `hostile` | 2 | pass | 45 of 45 | 0.93 / 1.86 / 3.06 | 2.13 | 10.29 |
| `hostile` | 3 | pass | 45 of 45 | 0.71 / 1.29 / 3.25 | 2.13 | 17.05 |
| `hostile-top` | 1 | fail | 43 of 45 | 0.63 / 2.65 / missing | 2.16 | 9.83 |
| `hostile-top` | 2 | pass | 45 of 45 | 0.98 / 2.78 / 4.35 | 2.17 | 15.43 |
| `hostile-top` | 3 | pass | 45 of 45 | 0.87 / 2.51 / 4.08 | 2.17 | 13.25 |
| `control` | 1 | pass | 0 of 50 | missing / missing / missing | 3.00 | 17.19 |
| `control` | 2 | no verdict | - | - | - | 17.36 |
| `control` | 2 | pass | 0 of 50 | missing / missing / missing | 3.00 | 13.19 |
| `control` | 3 | no verdict | - | - | - | 10.89 |
| `control` | 3 | pass | 0 of 50 | missing / missing / missing | 3.00 | 17.07 |
| `small` | 1 | pass | 2 of 2 | 0.07 / 0.15 / 0.37 | 2.14 | 8.03 |
| `small` | 2 | pass | 2 of 2 | 0.06 / 0.15 / 0.26 | 2.14 | 17.37 |
| `small` | 3 | pass | 2 of 2 | 0.06 / 0.13 / 0.24 | 2.14 | 17.01 |
| `tree` | 1 | pass | 6 of 6 | 0.35 / 0.71 / 1.22 | 2.14 | 10.03 |
| `tree` | 2 | pass | 6 of 6 | 0.14 / 0.44 / 0.77 | 2.15 | 8.48 |
| `tree` | 3 | pass | 6 of 6 | 0.23 / 0.79 / 1.31 | 2.14 | 17.04 |
| `links` | 1 | pass | - | - | - | - |
| `links` | 2 | pass | - | - | - | - |
| `links` | 3 | pass | - | - | - | - |
| `pairs` | 1 | pass | - | - | - | - |
| `pairs` | 2 | pass | - | - | - | - |
| `pairs` | 3 | pass | - | - | - | - |

`control` with seeds 2 and 3 ran twice. The first time the simulator stopped without a verdict, because viewers had
ended by themselves. With 50 viewers on one publisher some get no connection for 30 seconds, and then say that no direct
path was possible and exit. Seen with seed 3, and the likely cause with seed 2, whose log was lost. The simulator was
changed to judge such runs. In any other scenario a run now fails if a program ends by itself. `galt` stayed the same,
byte for byte, so the other runs were not repeated.

Longest frame gap of the nodes below the silent ones, median / worst in seconds:

| Seed | `nat`, one node silent | `vanish`, one node silent | `vanish`, five more nodes silent |
|---|---|---|---|
| 1 | 0.71 / 0.90 | 0.76 / 1.22 | 1.02 / 1.95 |
| 2 | 1.05 / 1.21 | 0.71 / 0.78 | 1.15 / 2.08 |
| 3 | 1.07 / 1.54 | 0.73 / 0.80 | 0.79 / 2.26 |

A gap counts the time without a new frame and the longest run of frames that never came. In `vanish`, the full stream
and the delay are not required, because the nodes that fall silent take frames with them. With seeds 2 and 3 both
children of the publisher were among the five, so that all other viewers were below them. The first silent node always
gets the stream from another viewer. A build that does not notice silence fails with 2.59 seconds.

In `hostile`, five of the nodes that have children turn on them 5 seconds into the window: one each alters, reorders,
replays, forges or withholds frames. In the three runs they attacked 30 children. Of those, 22 barred the attacker and
8 left it.

In `control` the publisher's link was full at 12 Mbit/s for the whole window. So the simulated limit is real and is what
stops the stream.

### Router pairs

Seconds from dialing to a direct path, median / worst of 6 measurements on links with 10 to 50 ms of delay each way and
no loss. The node that dials knows its relay already. "No" means that every packet had to go through the relay, so that
galtland does not use the connection.

| From, to | Public | Home | Carrier-grade NAT | Symmetric NAT | No UDP |
|---|---|---|---|---|---|
| Public | 0.06 / 0.13 | 0.51 / 0.60 | 0.58 / 0.62 | 0.45 / 0.55 | no |
| Home | 0.08 / 0.15 | 0.48 / 0.62 | 0.57 / 0.77 | no | no |
| Carrier-grade NAT | 0.07 / 0.10 | 0.76 / 0.80 | 0.55 / 0.62 | no | no |
| Symmetric NAT | 0.14 / 0.20 | no | no | no | no |
| No UDP | no | no | no | no | no |

- A node that has only just started takes up to 1.1 s. If the other node is on another relay, it takes up to 1.4 s.
- On links with 60 ms of delay each way and 1% loss, measured three times during development: 1.05 s in the median and
  1.76 s at worst, or 1.6 s and 2.53 s from a node that has only just started.
- Each connected to every other through the relay within 0.8 s.

### What the relays carried

| Run | Busiest second, kB | In all, MB | Relayed connections |
|---|---|---|---|
| `nat` 1 | 121 | 3.76 | 165 |
| `nat` 2 | 125 | 3.57 | 163 |
| `nat` 3 | 273 | 5.66 | 203 |
| `phone` 1 | 218 | 4.87 | 165 |
| `phone` 2 | 207 | 4.35 | 174 |
| `phone` 3 | 309 | 4.98 | 181 |

From the relays' own counters. One copy of the stream is 500 kB per second and 30 MB per minute. Each relayed
connection costs 15 to 23 kB for the handshake and for finding a path, and up to 76 kB if it never becomes direct and
stays open for a minute. That is the same amount in both directions.

The requirement is that no media goes through a relay. The simulator takes it as broken if the relays carry as much as
one copy of the stream in any second from the start of the window, or in all 1% of the media that viewers received. Two
earlier limits, set before those costs were known, were too low: 2.5 MB in all, and 30 kB for each connection. A build
that does send media over relays fails the check, with 592 kB in the busiest second and 10.7 MB in all.

### Phones

What a viewer used in the window of `phone`, the worst of its group:

| Seed | Viewers | Children | Processor, % of a core | Wakeups per second | Memory, MB | Received / payload | Sent / payload |
|---|---|---|---|---|---|---|---|
| 1 | 6 phones | 0 | 1.7 | 453 | 19.7 | 1.075 | 0.036 |
| 1 | 5 others | 0 | 2.4 | 632 | 21.3 | 1.151 | 0.134 |
| 1 | 9 others | 2 | 3.1 | 886 | 20.6 | 1.170 | 2.226 |
| 2 | 6 phones | 0 | 2.8 | 452 | 19.5 | 1.074 | 0.036 |
| 2 | 3 others | 0 | 3.0 | 484 | 19.1 | 1.074 | 0.046 |
| 2 | 4 others | 1 | 4.5 | 707 | 20.7 | 1.115 | 1.136 |
| 2 | 7 others | 2 | 5.4 | 842 | 20.7 | 1.133 | 2.185 |
| 3 | 6 phones | 0 | 3.8 | 428 | 19.6 | 1.085 | 0.039 |
| 3 | 3 others | 0 | 3.7 | 420 | 19.3 | 1.073 | 0.032 |
| 3 | 4 others | 1 | 5.8 | 673 | 20.9 | 1.122 | 1.149 |
| 3 | 7 others | 2 | 6.7 | 746 | 20.7 | 1.133 | 2.184 |

- "Others" without children offer to share as well, but had no child in the whole window. The limits of 1.15 and 5% are
  for viewers that share nothing. Two of the others with seed 1 sent 12 and 13% although they had no child. Probably
  that went to nodes that they stood by for, up to 32 of them. This was not examined.
- The processor time depends on how busy the machine is. Seed 3 ran on a busier one than seed 1. The limits
  held no phone back: none was ever throttled, and the kernel counted 9.4 MB at most for one.
- Data includes the headers of all packets, standbys and requests. Per hour of a 4 Mbit/s stream a phone thus receives
  about 1.95 GB and sends 70 MB. 1.8 GB of it is the stream.
- Memory is the peak of what the process had in RAM.
- The program runs on one thread, and asks for an acknowledgement of every tenth packet instead of every second. Side by
  side on one machine, without a network between, that took a viewer from 1.67% to 1.27% of a core and from 336 to 91
  wakeups per second. Over real links packets arrive one by one, so a phone still wakes about 450 times a second. What
  that costs a battery was not measured.

**Another network**, in `phone`. 66 seconds after the start of the window one phone gets a new address behind a new
router, and its old paths are dead. It went on after 2.04, 2.17 and 2.28 seconds. iroh notices after about 0.3 seconds,
and reaching the relay again takes 0.8, or 1.4 if a packet is lost.

A single lost packet decides whether it takes 2 seconds or 3. A private version of the simulator let all six phones
change networks, one after the other, with seeds 301 to 303. QUIC repeats a packet after three times the round trip that
it expects on a path not measured yet:

| Expected round trip | Changes | Median gap, s | Worst, s | Over 2.5 s | Over 3 s |
|---|---|---|---|---|---|
| 333 ms, the default | 18 | 2.08 | 3.26 | 4 | 2 |
| 150 ms | 18 | 2.20 | 3.00 | 4 | 0 |
| 111 ms, in use | 18 | 2.17 | 3.05 | 2 | 1 |

So **about one change in twenty takes longer than 3 seconds**. In those that were looked at, the first packet of the TCP
connection to the relay was lost, which the operating system repeats after a second. `galt` has no say in that.

This does not show whether two rules above work. Without the rule for another network the phone was still back after
2.10 seconds, since a standby happened to have a slot, and without the rule for silent parents after 1.84 seconds, since
iroh reports a dead path as well. Small cases show both: a test of the decision logic takes all connections from a node
and expects it to ask its old parent, and in `vanish` a build that does not notice silence fails.

`galt` builds for 64-bit ARM Linux with `scripts/check-arm64.sh`, which is not part of `scripts/ci-local.sh`. It was not
run on such a machine.

### Real home networks

On 2026-12-25 a viewer in one home network watched a publisher in another, over the internet and with the public relays,
for 10 minutes of the test signal. All 18,160 frames arrived, over a direct path, with a longest gap of 0.08 seconds.

### Time to the first frame

| Scenario | Median, s | Worst of three runs, s |
|---|---|---|
| `nat` | 2.2 | 7.3 |
| `phone` | 2.5 | 10.8 |
| `base` | 1.6 | 3.0 |
| `leeches` | 1.9 | 5.8 |

The slowest viewers of `nat` and `phone`, 7.3 and 10.8 seconds, both with seed 2, were behind symmetric NAT. Such a
viewer depends on the two public ones, and joined before they had the stream. The one that took 10.8 seconds also needed
three attempts for a direct path. With the other seeds nobody took more than 5.6 seconds.

### Attackers next to the publisher

**This is an open defect: `hostile-top` failed in 1 of its 3 runs, and in 4 of 10 before nodes used relays.** It is
accepted for now. Its history in short:

| Version | Runs in which all 45 honest viewers got the full stream |
|---|---|
| Before accusations decided about slots | 0 of 3: only 1, 0 and 0 viewers did. `hostile` with seed 6 failed as well |
| With the rules for accusations and slots above | 6 of 10, and 3 of 10 when repeated in turn with the version below |
| With groups sent in parts, during development | 1 of 5: 45, 36, 38, 44 and 44 viewers |
| With groups sent in parts, acceptance | 6 of 10 |
| With relays and direct paths, acceptance | 2 of 3: 43, 45 and 45 viewers |

The rest of this section is from before nodes used relays. The passes alone do not show that parts help. What they
change shows in the single viewers. A group used to be reset as a whole when its first frame was 5 seconds old. The
first failures lost 330 frames that way, all at the ends of groups and 4.0 to 4.8 seconds old. Now a frame is given up
4.87 seconds after its publication at the earliest. Viewers of `hostile-top` that lost a frame, by the furthest that
they fell behind in the 20 seconds after the attack:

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
| Accusations decide about slots | 15 of the older scenarios, 10 of `hostile-top` | `hostile-top` four times, with 36, 41, 43 and 39 of 45 viewers |
| Groups are sent in parts | 15 of the older scenarios, 10 of `hostile-top` | `hostile-top` four times, with 37, 44, 36 and 42 of 45 viewers |

Development of `nat` and `phone`, with seeds 101 to 103, which the acceptance runs did not use:

| Run | Result |
|---|---|
| `nat` 101, first | Fail: relays carried 3.96 MB, over the first limit |
| `nat` 101, 101, 102 | Pass. 95% within 1.95, 0.89 and 0.76 s. The first showed that new nodes changed parents for nothing |
| `phone` 101, first | Fail: phones received 1.176 and sent 0.058 of the payload. 34.8 kB per relayed connection, over the second limit. Gap after the network change 2.99 s |
| `phone` 101, second | Fail: 30.26 kB per relayed connection, over the second limit |
| `phone` 101 | Pass, gap after the network change 2.57 s |
| `phone` 102, first | Pass, but with a gap of 2.98 s. Since then the node waits longer for its old parent |
| `phone` 102, 103 | Pass, gaps of 2.07 and 2.17 s |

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

- Many real networks and routers. Only the pair of [real home networks](#real-home-networks) was. Everything else ran on
  simulated links on one machine, with one shared clock and over IPv4. The routers there are models of common kinds.
- A real phone, its battery, and mobile operating systems, which stop programs in the background.
- Routers that open a port on request (UPnP and the like). Nodes do not ask for it.
- How fairly the congestion controller shares a link with other traffic.
- More than 50 viewers, viewers that keep coming and going, and links whose capacity changes.
- More than 5 attackers. Attackers that accuse honest nodes together were tested only in the decision logic.
