# The swarm

How galtland nodes pass a signed live stream to each other, what that protects against, and what was measured.

How a web page takes the same stream from these nodes is in [Watching in a browser](browser.md).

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

A **link** names the channel, the broadcast, its bitrate, the publisher's node, that node's relay and its addresses. If
the publisher chose [servers](server.md), the link ends with the names of up to three of them. Links and nodes of earlier
versions are not supported.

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

- **A node's own list.** A node contacts only the relays in its list: those given with `--server` and `--relay`, or else
  those of the servers that its link names, or else the public ones of the iroh project. A publisher has no link yet,
  and takes `live.galtland.network`. Peers name a relay by the first 8 bytes of the BLAKE3 hash of its URL. A node looks
  that up in its list and ignores what it does not find. So no peer can make it connect to a server of its choice.
  Whoever made the link can, over HTTPS and only by name.
- **A relay that is gone.** With a list of its own, a node asks for another one at all relays in that list, since the
  other may have moved. When its own relay is gone for a second, it has iroh measure all of them again and moves to the
  best, or back to the same once it answers. By itself iroh does that only every half minute. A relay that does not
  answer is tried again after a pause that grows to 3 seconds, and up to twice that by chance. iroh as published waits
  up to 16 seconds and more, which [our copy](../vendor/README.md) changes.
- **Media only over direct paths.** Over a relayed connection a node only asks whether there is a slot, which reserves
  nothing. It asks for the stream once the path is direct. The parent waits for the direct path as well before it
  sends, and either side ends the session once it sees that the path is no longer direct. What waits to be sent at that
  moment can still go through the relay, encrypted as everything is. A standby counts once its path is direct.
- **Reach.** A node learns from the relays how others see it. It is **open** if its public address is its own,
  **confined** if its router uses another port for each destination (symmetric NAT), and **usual** otherwise. A confined
  node can have a direct path only to an open one. Nodes do not refer it to others, and it serves nobody.
- **Asking early.** Finding all this out takes 3 seconds if one of the relays is slow. A node waits 0.7 seconds for it
  and then asks for the stream. What it learns later it tells its parent, which names it to others.
- **Several direct paths.** Two nodes can often reach each other over IPv4, over IPv6 and through a VPN. All connections
  between them share the choice of one path. A node takes the direct one with the shortest round trip among those that
  are open when it chooses, and keeps it while iroh has it open on any of the connections. By its own rule iroh changes
  for a gain of about 5 ms. A connection that did not have the new path yet could then end, up to 0.1.6. A path that
  still carries a little, but too slowly, is kept too. The node then looks for another parent, as with any parent that
  brings nothing.
- **A path that dies in silence.** iroh gives it up after 3 seconds without a sign of life, and later if its round trip
  is long. Until then it sends everything to that peer the same way, also the first packets of a new connection. So a
  node that asks its silent parent again, and has no answer 0.9 seconds after the last sign of life, closes the old
  connection to it. Once the last connection to a peer is closed, iroh tries all addresses it knows. The price: if there
  is no other path, and the old one comes back a moment later, the node has to set up a new connection first. The
  parent, for its part, looks with every heartbeat whether something came. When iroh next asks it to choose, it prefers
  any other direct path to one on which no connection heard anything for 0.4 seconds. It can be wrong for a heartbeat
  when a connection on that path has just begun or ended. Up to 0.1.7 neither did so, and in the scenario `ways` nothing
  reached the viewers for up to 8 seconds.
- **Refused through a relay.** A node that was refused before there was a direct path keeps the connection for up to 1.5
  seconds, until there is one, which the next connection to that node can use. As published, iroh leaves 5 seconds between
  two attempts to find a path to the same node if no address is new, also if the connection that made the last one is
  gone. In [our copy](../vendor/README.md#iroh) that pause ends when this connection is closed. If there is no direct
  path then, another connection that this node has opened to the other one, or the next, makes an attempt at once.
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
  without live frames of its own, refuses. Each copy also counts 60 kbit/s that do not depend on the stream.
- **A line that carries less.** A publisher who gives no number is taken to have 12 Mbit/s, until the line shows
  otherwise. It is full if most copies are over half a second late for 0.6 seconds while less gets through than they
  need. One slow child does not count, since its own line may be the reason. If it is the only one, the publisher cannot
  tell, so it says so and changes nothing. If the line is full, the publisher keeps as many copies as fit into what got
  through, and tells the other children to move to their standbys. It tries one more after two calm minutes, and waits
  twice as long whenever that was wrong. The [congestion control](#congestion-control) leaves room
  for the introductions of newcomers, which go over the same line. Whoever gives a number with `--upload-kbit` is
  believed, and warned if it is wrong.
- **Referral.** A refusal names children of the node that can serve others, and the node's own standbys, which hang from
  another branch. The caller asks those, then theirs, and starts again from the publisher when it runs out. If it has no
  parent, it asks the standbys first.
- **Leeches.** A newcomer that can serve others takes the slot of a child that cannot. An open viewer spares confined
  children. The publisher spares nobody, since anyone can claim to be confined.
  The old child gets its last groups from the node while it moves below the newcomer, which holds a slot for it. If the
  newcomer fails before it has the stream, the old child gets no more than those all the same, and may have to look for
  another parent.
- **Standbys.** A node keeps two other nodes connected that have a free slot. They do not depend on each other, on its
  parent (unless that is the publisher) or on the node itself. A node that shares nothing asks four others at a time for
  them, and then pauses, for 2 seconds at first and up to 32. In a full tree the search would never end otherwise, since
  each refusal names more nodes to ask. All others ask eight, rest, and go on where they stopped. Such a rest takes half
  a second at first and up to 8, or up to 2 while they have no standby. Losing a parent or a standby ends the rest, and
  so does a refusal from the last standby. Whoever has asked all that were named starts again from the publisher after a
  pause. To start again from the publisher after a rest does harm: the slots near it are taken first, so the search
  never gets to the free ones.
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
- **Slots for nothing.** A child can keep a slot and refuse the media on it. Up to 0.1.14 it was enough to ask for a part
  that never comes. Now a child loses its slot when new groups have come for 8 seconds and none was for it. Of a longer
  pause between two groups only 2 seconds count, so nobody goes for an outage.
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

**Queues.** What loses less than 2% can still keep the queue of a home router full. A node with two children uses 88% of
its upload, so as soon as they have something to catch up on, it sends as fast as it can for a long time. Then each part
waits in that queue, and often for a repeat too, at every hop. So a round trip of over 60 ms more than the shortest one
also counts as congestion, once per round trip. A child that acknowledges late to look like that slows down only what it
gets itself.

Not every long round trip is a queue that this node can shorten. Others can fill it, for example with an upload to
somewhere else, and a route can get longer for good, as when a phone moves on. The library remembers the shortest round
trip for as long as the path lives, so the node cannot tell. Therefore a queue alone never takes a sender below one
stream with what it needs beside it, 4.8 Mbit/s for a stream of 4 at the round trip of the moment, and a window that is
smaller than that grows in spite of a queue.
Two children at this rate leave room on a link that has just enough for them, so a queue of their own does get shorter.

A connection starts with a window of a quarter of a second, 128 KiB for a stream of 4 Mbit/s and never less than 14,000
bytes, since a node takes a child only if it has the upload for it. Until 2026-12-26 it was 128 KiB for any stream, and
newcomers of a small one filled the line of a publisher with many of them.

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

With the first form of [short queues](#congestion-control), on 2026-12-26. What changed since is
[below](#runs-with-other-seeds). Seconds are the median and the worst of the runs. The delay is that of 95% of all
frames, and "furthest behind" that of the last frame of the worst viewer:

| Scenario | Passed | Viewers with the full stream | Delay, s | Furthest behind, s | Limits missed |
|---|---|---|---|---|---|
| `hostile-top` | 10 of 10 | 45 of 45 | 2.03 / 2.64 | 3.32 / 4.77 | none |
| `hostile` | 3 of 3 | 45 of 45 | 1.24 / 1.29 | 2.52 / 2.54 | none |
| `phone` | 3 of 3 | 20 of 20 | 0.87 / 0.95 | 1.40 / 1.45 | none |
| `nat` | 3 of 3 | 20 of 20 | 0.72 / 0.96 | 1.08 / 1.46 | none |
| `base` | 3 of 3 | 50 of 50 | 1.07 / 1.08 | 1.63 / 2.06 | none |
| `vanish` | 3 of 3 | 44 of 44 | 1.55 / 1.89 | 2.86 / 3.29 | none |
| `leeches` | 3 of 3 | 50 of 50 | 1.15 / 1.18 | 1.64 / 1.66 | none |
| `small` | 3 of 3 | 2 of 2 | 0.14 / 0.17 | 0.25 / 0.30 | none |
| `tree` | 3 of 3 | 6 of 6 | 0.37 / 0.56 | 0.62 / 0.83 | none |
| `control` | 3 of 3 | 0 of 50 | missing | missing | none |
| `links` | 3 of 3 |  |  |  | none |

In `phone` the phones sent 3.7% of the payload at most, viewers without children took 2.9% of a core at most, and the
phone that got another network went on after 2.43 seconds at most. The [known limits](#phones) remain, since one run in
several missed them before.

The rest of this section, up to the attackers, is from the version before, measured on 2026-12-25 with three seeds of
each scenario. `hostile-top` is `hostile` with two of the five attackers in the publisher's slots, one of them the one
that withholds everything. `pairs` was measured at the start of each `nat` run. `control`, `small`, `tree` and `links`
ran before video was added, and were not repeated.

| Scenario | Requirement | Median | Worst | Met |
|---|---|---|---|---|
| `pairs`: home and home, home and public | Connect directly | all | all | yes |
| `nat`: 20 viewers behind routers | All that can reach some node directly get the full stream | 20 of 20 | 20 of 20 | yes |
| `nat` | 95% of all frames within 2 s | 0.97 s | 1.03 s | yes |
| `nat`: a node with 2 or more children goes silent | No node below it has a gap over 2 s | 1.54 s | 1.57 s | yes |
| `nat` and `phone` | [What the relays carry](#what-the-relays-carried) stays below what a stream would need | in all runs | in all runs | yes |
| `phone`: 6 of the 20 are phones | All get the full stream | 20 of 20 | 20 of 20 | yes |
| `phone` | 95% of all frames within 2 s | 1.13 s | 1.14 s | yes |
| `phone`: a viewer that shares nothing | Receives at most 1.15 times the payload | 1.105 | 1.119 | yes |
| `phone`: a viewer that shares nothing | Sends at most 5% of the payload | 4.2% | 4.8% | yes |
| `phone`: one phone gets another network | Goes on by itself, with a gap of at most 3 s | 2.08 s | 2.38 s | yes, but [not always](#phones) |
| `phone`: a viewer without children | At most 5% of one core | 4.1% | 6.3% | **no, [1 of 3 runs failed](#phones)** |
| `phone`: a viewer without children | At most 64 MB of memory | 21.2 MB | 21.2 MB | yes |
| `base`: 50 viewers, all serve | All get the full stream | 50 of 50 | 50 of 50 | yes |
| `base` | Publisher uploads at most 3 times the payload | 2.13 | 2.13 | yes |
| `base` | 95% of all frames within 2 s | 1.31 s | 1.36 s | yes |
| `vanish`: a node with 2 or more children goes silent | No node below it has a gap over 2 s | 0.89 s | 0.99 s | yes |
| `vanish`: 5 such nodes at once | Reported only | 1.67 s | 2.34 s | - |
| `hostile`: 5 of 50 attack | Honest viewers get the full stream | 45 of 45 | 45 of 45 | yes |
| `hostile-top` | Honest viewers get the full stream | 44 of 45 | 41 of 45 | **2 of 3 runs failed**, [none since](#attackers-next-to-the-publisher) |
| `hostile` and `hostile-top` | Bad frames used by an honest node | 0 | 0 | yes |
| `hostile` and `hostile-top` | Children that kept a peer after it attacked them | 0 | 0 | yes |
| `leeches`: 10 of 50 have no upload and join first | All get the full stream | 50 of 50 | 50 of 50 | yes |
| `control`: 50 viewers on the publisher | Must fail | 0 of 50 | 0 of 50 | yes |
| `small`: 2 viewers on the publisher | Full stream, 95% within 2 s | 0.15 s | 0.15 s | yes |

The median and worst are over the three runs, each with its worst viewer for gaps and use of resources.

Every run. The same seed does not give the same tree, since that depends on timing.

| Scenario | Seed | Result | Viewers with full stream | Delay, median / p95 / worst, s | Upload over payload | Host load |
|---|---|---|---|---|---|---|
| `nat` | 1 | pass | 20 of 20 | 0.39 / 0.66 / 1.33 | 2.14 | 18.15 |
| `nat` | 2 | pass | 20 of 20 | 0.41 / 0.97 / 1.67 | 2.14 | 8.84 |
| `nat` | 3 | pass | 20 of 20 | 0.43 / 1.03 / 2.08 | 2.14 | 30.54 |
| `phone` | 1 | pass | 20 of 20 | 0.41 / 1.13 / 1.78 | 2.16 | 16.52 |
| `phone` | 2 | pass | 20 of 20 | 0.48 / 1.14 / 2.06 | 2.15 | 14.13 |
| `phone` | 3 | fail | 20 of 20 | 0.47 / 0.88 / 1.52 | 2.16 | 9.78 |
| `base` | 1 | pass | 50 of 50 | 0.70 / 1.36 / 2.70 | 2.13 | 17.19 |
| `base` | 2 | pass | 50 of 50 | 0.63 / 1.31 / 2.30 | 2.13 | 12.14 |
| `base` | 3 | pass | 50 of 50 | 0.64 / 1.19 / 2.38 | 2.13 | 6.92 |
| `vanish` | 1 | pass | 44 of 44 | 0.75 / 1.56 / 2.93 | 2.13 | 17.21 |
| `vanish` | 2 | pass | 44 of 44 | 0.82 / 1.98 / 3.93 | 2.14 | 11.65 |
| `vanish` | 3 | pass | 38 of 44 | 0.86 / 3.37 / missing | 2.16 | 12.30 |
| `leeches` | 1 | pass | 50 of 50 | 0.53 / 1.07 / 2.02 | 2.13 | 16.52 |
| `leeches` | 2 | pass | 50 of 50 | 0.63 / 1.33 / 2.33 | 2.13 | 11.39 |
| `leeches` | 3 | pass | 50 of 50 | 0.71 / 1.40 / 2.26 | 2.13 | 17.49 |
| `hostile` | 1 | pass | 45 of 45 | 0.91 / 1.85 / 3.64 | 2.14 | 10.25 |
| `hostile` | 2 | pass | 45 of 45 | 1.00 / 1.99 / 4.14 | 2.13 | 17.83 |
| `hostile` | 3 | pass | 45 of 45 | 0.66 / 1.28 / 3.51 | 2.13 | 14.50 |
| `hostile-top` | 1 | fail | 41 of 45 | 0.76 / 3.41 / missing | 2.16 | 17.38 |
| `hostile-top` | 2 | pass | 45 of 45 | 0.96 / 2.83 / 4.66 | 2.17 | 17.48 |
| `hostile-top` | 3 | fail | 44 of 45 | 0.88 / 2.65 / missing | 2.16 | 17.79 |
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

`control` with seeds 2 and 3 ran twice. The first time the simulator stopped without a verdict, because viewers had
ended by themselves. With 50 viewers on one publisher some get no connection for 30 seconds, and then say that no direct
path was possible and exit. Seen with seed 3, and the likely cause with seed 2, whose log was lost. The simulator was
changed to judge such runs. In any other scenario a run now fails if a program ends by itself.

Longest frame gap of the nodes below the silent ones, median / worst in seconds:

| Seed | `nat`, one node silent | `vanish`, one node silent | `vanish`, five more nodes silent |
|---|---|---|---|
| 1 | 0.77 / 0.78 | 0.79 / 0.89 | 0.79 / 1.04 |
| 2 | 1.02 / 1.57 | 0.65 / 0.99 | 0.77 / 1.67 |
| 3 | 1.42 / 1.54 | 0.70 / 0.77 | 1.59 / 2.34 |

A gap counts the time without a new frame and the longest run of frames that never came. In `vanish`, the full stream
and the delay are not required, because the nodes that fall silent take frames with them. With seed 3 both children of
the publisher were among the five, so that all other viewers were below them. The first silent node always gets the
stream from another viewer. A build that does not notice silence fails with 2.59 seconds.

In `hostile`, five of the nodes that have children turn on them 5 seconds into the window: one each alters, reorders,
replays, forges or withholds frames. In the three runs they attacked 35 children. Of those, 28 barred the attacker and 7
left it.

In `control` the publisher's link was full at 12 Mbit/s for the whole window. So the simulated limit is real and is what
stops the stream.

### Router pairs

Seconds from dialing to a direct path, median / worst of the 3 `nat` runs on links with 10 to 50 ms of delay each way
and no loss. The node that dials knows its relay already. "No" means that every packet had to go through the relay, so
that galtland does not use the connection.

| From, to | Public | Home | Carrier-grade NAT | Symmetric NAT | No UDP |
|---|---|---|---|---|---|
| Public | 0.06 / 0.12 | 0.50 / 0.59 | 0.58 / 0.62 | 0.44 / 0.54 | no |
| Home | 0.08 / 0.15 | 0.48 / 0.62 | 0.56 / 0.75 | no | no |
| Carrier-grade NAT | 0.07 / 0.10 | 0.75 / 0.76 | 0.55 / 0.60 | no | no |
| Symmetric NAT | 0.14 / 0.19 | no | no | no | no |
| No UDP | no | no | no | no | no |

- A node that has only just started takes up to 1.1 s. If the other node is on another relay, it takes up to 1.4 s.
- On links with 60 ms of delay each way and 1% loss, measured three times during development: 1.05 s in the median and
  1.76 s at worst, or 1.6 s and 2.53 s from a node that has only just started.
- Each connected to every other through the relay within 0.8 s.

### What the relays carried

| Run | Busiest second, kB | In all, MB | Relayed connections |
|---|---|---|---|
| `nat` 1 | 340 | 4.36 | 174 |
| `nat` 2 | 247 | 5.37 | 224 |
| `nat` 3 | 400 | 7.87 | 265 |
| `phone` 1 | 231 | 5.54 | 178 |
| `phone` 2 | 168 | 5.60 | 167 |
| `phone` 3 | 334 | 8.76 | 225 |

From the relays' own counters. One copy of the stream is 500 kB per second and 30 MB per minute. Each relayed connection
cost 24 to 39 kB on average, for the handshake and for finding a path, and up to 76 kB if it never becomes direct and
stays open for a minute. That is the same amount in both directions. Before video was added it was 22 to 30 kB, and 309
kB in the busiest second. Since then a refused viewer keeps its connection longer to find a path.

The requirement is that no node sends media over a relayed path. Only what already waits when a direct path is lost can
still go that way, encrypted. The simulator cannot tell it from introductions. It takes the requirement as broken if the
relays carry as much as one copy of the stream in any second from the start of the window, or in all 1% of the media
that viewers received. So it would not notice a short burst. Two
earlier limits, set before those costs were known, were too low: 2.5 MB in all, and 30 kB for each connection. A build
that does send media over relays fails the check, with 592 kB in the busiest second and 10.7 MB in all. So the check has
little room on either side: 400 kB in the busiest second of `nat` 3 were connections only, and `phone` 3 came to 0.91%
of the media. A development run in which six phones changed networks failed the check with 1.01%, at 300 kB in its
busiest second. What keeps media off a relayed path is that both sides refuse it. That has tests of its own.

### Phones

What a viewer used in the window of `phone`, the worst of its group:

| Seed | Viewers | Children | Processor, % of a core | Wakeups per second | Memory, MB | Received / payload | Sent / payload |
|---|---|---|---|---|---|---|---|
| 1 | 6 phones | 0 | 2.8 | 459 | 20.3 | 1.119 | 0.042 |
| 1 | 4 others | 0 | 3.6 | 572 | 21.2 | 1.128 | 0.112 |
| 1 | 1 other | 1 | 4.4 | 677 | 20.8 | 1.133 | 1.151 |
| 1 | 9 others | 2 | 5.1 | 835 | 21.2 | 1.162 | 2.211 |
| 2 | 6 phones | 0 | 3.3 | 446 | 20.1 | 1.105 | 0.040 |
| 2 | 4 others | 0 | 4.1 | 576 | 20.6 | 1.102 | 0.076 |
| 2 | 1 other | 1 | 5.0 | 647 | 21.2 | 1.152 | 0.594 |
| 2 | 9 others | 2 | 6.1 | 838 | 21.2 | 1.157 | 2.219 |
| 3 | 6 phones | 0 | 4.5 | 439 | 20.1 | 1.078 | 0.048 |
| 3 | 4 others | 0 | 6.3 | 584 | 21.2 | 1.143 | 0.135 |
| 3 | 2 others | 1 | 7.3 | 705 | 20.6 | 1.140 | 1.170 |
| 3 | 8 others | 2 | 8.2 | 795 | 21.1 | 1.164 | 2.220 |

- "Others" without children offer to share as well, but had no child in the whole window. The limits of 1.15 and 5% are
  for viewers that share nothing. In every run some of the others sent 8 to 14% without a child. It goes to the up to 32
  nodes that they stand by for, and to a search for standbys that never paused in a full tree at that time. Up to 0.1.7
  only nodes that share nothing paused it.
- **The processor limit failed with seed 3**, with 6.3% for one viewer that shares but had no child. It asked 81 nodes
  for a standby in that minute. The phones, with nothing to do but receive, took 4.5% there and 2.8% with seed 1. The
  machine is shared and slows down when it is hot, so the same work takes a different share. To see whether the program
  got slower, seed 3 ran three more times with it and with the program from before video, in turn. The worst viewer
  without children took 2.1, 2.1 and 1.7%, and 2.9, 1.7 and 1.7% with the older one. All six runs passed. They do not
  replace the failed one.
- The limits held no phone back: none was ever throttled, and the kernel counted 9.8 MB at most for one.
- Data includes the headers of all packets, standbys and requests. Per hour of a 4 Mbit/s stream a phone thus receives
  about 2 GB and sends 75 MB. 1.8 GB of it is the stream.
- **Each change of parent costs a phone about 3% of a minute's data**, since the old and the new one send at the same
  time. Two in a minute can go over the limit of 1.15. On five other seeds with six network changes each, phones
  received 1.130 at most and sent 4.8%.
- Memory is the peak of what the process had in RAM.
- The program runs on one thread. A phone wakes about 450 times a second. What that costs a battery was not measured.
- **Phones acknowledge every second packet.** Every tenth would do, and took a viewer from 1.67% to 1.27% of a core side
  by side on one machine. `galt` asked for that until 2026-12-26. It no longer does: with this setting the QUIC library
  can panic after losses while a connection begins ([noq 957](https://github.com/n0-computer/noq/issues/957)), which no
  run here has shown. It also forgot the setting on each path that took over from a relay ([noq
  953](https://github.com/n0-computer/noq/issues/953)), so most phones sent 3.4 to 4.0% of the payload with it as well,
  and only a few 1.2 to 1.7%.

**Another network**, in `phone`. 66 seconds after the start of the window one phone gets a new address behind a new
router, and its old paths are dead. It went on after 1.80, 2.08 and 2.38 seconds. iroh notices after about 0.3 seconds,
and reaching the relay again takes 0.8, or 1.4 if a packet is lost.

A single lost packet decides whether it takes 2 seconds or 3. A private version of the simulator let all six phones
change networks, one after the other. QUIC repeats a packet after three times the round trip that it expects on a path
not measured yet:

| Expected round trip | Changes | Median gap, s | Worst, s | Over 2.5 s | Over 3 s |
|---|---|---|---|---|---|
| 333 ms, the default | 18 | 2.08 | 3.26 | 4 | 2 |
| 150 ms | 18 | 2.20 | 3.00 | 4 | 0 |
| 111 ms, in use | 18 | 2.17 | 3.05 | 2 | 1 |
| 111 ms, five later builds | 120 | 2.17 | 3.73 | 17 | 8 |

So **the requirement of 3 seconds is missed in about one change in fifteen**: 9 of 138 with the value in use. The first
three rows are too few to tell the values apart. In those that were looked at, the first packet of the TCP connection to
the relay was lost, which the operating system repeats after a second. `galt` has no say in that. The one of 3.73
seconds had another cause: the phone had a single standby, so the loss of its parent did not look like a new network,
and it asked two other nodes first.

This does not show whether two rules above work. Without the rule for another network the phone was still back after
2.10 seconds, since a standby happened to have a slot, and without the rule for silent parents after 1.84 seconds, since
iroh reports a dead path as well. Small cases show both: a test of the decision logic takes all connections from a node
and expects it to ask its old parent, and in `vanish` a build that does not notice silence fails.

`galt` also builds for 64-bit ARM Linux (`nix build .#galt`). That program published to one on another processor, but only
in an emulator: it was not run on such a machine.

### Over the real internet

All of this was between one home, behind its router, and a computer in a data centre with a public address of its own.

On 2026-12-25 a viewer on one side watched a publisher on the other, over the internet and with the public relays,
for 10 minutes of the test signal. All 18,160 frames arrived, over a direct path, with a longest gap of 0.08 seconds.

### Real video

OBS 33 with generated video and sound at 720p, 30 pictures and about 47 audio frames a second and 3.9 Mbit/s, to `galt
publish --rtmp`, to `galt play` in a window on a virtual display.

**On one machine**: the picture and the sound arrive. When OBS is killed and started again, the same link and the same
window go on. OBS with its default key frame setting is refused within about 3.5 seconds of connecting, with the setting
to change. In what the player gets, the sound is 20 to 37 ms ahead of the picture, as OBS sends it.

**Between a home and a data centre**, 30 minutes over the public relays. OBS, the publisher and the player were on one
network, and the viewer that serves the player on the other. So each frame of the player crossed the internet twice,
until that viewer was killed half way. A minute later a viewer started there again and got the stream from the player:

| | Required | Measured |
|---|---|---|
| Frames within 5 s, at the player | 99.9% | 140,047 of 140,047 |
| Frames within 5 s, at the other viewer, before and after | 99.9% | 70,120 of 70,120 and 64,828 of 64,828 |
| From the RTMP input to the player, 95% | 3 s | 0.60 s, 0.54 in the median |
| Longest gap, which was when the serving viewer was killed | 2 s | 0.90 s |
| Sound against picture in the stream, by their times | 100 ms | 2 ms at most |

The paths were direct. The second viewer took 434 MB directly and 0.8 MB through relays. A public relay told two of the
nodes at their start that it was slowing them down for sending too much. Both had the stream 1 to 3 seconds later.

**A rehearsal of the final run**, 30 minutes with all nodes on one machine and the public relays. The publisher has room
for one viewer, so the one with the window hangs below another one. That one is killed half way and comes back:

| | Required | Measured |
|---|---|---|
| Frames within 5 s | 99.9% | 140,037 of 140,037 |
| From the RTMP input to the player, 95% | 3 s | 0.31 s, 0.24 in the median |
| Longest gap, which was when the serving viewer was killed | 2 s | 0.88 s |
| Sound against picture in the stream, by their times | 100 ms | 20 ms at most |

`galt publish` took 2.3% of a core and 24 MB, `galt play` 2.9% and 23 MB without `mpv`. With all nodes on one machine
this shows that the program holds out, not how it does on a real network.

An earlier rehearsal, one minute long, failed with a gap of 3.25 seconds: a publisher with one slot kept it for the
killed viewer until the connection timed out. Now a child that has fallen silent loses its slot as soon as one other
node says so.

### Time to the first frame

| Scenario | Median, s | Worst of three runs, s |
|---|---|---|
| `nat` | 2.0 | 3.9 |
| `phone` | 2.2 | 5.3 |
| `base` | 1.3 | 3.7 |
| `leeches` | 2.0 | 6.1 |

**What made some viewers wait for 7 to 15 seconds.** Nearly all of those were behind symmetric NAT. Such a viewer has a
direct path only to the two public ones. Its first request through a relay was often refused, and the connection was
closed before a direct path was found. iroh then holds back further attempts to the same node for 5 seconds. Now the
viewer keeps a refused connection for up to 1.5 seconds, for the path only. Also, a public node says at once how it can
be reached, as soon as it knows, instead of with its next request.

The same seeds before and after, 8 runs of `nat` and 7 of `phone`, from development and acceptance:

| Scenario | Viewers | Median, s | 95%, s | Worst, s | Over 7 s |
|---|---|---|---|---|---|
| `nat` before | 160 | 2.2 | 4.3 | 14.9 | 7 |
| `nat` after | 160 | 2.2 | 4.0 | 9.8 | 1 |
| `phone` before | 140 | 2.8 | 5.7 | 14.7 | 5 |
| `phone` after | 140 | 2.7 | 5.2 | 8.9 | 1 |

What is left is waiting until the first public viewer has joined, and asking one node after another further down the
tree, at 0.4 to 1.2 seconds each.

An open node could also state its own address in its request, so that others need not find it. That was not the main
cause, so it was not done.

**Without IPv6**, a viewer used to wait for the whole report on its network, which can take exactly 3 seconds, and then
warned that no relay answers. Now it asks after 0.7 seconds at the latest, with what it knows by then, and tells its
parent what it learns later. The warning comes after 5 seconds, and only if no relay answered. On one computer with IPv4
only and the public relays, three starts took 3.02, 3.03 and 3.40 seconds to the first frame before, and 0.93, 0.76 and
0.72 after.

### Attackers next to the publisher

In `hostile-top` two of the five attackers hold both slots of the publisher, so nobody gets anything that did not pass
through one of them. It used to fail in about every second run, by a few viewers. **Now all 45 honest viewers got the
full stream in all 10 acceptance runs**, five of them with seeds that the development had not used:

| Seed | 1 | 2 | 3 | 4 | 5 | 71 | 72 | 73 | 74 | 75 |
|---|---|---|---|---|---|---|---|---|---|---|
| Furthest that any honest viewer fell behind, s | 3.53 | 3.16 | 3.34 | 4.77 | 3.93 | 2.78 | 3.20 | 3.56 | 3.30 | 2.61 |

A frame is lost when it is 5 seconds late, so seed 4 had little to spare. A run that fails is still possible.

The program before and the present one ran in turn with nine other seeds. The old one passed 5 of 9, with 44, 30, 39 and
39 viewers in the other four, and the new one 9 of 9:

| Seed | 305 | 306 | 307 | 308 | 309 | 310 | 311 | 312 | 313 |
|---|---|---|---|---|---|---|---|---|---|
| Before, s | 4.39 | lost | 4.18 | 4.91 | 4.10 | lost | lost | lost | 3.87 |
| Now, s | 3.62 | 3.59 | 3.78 | 2.68 | 3.66 | 3.56 | 3.27 | 3.52 | 4.87 |

What an attack does, and what the change was:

- An attacker loses its slot 0.7 to 2.7 seconds after the signal to attack. Until then nobody below it gets anything.
  Four to six branches of the tree compete for the two slots, and the others attach to the ends of those that win.
- That alone costs nobody a frame. But then the whole tree has to catch up, and nodes with two children use 88% of their
  upload in normal times already. They filled the queues of their own links, lost up to 3% of their packets there, and
  each part of the stream waited for the queue and for repeats, at every hop. The tree fell behind for ten seconds more.
- In four runs all viewers together waited 132 seconds for parts that their parent had already, for up to 1.7 seconds
  over a single hop. With [short queues](#congestion-control) it was 20 seconds.

**What an attacker next to the publisher can still do** is to stop the stream for everybody below it for one or two
seconds, once for each slot that it gets. It is not trusted more for having behaved: whoever two children accuse loses
the slot. More attackers than here, or some that come back again and again, were not tried.

Other ideas were tried in the replay below or thought through, and not used:

| Idea | Why not |
|---|---|
| Give up a silent parent after 0.5 s in place of 0.7 | Gains 0.13 to 0.2 seconds. An honest new parent may need longer for its first frame |
| A late node borrows missing parts from others | Gains 0.5 seconds at best, costs data, and others lose frames if many borrow |
| More children of the publisher, each with a part of the stream | A third whole copy does not fit in its upload. Parts of the stream need another protocol |
| Trials before somebody may be next to the publisher | An attacker behaves for as long as it is tried |

The tests of the decision logic replay the attack on 440 simulated trees of 50 viewers, five of them attackers, and allow
4 in which honest viewers lose frames or get some too late. Every pair of behaviours in the publisher's slots has 40 of
them, with the other attackers among the viewers that have children, but not right below those two. In the last 40 all
five are anywhere among the viewers that have children. A longer replay had 4400 such trees. In 20 of them honest viewers
lost frames or got some too late, 26 viewers in all. With a third attacker right below the publisher's children it was 66
of 4000 trees and 118 viewers. These tests send frames without the losses and queues of a real link, so they do not show
what short queues change.

### Earlier acceptance rounds

| Round | Runs | Failed |
|---|---|---|
| First | 18: three seeds of each scenario except `hostile-top` | `vanish` seed 2, with a gap of 2.20 s. `leeches` seed 2, where one viewer missed 4 frames |
| Second, same nodes, simulator changed | the same 18 | none |
| Review | `hostile` and `vanish` with seed 6 | `hostile`: none of 45 viewers got the full stream |
| Accusations decide about slots | 15 of the older scenarios, 10 of `hostile-top` | `hostile-top` four times, with 36, 41, 43 and 39 of 45 viewers |
| Groups are sent in parts | 15 of the older scenarios, 10 of `hostile-top` | `hostile-top` four times, with 37, 44, 36 and 42 of 45 viewers |
| Relays and direct paths | three seeds of each scenario | `hostile-top` once, with 43 of 45 viewers |
| Video, first round | three seeds of `nat`, `phone`, `base`, `vanish`, `leeches`, `hostile` and `hostile-top`, and `phone` 3 twice more | `phone` 3, with 6.4% of a core for one viewer without children. The two repeats passed. `hostile-top` once, with 44 of 45 viewers. `hostile` 1 and `hostile-top` 1 first stopped without a verdict, because a program was missing, and then ran again |

The round reported above came after the last change to the program. It is the second one with video.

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

Development of video, with seeds 201 to 206. None of these is an acceptance run:

| Program | Runs | Failed |
|---|---|---|
| Before video | `nat` and `phone` 201 to 206 | `nat` 202: a gap of 2.22 s below the silent node. `phone` 202: a phone received 1.157. `phone` 205: 3.40 s for another network |
| Asks at once | `nat` and `phone` 201, twice each | none |
| Keeps refused connections | `nat` 201 to 205, `phone` 201 to 204 | `phone` 203: 3.01 s for another network |

Between the first two rounds, logs moved from disk to memory, because a busy disk had stopped nodes for up to 1.74
seconds. Since then a run in which the publisher freezes for over half a second is invalid. The failed `vanish` run
would have been, and the failed `leeches` run would not. That the pause caused its loss is likely but not proven.

In every passed round the median of `base` was 2.13 times the payload in upload, and 95% of frames came within 1.23 to
1.48 seconds. The longest gap below one silent node was 0.97 seconds. Below five it was 2.28 seconds, but
4.44 in the first round and 7.35 in the review.

### The version that can be installed

One run of each scenario on 2026-12-27, all with seed 201 and one program. Every required check was met. Seconds are the
median, 95% and the worst:

| Scenario | Result | Viewers with the full stream | Delay of the frames | First frame | Upload over payload |
|---|---|---|---|---|---|
| `hostile-top` | pass | 45 of 45 | 0.95 / 2.19 / 3.60 | 1.35 / 2.22 / 2.95 | 1.24 |
| `hostile` | pass | 45 of 45 | 0.75 / 1.30 / 2.53 | 1.50 / 2.50 / 3.21 | 2.14 |
| `phone` | pass | 20 of 20 | 0.38 / 0.98 / 2.08 | 2.54 / 4.80 / 5.21 | 2.16 |
| `nat` | pass | 20 of 20 | 0.40 / 0.93 / 1.24 | 2.05 / 2.84 / 3.19 | 2.14 |
| `base` | pass | 50 of 50 | 0.67 / 1.21 / 1.78 | 1.36 / 2.04 / 2.59 | 2.14 |
| `vanish` | pass | 44 of 44 | 0.70 / 1.35 / 3.00 | 1.26 / 2.21 / 2.50 | 2.14 |
| `leeches` | pass | 50 of 50 | 0.73 / 1.13 / 1.80 | 1.76 / 4.37 / 5.83 | 2.14 |
| `farther` | pass | 50 of 50 | 0.93 / 1.98 / 3.27 | 1.23 / 2.25 / 3.17 | 2.13 |
| `narrow` | pass | 20 of 20 | 0.69 / 1.28 / 1.71 | 2.74 / 4.05 / 4.09 | 1.09 |
| `small` | pass | 2 of 2 | 0.06 / 0.13 / 0.26 | 0.68 / 1.00 / 1.00 | 2.14 |
| `tree` | pass | 6 of 6 | 0.17 / 0.38 / 0.59 | 0.95 / 1.18 / 1.18 | 2.14 |
| `control` | pass | 0 of 50 | missing | missing | 3.00 |
| `links` | pass | | | | |

The phone that got another network went on after 1.76 s. One run per scenario says less than the rounds above: some of
the known limits show in one run of several.

**`narrow`** is a publisher whose line carries 5 Mbit/s while it assumes 12. Before it [found that
out](#the-tree), none of the 20 viewers got the full stream with seed 201.

### Runs with other seeds

A review ran the same program with seeds that its development had not used: `nat` and `phone` 51 to 53, `hostile` 51 and
52, `vanish`, `base`, `leeches` and `hostile-top` 51. Every viewer got the full stream in all 12. Ten passed:

- `phone` 51 failed. The phones sent 5.2% of the payload, and 5% is allowed. They received 1.127 times the payload.
- `hostile-top` 51 failed one check, that somebody barred each peer that sent bad frames. The peer that forges frames
  had sent none: the attacker next to the publisher had cut it off just before the frame that it spoils, and its two
  children had left it for that reason. The check does not know this case. It can fail wrongly, but not pass wrongly.

**Of the version with short queues**, a review let all routes get longer in mid-stream, which no scenario had done. In
the first form of the rule a sender then stayed at 90 KiB for good. The way to and from each viewer took longer from
second 20 on, which adds four times as much to a round trip between two viewers. Viewers with the full stream, of 50:

| Longer by | Seed | Before short queues | First form | Now |
|---|---|---|---|---|
| 25 ms | 81 | 50 | **0** | 50 |
| 25 ms | 82 | 50 | not run | 50 |
| 50 ms | 81 | 47 | **0** | 42 |
| 50 ms | 82 | 50 | not run | 45 |

The first of these is a scenario now, `farther`. It passed with seeds 83 and 84, and with the first form only 3 of 50
viewers kept the stream. **When all routes get 200 ms longer at once, a few viewers more lose frames than without the
rule.**

**`hostile-top` passed 13 of 14 runs with the rule as it is now**, with seeds 81, 91 to 98, 306 and 310 to 312, seed 92
twice. The version before short queues had failed the last four of these seeds. The run that failed was the first with
seed 92: 4 of 45 viewers lost 26 to 41 of 1,800 frames, about a second. After the attack their branch hung ten steps
below the publisher, and was too late with what it passed on. In turn on seeds 92 and 94 to 98 the first form and the
present one passed all six runs each. A stricter one, which kept less under way, passed five and was dropped. **So
attackers next to the publisher can still cost a few viewers a second now and then.**

One run each with seed 91 of `hostile`, `base`, `vanish`, `leeches`, `nat`, `phone`, `web` and `web-crowd` passed.
`web-hostile` 91 failed, since one browser on a phone's link had its first frame after 5.2 seconds. `phone` passed with
seeds 1 to 3 as well.

The slowest first frames of the older review came after 12.1 seconds in `nat` 52 and 12.0 in `phone` 52. The longest gap
for another network was 2.06 seconds, and below a silent node 0.94. At first `phone` did not start on a machine that
also has the older kind of cgroups, which the simulator now handles.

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

### Gaps that are rare

A test of the decision logic lets a node with two children vanish from a tree in which two of twenty viewers can only be
served by two others. No viewer should have a gap over 2 seconds. Of 2000 such trees **15 have one, the longest of 3.06
seconds**. With the search for standbys of 0.1.7 and before it was 18, with 3.29 seconds. In these trees almost everybody
hangs from the one that vanishes, a child of the publisher. So its children have nobody who could stand by for them, and
only one of them gets its slot. In 27 runs of `nat` over all versions a gap over 2 seconds was seen once, with 2.22.

### A line that is dead for a while

In `outage` the line of the publisher, or of one viewer, loses everything for 10, 30 or 60 seconds, as when a router
starts again. All are behind home routers or a carrier's. Three viewers watch, and somebody new comes 3 seconds after the
line is back. On 2026-12-30 it ran five times with iroh as published, and three times with our change:

| | iroh as published | Changed |
|---|---|---|
| Frames again after an outage of 10 s | 2.9 to 4.3 s | 2.8 to 4.2 s |
| After 30 s | 2.7 to 7.2 s | 2.4 to 7.1 s |
| After 60 s | 3.9 to 10.1 s | 4.2 to 9.3 s |
| First frame of the newcomer, publisher away for 60 s | **11.1 to 30.1 s** | 1.1 to 5.9 s |
| The same in all other cases | 1.1 to 2.2 s | 1.1 to 2.2 s |

The times for frames are counted from the moment the line was back, and those of the newcomer from its own start 3 seconds
later. The scenario allows 10 seconds for each, and then 3 seconds without a frame. It drops all packets on a simulated
line. The router and the source of the stream keep running, unlike in some real outages.

Since 0.1.14 there is also an outage of 4 seconds. In three runs each on 2027-01-02 frames came again 0.38 to 0.92 seconds
after the line with 0.1.13, and 0.37 to 1.02 seconds with a build on the way to 0.1.14.

## What was not tested

- Many real networks and routers. Only [one home and one data centre](#over-the-real-internet) were, and never two homes. Everything else ran on
  simulated links on one machine, with one shared clock and over IPv4. The routers there are models of common kinds.
- A real phone, its battery, and mobile operating systems, which stop programs in the background.
- Routers that open a port on request (UPnP and the like). Nodes ask only for the port that browsers connect to.
- How fairly the congestion controller shares a link with other traffic, and what a queue that others keep full does to
  the stream.
- `farther` with a phone, or with only a few routes that change.
- More than 50 viewers, viewers that keep coming and going, and links whose capacity changes.
- That a parent ends a session whose path stops being direct. No small test covers it, since that takes a network where
  paths change. A build in which neither side notices fails `phone`, with a gap of 3.45 seconds.
- Phones behind symmetric NAT. They search for standbys more often than other phones, so they may send more than 5%.
- More than 5 attackers. Attackers that accuse honest nodes together were tested only in the decision logic.
