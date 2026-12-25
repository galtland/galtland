// SPDX-License-Identifier: AGPL-3.0-only

//! Many [`Swarm`]s in a model of a network: messages arrive late, nodes come, vanish and lie. The rules are checked
//! from outside, on who sends to whom, not on what the nodes believe.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};

use super::*;

const STEP: Millis = 10;
/// How often a node looks at the clock when nothing happens.
const TICK: Millis = 50;
/// Time between frames. Coarser than a real stream, finer than any timeout.
const FRAME: Millis = 100;
/// Frames older than this are not passed on.
const TOO_OLD: Millis = 5_000;
/// How much of its upload a node fills with a child in every slot, in percent.
const FULL_LOAD: u64 = 88;
/// How long a transport takes to give up on a vanished peer.
const IDLE: Millis = 3_000;
const ROOT: usize = 0;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Nature {
    Honest,
    /// Takes children and sends them nothing but signs of life.
    Staller,
    /// Takes a slot and sends everyone away, to nodes that do not exist.
    Refuser,
    /// Serves its children well at first, but now sends bad frames.
    Forger,
}

struct Node {
    swarm: Swarm,
    nature: Nature,
    vanished: bool,
    /// Oldest and newest frame it has, by number.
    oldest: u64,
    newest: u64,
    arrived: Option<Millis>,
    longest_gap: Millis,
    /// Frames that never came.
    missed: u64,
    upload_busy_until_us: u64,
    path: Vec<PeerId>,
}

struct Conn {
    dialer: usize,
    parent: ParentId,
    listener: usize,
    /// The next frame the dialer wants.
    wants: u64,
    /// What to send, once the listener serves the dialer.
    serving: Option<Serving>,
    answered: bool,
    /// Messages keep their order in each direction.
    last: [Millis; 2],
}

#[derive(Clone, Copy)]
struct Serving {
    /// Nothing is sent before this frame exists.
    begin: u64,
    next: u64,
    last: u64,
}

enum Message {
    Request(Ask, u64),
    Notice(Notice),
    Frame(u64),
    /// To the dialer if true.
    Closed(bool),
}

struct World {
    now: Millis,
    random: Random,
    nodes: Vec<Node>,
    conns: BTreeMap<u64, Conn>,
    next_conn: u64,
    mail: BTreeMap<(Millis, u64), (u64, Message)>,
    sent: u64,
    looping_since: Option<Millis>,
    /// Among honest nodes only. A loop through a liar ends when somebody in it starves.
    longest_loop: Millis,
}

fn peer(index: usize) -> PeerId {
    PeerId([index as u8; 32])
}

fn addr() -> SocketAddr {
    ([10, 0, 0, 1], 1).into()
}

impl World {
    fn new(seed: u64) -> Self {
        let mut world = Self {
            now: 0,
            random: Random(seed),
            nodes: Vec::new(),
            conns: BTreeMap::new(),
            next_conn: 0,
            mail: BTreeMap::new(),
            sent: 0,
            looping_since: None,
            longest_loop: 0,
        };
        world.join(2, Nature::Honest);
        world
    }

    fn join(&mut self, slots: u8, nature: Nature) {
        let index = self.nodes.len();
        let root = (index != ROOT).then(|| Candidate {
            peer: peer(ROOT),
            addrs: vec![addr()],
        });
        let seed = self.random.bits();
        self.nodes.push(Node {
            swarm: Swarm::new(peer(index), root, slots, seed),
            nature,
            vanished: false,
            oldest: 0,
            newest: 0,
            arrived: None,
            longest_gap: 0,
            missed: 0,
            upload_busy_until_us: 0,
            path: Vec::new(),
        });
    }

    fn vanish(&mut self, index: usize) {
        self.nodes[index].vanished = true;
        let conns: Vec<u64> = self.conns.keys().copied().collect();
        for id in conns {
            let conn = &self.conns[&id];
            if conn.dialer == index || conn.listener == index {
                let to_dialer = conn.listener == index;
                self.sent += 1;
                self.mail.insert(
                    (self.now + IDLE, self.sent),
                    (id, Message::Closed(to_dialer)),
                );
            }
        }
    }

    fn post(&mut self, id: u64, message: Message) {
        let Some(conn) = self.conns.get_mut(&id) else {
            return;
        };
        let to_dialer = !matches!(message, Message::Request(..) | Message::Closed(false));
        let last = &mut conn.last[usize::from(to_dialer)];
        *last = (*last).max(self.now + 10 + self.random.below(100));
        self.sent += 1;
        self.mail.insert((*last, self.sent), (id, message));
    }

    fn act(&mut self, index: usize) {
        if self.nodes[index].vanished {
            return;
        }
        for action in self.nodes[index].swarm.poll(self.now) {
            match action {
                Action::Connect { session, to, ask } => {
                    self.next_conn += 1;
                    let id = self.next_conn;
                    let listener = usize::from(to.peer.0[0]);
                    let conn = Conn {
                        dialer: index,
                        parent: session,
                        listener,
                        wants: 0,
                        serving: None,
                        answered: false,
                        last: [0; 2],
                    };
                    self.conns.insert(id, conn);
                    // Setting up a connection takes a round trip more.
                    let held = self.now;
                    self.now += 10 + self.random.below(200);
                    self.request(id, ask);
                    self.now = held;
                }
                Action::Subscribe { session, ask } => {
                    if let Some(id) = self.dialed(index, session) {
                        self.request(id, ask);
                    }
                }
                Action::Leave(session) => {
                    if let Some(id) = self.dialed(index, session) {
                        self.post(id, Message::Closed(false));
                    }
                }
                Action::Notify(child, notice) => {
                    if let (NoticeKind::Move, Some(conn)) = (notice.kind, self.conns.get(&child.0))
                    {
                        assert!(conn.serving.is_some());
                    }
                    self.post(child.0, Message::Notice(notice));
                }
                Action::Serve {
                    child,
                    notice,
                    replacing,
                } => {
                    let newest = self.nodes[index].newest;
                    let mut begin = 0;
                    if let Some(old) = replacing.and_then(|old| self.conns.get_mut(&old.0)) {
                        begin = newest + 1_000 / FRAME;
                        if let Some(serving) = &mut old.serving {
                            serving.last = begin - 1;
                        }
                    }
                    if let Some(conn) = self.conns.get_mut(&child.0) {
                        let fresh = begin.max(newest + 1);
                        conn.serving = Some(Serving {
                            begin,
                            next: if conn.wants > 1 { conn.wants } else { fresh },
                            last: u64::MAX,
                        });
                    }
                    self.post(child.0, Message::Notice(notice));
                }
                Action::Drop(child) => {
                    if let Some(conn) = self.conns.get_mut(&child.0) {
                        conn.serving = None;
                    }
                    self.post(child.0, Message::Closed(true));
                }
            }
        }
        // A changed path goes out before anything else does.
        let path = self.nodes[index].swarm.path();
        if path != self.nodes[index].path {
            self.nodes[index].path = path;
            self.heartbeat(index);
        }
    }

    fn dialed(&self, index: usize, session: ParentId) -> Option<u64> {
        let mut conns = self.conns.iter();
        let mine = |conn: &Conn| conn.dialer == index && conn.parent == session;
        conns.find(|(_, conn)| mine(conn)).map(|(id, _)| *id)
    }

    fn heartbeat(&mut self, index: usize) {
        let ids: Vec<u64> = self
            .conns
            .iter()
            .filter(|(_, conn)| conn.listener == index && conn.answered)
            .map(|(id, _)| *id)
            .collect();
        let path = match self.nodes[index].nature {
            Nature::Honest | Nature::Forger => self.nodes[index].path.clone(),
            _ => vec![peer(ROOT), peer(index)],
        };
        let complete_us = self.nodes[index].newest * FRAME * 1000;
        for id in ids {
            let notice = Notice {
                kind: NoticeKind::Alive,
                path: path.clone(),
                candidates: Vec::new(),
                complete_us,
            };
            self.post(id, Message::Notice(notice));
        }
    }

    fn deliver(&mut self, id: u64, message: Message) {
        let Some(conn) = self.conns.get_mut(&id) else {
            return;
        };
        let (dialer, listener, parent) = (conn.dialer, conn.listener, conn.parent);
        let to_dialer = !matches!(message, Message::Request(..) | Message::Closed(false));
        let to = if to_dialer { dialer } else { listener };
        if self.nodes.get(to).is_none_or(|node| node.vanished) {
            return;
        }
        let now = self.now;
        match message {
            Message::Request(ask, wants) => {
                conn.answered = true;
                conn.wants = wants;
                let node = &mut self.nodes[listener];
                match node.nature {
                    Nature::Honest | Nature::Forger => {
                        node.swarm
                            .request(ChildId(id), peer(dialer), addr(), &ask, now);
                    }
                    nature => self.lie(id, nature, listener, &ask),
                }
            }
            Message::Notice(notice) => {
                let handled = self.nodes[dialer].swarm.notice(parent, notice, now);
                assert_eq!(handled, Ok(()), "only wrong messages are violations");
            }
            Message::Frame(_) if self.nodes[listener].nature == Nature::Forger => {
                self.nodes[dialer].swarm.bar(peer(listener));
            }
            Message::Frame(number) => {
                let node = &mut self.nodes[dialer];
                let new = number > node.newest;
                if new {
                    if node.newest == 0 {
                        node.oldest = number;
                    } else {
                        node.missed += number - node.newest - 1;
                    }
                    if let Some(arrived) = node.arrived.replace(now) {
                        node.longest_gap = node.longest_gap.max(now - arrived);
                    }
                    node.newest = number;
                }
                let time_us = number * FRAME * 1000;
                node.swarm.frame(parent, new.then_some(time_us), now);
            }
            Message::Closed(true) => {
                self.conns.remove(&id);
                self.nodes[dialer].swarm.parent_left(parent, now);
            }
            Message::Closed(false) => {
                self.conns.remove(&id);
                self.nodes[listener].swarm.child_left(ChildId(id));
            }
        }
        self.act(to);
    }

    fn lie(&mut self, id: u64, nature: Nature, listener: usize, ask: &Ask) {
        let kind = match (nature, ask.subscribe) {
            (Nature::Refuser, _) => NoticeKind::Refused,
            (_, true) => NoticeKind::Accepted,
            (_, false) => NoticeKind::Ready,
        };
        let nobody = 200 + self.random.below(50) as usize;
        let candidate = Candidate {
            peer: peer(nobody),
            addrs: vec![addr()],
        };
        let notice = Notice {
            kind,
            path: vec![peer(ROOT), peer(listener)],
            candidates: vec![candidate],
            complete_us: 0,
        };
        self.post(id, Message::Notice(notice));
    }

    fn step(&mut self) {
        self.now += STEP;
        while let Some(entry) = self.mail.first_entry() {
            if entry.key().0 > self.now {
                break;
            }
            let (id, message) = entry.remove();
            self.deliver(id, message);
        }
        self.send_frames();
        if !self.now.is_multiple_of(TICK) {
            return;
        }
        for index in 0..self.nodes.len() {
            self.act(index);
        }
        if self.now.is_multiple_of(FRAME) {
            self.nodes[ROOT].newest = self.now / FRAME;
        }
        if self.now.is_multiple_of(HEARTBEAT) {
            for index in 0..self.nodes.len() {
                if !self.nodes[index].vanished {
                    self.heartbeat(index);
                }
            }
        }
        self.check();
    }

    fn request(&mut self, id: u64, ask: Ask) {
        let wants = self.nodes[self.conns[&id].dialer].newest + 1;
        self.post(id, Message::Request(ask, wants));
    }

    /// Every node sends what its children still lack, one frame at a time, the one that waits longest first.
    fn send_frames(&mut self) {
        let mut waiting: BTreeMap<usize, Vec<(u64, u64)>> = BTreeMap::new();
        for (id, conn) in &mut self.conns {
            let node = self.nodes.get(conn.listener);
            let node = node.filter(|node| !node.vanished && node.nature != Nature::Staller);
            if let (Some(node), Some(serving)) = (node, &mut conn.serving) {
                let oldest = self.now.saturating_sub(TOO_OLD) / FRAME;
                serving.next = serving.next.max(oldest).max(node.oldest);
                let is_due = (serving.begin..=node.newest).contains(&node.newest)
                    && serving.next <= node.newest;
                if is_due || serving.next > serving.last {
                    let children = waiting.entry(conn.listener).or_default();
                    children.push((serving.next, *id));
                }
            }
        }
        for (index, mut children) in waiting {
            children.sort_unstable();
            let slots = u64::from(self.nodes[index].swarm.slots.max(1));
            let sending_us = FRAME * 10 * FULL_LOAD / slots;
            for (next, id) in children {
                let node = &mut self.nodes[index];
                let Some(conn) = self.conns.get_mut(&id) else {
                    continue;
                };
                let Some(serving) = &mut conn.serving else {
                    continue;
                };
                if next > serving.last {
                    conn.serving = None;
                    node.swarm.child_left(ChildId(id));
                    self.post(id, Message::Closed(true));
                } else if node.upload_busy_until_us <= self.now * 1000 {
                    serving.next += 1;
                    let idle_since = (self.now - STEP) * 1000;
                    node.upload_busy_until_us =
                        node.upload_busy_until_us.max(idle_since) + sending_us;
                    self.post(id, Message::Frame(next));
                }
            }
        }
    }

    fn honest(&self) -> impl Iterator<Item = usize> {
        let nodes = self.nodes.iter().enumerate();
        nodes
            .filter(|(_, node)| node.nature == Nature::Honest && !node.vanished)
            .map(|(index, _)| index)
    }

    /// Children a node sends every new frame to.
    fn load(&self, index: usize) -> usize {
        let newest = self.nodes[index].newest;
        let sends = |conn: &&Conn| {
            let current = |serving: Serving| (serving.begin..=serving.last).contains(&newest);
            conn.listener == index && conn.serving.is_some_and(current)
        };
        self.conns.values().filter(sends).count()
    }

    fn check(&mut self) {
        for index in self.honest() {
            let slots = usize::from(self.nodes[index].swarm.slots);
            assert!(
                self.load(index) <= slots,
                "node {index} is over capacity at {}",
                self.now
            );
        }
        if self.honest().any(|index| self.is_in_loop(index)) {
            let since = *self.looping_since.get_or_insert(self.now);
            self.longest_loop = self.longest_loop.max(self.now - since + TICK);
        } else {
            self.looping_since = None;
        }
    }

    fn is_in_loop(&self, start: usize) -> bool {
        let mut seen = BTreeSet::new();
        let mut index = start;
        while let Some(parent) = self.nodes[index].swarm.parent() {
            index = usize::from(parent.0[0]);
            if index == start {
                return true;
            }
            let node = &self.nodes[index];
            if node.vanished || node.nature != Nature::Honest || !seen.insert(index) {
                return false;
            }
        }
        false
    }

    fn run(&mut self, time: Millis) {
        let end = self.now + time;
        while self.now < end {
            self.step();
        }
    }

    fn has_stream(&self, index: usize) -> bool {
        self.nodes[index].newest + 2_000 / FRAME > self.nodes[ROOT].newest
    }

    /// Whether every honest node has the stream, or else no honest node with the stream has a slot for it.
    fn assert_settled(&self, seed: u64) {
        let orphans: Vec<usize> = self.honest().filter(|i| !self.has_stream(*i)).collect();
        let free = |index: &usize| {
            let node = &self.nodes[*index].swarm;
            self.has_stream(*index) && self.load(*index) < usize::from(node.slots)
        };
        let free: Vec<usize> = self.honest().filter(free).collect();
        assert!(
            orphans.is_empty() || free.is_empty(),
            "seed {seed}: {orphans:?} have no stream while {free:?} have a slot"
        );
        assert_eq!(self.looping_since, None, "seed {seed}: a loop is left");
    }
}

/// Runs `test` for every seed on a few threads and returns the largest result.
fn worst_of(seeds: u64, test: impl Fn(u64) -> Millis + Sync) -> Millis {
    const THREADS: u64 = 4;

    let (test, share) = (&test, |thread| (thread..seeds).step_by(THREADS as usize));
    std::thread::scope(|scope| {
        let threads: Vec<_> = (0..THREADS)
            .map(|thread| scope.spawn(move || share(thread).map(test).max()))
            .collect();
        let results = threads.into_iter().map(|thread| thread.join());
        results
            .map(|worst| worst.expect("a seed failed, see above"))
            .max()
            .flatten()
            .unwrap_or(0)
    })
}

/// Joins, vanishing nodes, leeches and liars in random order, then peace.
#[test]
fn random_events_never_break_the_tree() {
    let longest_loop = worst_of(300, |seed| {
        let mut world = World::new(seed);
        for _ in 0..80 {
            match world.random.below(10) {
                0..=4 if world.nodes.len() < 60 => {
                    let slots = [0, 2, 2, 3][world.random.below(4) as usize];
                    world.join(slots, Nature::Honest);
                }
                5 if world.nodes.len() < 60 => {
                    let nature = [Nature::Staller, Nature::Refuser][world.random.below(2) as usize];
                    world.join(2, nature);
                }
                6..=7 => {
                    let index = world.random.below(world.nodes.len() as u64) as usize;
                    if index != ROOT && !world.nodes[index].vanished {
                        world.vanish(index);
                    }
                }
                _ => {}
            }
            let pause = world.random.below(1_000);
            world.run(pause);
        }
        world.run(60_000);
        world.assert_settled(seed);
        world.longest_loop
    });
    // Two orphans can each find the other's child before word of the change gets there. Then it has to end at once.
    assert!(longest_loop <= 500, "a loop lasted {longest_loop} ms");
}

/// Those that cannot serve come first and fill the publisher's slots. Everyone still gets the stream, and nobody who
/// already had it notices being moved.
#[test]
fn leeches_make_room_without_a_gap() {
    let worst = worst_of(100, |seed| {
        let mut world = World::new(seed);
        for index in 0..50 {
            world.join(if index < 10 { 0 } else { 2 }, Nature::Honest);
            let pause = world.random.below(400);
            world.run(pause);
        }
        world.run(10_000);
        for index in 1..=50 {
            assert!(world.has_stream(index), "seed {seed}: {index} is left out");
        }
        let leeches = world
            .with_parent(ROOT)
            .filter(|i| (1..=10).contains(i))
            .count();
        assert_eq!(leeches, 0, "seed {seed}: a leech kept the publisher's slot");
        world.longest_gap()
    });
    assert!(worst <= 1_000, "someone waited {worst} ms");
}

/// Liars come first and take both of the publisher's slots. Each viewer they fail may have one replaced.
#[test]
fn liars_around_the_publisher_do_not_keep_the_others_out() {
    for natures in [
        [Nature::Staller; 2],
        [Nature::Refuser; 2],
        [Nature::Staller, Nature::Refuser],
    ] {
        worst_of(20, |seed| {
            let mut world = World::new(seed);
            for nature in natures {
                world.join(2, nature);
                world.run(1_000);
            }
            for _ in 0..10 {
                world.join(2, Nature::Honest);
                let pause = world.random.below(500);
                world.run(pause);
            }
            world.run(30_000);
            let out: Vec<usize> = world.honest().filter(|i| !world.has_stream(*i)).collect();
            assert!(out.is_empty(), "seed {seed}: {out:?} are left out");
            0
        });
    }
}

/// A tenth of a settled swarm, all with children, attacks at once. When that hits the few nodes next to the publisher,
/// frames can get too old before everyone has found a way around them, so a few of the swarms may lose some.
#[test]
fn turncoats_rarely_cost_a_frame() {
    const SWARMS: u64 = 200;
    let harmed = AtomicU64::new(0);
    worst_of(SWARMS, |seed| {
        let mut world = World::new(seed);
        for _ in 0..50 {
            world.join(2, Nature::Honest);
            let pause = world.random.below(400);
            world.run(pause);
        }
        world.run(10_000);
        let mut parents: Vec<usize> = (1..=50).filter(|index| world.load(*index) > 0).collect();
        world.random.shuffle(&mut parents);
        let natures = [Nature::Forger; 4].into_iter().chain([Nature::Staller]);
        for (index, nature) in parents.into_iter().zip(natures) {
            world.nodes[index].nature = nature;
        }
        for node in &mut world.nodes {
            node.missed = 0;
        }
        world.run(60_000);
        world.assert_settled(seed);
        let lost_frames = world.honest().any(|index| world.nodes[index].missed > 0);
        harmed.fetch_add(lost_frames.into(), Ordering::Relaxed);
        0
    });
    let harmed = harmed.into_inner();
    assert!(harmed * 20 <= SWARMS, "{harmed} of {SWARMS} lost frames");
}

/// The two rules against loops, one at each end of a connection. The random test cannot tell them apart.
#[test]
fn neither_end_accepts_a_loop() {
    let subscribe = Ask {
        subscribe: true,
        slots: 2,
        accused: Vec::new(),
    };
    let mut world = World::new(0);
    world.join(2, Nature::Honest);
    world.run(1_000);
    let node = &mut world.nodes[1].swarm;
    assert_eq!(node.path(), [peer(0), peer(1)]);
    node.request(ChildId(99), peer(0), addr(), &subscribe, world.now);
    let answer = node.poll(world.now);
    let refused = |action: &Action| matches!(action, Action::Notify(ChildId(99), notice) if notice.kind == NoticeKind::Refused);
    assert!(answer.iter().any(refused), "{answer:?}");

    let looped = Notice {
        kind: NoticeKind::Alive,
        path: vec![peer(0), peer(1), peer(2)],
        candidates: Vec::new(),
        complete_us: 0,
    };
    let parent = node.up.as_ref().and_then(|up| up.parent.as_ref());
    let session = parent
        .map(|parent| parent.link.session)
        .expect("it has a parent");
    assert_eq!(node.notice(session, looped, world.now), Ok(()));
    assert_eq!(node.parent(), None);
}

/// A peer can be parent, child and more at the same time. Once barred it is nothing.
#[test]
fn a_barred_peer_loses_every_connection() {
    let mut world = World::new(0);
    world.join(2, Nature::Honest);
    world.run(1_000);
    let node = &mut world.nodes[1].swarm;
    let standby = Ask {
        subscribe: false,
        slots: 0,
        accused: Vec::new(),
    };
    node.request(ChildId(99), peer(7), addr(), &standby, world.now);
    node.poll(world.now);
    node.bar(peer(ROOT));
    node.bar(peer(7));
    let actions = node.poll(world.now);
    assert!(actions.contains(&Action::Drop(ChildId(99))), "{actions:?}");
    let left = |action: &Action| matches!(action, Action::Leave(_));
    assert!(actions.iter().any(left), "{actions:?}");
    assert_eq!(node.parent(), None);
    assert!(node.is_stuck());
}

/// The publisher replaces a child only if that child led nowhere. One that was merely full keeps its place.
#[test]
fn being_full_is_no_reason_for_an_accusation() {
    let candidate = |index| Candidate {
        peer: peer(index),
        addrs: vec![addr()],
    };
    // Whether the node that 7 names answers.
    for answers in [true, false] {
        let mut node = Swarm::new(peer(1), Some(candidate(ROOT)), 2, 0);
        let mut accused = Vec::new();
        for now in (1..10_000).step_by(50) {
            for action in node.poll(now) {
                let Action::Connect { session, to, ask } = action else {
                    continue;
                };
                let named = match to.peer {
                    to if to == peer(ROOT) => 7,
                    to if to == peer(7) => 8,
                    _ if answers => 9,
                    _ => continue,
                };
                if to.peer == peer(ROOT) {
                    accused.extend(ask.accused);
                }
                let notice = Notice {
                    kind: NoticeKind::Refused,
                    path: vec![peer(ROOT), to.peer],
                    // 9 names itself, so the search never finds out where it ends.
                    candidates: vec![candidate(named)],
                    complete_us: 0,
                };
                assert_eq!(node.notice(session, notice, now), Ok(()));
            }
        }
        accused.dedup();
        let expected = if answers { vec![] } else { vec![peer(7)] };
        assert_eq!(accused, expected);
    }
}

/// A node leaves a late parent only for one that is ahead, and comes back if that was a lie.
#[test]
fn a_late_node_moves_only_to_one_that_is_ahead() {
    let candidate = |index| Candidate {
        peer: peer(index),
        addrs: vec![addr()],
    };
    // How far ahead the standby says it is, and whether it has the frames.
    for (ahead_us, is_true) in [(900_000, true), (1_100_000, true), (1_100_000, false)] {
        let mut node = Swarm::new(peer(1), Some(candidate(ROOT)), 2, 0);
        let mut sessions = BTreeMap::new();
        let mut parents = Vec::new();
        for now in (1..12_000).step_by(50) {
            for action in node.poll(now) {
                let (session, ask) = match action {
                    Action::Connect { session, to, ask } => {
                        sessions.insert(session, to.peer);
                        (session, ask)
                    }
                    Action::Subscribe { session, ask } => (session, ask),
                    Action::Leave(session) => {
                        sessions.remove(&session);
                        continue;
                    }
                    _ => continue,
                };
                let from = sessions[&session];
                let notice = Notice {
                    kind: match ask.subscribe {
                        _ if from == peer(ROOT) => NoticeKind::Refused,
                        true => NoticeKind::Accepted,
                        false => NoticeKind::Ready,
                    },
                    path: vec![peer(ROOT), from],
                    candidates: vec![candidate(7), candidate(8)],
                    complete_us: 0,
                };
                assert_eq!(node.notice(session, notice, now), Ok(()));
            }
            let parent = node.parent();
            if parent != parents.last().copied() {
                parents.extend(parent);
            }
            for (session, from) in sessions.clone() {
                let is_first = parents.first() == Some(&from);
                let ahead_us = if is_first { 0 } else { ahead_us };
                let alive = Notice {
                    kind: NoticeKind::Alive,
                    path: vec![peer(ROOT), from],
                    candidates: Vec::new(),
                    complete_us: now * 1000 + ahead_us,
                };
                assert_eq!(node.notice(session, alive, now), Ok(()));
                if is_first || is_true && parent == Some(from) {
                    node.frame(session, Some(now * 1000 + ahead_us), now);
                }
            }
        }
        let visits = match (ahead_us, is_true) {
            (900_000, _) => 1,
            (_, true) => 2,
            (_, false) => 3,
        };
        assert_eq!(parents.len(), visits, "{ahead_us} {is_true}: {parents:?}");
        assert!(visits < 3 || parents[0] == parents[2]);
    }
}

/// Any one node with children vanishes from a settled swarm.
#[test]
fn children_of_a_vanished_node_recover_within_two_seconds() {
    let worst = worst_of(100, |seed| {
        let mut world = World::new(seed);
        for _ in 0..50 {
            world.join(2, Nature::Honest);
            let pause = world.random.below(400);
            world.run(pause);
        }
        world.run(20_000);
        for node in &mut world.nodes {
            node.longest_gap = 0;
        }
        let parents: Vec<usize> = (1..=50).filter(|index| world.load(*index) == 2).collect();
        let victim = parents[world.random.below(parents.len() as u64) as usize];
        world.vanish(victim);
        world.run(10_000);
        world.assert_settled(seed);
        world.longest_gap()
    });
    assert!(worst <= 2_000, "the longest gap was {worst} ms");
}

impl World {
    fn longest_gap(&self) -> Millis {
        let gaps = self.honest().map(|index| self.nodes[index].longest_gap);
        gaps.max().unwrap_or(0)
    }

    fn with_parent(&self, parent: usize) -> impl Iterator<Item = usize> {
        let nodes = self.nodes.iter().enumerate();
        nodes
            .filter(move |(_, node)| node.swarm.parent() == Some(peer(parent)))
            .map(|(index, _)| index)
    }
}
