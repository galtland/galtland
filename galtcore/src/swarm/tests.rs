// SPDX-License-Identifier: AGPL-3.0-only

//! Many [`Swarm`]s in a model of a network: messages arrive late, nodes come, vanish and lie. The rules are checked
//! from outside, on who sends to whom, not on what the nodes believe.

use std::collections::BTreeSet;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;

const STEP: Millis = 10;
/// How often a node looks at the clock when nothing happens.
const TICK: Millis = 50;
/// Time between frames. Coarser than a real stream, finer than any timeout.
const FRAME: Millis = 100;
/// Frames older than this are not passed on.
const TOO_OLD: Millis = 5_000;
/// Frames older than this are not played.
const DEADLINE: Millis = 5_000;
/// How much of its upload a node fills with a child in every slot, in percent.
const FULL_LOAD: u64 = 88;
/// How long a transport takes to give up on a vanished peer.
const IDLE: Millis = 3_000;
/// How long a dismissed child stays connected.
const LINGER: Millis = 2_000;
const ROOT: usize = 0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Nature {
    Honest,
    /// Takes children and sends them nothing but signs of life.
    Staller,
    /// Takes a slot and sends everyone away, to nodes that do not exist.
    Refuser,
    /// Follows every rule, but sends bad frames.
    Forger,
    /// Follows every rule and says how far it has the stream, but sends no frames.
    Withholder,
}

impl Nature {
    fn sends(self) -> bool {
        matches!(self, Self::Honest | Self::Forger)
    }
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
    /// Frames that never came, or came too late to be played.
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
    /// Children take turns, like connections that share a link.
    sent_at: Millis,
}

enum Message {
    Request(Ask, u64),
    Notice(Notice),
    Frame(u64),
    /// To the dialer if true.
    Closed(bool),
    /// What the listener notices by itself: nothing comes from the dialer any more.
    Silent,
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

/// What an ordinary node asks.
fn ask(want: Want) -> Ask {
    Ask {
        want,
        slots: 2,
        reach: Reach::Usual,
        relay: None,
        accused: Vec::new(),
    }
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
            relay: None,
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
                if !to_dialer {
                    // What it sent last is still on its way.
                    let noticed = self.now + 100 + SILENT;
                    self.sent += 1;
                    self.mail
                        .insert((noticed, self.sent), (id, Message::Silent));
                }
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
        let delay = 10 + self.random.below(100);
        *last = (*last).max(self.now + delay);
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
                // Nobody moves in here.
                Action::Tell { .. } => {}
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
                            sent_at: 0,
                        });
                    }
                    self.post(child.0, Message::Notice(notice));
                }
                Action::Dismiss(child, notice) => {
                    if let Some(conn) = self.conns.get_mut(&child.0) {
                        conn.serving = None;
                    }
                    self.post(child.0, Message::Notice(notice));
                    self.sent += 1;
                    let closed = (child.0, Message::Closed(true));
                    self.mail.insert((self.now + LINGER, self.sent), closed);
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

    /// Asks the publisher for the slot of any child that is honest, unless the liar has one.
    fn accuse(&mut self, liar: usize) {
        let served: Vec<usize> = self.with_parent_now(ROOT);
        if served.contains(&liar) {
            return;
        }
        let honest = served
            .iter()
            .filter(|child| self.nodes[**child].nature == Nature::Honest);
        let ask = Ask {
            accused: honest.map(|child| peer(*child)).collect(),
            ..ask(Want::Stream)
        };
        self.next_conn += 1;
        let id = self.next_conn;
        let conn = Conn {
            dialer: liar,
            // None of its own node's.
            parent: ParentId(u64::MAX),
            listener: ROOT,
            wants: 0,
            serving: None,
            answered: false,
            last: [0; 2],
        };
        self.conns.insert(id, conn);
        self.request(id, ask);
    }

    /// Whom the node sends the stream now.
    fn with_parent_now(&self, parent: usize) -> Vec<usize> {
        let conns = self.conns.values();
        let conns = conns.filter(|conn| conn.listener == parent && conn.serving.is_some());
        conns.map(|conn| conn.dialer).collect()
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
            Nature::Honest | Nature::Forger | Nature::Withholder => self.nodes[index].path.clone(),
            _ => vec![peer(ROOT), peer(index)],
        };
        let complete_us = self.nodes[index].newest * FRAME * 1000;
        for id in ids {
            let notice = Notice {
                kind: NoticeKind::Alive,
                path: path.clone(),
                candidates: Vec::new(),
                complete_us,
                clock_us: 0,
            };
            self.post(id, Message::Notice(notice));
        }
    }

    fn deliver(&mut self, id: u64, message: Message) {
        let Some(conn) = self.conns.get_mut(&id) else {
            return;
        };
        let (dialer, listener, parent) = (conn.dialer, conn.listener, conn.parent);
        let to_dialer = !matches!(
            message,
            Message::Request(..) | Message::Closed(false) | Message::Silent
        );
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
                    Nature::Honest | Nature::Forger | Nature::Withholder => {
                        node.swarm
                            .request(ChildId(id), peer(dialer), Some(addr()), &ask, now);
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
                        node.missed += u64::from(now > number * FRAME + DEADLINE);
                    }
                    if let Some(arrived) = node.arrived.replace(now) {
                        node.longest_gap = node.longest_gap.max(now - arrived);
                    }
                    node.newest = number;
                }
                let time_us = number * FRAME * 1000;
                node.swarm.frame(parent, new.then_some(time_us), now);
            }
            Message::Silent => self.nodes[listener].swarm.child_silent(ChildId(id), true),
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
        let kind = match (nature, ask.want == Want::Stream) {
            (Nature::Refuser, _) => NoticeKind::Refused,
            (_, true) => NoticeKind::Accepted,
            (_, false) => NoticeKind::Ready,
        };
        let nobody = 200 + self.random.below(50) as usize;
        let candidate = Candidate {
            peer: peer(nobody),
            relay: None,
            addrs: vec![addr()],
        };
        let notice = Notice {
            kind,
            path: vec![peer(ROOT), peer(listener)],
            candidates: vec![candidate],
            complete_us: 0,
            clock_us: 0,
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

    /// Every node sends what its children still lack, one frame at a time.
    fn send_frames(&mut self) {
        let mut waiting: BTreeMap<usize, Vec<(u64, u64)>> = BTreeMap::new();
        for (id, conn) in &mut self.conns {
            let node = self.nodes.get(conn.listener);
            let node = node.filter(|node| !node.vanished && node.nature.sends());
            if let (Some(node), Some(serving)) = (node, &mut conn.serving) {
                let oldest = self.now.saturating_sub(TOO_OLD) / FRAME;
                serving.next = serving.next.max(oldest).max(node.oldest);
                let is_due = (serving.begin..=node.newest).contains(&node.newest)
                    && serving.next <= node.newest;
                if is_due || serving.next > serving.last {
                    let children = waiting.entry(conn.listener).or_default();
                    children.push((serving.sent_at, *id));
                }
            }
        }
        for (index, mut children) in waiting {
            children.sort_unstable();
            let slots = u64::from(self.nodes[index].swarm.slots.max(1));
            let sending_us = FRAME * 10 * FULL_LOAD / slots;
            for (_, id) in children {
                let node = &mut self.nodes[index];
                let Some(conn) = self.conns.get_mut(&id) else {
                    continue;
                };
                let Some(serving) = &mut conn.serving else {
                    continue;
                };
                let next = serving.next;
                if next > serving.last {
                    conn.serving = None;
                    node.swarm.child_left(ChildId(id));
                    self.post(id, Message::Closed(true));
                } else if node.upload_busy_until_us <= self.now * 1000 {
                    serving.next += 1;
                    serving.sent_at = self.now;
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

/// The publisher finds out that its line carries one copy, not three. Those that leave go to one that stays, with all
/// that hang from them.
#[test]
fn a_smaller_line_sends_children_away_without_a_long_gap() {
    let worst = worst_of(100, |seed| {
        let mut world = World::new(seed);
        world.nodes[ROOT].swarm.set_slots(3);
        for index in 0..20 {
            world.join(if index == 0 { 0 } else { 2 }, Nature::Honest);
            let pause = world.random.below(400);
            world.run(pause);
        }
        world.run(10_000);
        world.nodes[ROOT].swarm.set_slots(1);
        world.run(10_000);
        assert_eq!(world.nodes[ROOT].swarm.served(), 1, "seed {seed}");
        for index in 1..=20 {
            assert!(world.has_stream(index), "seed {seed}: {index} is left out");
        }
        world.longest_gap()
    });
    assert!(worst <= 1_500, "someone waited {worst} ms");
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

/// Five of fifty, all with children, attack at once: whichever they are, or two in the publisher's slots and the others
/// anywhere but right below. Hardly anybody else loses a frame or gets one too late: of 4400 such swarms, somebody did
/// in 20, see docs/swarm.md.
#[test]
fn turncoats_cost_hardly_a_frame() {
    let harmed = losing_swarms(40, false);
    assert!(harmed.len() <= 4, "of 440 swarms: {harmed:?}");
}

/// The same with a third one right below the publisher's children, where it is one of those that get a slot next.
#[test]
#[ignore = "open defect: in about 1 of 100 of these swarms a node searches for too long, see docs/swarm.md"]
fn turncoats_in_a_row_cost_no_frame() {
    let harmed = losing_swarms(40, true);
    assert!(harmed.is_empty(), "{harmed:?}");
}

/// Swarms in which an honest node lost frames: who was next to the publisher, the seed, and how many nodes lost some.
fn losing_swarms(seeds: u64, in_a_row: bool) -> Vec<(Option<[Nature; 2]>, u64, usize)> {
    use Nature::{Forger, Refuser, Staller, Withholder};

    let natures = [Forger, Refuser, Staller, Withholder];
    let pairs = (0..natures.len()).flat_map(|first| {
        let seconds = natures[first..].iter();
        seconds.map(move |second| Some([natures[first], *second]))
    });
    let anyone = (!in_a_row).then_some(None);
    let pairs: Vec<_> = anyone.into_iter().chain(pairs).collect();
    let harmed = Mutex::new(Vec::new());
    worst_of(seeds * pairs.len() as u64, |number| {
        let seed = number / pairs.len() as u64;
        let pair = pairs[number as usize % pairs.len()];
        let mut world = World::settled(seed);
        let mut parents: Vec<usize> = (1..=50).filter(|index| world.load(*index) > 0).collect();
        world.random.shuffle(&mut parents);
        if pair.is_some() {
            let depth = |index: &usize| world.nodes[*index].swarm.path().len();
            parents.sort_by_key(|index| depth(index) != 2);
            let below = parents.iter().position(|index| depth(index) == 3);
            let below = below.map(|below| parents.remove(below));
            parents.retain(|index| depth(index) != 3);
            parents.splice(2..2, below.filter(|_| in_a_row));
        }
        // Someone always sends nothing, and someone always sends bad frames.
        let is_mixed = pair.is_some_and(|pair| pair != [Forger; 2]);
        let third = if is_mixed { Forger } else { Withholder };
        let natures = pair.into_iter().flatten().chain([third]);
        let natures = natures.chain([Forger; 4]).take(5);
        for (index, nature) in parents.into_iter().zip(natures) {
            world.nodes[index].nature = nature;
        }
        world.nodes.iter_mut().for_each(|node| node.missed = 0);
        world.run(40_000);
        world.assert_settled(seed);
        let losers = world.losers();
        if losers > 0 {
            let mut harmed = harmed.lock().expect("no seed failed");
            harmed.push((pair, seed, losers));
        }
        0
    });
    harmed.into_inner().expect("no seed failed")
}

/// Liars accuse the publisher's honest children over and over, together or one after another, and withhold the stream
/// once they have a slot. Two cost nobody a frame. Five do, since two of them look just like the two honest children
/// of a hostile node. But each is believed only once, and then it is over.
#[test]
fn false_accusations_are_believed_once() {
    let plans = [(1, 0), (2, 0), (5, 0), (5, 1_500), (5, 5_000)];
    worst_of(plans.len() as u64 * 20, |number| {
        let seed = number / plans.len() as u64;
        let (liars, pause) = plans[number as usize % plans.len()];
        let mut world = World::settled(seed);
        let below = |index: &usize| world.nodes[*index].swarm.path().len() > 2;
        let mut below: Vec<usize> = (1..=50).filter(below).collect();
        world.random.shuffle(&mut below);
        below.truncate(liars);
        world.nodes.iter_mut().for_each(|node| node.missed = 0);
        let start = world.now;
        while world.now < start + 40_000 {
            for (turn, liar) in below.iter().enumerate() {
                if world.now >= start + turn as Millis * pause {
                    world.nodes[*liar].nature = Nature::Withholder;
                    world.accuse(*liar);
                }
            }
            world.run(200);
        }
        let losers = world.losers();
        assert!(
            liars > 2 || losers == 0,
            "seed {seed}: {losers} lost frames to {liars}"
        );
        world.nodes.iter_mut().for_each(|node| node.missed = 0);
        world.run(20_000);
        assert_eq!(
            world.losers(),
            0,
            "seed {seed}: {liars} liars still do harm"
        );
        0
    });
}

/// The two rules against loops, one at each end of a connection. The random test cannot tell them apart.
#[test]
fn neither_end_accepts_a_loop() {
    let subscribe = Ask {
        ..ask(Want::Stream)
    };
    let mut world = World::new(0);
    world.join(2, Nature::Honest);
    world.run(1_000);
    let node = &mut world.nodes[1].swarm;
    assert_eq!(node.path(), [peer(0), peer(1)]);
    node.request(ChildId(99), peer(0), Some(addr()), &subscribe, world.now);
    let answer = node.poll(world.now);
    let refused = |action: &Action| matches!(action, Action::Notify(ChildId(99), notice) if notice.kind == NoticeKind::Refused);
    assert!(answer.iter().any(refused), "{answer:?}");

    let looped = Notice {
        kind: NoticeKind::Alive,
        path: vec![peer(0), peer(1), peer(2)],
        candidates: Vec::new(),
        complete_us: 0,
        clock_us: 0,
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
        slots: 0,
        ..ask(Want::Standby)
    };
    node.request(ChildId(99), peer(7), Some(addr()), &standby, world.now);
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

#[test]
fn a_peer_cannot_ask_after_it_was_barred_or_wait_twice() {
    let mut swarm = Swarm::new(peer(0), None, 2, 7);
    let ask_as = |swarm: &mut Swarm, id, from, want| {
        swarm.request(ChildId(id), peer(from), Some(addr()), &ask(want), 1_000);
        swarm.poll(1_000)
    };
    ask_as(&mut swarm, 1, 9, Want::Slot);
    swarm.bar(peer(9));
    let actions = ask_as(&mut swarm, 1, 9, Want::Stream);
    assert!(
        matches!(actions[..], [Action::Drop(ChildId(1))]),
        "{actions:?}"
    );

    for id in 10..12 {
        ask_as(&mut swarm, id, 8, Want::Standby);
    }
    assert_eq!(swarm.with_role(Role::Standby), [ChildId(11)]);
}

/// It takes two to have a child replaced. One that is accused itself lets others go first, and one that was replaced
/// cannot win its slot back.
#[test]
fn accusers_need_a_second_one_and_a_clean_record() {
    let mut root = Swarm::new(peer(ROOT), None, 1, 0);
    let mut calls = 0;
    let mut takes_slot = |from: usize, accused: &[usize], now| {
        calls += 1;
        let ask = Ask {
            accused: accused.iter().map(|index| peer(*index)).collect(),
            ..ask(Want::Stream)
        };
        root.request(ChildId(calls), peer(from), Some(addr()), &ask, now);
        let served = |action: &Action| matches!(action, Action::Serve { .. });
        root.poll(now).iter().any(served)
    };
    assert!(takes_slot(1, &[], 0));
    assert!(!takes_slot(2, &[1], 0));
    assert!(!takes_slot(2, &[1], 9_000), "nobody else accuses 1");
    assert!(!takes_slot(3, &[4], 9_000));
    assert!(!takes_slot(4, &[1], 9_000), "4 is accused itself");
    assert!(takes_slot(4, &[1], 9_000 + DOUBTED));
    // 3 accuses 4 too, but what 1 says about the one that replaced it no longer counts.
    assert!(!takes_slot(1, &[4], 10_000));
    assert!(takes_slot(5, &[4], 10_000));
}

/// The publisher sees for itself that a child is gone, so one orphan is enough, even one that cannot upload.
#[test]
fn a_silent_child_loses_its_slot_to_its_orphan() {
    for is_silent in [false, true] {
        let mut root = Swarm::new(peer(ROOT), None, 1, 0);
        root.request(ChildId(1), peer(1), Some(addr()), &ask(Want::Stream), 0);
        root.child_silent(ChildId(1), is_silent);
        root.poll(0);
        let mut takes_slot = |id, accused| {
            let ask = Ask {
                accused,
                slots: 0,
                ..ask(Want::Stream)
            };
            root.request(ChildId(id), peer(2), Some(addr()), &ask, 10);
            let served =
                |action: &Action| matches!(action, Action::Serve { child, .. } if child.0 == id);
            root.poll(10).iter().any(served)
        };
        assert!(!takes_slot(2, vec![]), "nobody accuses it");
        assert_eq!(takes_slot(3, vec![peer(1)]), is_silent);
    }
}

#[test]
fn a_leech_keeps_its_slot_at_the_publisher_under_no_pretext() {
    let mut root = Swarm::new(peer(ROOT), None, 1, 0);
    root.locate(None, Some(Reach::Open));
    root.request(ChildId(1), peer(1), Some(addr()), &ask(Want::Stream), 0);
    let confined = Ask {
        slots: 0,
        reach: Reach::Confined,
        ..ask(Want::Stream)
    };
    root.child_moved(ChildId(1), Some(addr()), &confined);
    root.poll(0);
    root.request(ChildId(2), peer(2), Some(addr()), &ask(Want::Stream), 10);
    let served = |action: &Action| matches!(action, Action::Serve { child, .. } if child.0 == 2);
    assert!(root.poll(10).iter().any(served));
}

/// It was told to move below a child that has gone since.
#[test]
fn a_child_that_moved_in_vain_can_come_back() {
    let mut root = Swarm::new(peer(ROOT), None, 1, 0);
    let leech = Ask {
        slots: 0,
        ..ask(Want::Stream)
    };
    root.request(ChildId(1), peer(1), Some(addr()), &leech, 0);
    root.request(ChildId(2), peer(2), Some(addr()), &ask(Want::Stream), 10);
    assert!(root.children[&ChildId(1)].role == Role::Leaving(ChildId(2)));
    root.child_left(ChildId(2));
    root.poll(10);
    root.request(ChildId(3), peer(1), Some(addr()), &leech, 10 + EXPECTED + 1);
    let actions = root.poll(10 + EXPECTED + 1);
    assert!(actions.contains(&Action::Drop(ChildId(1))), "{actions:?}");
    assert!(root.children[&ChildId(3)].role == Role::Served);
}

/// The publisher replaces a child only if that child led nowhere. One that was merely full keeps its place.
#[test]
fn being_full_is_no_reason_for_an_accusation() {
    let candidate = |index| Candidate {
        peer: peer(index),
        relay: None,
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
                    clock_us: 0,
                };
                assert_eq!(node.notice(session, notice, now), Ok(()));
            }
        }
        accused.dedup();
        let expected = if answers { vec![] } else { vec![peer(7)] };
        assert_eq!(accused, expected);
    }
}

/// A child of the publisher that keeps the stream back is accused at once, even if it says that it is further down.
#[test]
fn a_child_of_the_publisher_cannot_hide() {
    let candidate = |index| Candidate {
        peer: peer(index),
        relay: None,
        addrs: vec![addr()],
    };
    let mut node = Swarm::new(peer(1), Some(candidate(ROOT)), 2, 0);
    for now in (1..2 * PROMPT).step_by(50) {
        for action in node.poll(now) {
            let Action::Connect { session, to, ask } = action else {
                continue;
            };
            let is_root = to.peer == peer(ROOT);
            if is_root && ask.accused.contains(&peer(7)) {
                return;
            }
            let (kind, path) = match is_root {
                true => (NoticeKind::Refused, vec![peer(ROOT)]),
                false => (NoticeKind::Accepted, vec![peer(ROOT), peer(9), peer(7)]),
            };
            let notice = Notice {
                kind,
                path,
                candidates: vec![candidate(7)],
                complete_us: 0,
                clock_us: 0,
            };
            assert_eq!(node.notice(session, notice, now), Ok(()));
        }
    }
    panic!("the publisher never heard of it");
}

/// A node leaves a late parent only for one that is ahead, and comes back if that was a lie.
#[test]
fn a_late_node_moves_only_to_one_that_is_ahead() {
    let candidate = |index| Candidate {
        peer: peer(index),
        relay: None,
        addrs: vec![addr()],
    };
    // How far ahead the standby says it is, whether it has the frames, and when the parent begins to send.
    // Then for how long the standby only repeats what the parent sent before, and how late the parent is at first. It
    // catches up by half a second per second.
    let cases = [
        (900_000, true, 0, 0, 0),
        (1_100_000, true, 0, 0, 0),
        (1_100_000, true, 0, 2_000, 0),
        (1_100_000, false, 0, 0, 0),
        (0, true, 2_300, 0, 0),
        // Only a node that shares nothing waits for that.
        (0, true, 0, 0, 2_400),
    ];
    for (ahead_us, is_true, begins, repeats, late) in cases {
        let slots = if late > 0 { 0 } else { 2 };
        let mut node = Swarm::new(peer(1), Some(candidate(ROOT)), slots, 0);
        let mut sessions = BTreeMap::new();
        let mut parents = Vec::new();
        let mut moved = 0;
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
                    kind: match ask.want == Want::Stream {
                        _ if from == peer(ROOT) => NoticeKind::Refused,
                        true => NoticeKind::Accepted,
                        false => NoticeKind::Ready,
                    },
                    path: vec![peer(ROOT), from],
                    candidates: vec![candidate(7), candidate(8)],
                    complete_us: 0,
                    clock_us: 0,
                };
                assert_eq!(node.notice(session, notice, now), Ok(()));
            }
            let parent = node.parent();
            if parent != parents.last().copied() {
                parents.extend(parent);
                moved = now;
            }
            // What a standby says of itself is older than the newest frame.
            for (session, from) in sessions.clone().into_iter().rev() {
                let is_first = parents.first() == Some(&from);
                let ahead_us = if is_first { 0 } else { ahead_us };
                let alive = Notice {
                    kind: NoticeKind::Alive,
                    path: vec![peer(ROOT), from],
                    candidates: Vec::new(),
                    complete_us: now * 1000 + ahead_us,
                    clock_us: 0,
                };
                assert_eq!(node.notice(session, alive, now), Ok(()));
                if is_first && now > begins || is_true && !is_first && parent == Some(from) {
                    let is_new = is_first || now >= moved + repeats;
                    let late: Millis = if is_first { late } else { 0 };
                    let sent = now.saturating_sub(late.saturating_sub(now / 2));
                    node.frame(session, is_new.then_some(sent * 1000 + ahead_us), now);
                }
            }
        }
        let visits = match (ahead_us, is_true) {
            (0 | 900_000, _) => 1,
            (_, true) => 2,
            (_, false) => 3,
        };
        assert_eq!(parents.len(), visits, "{ahead_us} {is_true}: {parents:?}");
        assert!(visits < 3 || parents[0] == parents[2]);
    }
}

/// Where nobody has room, everyone names somebody else to ask, and each question costs data. A phone asks least.
#[test]
fn a_search_without_an_end_slows_down() {
    slows_down(0, Reach::Usual, [10, 10]);
    slows_down(2, Reach::Usual, [150, 45]);
    slows_down(0, Reach::Confined, [150, 45]);
}

#[test]
fn a_node_that_loses_its_standby_searches_at_once() {
    let candidate = |index| Candidate {
        peer: peer(index),
        relay: None,
        addrs: vec![addr()],
    };
    let mut node = Swarm::new(peer(1), Some(candidate(ROOT)), 2, 0);
    node.locate(None, Some(Reach::Usual));
    let notice = |kind, path, now| Notice {
        kind,
        path,
        candidates: (10..200).map(candidate).collect(),
        complete_us: now * 1000,
        clock_us: 0,
    };
    let (mut has, mut asked_at) = (Vec::new(), 0);
    for now in (1..60_000).step_by(50) {
        for action in node.poll(now) {
            let Action::Connect { session, to, ask } = action else {
                continue;
            };
            asked_at = now;
            let kind = match ask.want {
                Want::Stream => NoticeKind::Accepted,
                _ if to.peer != peer(ROOT) && has.len() == 1 => NoticeKind::Ready,
                _ => NoticeKind::Refused,
            };
            let path = vec![peer(ROOT), to.peer];
            if kind != NoticeKind::Refused {
                has.push((session, path.clone()));
            }
            assert_eq!(node.notice(session, notice(kind, path, now), now), Ok(()));
        }
        // It rests for longer than a node without a standby would.
        let is_lost = has.len() == 2 && now > asked_at + 3_000;
        for (index, (session, path)) in has.iter().enumerate() {
            let kind = if is_lost && index == 1 {
                NoticeKind::Refused
            } else {
                NoticeKind::Alive
            };
            assert_eq!(
                node.notice(*session, notice(kind, path.clone(), now), now),
                Ok(())
            );
        }
        node.frame(has[0].0, Some(now * 1000), now);
        if is_lost {
            let next = node.poll(now + 50);
            assert!(
                next.iter()
                    .any(|action| matches!(action, Action::Connect { .. }))
            );
            return;
        }
    }
    panic!("it never rested");
}

fn slows_down(slots: u8, reach: Reach, most: [usize; 2]) {
    let candidate = |index| Candidate {
        peer: peer(index),
        relay: None,
        addrs: vec![addr()],
    };
    for standbys in [0, 1] {
        let mut node = Swarm::new(peer(1), Some(candidate(ROOT)), slots, 0);
        node.locate(None, Some(reach));
        // The parent, and the standbys.
        let (mut has, mut asked) = (Vec::new(), Vec::new());
        for now in (1..60_000).step_by(50) {
            for action in node.poll(now) {
                let Action::Connect { session, to, ask } = action else {
                    continue;
                };
                let kind = match ask.want {
                    Want::Stream => NoticeKind::Accepted,
                    _ if to.peer != peer(ROOT) && has.len() <= standbys => NoticeKind::Ready,
                    _ => NoticeKind::Refused,
                };
                let path = vec![peer(ROOT), to.peer];
                if kind == NoticeKind::Refused {
                    asked.push(now);
                } else {
                    has.push((session, path.clone()));
                }
                let notice = Notice {
                    kind,
                    path,
                    candidates: (10..30).map(candidate).collect(),
                    complete_us: 0,
                    clock_us: 0,
                };
                assert_eq!(node.notice(session, notice, now), Ok(()));
            }
            for (session, path) in &has {
                let alive = Notice {
                    kind: NoticeKind::Alive,
                    path: path.clone(),
                    candidates: Vec::new(),
                    complete_us: now * 1000,
                    clock_us: 0,
                };
                assert_eq!(node.notice(*session, alive, now), Ok(()));
            }
            node.frame(has[0].0, Some(now * 1000), now);
        }
        let late = asked.iter().filter(|at| **at > 30_000).count();
        let all = asked.len();
        assert!(
            all >= 15 && late <= most[standbys],
            "{slots} slots, {reach:?}, {standbys} standbys: {all} asked, {late} late"
        );
    }
}

/// A node that lost all its connections at once goes back to its parent. If only the parent is gone, a standby is next.
#[test]
fn a_node_with_a_new_network_asks_its_parent_first() {
    for loses_all in [true, false] {
        let mut world = World::settled(0);
        let now = world.now;
        let has_both = |node: &Node| {
            let up = node.swarm.up.as_ref();
            up.is_some_and(|up| up.parent.is_some() && up.standbys.len() == STANDBYS)
        };
        let node = world.nodes.iter_mut().find(|node| has_both(node));
        let node = &mut node.expect("most nodes have standbys").swarm;
        node.poll(now);
        let up = node.up.as_mut().expect("it is a viewer");
        let parent = up.parent.as_mut().expect("checked above");
        parent.link.relay = Some(RelayId([1; 8]));
        let (parent, session) = (parent.link.peer, parent.link.session);
        let standbys: Vec<ParentId> = up.standbys.iter().map(|standby| standby.session).collect();
        node.parent_left(session, now);
        let mut actions = node.poll(now);
        let asks = |action: &Action| matches!(action, Action::Subscribe { session, .. } if standbys.contains(session));
        assert!(actions.iter().any(asks), "{actions:?}");
        if loses_all {
            for standby in standbys {
                node.parent_left(standby, now);
            }
            actions = node.poll(now);
        }
        let returns = |action: &Action| matches!(action, Action::Connect { to, ask, .. } if to.peer == parent && ask.want == Want::Stream);
        assert_eq!(actions.iter().any(returns), loses_all, "{actions:?}");
        if loses_all {
            let early = node.poll(now + 2_000);
            assert_eq!(early, [], "its relay may not be back yet");
        }
    }
}

/// While the old connection to a peer is there, a new one goes the same way, which may be dead.
#[test]
fn a_silent_parent_is_left_when_it_is_asked_again() {
    let root = Candidate {
        peer: peer(ROOT),
        relay: None,
        addrs: vec![addr()],
    };
    let mut node = Swarm::new(peer(1), Some(root), 0, 0);
    let actions = node.poll(1);
    let [Action::Connect { session: old, .. }] = actions[..] else {
        panic!("{actions:?}");
    };
    let accepted = Notice {
        kind: NoticeKind::Accepted,
        path: vec![peer(ROOT)],
        candidates: Vec::new(),
        complete_us: 0,
        clock_us: 0,
    };
    assert_eq!(node.notice(old, accepted, 10), Ok(()));
    node.frame(old, Some(10), 10);
    let mut asked_at = None;
    let mut left_at = Vec::new();
    for now in 11..2_000 {
        for action in node.poll(now) {
            match action {
                Action::Connect { ask, .. } if ask.want == Want::Stream => {
                    asked_at.get_or_insert(now);
                }
                Action::Leave(session) if session == old => left_at.push(now),
                _ => {}
            }
        }
    }
    assert_eq!(
        (asked_at, left_at),
        (Some(10 + SILENT + 1), vec![10 + HUNG + 1])
    );
}

/// Relays may take longer to say where a node is than it takes to find a parent.
#[test]
fn a_node_that_is_located_late_can_still_be_found() {
    let relay = Some(RelayId([1; 8]));
    let mut world = World::new(0);
    world.join(2, Nature::Honest);
    world.run(1_000);
    let now = world.now;
    let node = &mut world.nodes[1].swarm;
    assert_eq!(node.parent(), Some(peer(ROOT)));
    node.locate(relay, Some(Reach::Open));
    let actions = node.poll(now);
    let [Action::Tell { ask, .. }] = &actions[..] else {
        panic!("{actions:?}")
    };
    assert_eq!(node.poll(now), [], "once is enough");

    let root = &mut world.nodes[ROOT].swarm;
    let child = *root.children.keys().next().expect("the node");
    root.child_moved(child, Some(addr()), ask);
    for reach in [Reach::Usual, Reach::Confined] {
        let named = root.referrals(peer(9), reach);
        assert!(named.iter().any(|named| named.relay == relay), "{named:?}");
    }

    // One that turns out to be confined has asked in vain.
    let root = Candidate {
        peer: peer(ROOT),
        relay: None,
        addrs: vec![addr()],
    };
    let mut confined = Swarm::new(peer(3), Some(root), 2, 0);
    assert!(matches!(confined.poll(1)[..], [Action::Connect { .. }]));
    confined.locate(relay, Some(Reach::Confined));
    let actions = confined.poll(2);
    assert!(
        matches!(&actions[..], [Action::Leave(_), Action::Connect { ask, .. }] if ask.reach == Reach::Confined),
        "{actions:?}"
    );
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

/// Two of twenty viewers can only be served by the two with public addresses, which others would like to use too. The
/// publisher is behind a home router. Then a node with children vanishes. Hardly any swarm has a gap over 2 seconds: of
/// 2000 it was 15, see docs/swarm.md.
#[test]
fn everyone_finds_a_parent_with_a_direct_path() {
    let late = AtomicUsize::new(0);
    let worst = worst_of(200, |seed| {
        let mut world = World::new(seed);
        let mut reaches = [Reach::Usual; 20];
        (reaches[0], reaches[1]) = (Reach::Open, Reach::Open);
        (reaches[2], reaches[3]) = (Reach::Confined, Reach::Confined);
        world.random.shuffle(&mut reaches);
        for reach in reaches {
            world.join(2, Nature::Honest);
            if let Some(node) = world.nodes.last_mut() {
                node.swarm.locate(None, Some(reach));
            }
            let pause = world.random.below(1_000);
            world.run(pause);
        }
        world.run(15_000);
        for index in 1..=20 {
            assert!(world.has_stream(index), "seed {seed}: {index} is left out");
            let parent = world.nodes[index]
                .swarm
                .parent()
                .expect("it has the stream");
            let above = &world.nodes[usize::from(parent.0[0])].swarm;
            assert!(above.reach.joins(world.nodes[index].swarm.reach));
        }
        assert_eq!(world.losers(), 0, "seed {seed}: being moved cost a frame");
        for node in &mut world.nodes {
            node.longest_gap = 0;
        }
        let parents: Vec<usize> = (1..=20).filter(|index| world.load(*index) == 2).collect();
        let victim = parents[world.random.below(parents.len() as u64) as usize];
        world.vanish(victim);
        world.run(10_000);
        let gap = world.longest_gap();
        late.fetch_add(usize::from(gap > 2_000), Ordering::Relaxed);
        gap
    });
    let late = late.into_inner();
    assert!(
        late <= 3 && worst <= 2_500,
        "{late} of 200 are late, the longest gap was {worst} ms"
    );
}

/// A viewer with a public address makes room for a node that few others can serve. The publisher does not.
#[test]
fn confined_nodes_take_the_slots_that_others_can_do_without() {
    let asks = |root_is_asked: bool, is_open: bool| {
        let mut world = World::new(0);
        world.join(1, Nature::Honest);
        world.run(1_000);
        let node = &mut world.nodes[usize::from(!root_is_asked)].swarm;
        node.slots = 1;
        node.locate(None, Some(if is_open { Reach::Open } else { Reach::Usual }));
        if !root_is_asked {
            node.request(
                ChildId(98),
                peer(8),
                Some(addr()),
                &ask(Want::Stream),
                world.now,
            );
        }
        let confined = Ask {
            reach: Reach::Confined,
            ..ask(Want::Stream)
        };
        node.poll(world.now);
        node.request(ChildId(99), peer(9), Some(addr()), &confined, world.now);
        node.poll(world.now)
    };
    let takes = |actions: &[Action]| {
        let served = |action: &Action| {
            matches!(
                action,
                Action::Serve {
                    child: ChildId(99),
                    ..
                }
            )
        };
        actions.iter().any(served)
    };
    let actions = asks(false, true);
    assert!(takes(&actions), "{actions:?}");
    // The two cannot have a direct path, so neither is sent to the other.
    let moved = |action: &Action| matches!(action, Action::Notify(ChildId(98), notice) if notice.kind == NoticeKind::Move && notice.candidates.is_empty());
    assert!(actions.iter().any(moved), "{actions:?}");
    assert!(
        !takes(&asks(false, false)),
        "they cannot have a direct path"
    );
    assert!(!takes(&asks(true, true)));
}

impl World {
    /// 50 viewers that have found their places.
    fn settled(seed: u64) -> Self {
        let mut world = Self::new(seed);
        for _ in 0..50 {
            world.join(2, Nature::Honest);
            let pause = world.random.below(400);
            world.run(pause);
        }
        world.run(10_000);
        world
    }

    /// How many honest nodes lost a frame.
    fn losers(&self) -> usize {
        let lost = |index: &usize| self.nodes[*index].missed > 0;
        self.honest().filter(lost).count()
    }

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
