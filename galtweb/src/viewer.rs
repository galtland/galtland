// SPDX-License-Identifier: AGPL-3.0-only

//! Decides which gateways a browser turns to and which it leaves. No I/O and no clock: callers pass both, and carry out
//! each [`Action`].

use std::collections::{BTreeMap, VecDeque};

use galtcore::browser::{CONFIRM_EVERY, Gateway, MAX_GATEWAYS, Received, Receiver, Up, WebLink};
use galtcore::frame::Frame;
use galtcore::id::{PeerId, Track};
use galtcore::receive::{Timeline, Violation, WRONG_CLOCK_US, clock_error_us};

/// Without a frame in time for this long, a browser looks for another gateway, while it still listens to the first.
const STALLED_US: u64 = 1_000_000;
/// Frames that are older than this when they come are not in time. Soon gateways would give them up.
const LATE_US: u64 = 4_000_000;
/// How long to wait for one gateway before asking the next one as well.
const STAGGER_US: u64 = 700_000;
/// How much longer to wait for one that has greeted, so it is there. Then come a few round trips and the start of the
/// next group.
const GREETED_US: u64 = 1_500_000;
/// Gateways to have at once.
const MAX_CONNECTIONS: usize = 4;
/// How long a gateway may take over a connection, and then over each frame.
const PATIENCE_US: u64 = 6_000_000;
/// When to ask a gateway again that failed. The time doubles with each failure.
const RETRY_US: u64 = 1_000_000;
const LONGEST_RETRY_US: u64 = 30_000_000;
/// Gateways to remember. Those that one gateway names are never more than [`MAX_GATEWAYS`].
const MAX_KNOWN: usize = 5 * MAX_GATEWAYS;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    /// Meet this gateway and open a connection to it under this number.
    Connect(u32, Gateway),
    Send(u32, Vec<u8>),
    Leave(u32),
}

/// What a gateway answers first.
pub struct Greeting {
    pub has_slot: bool,
    pub others: Vec<Gateway>,
    pub asked_us: u64,
    /// By the gateway's clock.
    pub answered_us: u64,
}

pub struct Viewer {
    track: Track,
    known: Vec<Known>,
    connections: BTreeMap<u32, Connection>,
    next: u32,
    timeline: Timeline,
    /// When the last frame came in time.
    timely_us: u64,
    attempted_us: u64,
    has_ended: bool,
    has_wrong_clock: bool,
    actions: VecDeque<Action>,
}

struct Known {
    gateway: Gateway,
    /// Who named it. `None` for those in the link.
    source: Option<PeerId>,
    failures: u32,
    retry_us: u64,
    /// For what it sent.
    barred: Option<Violation>,
}

struct Connection {
    peer: PeerId,
    /// When it began, or when its last frame came.
    heard_us: u64,
    /// Once it is open.
    receiver: Option<Receiver>,
    taken: u64,
    confirmed: u64,
}

impl Viewer {
    pub fn new(link: WebLink) -> Self {
        let WebLink {
            channel,
            broadcast,
            gateways,
        } = link;
        let known = gateways
            .into_iter()
            .map(|gateway| Known::new(gateway, None));
        Self {
            track: Track {
                channel,
                broadcast,
                track: 0,
            },
            known: known.collect(),
            connections: BTreeMap::new(),
            next: 0,
            timeline: Timeline::default(),
            timely_us: 0,
            attempted_us: 0,
            has_ended: false,
            has_wrong_clock: false,
            actions: VecDeque::new(),
        }
    }

    pub fn track(&self) -> Track {
        self.track
    }

    pub fn next_action(&mut self) -> Option<Action> {
        self.actions.pop_front()
    }

    pub fn has_ended(&self) -> bool {
        self.has_ended
    }

    /// Whether the last gateway asked had another idea of the time. Then this device's clock is probably wrong.
    pub fn has_wrong_clock(&self) -> bool {
        self.has_wrong_clock
    }

    /// Gateways that sent what they must not, and what that was.
    pub fn barred(&self) -> impl Iterator<Item = (PeerId, Violation)> {
        let known = self.known.iter();
        known.filter_map(|known| Some((known.gateway.peer, known.barred?)))
    }

    /// Leaves whoever takes too long and looks for others if need be.
    pub fn tick(&mut self, now_us: u64) {
        let connections = self.connections.iter();
        let slow = connections.filter(|(_, c)| now_us >= c.heard_us + PATIENCE_US);
        let slow: Vec<u32> = slow.map(|(id, _)| *id).collect();
        if self.has_ended {
            return;
        }
        for id in slow {
            self.fail(id, now_us);
        }
        if !self.is_looking(now_us) || now_us < self.attempted_us + STAGGER_US {
            return;
        }
        // Whoever just lost the stream has little time, so it asks three at once. One may be gone as well, and the publisher
        // may only introduce.
        let has_lost_it = self.timely_us > 0 && self.attempted_us < self.timely_us + STALLED_US;
        self.connect(true, now_us);
        if has_lost_it {
            self.connect(false, now_us);
            self.connect(false, now_us);
        }
    }

    /// Asks the next gateway, preferably one from the link or one that others named.
    fn connect(&mut self, from_link: bool, now_us: u64) {
        if let Some(index) = self.choose(from_link, now_us)
            && now_us >= self.known[index].retry_us
        {
            let gateway = self.known[index].gateway;
            self.next += 1;
            self.attempted_us = now_us;
            let connection = Connection {
                peer: gateway.peer,
                heard_us: now_us,
                receiver: None,
                taken: 0,
                confirmed: 0,
            };
            self.connections.insert(self.next, connection);
            self.actions.push_back(Action::Connect(self.next, gateway));
        }
    }

    /// When to call [`Viewer::tick`] next. There is nothing to do before that unless something happens.
    pub fn due_us(&self, now_us: u64) -> Option<u64> {
        if self.has_ended {
            return None;
        }
        let slow = self.connections.values().map(|c| c.heard_us + PATIENCE_US);
        let choice = self.choose(true, now_us).map(|index| {
            let stalled_us = self.timely_us + STALLED_US;
            let staggered_us = self.attempted_us + STAGGER_US;
            stalled_us.max(staggered_us).max(self.known[index].retry_us)
        });
        slow.chain(choice).min()
    }

    fn is_looking(&self, now_us: u64) -> bool {
        now_us >= self.timely_us + STALLED_US
    }

    /// Whom to ask next. If more than one can be asked by now, those in the link mostly come before those that others
    /// name, so that nobody can crowd them out.
    fn choose(&self, from_link: bool, now_us: u64) -> Option<usize> {
        if self.connections.len() >= MAX_CONNECTIONS {
            return None;
        }
        let is_used = |peer| self.connections.values().any(|c| c.peer == peer);
        let known = self.known.iter().enumerate();
        let usable = known.filter(|(_, k)| k.barred.is_none() && !is_used(k.gateway.peer));
        let order = |k: &Known| {
            (
                k.retry_us.max(now_us),
                k.source.is_none() != from_link,
                k.retry_us,
            )
        };
        let next = usable.min_by_key(|(_, known)| order(known));
        next.map(|(index, _)| index)
    }

    /// Whether to go on with a gateway after its greeting.
    pub fn greet(&mut self, id: u32, greeting: Greeting, now_us: u64) -> bool {
        let Some(connection) = self.connections.get(&id) else {
            return false;
        };
        let peer = connection.peer;
        self.learn(peer, greeting.others);
        let error_us = clock_error_us(greeting.asked_us, greeting.answered_us, now_us);
        self.has_wrong_clock = error_us.unsigned_abs() >= WRONG_CLOCK_US;
        let is_usable = greeting.has_slot && !self.has_wrong_clock;
        if !is_usable {
            self.fail(id, now_us);
        } else if id == self.next {
            self.attempted_us = now_us + GREETED_US - STAGGER_US;
        }
        is_usable
    }

    /// The data channel is open.
    pub fn open(&mut self, id: u32, now_us: u64) {
        let start = self.timeline.resume(now_us);
        if let Some(connection) = self.connections.get_mut(&id) {
            connection.heard_us = now_us;
            connection.receiver = Some(Receiver::new(self.track, start));
            let start = Up::Start(start).encode();
            self.actions.push_back(Action::Send(id, start));
        }
    }

    /// The connection could not be made, or ended.
    pub fn fail(&mut self, id: u32, now_us: u64) {
        let Some(connection) = self.leave(id) else {
            return;
        };
        if let Some(known) = self.find(connection.peer) {
            let wait_us = RETRY_US << known.failures.min(5);
            known.failures += 1;
            known.retry_us = now_us + wait_us.min(LONGEST_RETRY_US);
        }
        if id == self.next {
            // No reason to wait for it before asking the next one.
            self.attempted_us = 0;
        }
    }

    /// Takes a message in. Returns a frame if it is the next one of its group.
    pub fn receive(&mut self, id: u32, message: &[u8], now_us: u64) -> Option<Frame> {
        let connection = self.connections.get_mut(&id)?;
        connection.taken += message.len() as u64;
        let received = match connection.receiver.as_mut()?.receive(message, now_us) {
            Ok(received) => received,
            // This device slept, or is too slow. The gateway did nothing wrong.
            Err(Violation::Stale) => {
                self.fail(id, now_us);
                return None;
            }
            Err(violation) => {
                let peer = self.leave(id)?.peer;
                self.find(peer)?.barred = Some(violation);
                // Do not wait to notice that nothing comes any more.
                self.timely_us = self.timely_us.min(now_us - STALLED_US);
                self.attempted_us = 0;
                return None;
            }
        };
        let mut is_end = false;
        let frame = match received {
            Received::Nothing => None,
            Received::Others(others) => {
                let peer = connection.peer;
                self.learn(peer, others);
                None
            }
            Received::Frame(frame) => {
                connection.heard_us = now_us;
                is_end = frame.position().flags.ends_broadcast();
                self.timeline.insert(frame.position()).then_some(frame)
            }
        };
        self.has_ended |= is_end;
        self.confirm(id, is_end);
        if let Some(frame) = &frame
            && now_us < frame.position().timestamp_us + LATE_US
        {
            self.settle(id, now_us);
        }
        frame
    }

    fn confirm(&mut self, id: u32, is_end: bool) {
        if let Some(connection) = self.connections.get_mut(&id)
            && (is_end || connection.taken - connection.confirmed >= CONFIRM_EVERY)
        {
            connection.confirmed = connection.taken;
            let confirm = Up::Confirm(connection.taken).encode();
            self.actions.push_back(Action::Send(id, confirm));
        }
    }

    /// This gateway sends the stream in time, so no other is needed.
    fn settle(&mut self, id: u32, now_us: u64) {
        self.timely_us = now_us;
        // Whatever time it got to begin is over.
        self.attempted_us = self.attempted_us.min(now_us);
        if self.connections.len() > 1 {
            let others = self
                .connections
                .keys()
                .copied()
                .filter(|other| *other != id);
            for other in others.collect::<Vec<_>>() {
                self.leave(other);
            }
        }
        let peer = self.connections.get(&id).map(|connection| connection.peer);
        if let Some(known) = peer.and_then(|peer| self.find(peer)) {
            known.failures = 0;
        }
    }

    fn leave(&mut self, id: u32) -> Option<Connection> {
        let connection = self.connections.remove(&id)?;
        self.actions.push_back(Action::Leave(id));
        Some(connection)
    }

    fn find(&mut self, peer: PeerId) -> Option<&mut Known> {
        let mut known = self.known.iter_mut();
        known.find(|known| known.gateway.peer == peer)
    }

    /// Remembers whom a gateway names, instead of those it named before.
    fn learn(&mut self, source: PeerId, others: Vec<Gateway>) {
        self.known.retain(|known| {
            known.source != Some(source)
                || known.barred.is_some()
                || others.contains(&known.gateway)
        });
        for gateway in others {
            if self.find(gateway.peer).is_none() {
                self.known.push(Known::new(gateway, Some(source)));
            }
        }
        while self.known.len() > MAX_KNOWN {
            let learned = self.known.iter().position(|known| known.source.is_some());
            self.known.remove(learned.unwrap_or(0));
        }
    }
}

impl Known {
    fn new(gateway: Gateway, source: Option<PeerId>) -> Self {
        Self {
            gateway,
            source,
            failures: 0,
            retry_us: 0,
            barred: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use galtcore::browser::{Chunks, Down};
    use galtcore::frame::{Flags, Position};
    use galtcore::id::{BroadcastId, ChannelKey};

    use super::*;

    const NOW: u64 = 1_800_000_000_000_000;
    const MS: u64 = 1_000;

    fn key() -> ChannelKey {
        ChannelKey::from_bytes(&[1; 32])
    }

    fn gateway(number: u8) -> Gateway {
        Gateway {
            peer: PeerId([number; 32]),
            relay: None,
        }
    }

    fn viewer(gateways: u8) -> Viewer {
        Viewer::new(WebLink {
            channel: key().id(),
            broadcast: BroadcastId(5),
            gateways: (1..=gateways).map(gateway).collect(),
        })
    }

    /// Runs its timer until `until_us` and returns what it did, with the time since [`NOW`] in ms.
    fn run(viewer: &mut Viewer, mut now_us: u64, until_us: u64) -> Vec<(u64, Action)> {
        let mut actions = Vec::new();
        while now_us <= until_us {
            viewer.tick(now_us);
            while let Some(action) = viewer.next_action() {
                actions.push(((now_us - NOW) / MS, action));
            }
            let Some(due_us) = viewer.due_us(now_us) else {
                break;
            };
            assert!(actions.len() < 1_000, "it never rests");
            now_us = due_us.max(now_us + 1);
        }
        actions
    }

    fn asked(actions: &[(u64, Action)]) -> Vec<(u64, u8)> {
        let asked = actions.iter().filter_map(|(at, action)| match action {
            Action::Connect(_, gateway) => Some((*at, gateway.peer.0[0])),
            _ => None,
        });
        asked.collect()
    }

    fn greeting(others: Vec<Gateway>, now_us: u64) -> Greeting {
        Greeting {
            has_slot: true,
            others,
            asked_us: now_us,
            answered_us: now_us,
        }
    }

    fn open(viewer: &mut Viewer, id: u32, now_us: u64) {
        assert!(viewer.greet(id, greeting(Vec::new(), now_us), now_us));
        viewer.open(id, now_us);
    }

    /// One frame of a second-long group, sent when it was made.
    fn send(viewer: &mut Viewer, id: u32, group: u64, now_us: u64) -> Option<Position> {
        let position = Position {
            group,
            frame: 0,
            timestamp_us: now_us,
            flags: Flags::END_OF_GROUP,
        };
        let frame = Frame::sign(&key(), &viewer.track(), position, vec![7; 100].into());
        let mut messages = Chunks::new(frame).filter_map(|m| viewer.receive(id, &m, now_us));
        messages.next().map(|frame| frame.position())
    }

    fn drain(viewer: &mut Viewer) -> Vec<Action> {
        std::iter::from_fn(|| viewer.next_action()).collect()
    }

    #[test]
    fn it_asks_one_after_the_other_until_one_sends() {
        let mut viewer = viewer(3);
        let actions = run(&mut viewer, NOW, NOW + 1_000 * MS);
        assert_eq!(asked(&actions), [(0, 1), (700, 2)]);
        let now_us = NOW + 1_000 * MS;
        for id in [1, 2] {
            open(&mut viewer, id, now_us);
        }
        assert!(send(&mut viewer, 2, 4, now_us).is_some());
        let start = Up::Start(None).encode();
        let expected = [
            Action::Send(1, start.clone()),
            Action::Send(2, start),
            Action::Leave(1),
        ];
        assert_eq!(drain(&mut viewer), expected);
        // Nothing to do until the next frame is late.
        assert_eq!(viewer.due_us(now_us), Some(now_us + STALLED_US));
    }

    #[test]
    fn it_goes_on_at_once_if_there_is_no_slot() {
        let mut viewer = viewer(2);
        run(&mut viewer, NOW, NOW);
        let full = Greeting {
            has_slot: false,
            ..greeting(vec![gateway(3)], NOW)
        };
        assert!(!viewer.greet(1, full, NOW + 100 * MS));
        let actions = run(&mut viewer, NOW + 100 * MS, NOW + 200 * MS);
        assert_eq!(asked(&actions), [(100, 2)]);
        // One that is there gets more time than one that does not answer.
        assert!(viewer.greet(2, greeting(Vec::new(), NOW), NOW + 200 * MS));
        let actions = run(&mut viewer, NOW + 200 * MS, NOW + 2_000 * MS);
        assert_eq!(asked(&actions), [(1_700, 1)]);
    }

    #[test]
    fn it_leaves_a_silent_gateway_for_one_that_has_the_rest() {
        let mut viewer = viewer(3);
        run(&mut viewer, NOW, NOW);
        assert!(viewer.greet(1, greeting(vec![gateway(4)], NOW), NOW));
        viewer.open(1, NOW);
        assert!(send(&mut viewer, 1, 4, NOW).is_some());
        drain(&mut viewer);
        let actions = run(&mut viewer, NOW, NOW + 2_000 * MS);
        assert_eq!(asked(&actions), [(1_000, 2), (1_000, 4), (1_000, 3)]);
        let now_us = NOW + 2_000 * MS;
        open(&mut viewer, 2, now_us);
        let start = Up::Start(Some((5, 0))).encode();
        assert_eq!(drain(&mut viewer), [Action::Send(2, start)]);
        assert!(send(&mut viewer, 2, 5, now_us).is_some());
        assert_eq!(
            drain(&mut viewer),
            [Action::Leave(1), Action::Leave(3), Action::Leave(4)]
        );
        // A frame that is there already does not count as a new one.
        assert_eq!(send(&mut viewer, 2, 5, now_us), None);
    }

    #[test]
    fn it_never_returns_to_a_gateway_that_sent_an_altered_frame() {
        let mut viewer = viewer(2);
        run(&mut viewer, NOW, NOW);
        open(&mut viewer, 1, NOW);
        assert!(send(&mut viewer, 1, 4, NOW).is_some());
        drain(&mut viewer);
        let position = Position {
            group: 5,
            frame: 0,
            timestamp_us: NOW,
            flags: Flags::END_OF_GROUP,
        };
        let frame = Frame::sign(&key(), &viewer.track(), position, vec![7; 100].into());
        let mut message = Chunks::new(frame).next().expect("one message").to_vec();
        *message.last_mut().expect("a payload") ^= 1;
        assert!(viewer.receive(1, &message, NOW).is_none());
        let barred: Vec<_> = viewer.barred().collect();
        assert_eq!(barred, [(gateway(1).peer, Violation::Payload)]);
        // The other one is asked at once, and again and again. Another gateway cannot bring the first back.
        viewer.learn(gateway(2).peer, vec![gateway(1)]);
        let actions = run(&mut viewer, NOW + 700 * MS, NOW + 200_000 * MS);
        let asked = asked(&actions);
        assert_eq!(asked.first(), Some(&(700, 2)));
        assert!(asked.len() > 3 && asked.iter().all(|(_, gateway)| *gateway == 2));
    }

    #[test]
    fn a_gateway_is_not_barred_because_this_device_slept() {
        let mut viewer = viewer(1);
        run(&mut viewer, NOW, NOW);
        open(&mut viewer, 1, NOW);
        let track = viewer.track();
        let position = Position {
            group: 4,
            frame: 0,
            timestamp_us: NOW,
            flags: Flags::END_OF_GROUP,
        };
        let frame = Frame::sign(&key(), &track, position, vec![7; 100].into());
        let message = Chunks::new(frame).next().expect("one message");
        let now_us = NOW + 60_000 * MS;
        assert!(viewer.receive(1, &message, now_us).is_none());
        assert_eq!(viewer.barred().count(), 0);
        let actions = run(&mut viewer, now_us, now_us + 5_000 * MS);
        assert_eq!(asked(&actions), [(61_000, 1)]);
    }

    #[test]
    fn gateways_that_a_hostile_one_names_do_not_crowd_out_the_others() {
        let mut viewer = viewer(2);
        let mut now_us = NOW;
        let mut named = 10;
        let mut honest = Vec::new();
        for _ in 0..200 {
            now_us += 700 * MS;
            for (at, action) in run(&mut viewer, now_us, now_us) {
                let Action::Connect(id, asked) = action else {
                    continue;
                };
                if asked == gateway(2) {
                    honest.push(at);
                    viewer.fail(id, now_us);
                    continue;
                }
                // Each names new ones and then has no slot.
                let others = (0..MAX_GATEWAYS).map(|_| {
                    named = if named == u8::MAX { 10 } else { named + 1 };
                    gateway(named)
                });
                let greeting = Greeting {
                    has_slot: false,
                    ..greeting(others.collect(), now_us)
                };
                assert!(!viewer.greet(id, greeting, now_us));
            }
            assert!(viewer.known.len() <= MAX_KNOWN);
        }
        // As often as if it were the only one, whose waiting time doubles up to 30 s.
        assert!(honest.len() >= 8, "{honest:?}");
    }

    #[test]
    fn a_gateway_with_another_time_is_not_used() {
        let mut viewer = viewer(1);
        run(&mut viewer, NOW, NOW);
        let greeting = Greeting {
            answered_us: NOW - 3_000 * MS,
            ..greeting(Vec::new(), NOW)
        };
        assert!(!viewer.greet(1, greeting, NOW));
        assert!(viewer.has_wrong_clock());
    }

    #[test]
    fn it_confirms_what_it_took() {
        let mut viewer = viewer(1);
        run(&mut viewer, NOW, NOW);
        open(&mut viewer, 1, NOW);
        drain(&mut viewer);
        let message = Down::others(&[gateway(3)]);
        let count = CONFIRM_EVERY.div_ceil(message.len() as u64);
        for _ in 0..count {
            assert_eq!(viewer.next_action(), None);
            viewer.receive(1, &message, NOW);
        }
        let confirm = Up::Confirm(count * message.len() as u64).encode();
        assert_eq!(drain(&mut viewer), [Action::Send(1, confirm)]);
    }
}
