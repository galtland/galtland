// SPDX-License-Identifier: AGPL-3.0-only

//! Decides which gateways a browser turns to and which it leaves. No I/O and no clock: callers pass both, and carry out
//! each [`Action`].

use std::cmp::Reverse;
use std::collections::{BTreeMap, VecDeque};

use galtcore::browser::{CONFIRM_EVERY, Gateway, MAX_GATEWAYS, Received, Receiver, Up, WebLink};
use galtcore::frame::{Frame, Position};
use galtcore::id::{PeerId, Track};
use galtcore::playout::Playout;
use galtcore::receive::{Timeline, Violation, WRONG_CLOCK_US, clock_error_us};

/// Without a frame in time for this long, a browser looks for another gateway, while it still listens to the first.
const STALLED_US: u64 = 1_000_000;
/// Frames that are older than this when they come are not in time, and neither are those after a missing one, until
/// nobody would send that any more. Soon gateways would give them up.
const LATE_US: u64 = 4_000_000;
/// What is older comes too late to be seen, and all that comes after it would wait for it.
const USEFUL_US: u64 = 3_000_000;
/// How long to wait for one gateway before asking the next one as well.
const STAGGER_US: u64 = 700_000;
/// How much longer to wait for one that has greeted, so it is there. Then come a few round trips and the start of the
/// next group.
const GREETED_US: u64 = 1_500_000;
/// Gateways to have at once.
const MAX_CONNECTIONS: usize = 4;
/// How long a gateway may take over its greeting, over the connection, and then over each frame.
const PATIENCE_US: u64 = 6_000_000;
/// When to ask a gateway again that failed. The time doubles with each failure.
const RETRY_US: u64 = 1_000_000;
const LONGEST_RETRY_US: u64 = 30_000_000;
/// The same for so long after a stream was lost. It mostly comes back within minutes, for example with the publisher's
/// router, and somebody waits for it.
const LOST_RETRY_US: u64 = 2_000_000;
const LOST_US: u64 = 300_000_000;
/// Gateways to remember. Those that one gateway names are never more than [`MAX_GATEWAYS`].
const MAX_KNOWN: usize = 5 * MAX_GATEWAYS;
/// How long to watch before judging how much of it can be played.
const JUDGE_US: u64 = 8_000_000;
/// Less than this can be played only with stop after stop.
const ENOUGH_PERCENT: u64 = 90;
/// After a longer silence the count begins anew. That was an outage, and says nothing about how fast the way is.
const SILENCE_US: u64 = 2_000_000;
/// How long another gateway may try to do better.
const TRIAL_US: u64 = 5_000_000;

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

/// Why there is nothing to see. The last of those that apply says most.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Trouble {
    /// No gateway answered so far.
    NoAnswer,
    /// Those that answered have no slot.
    Full,
    /// Those with a slot could not be reached without a relay.
    NoPath,
    /// There was a path to some, and still the stream did not start. Often because they have no slot for this viewer, which
    /// a gateway can tell only when it knows where somebody is.
    NotStarted,
    /// This device or the gateways have another idea of the time. Probably this device.
    WrongClock,
    /// The stream did not come as fast as it plays, even when another gateway could have a try. The viewer has stopped.
    TooSlow,
}

pub struct Viewer {
    track: Track,
    known: Vec<Known>,
    /// Gateways that sent what they must not, and what that was. They are in `known` no more, and never again.
    barred: Vec<(PeerId, Violation)>,
    connections: BTreeMap<u32, Connection>,
    next: u32,
    timeline: Timeline,
    /// When the last frame came in time.
    timely_us: u64,
    /// The same, but a rest does not change it.
    seen_us: u64,
    attempted_us: u64,
    has_ended: bool,
    /// Whether nobody is watching.
    is_resting: bool,
    trouble: Option<Trouble>,
    pace: Pace,
    /// The connection that brings the stream.
    serving: Option<u32>,
    /// Until when another may have a try beside it.
    trial_until_us: u64,
    actions: VecDeque<Action>,
}

/// How much of the stream comes in time to be played.
#[derive(Default)]
struct Pace {
    since_us: u64,
    /// When the last message came.
    heard_us: u64,
    playable_us: u64,
    /// What would go on after the last frame that can be played, and that frame's time.
    next: Option<((u64, u32), u64)>,
    /// Whether it was too little the last time, too.
    was_slow: bool,
    /// Whether anything came too late, so that the way may be slow, and not only whoever sends.
    is_late: bool,
    /// The first group that still matters. The player gave up on those before.
    first: u64,
    /// The next group that began while something before it was missing, and when.
    waiting: Option<(u64, u64)>,
}

struct Known {
    gateway: Gateway,
    /// Who named it. `None` for those in the link.
    source: Option<PeerId>,
    failures: u32,
    retry_us: u64,
    /// The last connection by which it brought the stream, or 0.
    served: u32,
}

struct Connection {
    peer: PeerId,
    /// When it began, greeted, was open, or sent its last frame.
    heard_us: u64,
    /// Whether the gateway sends the stream without being asked for it once more.
    begins: bool,
    /// Whether it began over the network that this device had before.
    is_old: bool,
    /// Once it is open.
    receiver: Option<Receiver>,
    /// Once it has greeted.
    has_slot: Option<bool>,
    /// Whether there is a path to it.
    is_reached: bool,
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
            barred: Vec::new(),
            connections: BTreeMap::new(),
            next: 0,
            timeline: Timeline::default(),
            timely_us: 0,
            seen_us: 0,
            attempted_us: 0,
            has_ended: false,
            is_resting: false,
            trouble: None,
            pace: Pace::default(),
            serving: None,
            trial_until_us: 0,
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

    /// What the gateways asked last had in the way. `None` once one brings the stream, or while the first is asked.
    pub fn trouble(&self) -> Option<Trouble> {
        self.trouble
    }

    /// Leaves everybody, until [`Viewer::wake`].
    pub fn rest(&mut self) {
        self.is_resting = true;
        for id in self.connections.keys().copied().collect::<Vec<_>>() {
            self.leave(id);
        }
    }

    /// Begins anew with what is live now, but remembers the gateways.
    pub fn wake(&mut self) {
        self.is_resting = false;
        self.timeline = Timeline::default();
        (self.timely_us, self.attempted_us, self.trial_until_us) = (0, 0, 0);
        (self.trouble, self.pace) = (None, Pace::default());
        for known in &mut self.known {
            known.retry_us = 0;
        }
    }

    /// This device has another network, so what began over the one before may lead nowhere. Asks everybody anew, and goes
    /// on where it was with whoever is first. That can still be the one that brought the stream until now.
    pub fn renew(&mut self, now_us: u64) {
        if self.is_resting || self.has_ended {
            return;
        }
        for id in self.connections.keys().copied().collect::<Vec<_>>() {
            if self.serving != Some(id) {
                self.leave(id);
            }
        }
        for connection in self.connections.values_mut() {
            connection.is_old = true;
        }
        for known in &mut self.known {
            (known.failures, known.retry_us) = (0, 0);
        }
        self.timely_us = self.timely_us.min(now_us.saturating_sub(STALLED_US));
        (self.attempted_us, self.trouble) = (0, None);
    }

    /// Gateways that sent what they must not, and what that was.
    pub fn barred(&self) -> impl Iterator<Item = (PeerId, Violation)> {
        self.barred.iter().copied()
    }

    /// Whether all that it knows did so. Then there is nobody left to ask.
    pub fn is_lost(&self) -> bool {
        self.connections.is_empty() && self.known.is_empty()
    }

    /// Leaves whoever takes too long and looks for others if need be.
    pub fn tick(&mut self, now_us: u64) {
        let connections = self.connections.iter();
        let slow = connections.filter(|(_, c)| now_us >= c.heard_us + PATIENCE_US);
        let slow: Vec<u32> = slow.map(|(id, _)| *id).collect();
        if self.has_ended || self.is_resting {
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
                begins: false,
                is_old: false,
                receiver: None,
                has_slot: None,
                is_reached: false,
                taken: 0,
                confirmed: 0,
            };
            self.connections.insert(self.next, connection);
            self.actions.push_back(Action::Connect(self.next, gateway));
        }
    }

    /// When to call [`Viewer::tick`] next. There is nothing to do before that unless something happens.
    pub fn due_us(&self, now_us: u64) -> Option<u64> {
        if self.has_ended || self.is_resting {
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
        let connections = self.connections.values();
        let is_used = |peer| connections.clone().any(|c| c.peer == peer && !c.is_old);
        let known = self.known.iter().enumerate();
        let usable = known.filter(|(_, k)| !is_used(k.gateway.peer));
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
        let has_wrong_clock = error_us.unsigned_abs() >= WRONG_CLOCK_US;
        if has_wrong_clock {
            self.trouble = self.trouble.max(Some(Trouble::WrongClock));
        }
        let is_usable = greeting.has_slot && !has_wrong_clock;
        if let Some(connection) = self.connections.get_mut(&id) {
            connection.has_slot = Some(greeting.has_slot);
            connection.heard_us = now_us;
        }
        if !is_usable {
            self.fail(id, now_us);
        } else if id == self.next {
            self.attempted_us = now_us + GREETED_US - STAGGER_US;
        }
        is_usable
    }

    /// Whether a gateway may begin as soon as it can, wherever it sees fit.
    pub fn begins(&mut self, id: u32) -> bool {
        let is_new = self.timely_us == 0;
        let connection = self.connections.get_mut(&id);
        connection.is_some_and(|connection| {
            connection.begins = is_new;
            is_new
        })
    }

    /// The data channel is open.
    pub fn open(&mut self, id: u32, now_us: u64) {
        let start = self.missing(now_us).filter(|(group, _)| {
            let before_us = self.timeline.time_at(*group);
            before_us.is_some_and(|before_us| now_us < before_us + USEFUL_US)
        });
        if let Some(connection) = self.connections.get_mut(&id) {
            connection.heard_us = now_us;
            let start = start.filter(|_| !connection.begins);
            connection.receiver = Some(Receiver::new(self.track, start));
            if !connection.begins {
                let start = Up::Start(start).encode();
                self.actions.push_back(Action::Send(id, start));
            }
        }
    }

    /// There is a path to the gateway. The data channel may follow.
    pub fn reach(&mut self, id: u32) {
        if let Some(connection) = self.connections.get_mut(&id) {
            connection.is_reached = true;
        }
    }

    /// The connection could not be made, or ended.
    pub fn fail(&mut self, id: u32, now_us: u64) {
        let Some(connection) = self.leave(id) else {
            return;
        };
        if !connection.is_old {
            self.postpone(connection.peer, now_us);
        }
        if connection.receiver.is_none() {
            let trouble = match connection.has_slot {
                _ if connection.is_reached => Trouble::NotStarted,
                None => Trouble::NoAnswer,
                Some(false) => Trouble::Full,
                Some(true) => Trouble::NoPath,
            };
            self.trouble = self.trouble.max(Some(trouble));
        }
        if id == self.next {
            // No reason to wait for it before asking the next one.
            self.attempted_us = 0;
        }
    }

    /// Does not ask this one again soon.
    fn postpone(&mut self, peer: PeerId, now_us: u64) {
        // If the clock was set back since, nobody knows how long ago that was.
        let since_us = now_us.checked_sub(self.seen_us);
        let longest_us = if since_us.is_some_and(|since_us| since_us < LOST_US) {
            LOST_RETRY_US
        } else {
            LONGEST_RETRY_US
        };
        if let Some(known) = self.find(peer) {
            let wait_us = RETRY_US << known.failures.min(5);
            known.failures += 1;
            known.retry_us = now_us + wait_us.min(longest_us);
        }
    }

    /// Takes a message in. Returns a frame if it is the next one of its group.
    pub fn receive(&mut self, id: u32, message: &[u8], now_us: u64) -> Option<Frame> {
        let missing = self.missing(now_us);
        let connection = self.connections.get_mut(&id)?;
        connection.taken += message.len() as u64;
        let received = match connection.receiver.as_mut()?.receive(message, now_us) {
            Ok(received) => received,
            // This device slept, or is too slow, or its clock or the publisher's is wrong. The gateway did nothing wrong.
            Err(Violation::Stale | Violation::Future) => {
                self.fail(id, now_us);
                return None;
            }
            Err(violation) => {
                let peer = self.leave(id)?.peer;
                // Do not wait to notice that nothing comes any more.
                self.timely_us = self.timely_us.min(now_us.saturating_sub(STALLED_US));
                self.attempted_us = 0;
                self.known.retain(|known| known.gateway.peer != peer);
                self.barred.push((peer, violation));
                return None;
            }
        };
        if now_us > self.pace.heard_us + SILENCE_US {
            self.pace.begin(now_us);
        }
        self.pace.heard_us = now_us;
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
        if let Some(position) = frame.as_ref().map(Frame::position) {
            let at = (position.group, position.frame);
            if missing.is_none_or(|missing| missing == at) {
                if now_us < position.timestamp_us + LATE_US {
                    self.settle(id, now_us);
                    self.pace.count(position);
                } else {
                    self.pace.is_late = true;
                }
            } else if position.frame == 0 {
                self.pace.waiting.get_or_insert((position.group, now_us));
            }
            self.judge(now_us);
        }
        frame
    }

    /// The frame that the player needs next. It gives up on frames that do not come, as the player does.
    fn missing(&mut self, now_us: u64) -> Option<(u64, u32)> {
        let (resumed, _) = self.timeline.resume(now_us)?;
        loop {
            let missing = self.timeline.missing_from(resumed.max(self.pace.first))?;
            let Some((group, since_us)) = self.pace.waiting else {
                return Some(missing);
            };
            if missing.0 < group && now_us < since_us + Playout::PATIENCE_US {
                return Some(missing);
            }
            self.pace.first = self.pace.first.max(group);
            self.pace.waiting = None;
        }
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

    /// This gateway brings what is next in time, so no other is needed.
    fn settle(&mut self, id: u32, now_us: u64) {
        (self.timely_us, self.seen_us) = (now_us, now_us);
        self.trouble = None;
        // Whatever time it got to begin is over.
        self.attempted_us = self.attempted_us.min(now_us);
        if self.serving == Some(id) && now_us < self.trial_until_us {
            return;
        }
        self.trial_until_us = 0;
        // What another held back says nothing about this one.
        if self.serving != Some(id) && !self.pace.is_late {
            self.pace.begin(now_us);
        }
        let others = self.connections.keys().copied();
        for other in others.filter(|other| *other != id).collect::<Vec<_>>() {
            let left = self.leave(other);
            // It had its chance. One that just began may be as good.
            if let Some(left) = left.filter(|left| self.serving == Some(other) && !left.is_old) {
                self.postpone(left.peer, now_us);
            }
        }
        if let Some(connection) = self.connections.get_mut(&id) {
            connection.is_old = false;
            let peer = connection.peer;
            if let Some(known) = self.find(peer) {
                known.served = id;
            }
        }
        self.serving = Some(id);
    }

    /// Asks another gateway if too little can be played, and gives up if that does not help.
    fn judge(&mut self, now_us: u64) {
        // Somebody can set this device's clock back.
        let Some(elapsed_us) = now_us.checked_sub(self.pace.since_us) else {
            return self.pace.begin(now_us);
        };
        if self.has_ended || elapsed_us < JUDGE_US {
            return;
        }
        let is_slow = self.pace.playable_us * 100 < elapsed_us * ENOUGH_PERCENT;
        let was_slow = std::mem::replace(&mut self.pace.was_slow, is_slow);
        self.pace.begin(now_us);
        if is_slow && was_slow {
            self.rest();
            self.trouble = Some(Trouble::TooSlow);
        } else if is_slow {
            self.trial_until_us = now_us + TRIAL_US;
            self.connect(true, now_us);
        } else if let Some(serving) = self.serving.and_then(|id| self.connections.get(&id))
            && let peer = serving.peer
            && let Some(known) = self.find(peer)
        {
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

    /// Remembers whom a gateway names, instead of those it named before. It names only those with a free slot, and this
    /// viewer may have taken the last one. So it keeps those it is connected to, and the last few that served it.
    fn learn(&mut self, source: PeerId, others: Vec<Gateway>) {
        let connected: Vec<PeerId> = self.connections.values().map(|c| c.peer).collect();
        let mut served: Vec<u32> = self.known.iter().map(|known| known.served).collect();
        served.retain(|served| *served > 0);
        served.sort_unstable_by_key(|served| Reverse(*served));
        served.truncate(MAX_GATEWAYS);
        let is_kept = |known: &Known| {
            known.source.is_none()
                || connected.contains(&known.gateway.peer)
                || served.contains(&known.served)
        };
        let named = |peer| others.iter().find(|other| other.peer == peer);
        self.known.retain(|known| {
            known.source != Some(source) || is_kept(known) || named(known.gateway.peer).is_some()
        });
        // Only whoever named it first may say that it has another relay now.
        for known in &mut self.known {
            if known.source == Some(source)
                && let Some(gateway) = named(known.gateway.peer)
            {
                known.gateway = *gateway;
            }
        }
        for gateway in others {
            let is_barred = self.barred.iter().any(|(peer, _)| *peer == gateway.peer);
            if !is_barred && self.find(gateway.peer).is_none() {
                self.known.push(Known::new(gateway, Some(source)));
            }
        }
        while self.known.len() > MAX_KNOWN
            && let Some(first) = self.known.iter().position(|known| !is_kept(known))
        {
            self.known.remove(first);
        }
    }
}

impl Pace {
    fn begin(&mut self, now_us: u64) {
        (self.since_us, self.playable_us, self.is_late) = (now_us, 0, false);
    }

    fn count(&mut self, position: Position) {
        let (group, frame, now_us) = (position.group, position.frame, position.timestamp_us);
        if let Some((next, before_us)) = self.next
            && next == (group, frame)
        {
            self.playable_us += now_us.saturating_sub(before_us);
        }
        let next = if position.flags.ends_group() {
            (group.saturating_add(1), 0)
        } else {
            (group, frame + 1)
        };
        self.next = Some((next, now_us));
    }
}

impl Known {
    fn new(gateway: Gateway, source: Option<PeerId>) -> Self {
        Self {
            gateway,
            source,
            failures: 0,
            retry_us: 0,
            served: 0,
        }
    }
}

#[cfg(test)]
mod tests {

    use galtcore::browser::{Chunks, Down};
    use galtcore::frame::Flags;
    use galtcore::id::{BroadcastId, ChannelKey, RelayId};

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

    /// One frame, sent some time after it was made.
    fn send_part(
        viewer: &mut Viewer,
        id: u32,
        (group, frame, flags): (u64, u32, Flags),
        timestamp_us: u64,
        now_us: u64,
    ) -> Option<Position> {
        let position = Position {
            group,
            frame,
            timestamp_us,
            flags,
        };
        let frame = Frame::sign(&key(), &viewer.track(), position, vec![7; 100].into());
        let mut messages = Chunks::new(frame).filter_map(|m| viewer.receive(id, &m, now_us));
        messages.next().map(|frame| frame.position())
    }

    /// The only frame of a second-long group, sent when it was made.
    fn send(viewer: &mut Viewer, id: u32, group: u64, now_us: u64) -> Option<Position> {
        send_part(viewer, id, (group, 0, Flags::END_OF_GROUP), now_us, now_us)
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
    fn it_does_not_blame_the_network_once_there_was_a_path() {
        let mut viewer = viewer(3);
        for (id, trouble) in [
            (1, Trouble::NoPath),
            (2, Trouble::NotStarted),
            (3, Trouble::NotStarted),
        ] {
            let now_us = NOW + u64::from(id) * 5_000 * MS;
            run(&mut viewer, now_us, now_us);
            viewer.greet(id, greeting(Vec::new(), now_us), now_us);
            if id == 2 {
                viewer.reach(id);
            }
            viewer.fail(id, now_us);
            assert_eq!(viewer.trouble(), Some(trouble));
        }
    }

    #[test]
    fn it_asks_more_often_in_the_minutes_after_it_lost_a_stream() {
        let mut viewer = viewer(1);
        let longest_ms = |actions: &[(u64, Action)]| {
            let asked = asked(actions);
            asked.windows(2).map(|pair| pair[1].0 - pair[0].0).max()
        };
        run(&mut viewer, NOW, NOW);
        open(&mut viewer, 1, NOW);
        assert!(send(&mut viewer, 1, 4, NOW).is_some());
        let (lost, much_later) = (NOW + LOST_US, NOW + 2 * LOST_US);
        let actions = run(&mut viewer, NOW, NOW + LOST_US / 2);
        assert_eq!(longest_ms(&actions), Some(8_000));
        // The page rests when it finds the way too slow.
        viewer.rest();
        viewer.wake();
        let actions = run(&mut viewer, NOW + LOST_US / 2, lost);
        assert_eq!(longest_ms(&actions), Some(8_000));
        let actions = run(&mut viewer, lost, much_later);
        assert_eq!(longest_ms(&actions), Some(36_000));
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
        // It may have greeted late, and is on its way since then.
        let actions = run(&mut viewer, NOW + 2_000 * MS, NOW + 6_190 * MS);
        assert!(!actions.iter().any(|(_, a)| *a == Action::Leave(2)));
        let actions = run(&mut viewer, NOW + 6_190 * MS, NOW + 6_200 * MS);
        assert!(actions.iter().any(|(_, a)| *a == Action::Leave(2)));
    }

    #[test]
    fn it_leaves_a_silent_gateway_for_one_that_has_the_rest() {
        let mut viewer = viewer(3);
        run(&mut viewer, NOW, NOW);
        assert!(viewer.greet(1, greeting(vec![gateway(4)], NOW), NOW));
        // Whoever has nothing yet does not ask again for what the offer asked for.
        assert!(viewer.begins(1));
        viewer.open(1, NOW);
        assert_eq!(drain(&mut viewer), []);
        assert!(send(&mut viewer, 1, 4, NOW).is_some());
        let actions = run(&mut viewer, NOW, NOW + 2_000 * MS);
        assert_eq!(asked(&actions), [(1_000, 2), (1_000, 4), (1_000, 3)]);
        let now_us = NOW + 2_000 * MS;
        assert!(!viewer.begins(2));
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

    fn send_altered(viewer: &mut Viewer, id: u32) {
        let position = Position {
            group: 5,
            frame: 0,
            timestamp_us: NOW,
            flags: Flags::END_OF_GROUP,
        };
        let frame = Frame::sign(&key(), &viewer.track(), position, vec![7; 100].into());
        let mut message = Chunks::new(frame).next().expect("one message").to_vec();
        *message.last_mut().expect("a payload") ^= 1;
        assert!(viewer.receive(id, &message, NOW).is_none());
    }

    #[test]
    fn it_is_lost_if_the_only_gateway_sent_an_altered_frame() {
        let mut viewer = viewer(1);
        run(&mut viewer, NOW, NOW);
        open(&mut viewer, 1, NOW);
        assert!(!viewer.is_lost());
        send_altered(&mut viewer, 1);
        assert!(viewer.is_lost());
        assert_eq!(viewer.due_us(NOW), None);
    }

    #[test]
    fn it_is_not_lost_while_one_that_served_it_may_come_back() {
        let mut viewer = viewer(1);
        run(&mut viewer, NOW, NOW);
        assert!(viewer.greet(1, greeting(vec![gateway(2)], NOW), NOW));
        let mut now_us = NOW + 1_500 * MS;
        run(&mut viewer, now_us, now_us);
        // The second one has no other slot, so the first does not name it any more.
        viewer.learn(gateway(1).peer, Vec::new());
        open(&mut viewer, 2, now_us);
        assert!(send(&mut viewer, 2, 4, now_us).is_some());
        viewer.fail(2, now_us);
        viewer.learn(gateway(1).peer, Vec::new());
        // So the first one is asked alone.
        viewer.postpone(gateway(2).peer, now_us);
        drain(&mut viewer);
        now_us += 1_000 * MS;
        assert_eq!(asked(&run(&mut viewer, now_us, now_us))[0].1, 1);
        viewer.open(3, now_us);
        send_altered(&mut viewer, 3);
        assert!(viewer.connections.is_empty() && !viewer.is_lost());
        let actions = run(&mut viewer, now_us, now_us + 5_000 * MS);
        assert!(asked(&actions).iter().any(|(_, gateway)| *gateway == 2));
    }

    #[test]
    fn no_number_of_names_makes_it_forget_who_cheated_or_who_served_it() {
        let mut viewer = viewer(1);
        let source = gateway(1).peer;
        viewer.learn(source, vec![gateway(2), gateway(3)]);
        viewer.connect(false, NOW);
        viewer.connect(false, NOW);
        drain(&mut viewer);
        let peer = |viewer: &Viewer, id: u32| viewer.connections[&id].peer;
        let (cheat, honest) = (peer(&viewer, 1), peer(&viewer, 2));
        viewer.open(1, NOW);
        send_altered(&mut viewer, 1);
        open(&mut viewer, 2, NOW);
        assert!(send(&mut viewer, 2, 4, NOW).is_some());
        viewer.fail(2, NOW);
        for other in 10..100 {
            // From many sources, since each only replaces what it named itself.
            viewer.learn(PeerId([other; 32]), vec![gateway(other)]);
        }
        viewer.learn(
            source,
            vec![Gateway {
                peer: cheat,
                relay: None,
            }],
        );
        assert!(viewer.known.len() <= MAX_KNOWN);
        let knows = |peer| viewer.known.iter().any(|known| known.gateway.peer == peer);
        assert!(knows(honest) && knows(gateway(1).peer) && !knows(cheat));
        assert_eq!(viewer.barred().count(), 1);
    }

    #[test]
    fn whoever_named_a_gateway_may_say_that_it_moved() {
        let mut viewer = viewer(1);
        let at = |relay| Gateway {
            relay: Some(RelayId([relay; 8])),
            ..gateway(2)
        };
        let (old, new) = (at(1), at(2));
        viewer.learn(gateway(1).peer, vec![old]);
        viewer.postpone(old.peer, NOW);
        viewer.learn(gateway(3).peer, vec![new]);
        assert_eq!(viewer.known[1].gateway, old);
        viewer.learn(gateway(1).peer, vec![new]);
        assert_eq!(viewer.known[1].gateway, new);
        assert_eq!((viewer.known.len(), viewer.known[1].failures), (2, 1));
    }

    #[test]
    fn it_never_returns_to_a_gateway_that_sent_an_altered_frame() {
        let mut viewer = viewer(2);
        run(&mut viewer, NOW, NOW);
        open(&mut viewer, 1, NOW);
        assert!(send(&mut viewer, 1, 4, NOW).is_some());
        drain(&mut viewer);
        send_altered(&mut viewer, 1);
        let barred: Vec<_> = viewer.barred().collect();
        assert_eq!(barred, [(gateway(1).peer, Violation::Payload)]);
        assert!(!viewer.is_lost());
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
    fn it_leaves_a_gateway_that_sends_only_the_start_of_each_group() {
        let mut viewer = viewer(2);
        run(&mut viewer, NOW, NOW);
        open(&mut viewer, 1, NOW);
        let mut asked_at = None;
        for second in 0..3 {
            let now_us = NOW + second * 1_000 * MS;
            send_part(&mut viewer, 1, (4 + second, 0, Flags::NONE), now_us, now_us);
            let actions = run(&mut viewer, now_us, now_us + 999 * MS);
            asked_at = asked_at.or(asked(&actions).first().copied());
        }
        assert_eq!(asked_at, Some((1_000, 2)));
        let now_us = NOW + 3_000 * MS;
        open(&mut viewer, 2, now_us);
        drain(&mut viewer);
        // The player has given up on the rest of the first group by now.
        send_part(
            &mut viewer,
            2,
            (5, 1, Flags::END_OF_GROUP),
            NOW + 1_500 * MS,
            now_us,
        );
        assert_eq!(drain(&mut viewer), [Action::Leave(1)]);
        // It did nothing that proves bad faith, but the others come first from now on.
        assert_eq!(viewer.barred().count(), 0);
        assert!(viewer.known[0].retry_us > now_us && viewer.known[1].retry_us <= now_us);
    }

    /// Sends a group in each second that `sends` names, which holds `percent` of a second. Returns when it asked others
    /// and when it stopped.
    fn watch_slowly(percent: u64, sends: impl Fn(u64) -> bool) -> (Vec<u64>, Option<u64>) {
        let mut viewer = viewer(2);
        run(&mut viewer, NOW, NOW);
        open(&mut viewer, 1, NOW);
        drain(&mut viewer);
        let mut asked_at = Vec::new();
        for second in (0..60).filter(|second| sends(*second)) {
            let now_us = NOW + second * 1_000 * MS;
            let made_us = NOW + second * 10 * percent * MS;
            send_part(
                &mut viewer,
                1,
                (second, 0, Flags::END_OF_GROUP),
                made_us,
                now_us,
            );
            if viewer.trouble() == Some(Trouble::TooSlow) {
                assert!(viewer.connections.is_empty() && viewer.due_us(now_us).is_none());
                return (asked_at, Some(second));
            }
            asked_at.extend(
                asked(&run(&mut viewer, now_us, now_us + 900 * MS))
                    .iter()
                    .map(|a| a.0),
            );
        }
        (asked_at, None)
    }

    #[test]
    fn it_tells_when_the_way_is_slower_than_the_stream() {
        let (asked_at, stopped) = watch_slowly(75, |_| true);
        assert_eq!((asked_at.first(), stopped), (Some(&8_000), Some(16)));
        assert_eq!(watch_slowly(100, |_| true), (Vec::new(), None));
        // An outage is something else, however long.
        assert_eq!(watch_slowly(100, |s| !(20..45).contains(&s)).1, None);
        // Nobody can watch what has hole after hole, however fast that comes.
        assert_eq!(watch_slowly(100, |s| s % 6 != 2).1, Some(17));
    }

    /// The first gateway holds back half of each second until another takes over, `after` seconds from the start.
    fn hold_back(after: u64) -> Viewer {
        let mut viewer = viewer(3);
        run(&mut viewer, NOW, NOW);
        open(&mut viewer, 1, NOW);
        for group in 0..after {
            let now_us = NOW + group * 1_000 * MS;
            send_part(&mut viewer, 1, (group, 0, Flags::NONE), now_us, now_us);
            let half_us = now_us + 500 * MS;
            send_part(&mut viewer, 1, (group, 1, Flags::NONE), half_us, half_us);
            run(&mut viewer, half_us, half_us + 400 * MS);
        }
        viewer
    }

    #[test]
    fn a_gateway_is_not_judged_for_what_the_one_before_held_back() {
        // Before the first judgment, and between that and the second.
        for after in [3, 12] {
            let mut viewer = hold_back(after);
            let id = *viewer.connections.last_key_value().expect("it asks").0;
            open(&mut viewer, id, NOW + after * 1_000 * MS);
            for group in after..after + 20 {
                let now_us = NOW + group * 1_000 * MS;
                send(&mut viewer, id, group, now_us);
                run(&mut viewer, now_us, now_us + 900 * MS);
            }
            assert_eq!((viewer.serving, viewer.trouble()), (Some(id), None));
            assert!(!viewer.pace.was_slow, "after {after} seconds");
        }
    }

    #[test]
    fn a_clock_that_is_set_back_begins_the_judgment_anew() {
        let mut viewer = viewer(1);
        run(&mut viewer, NOW, NOW);
        open(&mut viewer, 1, NOW);
        for group in 0..=8 {
            send(&mut viewer, 1, group, NOW + group * 1_000 * MS);
        }
        let judged_us = NOW + 8_000 * MS;
        assert_eq!(viewer.pace.since_us, judged_us);
        let earlier_us = judged_us - 100 * MS;
        let made_us = judged_us + 300 * MS;
        let sent = (9, 0, Flags::END_OF_GROUP);
        assert!(send_part(&mut viewer, 1, sent, made_us, earlier_us).is_some());
        assert_eq!(viewer.pace.since_us, earlier_us);
        assert_eq!((viewer.serving, viewer.trouble()), (Some(1), None));
    }

    #[test]
    fn it_does_not_ask_for_what_is_too_old_to_be_seen() {
        let mut viewer = viewer(2);
        run(&mut viewer, NOW, NOW);
        open(&mut viewer, 1, NOW);
        send(&mut viewer, 1, 4, NOW);
        run(&mut viewer, NOW, NOW + 1_000 * MS);
        for (after_ms, start) in [(2_900, Some((5, 0))), (3_100, None)] {
            drain(&mut viewer);
            viewer.open(2, NOW + after_ms * MS);
            let start = Action::Send(2, Up::Start(start).encode());
            assert_eq!(drain(&mut viewer), [start]);
        }
    }

    #[test]
    fn it_leaves_everybody_while_nobody_watches() {
        let mut viewer = viewer(1);
        run(&mut viewer, NOW, NOW);
        open(&mut viewer, 1, NOW);
        assert!(send(&mut viewer, 1, 4, NOW).is_some());
        drain(&mut viewer);
        viewer.rest();
        let later_us = NOW + 100_000 * MS;
        assert_eq!(run(&mut viewer, NOW, later_us), [(0, Action::Leave(1))]);
        viewer.wake();
        assert_eq!(asked(&run(&mut viewer, later_us, later_us)), [(100_000, 1)]);
        viewer.open(2, later_us);
        let live = Action::Send(2, Up::Start(None).encode());
        assert_eq!(drain(&mut viewer), [live]);
    }

    #[test]
    fn another_network_is_used_at_once_where_the_stream_was() {
        let mut viewer = viewer(1);
        // Whoever failed without a network is not avoided for that.
        run(&mut viewer, NOW, NOW);
        viewer.fail(1, NOW);
        viewer.renew(NOW);
        assert_eq!(asked(&run(&mut viewer, NOW, NOW)), [(0, 1)]);
        open(&mut viewer, 2, NOW);
        assert!(send(&mut viewer, 2, 4, NOW).is_some());
        drain(&mut viewer);

        let now_us = NOW + 300 * MS;
        viewer.renew(now_us);
        let connects = |id| [(300, Action::Connect(id, gateway(1)))];
        assert_eq!(run(&mut viewer, now_us, now_us), connects(3));
        // The path before was only quiet for a moment.
        assert!(send(&mut viewer, 2, 5, now_us).is_some());
        assert_eq!(drain(&mut viewer), [Action::Leave(3)]);

        viewer.renew(now_us);
        assert_eq!(run(&mut viewer, now_us, now_us), connects(4));
        open(&mut viewer, 4, now_us);
        let start = Up::Start(Some((6, 0))).encode();
        assert_eq!(drain(&mut viewer), [Action::Send(4, start)]);
        assert!(send(&mut viewer, 4, 6, now_us).is_some());
        assert_eq!(drain(&mut viewer), [Action::Leave(2)]);

        viewer.rest();
        drain(&mut viewer);
        viewer.renew(now_us);
        assert_eq!(run(&mut viewer, now_us, now_us + 5_000 * MS), []);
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
        assert_eq!(viewer.trouble(), Some(Trouble::WrongClock));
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
