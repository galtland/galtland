// SPDX-License-Identifier: AGPL-3.0-only

//! What this node's line carries, and how many copies of the stream it sends for that reason.
//!
//! Few people know their upload, and others at home use it too. A line with more to carry than it can fills the queue in
//! front of it, and then every child gets everything late. That shows here: what most of them wait for gets old while
//! no more arrives than they need. One slow child shows nothing, since it may be its own line.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use galtcore::link::slots;
use tokio::sync::watch;
use tokio::time::Instant;

/// Most browsers of one gateway, whatever its upload.
pub const MAX_BROWSERS: u8 = 32;

/// What a node gives, to other nodes and to browsers. Each kind is served by a task of its own.
pub struct Upload {
    /// Bits per second of the stream, as its link says.
    pub bitrate: u32,
    slots: u8,
    /// Whether the user said how much there is. Then it is given, whatever the line shows.
    is_told: bool,
    /// How many slots nodes and browsers have, if the user said that. Otherwise browsers get what nodes leave.
    fixed: Option<(u8, u8)>,
    pub line: Arc<Line>,
    /// Slots that browsers have now, and that they may have.
    browsers: AtomicU8,
    for_browsers: watch::Sender<u8>,
    /// Whether a browser ever found every slot here taken.
    turned_away: AtomicBool,
}

impl Upload {
    pub fn new(bitrate: u32, slots: u8, is_told: bool, fixed: Option<(u8, u8)>) -> Self {
        let upload = Self {
            bitrate,
            slots,
            is_told,
            fixed,
            line: Arc::default(),
            browsers: AtomicU8::new(0),
            for_browsers: watch::Sender::default(),
            turned_away: AtomicBool::new(false),
        };
        upload.divide(slots, 0);
        upload
    }

    pub fn judge(&self) -> Judge {
        Judge::new(self.slots, self.is_told)
    }

    pub fn is_told(&self) -> bool {
        self.is_told
    }

    /// How many browsers can watch from here, if that number is what limits them now, and not the upload.
    pub fn most_browsers(&self) -> Option<u8> {
        let most = self.fixed.map_or(MAX_BROWSERS, |(_, browsers)| browsers);
        Some(most).filter(|most| *self.for_browsers.borrow() == *most)
    }

    /// Every slot is taken, and a browser wanted one. A user who wants no browsers has nothing to learn from that.
    pub fn turn_browser_away(&self) {
        if self.fixed.is_none_or(|(_, browsers)| browsers > 0) {
            self.turned_away.store(true, Ordering::Relaxed);
        }
    }

    pub fn has_turned_browser_away(&self) -> bool {
        self.turned_away.load(Ordering::Relaxed)
    }

    /// Says how many of the slots there are now belong to nodes, which have so many, and leaves the rest to browsers.
    pub fn divide(&self, slots: u8, nodes: u8) -> u8 {
        /// A browser passes nothing on, so it gives way to so many nodes. With fewer than two for each node, a tree of
        /// them cannot grow. But a line for one keeps the one it has.
        const FOR_NODES: u8 = 2;

        let (for_nodes, most) = match self.fixed {
            Some((nodes, browsers)) => (nodes.min(slots), browsers),
            None => {
                let left = slots.saturating_sub(self.browsers.load(Ordering::Relaxed));
                let kept = (slots / 2).min(FOR_NODES).max(nodes.min(slots));
                (left.max(kept), MAX_BROWSERS)
            }
        };
        let left = slots.saturating_sub(nodes).min(most);
        self.for_browsers.send_if_modified(|limit| {
            let is_new = *limit != left;
            *limit = left;
            is_new
        });
        for_nodes
    }

    pub fn for_browsers(&self) -> watch::Receiver<u8> {
        self.for_browsers.subscribe()
    }

    pub fn browsers_take(&self, slots: usize) {
        let slots = u8::try_from(slots).unwrap_or(u8::MAX);
        self.browsers.store(slots, Ordering::Relaxed);
    }

    /// Finds out whether the line carries what is sent. `rate` is what the stream takes, in bits per second.
    pub fn look(&self, judge: &mut Judge, rate: u64) -> Option<Finding> {
        /// What one copy takes on the wire.
        const WIRE_PERCENT: u64 = 108;

        let bitrate = self.bitrate.max(u32::try_from(rate).unwrap_or(u32::MAX));
        let seen = self.line.look(Instant::now());
        judge.judge(seen, Instant::now(), rate * WIRE_PERCENT / 100, |carries| {
            slots(bitrate, carries)
        })
    }
}

/// The copies that a node sends at the moment.
#[derive(Default)]
pub struct Line(Mutex<Copies>);

#[derive(Default)]
struct Copies {
    next: u64,
    /// For each, since when it waits for the oldest thing that did not arrive yet.
    waiting: BTreeMap<u64, Option<Instant>>,
    /// Bytes that arrived in all of them.
    arrived: u64,
}

/// One copy, until it is dropped.
pub struct Copy {
    line: Arc<Line>,
    id: u64,
    arrived: u64,
}

impl Line {
    fn lock(&self) -> MutexGuard<'_, Copies> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn begin(self: &Arc<Self>) -> Copy {
        let mut copies = self.lock();
        copies.next += 1;
        let id = copies.next;
        copies.waiting.insert(id, None);
        Copy {
            line: self.clone(),
            id,
            arrived: 0,
        }
    }

    fn look(&self, now: Instant) -> Look {
        /// More than nearly any route and the largest picture take.
        const LATE: Duration = Duration::from_millis(500);

        let copies = self.lock();
        let is_late = |since: &&Option<Instant>| since.is_some_and(|since| now > since + LATE);
        Look {
            copies: copies.waiting.len(),
            late: copies.waiting.values().filter(is_late).count(),
            arrived: copies.arrived,
        }
    }
}

impl Copy {
    /// `arrived` counts bytes since the copy began.
    pub fn report(&mut self, waits_since: Option<Instant>, arrived: u64) {
        let mut copies = self.line.lock();
        copies.arrived += arrived.saturating_sub(self.arrived);
        copies.waiting.insert(self.id, waits_since);
        self.arrived = self.arrived.max(arrived);
    }
}

impl Drop for Copy {
    fn drop(&mut self) {
        self.line.lock().waiting.remove(&self.id);
    }
}

/// What was sent to a child and did not arrive yet, by when it was due.
#[derive(Default)]
pub struct Owed {
    since: Mutex<BTreeSet<(Instant, u64)>>,
    next: AtomicU64,
}

/// Owed until it is dropped.
pub struct Debt {
    owed: Arc<Owed>,
    key: (Instant, u64),
}

impl Owed {
    fn lock(&self) -> MutexGuard<'_, BTreeSet<(Instant, u64)>> {
        self.since.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn add(self: &Arc<Self>) -> Debt {
        let key = (Instant::now(), self.next.fetch_add(1, Ordering::Relaxed));
        self.lock().insert(key);
        Debt {
            owed: self.clone(),
            key,
        }
    }

    pub fn oldest(&self) -> Option<Instant> {
        self.lock().first().map(|(since, _)| *since)
    }
}

impl Drop for Debt {
    fn drop(&mut self) {
        self.owed.lock().remove(&self.key);
    }
}

#[derive(Clone, Copy)]
struct Look {
    copies: usize,
    late: usize,
    arrived: u64,
}

/// What was found out about the line.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Finding {
    /// It carries so many bits per second, which is less than was sent.
    Full(u64),
    /// The only copy gets no more than this through, which is too little. That may as well be the line of whoever gets it.
    OnlyOne(u64),
}

/// What arrives while most copies are late. It is measured from one arrival to another, since they may come in bursts.
struct Late {
    begun: Option<(Instant, u64)>,
    /// When something arrived last, and how much had by then.
    last: (Instant, u64),
}

/// Decides how many copies are sent.
pub struct Judge {
    most: u8,
    is_told: bool,
    slots: u8,
    /// While most copies are late.
    late: Option<Late>,
    /// When the line was last found to be full, and how long it has to be fine after that before one more is tried.
    full_at: Option<Instant>,
    patience: Duration,
}

impl Judge {
    /// The same if all that comes of it is a warning. The last copy may still have to catch up with what others held back.
    const LAST_LATE_FOR: Duration = Duration::from_secs(10);
    /// How long most copies have to be late. All that waits by the end of this still has to get through the line.
    const LATE_FOR: Duration = Duration::from_millis(600);
    /// The first try may be right after somebody sent a large file. A line that is always too small must not be tried
    /// often, since everybody is late meanwhile.
    const PATIENCE: Duration = Duration::from_secs(120);
    const PATIENCE_MAX: Duration = Duration::from_secs(3_600);
    /// A full line lets something through more often. After so long without anything, it was interrupted, or whoever got
    /// the stream has vanished. That says nothing of what it carries.
    const SILENCE: Duration = Duration::from_millis(500);

    fn new(most: u8, is_told: bool) -> Self {
        Self {
            most,
            is_told,
            slots: most,
            late: None,
            full_at: None,
            patience: Self::PATIENCE,
        }
    }

    pub fn slots(&self) -> u8 {
        self.slots
    }

    /// Whether the line carries fewer copies than the user, or galt by itself, would give.
    pub fn is_full(&self) -> bool {
        self.slots < self.most
    }

    /// `need` is what one copy takes in bits per second, and `fits` says how many fit in so many.
    fn judge(
        &mut self,
        seen: Look,
        now: Instant,
        need: u64,
        fits: impl Fn(u64) -> u8,
    ) -> Option<Finding> {
        let calm_since = self.full_at.filter(|_| self.slots < self.most);
        if calm_since.is_some_and(|at| now > at + self.patience) {
            self.slots += 1;
            self.full_at = Some(now);
        }
        if seen.late * 2 <= seen.copies {
            self.late = None;
            return None;
        }
        let late = self.late.get_or_insert(Late {
            begun: None,
            last: (now, seen.arrived),
        });
        let (last_at, last) = late.last;
        if seen.arrived == last {
            return None;
        }
        late.last = (now, seen.arrived);
        let begun = late.begun.filter(|_| now <= last_at + Self::SILENCE);
        let (since, before) = *late.begun.insert(begun.unwrap_or(late.last));
        let elapsed = now - since;
        let (long_enough, percent) = if seen.copies > 1 && !self.is_told {
            (Self::LATE_FOR, 105)
        } else {
            (Self::LAST_LATE_FOR, 100)
        };
        if elapsed < long_enough {
            return None;
        }
        // The next one goes on from here, so that no pause between arrivals is left out.
        late.begun = Some(late.last);
        let carries = (8.0 * (seen.arrived - before) as f64 / elapsed.as_secs_f64()) as u64;
        // They catch up, so there was only a pause.
        if carries * 100 > need * seen.copies as u64 * percent {
            return None;
        }
        // Nothing changes then, or a single child with a slow line would keep others from coming. If there are two, it shows
        // whose line it is.
        if seen.copies == 1 {
            return Some(Finding::OnlyOne(carries));
        }
        if self.full_at.is_some() {
            self.patience = (2 * self.patience).min(Self::PATIENCE_MAX);
        }
        self.full_at = Some(now);
        let left = u8::try_from(seen.copies - 1).unwrap_or(u8::MAX);
        if !self.is_told {
            self.slots = self.slots.min(fits(carries).clamp(1, left));
        }
        Some(Finding::Full(carries))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MBIT: u64 = 1_000_000;

    /// Lets the copies take what they need or what is there, for so many seconds. Returns what was found first.
    fn run(
        judge: &mut Judge,
        start: Instant,
        need: u64,
        line: u64,
        late: usize,
    ) -> Option<Finding> {
        let copies = usize::from(judge.slots());
        let found = (0..=21).find_map(|tick| {
            // One copy gets more time.
            let after = Duration::from_millis(if copies > 1 { 50 } else { 500 }) * tick;
            let seen = Look {
                copies,
                late,
                arrived: line / 8 * after.as_millis() as u64 / 1000,
            };
            judge.judge(seen, start + after, need, |rate| {
                (rate / (6 * need / 5)) as u8
            })
        });
        judge.late = None;
        found
    }

    #[test]
    fn a_full_line_carries_fewer_copies_and_gets_another_chance_ever_later() {
        let mut now = Instant::now();
        let mut judge = Judge::new(20, false);
        assert_eq!(
            run(&mut judge, now, MBIT, 9 * MBIT, 20),
            Some(Finding::Full(9 * MBIT))
        );
        assert_eq!(judge.slots(), 7);
        // It is fine then, until there is one more. Twice as long after that.
        for patience in [Judge::PATIENCE, 2 * Judge::PATIENCE] {
            now += patience - Duration::from_secs(1);
            assert_eq!(
                (run(&mut judge, now, MBIT, 7 * MBIT, 0), judge.slots()),
                (None, 7)
            );
            now += Duration::from_secs(4);
            run(&mut judge, now, MBIT, 7 * MBIT, 0);
            assert_eq!(judge.slots(), 8);
            assert!(run(&mut judge, now, MBIT, 8 * MBIT, 8).is_some());
            assert_eq!(judge.slots(), 6);
            judge.slots = 7;
        }
    }

    #[test]
    fn slow_children_and_a_pause_are_no_full_line() {
        let now = Instant::now();
        let mut judge = Judge::new(4, false);
        assert_eq!(run(&mut judge, now, MBIT, 2 * MBIT, 2), None);
        // Everybody is late but catches up.
        assert_eq!(run(&mut judge, now, MBIT, 6 * MBIT, 4), None);
        assert_eq!(judge.slots(), 4);
    }

    /// Lets four copies take what arrives by so many milliseconds. All of them are late.
    fn arrive(arrived: impl Fn(u64) -> u64) -> Option<Finding> {
        let (now, mut judge) = (Instant::now(), Judge::new(4, false));
        (0..100).map(|tick| 50 * tick).find_map(|ms| {
            let seen = Look {
                copies: 4,
                late: 4,
                arrived: arrived(ms),
            };
            judge.judge(seen, now + Duration::from_millis(ms), MBIT, |_| 1)
        })
    }

    #[test]
    fn an_interruption_is_no_full_line_whenever_it_begins() {
        for begins in [0, 50, 300, 550] {
            // It carries 3 of the 4 Mbit/s that they take, then nothing, and then enough.
            let arrived = |ms: u64| 375 * ms.min(begins) + 750 * ms.saturating_sub(2_500);
            assert_eq!(arrive(arrived), None, "after {begins} ms");
        }
    }

    #[test]
    fn a_full_line_is_found_if_arrivals_come_in_bursts() {
        for every in [100, 200, 300] {
            let found = arrive(|ms| 375 * (ms / every * every));
            assert_eq!(found, Some(Finding::Full(3 * MBIT)), "every {every} ms");
        }
        // 2.7 Mbit/s, but more than enough for 600 ms of every second.
        let uneven = |ms: u64| {
            let bursts = [(50, 1_000), (350, 170_000), (650, 170_000)];
            let bytes = bursts.map(|(at, bytes)| (ms + 1_000 - at) / 1_000 * bytes);
            bytes.iter().sum()
        };
        assert!(arrive(uneven).is_some());
    }

    #[test]
    fn browsers_get_what_nodes_leave() {
        let upload = Upload::new(4_000_000, 4, false, None);
        let limit = upload.for_browsers();
        // Nobody else is there, and then two nodes come.
        upload.browsers_take(4);
        assert_eq!((upload.divide(4, 0), *limit.borrow()), (2, 4));
        assert_eq!((upload.divide(4, 2), *limit.borrow()), (2, 2));
        upload.browsers_take(2);
        // The line turns out to be smaller.
        assert_eq!((upload.divide(2, 2), *limit.borrow()), (2, 0));
        upload.browsers_take(1);
        assert_eq!((upload.divide(1, 0), *limit.borrow()), (0, 1));
        let told = Upload::new(4_000_000, 4, true, Some((3, 1)));
        assert_eq!((told.divide(4, 0), *told.for_browsers().borrow()), (3, 1));
    }

    /// Whoever comes first may have a slow line, and stay for long.
    #[test]
    fn a_single_slow_child_changes_nothing() {
        let mut now = Instant::now();
        let mut judge = Judge::new(2, false);
        let alone = |judge: &mut Judge, now| {
            let found = (0..=21).find_map(|half| {
                let seen = Look {
                    copies: 1,
                    late: 1,
                    arrived: MBIT / 8 * half,
                };
                let after = Duration::from_millis(500) * half as u32;
                judge.judge(seen, now + after, 4 * MBIT, |_| 0)
            });
            judge.late = None;
            found
        };
        assert_eq!(alone(&mut judge, now), Some(Finding::OnlyOne(2 * MBIT)));
        assert_eq!(judge.slots(), 2);
        // Nor does it put off the next try of a line that was full once.
        assert!(run(&mut judge, now, 4 * MBIT, 5 * MBIT, 2).is_some());
        assert_eq!(judge.slots(), 1);
        for _ in 0..7 {
            now += Duration::from_secs(20);
            alone(&mut judge, now);
        }
        assert_eq!(judge.slots(), 2);
    }
}
