// SPDX-License-Identifier: AGPL-3.0-only

use std::collections::BTreeMap;
use std::mem;
use std::time::Duration;

use galtcore::frame::Frame;
use galtcore::receive::{FORWARD_AGE_US, GROUP_WINDOW};
use tokio::sync::watch;
use tokio::time::Instant;

use crate::net::now_us;

/// Frames of one group so far. The sender side goes away when the group is too old to send.
pub type GroupFrames = watch::Receiver<Vec<Frame>>;

/// The newest groups of a broadcast, shared by every child connection. Children that cannot keep up lose groups that
/// leave the cache; they never hold back the others.
#[derive(Default)]
pub struct LiveCache {
    state: watch::Sender<State>,
    /// When the last frame came, or 0.
    arrivals: watch::Sender<u64>,
}

#[derive(Default)]
struct State {
    groups: BTreeMap<u64, Group>,
    bytes: usize,
    finished: bool,
}

struct Group {
    frames: watch::Sender<Vec<Frame>>,
    bytes: usize,
    /// Publisher's time of the first and the newest frame, and this node's when the first came.
    begun_us: u64,
    newest_us: u64,
    arrived_us: u64,
}

/// How long groups have come of which somebody with a slot got nothing. Without a limit it would cost nothing to keep the
/// slot. An honest viewer can be a little ahead of this node after a change, or its line can stand still.
pub struct InVain {
    newest: Option<u64>,
    since: Instant,
    waited: Duration,
}

impl InVain {
    const LIMIT: Duration = Duration::from_secs(8);
    /// A longer pause between two groups counts as this much, since nobody can be sent anything in an outage.
    const MAX_PAUSE: Duration = Duration::from_secs(2);

    /// `newest` is the newest group that is here, as in [`Self::see`].
    pub fn new(newest: Option<u64>, now: Instant) -> Self {
        Self {
            newest,
            since: now,
            waited: Duration::ZERO,
        }
    }

    pub fn see(&mut self, newest: Option<u64>, now: Instant) {
        if mem::replace(&mut self.newest, newest) != newest {
            self.waited += (now - self.since).min(Self::MAX_PAUSE);
            self.since = now;
        }
    }

    /// It got something.
    pub fn end(&mut self, now: Instant) {
        self.since = now;
        self.waited = Duration::ZERO;
    }

    pub fn is_over(&self) -> bool {
        self.waited >= Self::LIMIT
    }
}

impl LiveCache {
    /// Over ten times what a 40 Mbit/s stream needs.
    const MAX_BYTES: usize = 256 * 1024 * 1024;

    /// Keeps the frame if it is the next one of its group. A group is only useful to others from its first frame on.
    pub fn push(&self, frame: Frame) {
        let (position, bytes) = (frame.position(), frame.payload().len());
        let now_us = now_us();
        self.state.send_if_modified(|state| {
            let is_new = position.frame == 0 && !state.groups.contains_key(&position.group);
            if is_new {
                let group = Group {
                    frames: watch::Sender::default(),
                    bytes: 0,
                    begun_us: position.timestamp_us,
                    newest_us: position.timestamp_us,
                    arrived_us: now_us,
                };
                state.groups.insert(position.group, group);
            }
            if let Some(group) = state.groups.get_mut(&position.group) {
                let is_next = group.frames.borrow().len() == position.frame as usize;
                if is_next {
                    group.frames.send_modify(|frames| frames.push(frame));
                    group.newest_us = position.timestamp_us;
                    group.bytes += bytes;
                    state.bytes += bytes;
                }
            }
            while state.has_excess(now_us) {
                let evicted = state.groups.pop_first();
                state.bytes -= evicted.map_or(0, |(_, group)| group.bytes);
            }
            state.finished |= position.flags.ends_broadcast();
            is_new || state.finished
        });
        self.arrivals.send_replace(now_us);
    }

    /// Notifies about every frame.
    pub fn arrivals(&self) -> watch::Receiver<u64> {
        self.arrivals.subscribe()
    }

    /// Bits per second of the stream, by its own clock. 0 if it only just began.
    pub fn rate(&self) -> u64 {
        let state = self.state.borrow();
        let groups = &state.groups;
        let ends = groups.first_key_value().zip(groups.last_key_value());
        let Some(((_, first), (_, last))) = ends else {
            return 0;
        };
        let bits = 8 * (state.bytes - last.bytes) as u64;
        let span_us = last.begun_us.saturating_sub(first.begun_us);
        (bits * 1_000_000).checked_div(span_us).unwrap_or(0)
    }

    /// Whether frames came before but no longer do.
    pub fn is_stalled(&self) -> bool {
        const STALLED_US: u64 = 1_000_000;

        let last_us = *self.arrivals.borrow();
        last_us > 0 && now_us() > last_us.saturating_add(STALLED_US)
    }

    pub fn newest(&self) -> Option<u64> {
        self.state.borrow().newest()
    }

    /// The next frame for somebody who gets one after the other: the oldest group from `start` on that has one more than
    /// `taken` counts. As on other connections, the rest of a group is given up with the first frame that is too old.
    /// `start` is a group and the first frame of it that is wanted, which may still be on its way here.
    pub fn take(&self, start: (u64, u32), taken: &mut BTreeMap<u64, u32>) -> Option<Frame> {
        let state = self.state.borrow();
        taken.retain(|group, _| state.groups.contains_key(group));
        state.groups.range(start.0..).find_map(|(number, group)| {
            let first = if *number == start.0 { start.1 } else { 0 };
            let next = taken.entry(*number).or_insert(first);
            let frame = group.frames.borrow().get(*next as usize).cloned()?;
            if frame.position().timestamp_us.saturating_add(FORWARD_AGE_US) < now_us() {
                *next = u32::MAX;
                return None;
            }
            *next += 1;
            Some(frame)
        })
    }

    /// Publisher's time up to which the stream is here without a hole. A hole counts until the group after it is the
    /// oldest one left.
    pub fn complete_us(&self) -> u64 {
        let state = self.state.borrow();
        let mut complete_us = 0;
        let mut expected = state.groups.first_key_value().map(|(group, _)| *group);
        for (number, group) in &state.groups {
            if expected != Some(*number) {
                break;
            }
            let frames = group.frames.borrow();
            let Some(last) = frames.last().map(Frame::position) else {
                break;
            };
            complete_us = last.timestamp_us;
            expected = last.flags.ends_group().then(|| number.saturating_add(1));
        }
        complete_us
    }

    /// Notifies about new groups and the end of the broadcast.
    pub fn updates(&self) -> Updates {
        Updates(self.state.subscribe())
    }

    /// A group to hand a child over with: far enough ahead to find the new parent before it starts, unless the new child
    /// would have to wait for it for too long.
    pub fn handover_group(&self) -> u64 {
        const LEAD_US: u64 = 600_000;
        const MAX_WAIT_US: u64 = 1_600_000;

        let state = self.state.borrow();
        state.groups.last_key_value().map_or(0, |(group, newest)| {
            let elapsed = now_us().saturating_sub(newest.arrived_us);
            let group_us = state.group_us();
            let left = group_us.saturating_sub(elapsed);
            let is_next = left >= LEAD_US || left + group_us > MAX_WAIT_US;
            group.saturating_add(if is_next { 1 } else { 2 })
        })
    }
}

impl State {
    fn newest(&self) -> Option<u64> {
        self.groups.last_key_value().map(|(group, _)| *group)
    }

    /// How long the last complete group was.
    fn group_us(&self) -> u64 {
        const USUAL_US: u64 = 1_000_000;

        let mut begun = self.groups.values().rev().map(|group| group.begun_us);
        let newest = begun.next().zip(begun.next());
        newest.map_or(USUAL_US, |(newest, before)| newest.saturating_sub(before))
    }

    fn has_excess(&self, now_us: u64) -> bool {
        let Some((_, oldest)) = self.groups.first_key_value() else {
            return false;
        };
        self.groups.len() > GROUP_WINDOW as usize
            || self.bytes > LiveCache::MAX_BYTES && self.groups.len() > 1
            || oldest.newest_us.saturating_add(FORWARD_AGE_US) < now_us
    }
}

pub struct Updates(watch::Receiver<State>);

impl Updates {
    pub fn newest(&self) -> Option<u64> {
        self.0.borrow().newest()
    }

    /// Where a child that has nothing yet should start: at the newest group if that has only just begun, or else at
    /// the next. Catching up with half a group would put it, and every node after it, behind from the start. But no
    /// child waits for the next group for much more than a second.
    pub fn entry(&self) -> u64 {
        const JUST_BEGUN_US: u64 = 300_000;
        const MAX_WAIT_US: u64 = 1_000_000;

        let state = self.0.borrow();
        state.groups.last_key_value().map_or(0, |(group, newest)| {
            let elapsed = now_us().saturating_sub(newest.arrived_us);
            let is_early =
                elapsed <= JUST_BEGUN_US.max(state.group_us().saturating_sub(MAX_WAIT_US));
            group.saturating_add(u64::from(!is_early))
        })
    }

    /// Waits for a group, and returns it. If the broadcast ends before it comes, that is the last one if it is still
    /// here, which says so.
    pub async fn wait_for(&mut self, group: u64) -> u64 {
        loop {
            let (newest, finished) = {
                let state = self.0.borrow();
                let newest = state.groups.last_key_value();
                (newest.map(|(group, _)| *group), state.finished)
            };
            if finished || newest >= Some(group) {
                return newest.map_or(group, |newest| newest.min(group));
            }
            self.changed().await;
        }
    }

    /// The groups held from `start` on, the newest of all, and whether the broadcast has ended.
    pub fn groups(&mut self, start: u64) -> (Vec<(u64, GroupFrames)>, Option<u64>, bool) {
        let state = self.0.borrow_and_update();
        let groups = state.groups.range(start..);
        let groups = groups
            .map(|(number, group)| (*number, group.frames.subscribe()))
            .collect();
        (groups, state.newest(), state.finished)
    }

    pub async fn changed(&mut self) {
        if self.0.changed().await.is_err() {
            // The cache is gone and with it every group, so there is nothing left to wait for.
            std::future::pending::<()>().await;
        }
    }

    pub async fn finished(&mut self) {
        while !self.0.borrow_and_update().finished {
            self.changed().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use galtcore::frame::{Flags, Position};
    use galtcore::id::{BroadcastId, ChannelKey, Track};

    use super::*;

    fn frame(group: u64, frame: u32, timestamp_us: u64, flags: Flags) -> Frame {
        let key = ChannelKey::from_bytes(&[1; 32]);
        let track = Track {
            channel: key.id(),
            broadcast: BroadcastId(7),
            track: 0,
        };
        let position = Position {
            group,
            frame,
            timestamp_us,
            flags,
        };
        Frame::sign(&key, &track, position, Bytes::new())
    }

    #[test]
    fn an_outage_is_not_waiting_in_vain() {
        /// Groups come after these times, in milliseconds. Returns how many until the slot is lost.
        fn lasts(pauses: impl IntoIterator<Item = u64>) -> Option<usize> {
            let mut now = Instant::now();
            let mut in_vain = InVain::new(None, now);
            pauses.into_iter().enumerate().position(|(group, pause)| {
                now += Duration::from_millis(pause);
                in_vain.see(Some(group as u64), now);
                // Nothing new, however late.
                in_vain.see(Some(group as u64), now + Duration::from_secs(60));
                in_vain.is_over()
            })
        }

        assert_eq!(lasts([1_000; 20]), Some(7));
        assert_eq!(lasts([250; 40]), Some(31));
        assert_eq!(lasts([600_000, 1_000, 9_000, 1_000, 1_000]), None);
        let now = Instant::now();
        let mut in_vain = InVain::new(None, now);
        for group in 1..100 {
            let at = now + Duration::from_secs(group);
            in_vain.see(Some(group), at);
            assert!(!in_vain.is_over());
            if group % 7 == 0 {
                in_vain.end(at);
            }
        }
    }

    #[test]
    fn a_group_that_comes_later_goes_on_where_it_was_asked_to() {
        let cache = LiveCache::default();
        let mut taken = BTreeMap::new();
        let mut push_and_take = |group, frames| {
            for number in 0..frames {
                cache.push(frame(group, number, now_us(), Flags::NONE));
            }
            let next = || cache.take((5, 3), &mut taken).map(|frame| frame.position());
            let got = std::iter::from_fn(next).map(|at| (at.group, at.frame));
            got.collect::<Vec<_>>()
        };
        assert_eq!(push_and_take(4, 1), []);
        // Groups can overtake each other.
        assert_eq!(push_and_take(6, 1), [(6, 0)]);
        assert_eq!(push_and_take(5, 5), [(5, 3), (5, 4)]);
    }

    #[tokio::test]
    async fn whoever_waits_for_a_group_hears_of_the_end() {
        let cache = LiveCache::default();
        cache.push(frame(1, 0, now_us(), Flags::NONE));
        let mut updates = cache.updates();
        let waiting = updates.wait_for(3);
        let ending = async { cache.push(frame(1, 1, now_us(), Flags::END_OF_BROADCAST)) };
        assert_eq!(tokio::join!(waiting, ending).0, 1);
        // The end can come so late that nothing is kept.
        let cache = LiveCache::default();
        cache.push(frame(1, 0, 1, Flags::END_OF_BROADCAST));
        assert_eq!(cache.updates().wait_for(3).await, 3);
    }

    #[test]
    fn nobody_waits_long_for_a_long_group() {
        const SECOND: u64 = 1_000_000;

        let begun_us = now_us();
        let caches = [1, 2].map(|group_s| {
            let cache = LiveCache::default();
            for group in 0..2 {
                let timestamp_us = begun_us - (1 - group) * group_s * SECOND;
                cache.push(frame(group, 0, timestamp_us, Flags::END_OF_GROUP));
            }
            cache
        });
        let starts = || {
            caches
                .each_ref()
                .map(|c| (c.updates().entry(), c.handover_group()))
        };
        assert_eq!(starts(), [(1, 2), (1, 2)]);
        std::thread::sleep(Duration::from_millis(700));
        assert_eq!(starts(), [(2, 3), (1, 2)]);
        std::thread::sleep(Duration::from_millis(800));
        assert_eq!(starts()[1], (2, 2));
    }
}
