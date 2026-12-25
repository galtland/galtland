// SPDX-License-Identifier: AGPL-3.0-only

use std::collections::BTreeMap;

use galtcore::frame::Frame;
use galtcore::receive::{FORWARD_AGE_US, GROUP_WINDOW};
use tokio::sync::watch;

use crate::net::now_us;

/// Frames of one group so far. The sender side goes away when the group is too old to send.
pub type GroupFrames = watch::Receiver<Vec<Frame>>;

/// The newest groups of a broadcast, shared by every child connection. Children that cannot keep up lose groups that
/// leave the cache; they never hold back the others.
#[derive(Default)]
pub struct LiveCache {
    state: watch::Sender<State>,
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
    /// Publisher's time of the first frame, and this node's when it came.
    published_us: u64,
    arrived_us: u64,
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
                    published_us: position.timestamp_us,
                    arrived_us: now_us,
                };
                state.groups.insert(position.group, group);
            }
            if let Some(group) = state.groups.get_mut(&position.group) {
                let is_next = group.frames.borrow().len() == position.frame as usize;
                if is_next {
                    group.frames.send_modify(|frames| frames.push(frame));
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

    /// A group to hand a child over with: far enough ahead to find the new parent before it starts, and no further.
    pub fn handover_group(&self) -> u64 {
        const LEAD_US: u64 = 600_000;
        const GROUP_US: u64 = 1_000_000;

        let state = self.state.borrow();
        state.groups.last_key_value().map_or(0, |(group, newest)| {
            let elapsed = now_us().saturating_sub(newest.arrived_us);
            group.saturating_add(if elapsed + LEAD_US <= GROUP_US { 1 } else { 2 })
        })
    }
}

impl State {
    fn has_excess(&self, now_us: u64) -> bool {
        let Some((_, oldest)) = self.groups.first_key_value() else {
            return false;
        };
        self.groups.len() > GROUP_WINDOW as usize
            || self.bytes > LiveCache::MAX_BYTES && self.groups.len() > 1
            || oldest.is_expired(now_us)
    }
}

impl Group {
    fn is_expired(&self, now_us: u64) -> bool {
        self.published_us.saturating_add(FORWARD_AGE_US) < now_us
    }
}

pub struct Updates(watch::Receiver<State>);

impl Updates {
    pub fn newest(&self) -> Option<u64> {
        let state = self.0.borrow();
        state.groups.last_key_value().map(|(group, _)| *group)
    }

    /// Where a child that has nothing yet should start: at the newest group if that has only just begun, or else at
    /// the next. Catching up with half a group would put it, and every node after it, behind from the start.
    pub fn entry(&self) -> u64 {
        const JUST_BEGUN_US: u64 = 300_000;

        let state = self.0.borrow();
        state.groups.last_key_value().map_or(0, |(group, newest)| {
            let has_just_begun = now_us().saturating_sub(newest.arrived_us) <= JUST_BEGUN_US;
            group.saturating_add(u64::from(!has_just_begun))
        })
    }

    /// The groups from `start` on that are still fit to send, and whether the broadcast has ended.
    pub fn groups(&mut self, start: u64) -> (Vec<(u64, GroupFrames)>, bool) {
        let now_us = now_us();
        let state = self.0.borrow_and_update();
        let groups = state.groups.range(start..);
        let groups = groups
            .filter(|(_, group)| !group.is_expired(now_us))
            .map(|(number, group)| (*number, group.frames.subscribe()))
            .collect();
        (groups, state.finished)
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
