// SPDX-License-Identifier: AGPL-3.0-only

use std::collections::BTreeMap;

use galtcore::frame::Frame;
use tokio::sync::watch;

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
    groups: BTreeMap<u64, watch::Sender<Vec<Frame>>>,
    finished: bool,
}

impl LiveCache {
    /// With one-second groups this matches the five seconds in which a frame is still useful.
    const GROUPS_KEPT: usize = 5;

    pub fn push(&self, frame: Frame) {
        let position = frame.position();
        self.state.send_if_modified(|state| {
            let is_new = !state.groups.contains_key(&position.group);
            state
                .groups
                .entry(position.group)
                .or_default()
                .send_modify(|frames| frames.push(frame));
            while state.groups.len() > Self::GROUPS_KEPT {
                state.groups.pop_first();
            }
            state.finished |= position.flags.ends_broadcast();
            is_new || state.finished
        });
    }

    /// Notifies about new groups and the end of the broadcast.
    pub fn updates(&self) -> Updates {
        Updates(self.state.subscribe())
    }
}

pub struct Updates(watch::Receiver<State>);

impl Updates {
    pub fn newest(&self) -> Option<u64> {
        self.0
            .borrow()
            .groups
            .last_key_value()
            .map(|(group, _)| *group)
    }

    /// The held groups from `start` on, and whether the broadcast has ended.
    pub fn groups(&mut self, start: u64) -> (Vec<(u64, GroupFrames)>, bool) {
        let state = self.0.borrow_and_update();
        let groups = state
            .groups
            .range(start..)
            .map(|(group, frames)| (*group, frames.subscribe()))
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
