// SPDX-License-Identifier: AGPL-3.0-only

use std::collections::VecDeque;

use crate::id::PeerId;

/// Peers that broke the protocol in this broadcast. Endpoint keys are free, so this stops a peer from coming back
/// under the same key, not a determined attacker. Bounded, forgetting the oldest entry first.
#[derive(Default)]
pub struct BarList(VecDeque<PeerId>);

impl BarList {
    const CAPACITY: usize = 1024;

    pub fn bar(&mut self, peer: PeerId) {
        if self.contains(&peer) {
            return;
        }
        if self.0.len() == Self::CAPACITY {
            self.0.pop_front();
        }
        self.0.push_back(peer);
    }

    pub fn contains(&self, peer: &PeerId) -> bool {
        self.0.contains(peer)
    }
}
