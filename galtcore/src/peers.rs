// SPDX-License-Identifier: AGPL-3.0-only

use std::collections::VecDeque;

use crate::id::PeerId;

/// A bounded set of peers that forgets the oldest entry first.
///
/// It holds, for one, the peers barred for the broadcast. Endpoint keys are free, so that stops a peer from coming
/// back under the same key, not a determined attacker.
#[derive(Default)]
pub struct PeerSet(VecDeque<PeerId>);

impl PeerSet {
    const CAPACITY: usize = 1024;

    /// Returns whether the peer is new.
    pub fn insert(&mut self, peer: PeerId) -> bool {
        if self.contains(&peer) {
            return false;
        }
        if self.0.len() == Self::CAPACITY {
            self.0.pop_front();
        }
        self.0.push_back(peer);
        true
    }

    pub fn newest_first(&self) -> impl Iterator<Item = &PeerId> {
        self.0.iter().rev()
    }

    pub fn contains(&self, peer: &PeerId) -> bool {
        self.0.contains(peer)
    }
}
