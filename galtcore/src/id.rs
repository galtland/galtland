// SPDX-License-Identifier: AGPL-3.0-only

use std::fmt;

use data_encoding::HEXLOWER;
use ed25519_dalek::SigningKey;

/// Ed25519 public key that signs a channel's media. Unrelated to any node's endpoint key.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct ChannelId(pub [u8; 32]);

/// One run of a channel. Later runs always have a greater id.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BroadcastId(pub u64);

/// A node's endpoint public key, as authenticated by the transport.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PeerId(pub [u8; 32]);

/// Which relay server introduces a node: the start of the BLAKE3 hash of its URL. It can be looked up in a list of known
/// relays, but not turned into an address.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct RelayId(pub [u8; 8]);

/// What a viewer subscribes to. Every signature covers all of it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Track {
    pub channel: ChannelId,
    pub broadcast: BroadcastId,
    pub track: u8,
}

/// The channel's secret key.
pub struct ChannelKey(pub(crate) SigningKey);

impl ChannelKey {
    pub fn from_bytes(secret: &[u8; 32]) -> Self {
        Self(SigningKey::from_bytes(secret))
    }

    pub fn id(&self) -> ChannelId {
        ChannelId(self.0.verifying_key().to_bytes())
    }

    /// Another secret that stays the same for this channel, and does not give the key away.
    pub fn derive(&self, purpose: &str) -> [u8; 32] {
        blake3::derive_key(purpose, self.0.as_bytes())
    }
}

impl RelayId {
    pub fn of(url: &str) -> Self {
        let hash = blake3::hash(url.as_bytes());
        let mut id = [0; 8];
        id.copy_from_slice(&hash.as_bytes()[..8]);
        Self(id)
    }
}

impl BroadcastId {
    /// Picks an id from the wall clock that still exceeds `last` if the clock went backwards.
    pub fn next(now_us: u64, last: Option<Self>) -> Self {
        Self(last.map_or(now_us, |last| now_us.max(last.0.saturating_add(1))))
    }
}

impl fmt::Debug for ChannelId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&HEXLOWER.encode(&self.0[..5]))
    }
}

impl fmt::Debug for PeerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&HEXLOWER.encode(&self.0[..5]))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn broadcast_ids_grow_even_when_the_clock_goes_back() {
        assert_eq!(BroadcastId::next(100, None), BroadcastId(100));
        assert_eq!(
            BroadcastId::next(100, Some(BroadcastId(50))),
            BroadcastId(100)
        );
        assert_eq!(
            BroadcastId::next(100, Some(BroadcastId(100))),
            BroadcastId(101)
        );
        assert_eq!(
            BroadcastId::next(100, Some(BroadcastId(900))),
            BroadcastId(901)
        );
    }
}
