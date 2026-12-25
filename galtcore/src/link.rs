// SPDX-License-Identifier: AGPL-3.0-only

use std::fmt;
use std::net::SocketAddr;
use std::str::FromStr;

use data_encoding::BASE64URL_NOPAD;
use thiserror::Error;

use crate::id::{BroadcastId, ChannelId, PeerId, RelayId};
use crate::wire::{Reader, encode_candidate};

/// Most addresses given for one node.
pub const MAX_ADDRS: usize = 16;

/// A node and where to reach it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Candidate {
    pub peer: PeerId,
    /// The relay that introduces it to nodes that cannot reach it otherwise.
    pub relay: Option<RelayId>,
    pub addrs: Vec<SocketAddr>,
}

/// What a viewer needs to watch: which broadcast, and one node that serves it.
///
/// Naming the broadcast means that media from any other run of the channel is refused outright.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Link {
    pub channel: ChannelId,
    pub broadcast: BroadcastId,
    /// Payload bits per second, from which each node works out how many copies it can send.
    pub bitrate: u32,
    pub root: Candidate,
}

#[derive(Debug, PartialEq, Eq, Error)]
#[error("not a galtland link")]
pub struct InvalidLink;

impl Link {
    const PREFIX: &str = "galt:";
    const VERSION: u8 = 3;

    fn decode(body: &[u8]) -> Option<Self> {
        let mut reader = Reader::new(body);
        if reader.u8()? != Self::VERSION {
            return None;
        }
        let link = Self {
            channel: ChannelId(reader.array()?),
            broadcast: BroadcastId(reader.u64()?),
            bitrate: reader.u32()?,
            root: reader.candidate()?,
        };
        reader.finish(link)
    }

    /// How many children `upload_kbit` carries.
    pub fn slots(&self, upload_kbit: u32) -> u8 {
        /// One copy costs about 1.08 times its payload on the wire. The rest is room for resends and catching up.
        const COPY_PERCENT: u64 = 120;

        let copy = (u64::from(self.bitrate) * COPY_PERCENT / 100).max(1);
        u8::try_from(u64::from(upload_kbit) * 1000 / copy).unwrap_or(u8::MAX)
    }
}

impl fmt::Display for Link {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut body = vec![Self::VERSION];
        body.extend_from_slice(&self.channel.0);
        body.extend_from_slice(&self.broadcast.0.to_be_bytes());
        body.extend_from_slice(&self.bitrate.to_be_bytes());
        encode_candidate(&mut body, &self.root);
        write!(f, "{}{}", Self::PREFIX, BASE64URL_NOPAD.encode(&body))
    }
}

impl FromStr for Link {
    type Err = InvalidLink;

    fn from_str(link: &str) -> Result<Self, InvalidLink> {
        link.strip_prefix(Self::PREFIX)
            .and_then(|body| BASE64URL_NOPAD.decode(body.as_bytes()).ok())
            .and_then(|body| Self::decode(&body))
            .ok_or(InvalidLink)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn link() -> Link {
        Link {
            channel: ChannelId([1; 32]),
            broadcast: BroadcastId(2),
            bitrate: 4_000_000,
            root: Candidate {
                peer: PeerId([3; 32]),
                relay: Some(RelayId([4; 8])),
                addrs: vec![
                    ([10, 0, 0, 1], 4).into(),
                    ([0, 0, 0, 0, 0, 0, 0, 1u16], 5).into(),
                ],
            },
        }
    }

    #[test]
    fn links_round_trip_and_cut_links_are_refused() {
        let text = link().to_string();
        assert_eq!(text.parse(), Ok(link()));
        assert!((0..text.len()).all(|len| text[..len].parse::<Link>().is_err()));
        assert!(format!("{text}AAAA").parse::<Link>().is_err());
    }

    #[test]
    fn slots_leave_headroom() {
        assert_eq!(
            [0, 4_000, 5_000, 10_000, 12_000, u32::MAX].map(|kbit| link().slots(kbit)),
            [0, 0, 1, 2, 2, u8::MAX]
        );
    }
}
