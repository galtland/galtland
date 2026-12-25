// SPDX-License-Identifier: AGPL-3.0-only

use std::fmt;
use std::net::{IpAddr, SocketAddr};
use std::str::FromStr;

use data_encoding::BASE64URL_NOPAD;
use thiserror::Error;

use crate::id::{BroadcastId, ChannelId, PeerId};
use crate::wire::Reader;

/// What a viewer needs to watch: which broadcast, and one node that serves it.
///
/// Naming the broadcast means that media from any other run of the channel is refused outright.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Link {
    pub channel: ChannelId,
    pub broadcast: BroadcastId,
    pub peer: PeerId,
    pub addrs: Vec<SocketAddr>,
}

#[derive(Debug, PartialEq, Eq, Error)]
#[error("not a galtland link")]
pub struct InvalidLink;

impl Link {
    /// Most addresses a link carries.
    pub const MAX_ADDRS: usize = 16;
    const PREFIX: &str = "galt:";
    const VERSION: u8 = 1;

    fn decode(body: &[u8]) -> Option<Self> {
        let mut reader = Reader::new(body);
        if reader.u8()? != Self::VERSION {
            return None;
        }
        let channel = ChannelId(reader.array()?);
        let broadcast = BroadcastId(reader.u64()?);
        let peer = PeerId(reader.array()?);
        let count = usize::from(reader.u8()?);
        if count > Self::MAX_ADDRS {
            return None;
        }
        let mut addrs = Vec::with_capacity(count);
        for _ in 0..count {
            let ip: IpAddr = match reader.u8()? {
                4 => reader.array::<4>()?.into(),
                6 => reader.array::<16>()?.into(),
                _ => return None,
            };
            addrs.push(SocketAddr::new(ip, reader.u16()?));
        }
        reader.finish(Self {
            channel,
            broadcast,
            peer,
            addrs,
        })
    }
}

impl fmt::Display for Link {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let addrs = &self.addrs[..self.addrs.len().min(Self::MAX_ADDRS)];
        let mut body = vec![Self::VERSION];
        body.extend_from_slice(&self.channel.0);
        body.extend_from_slice(&self.broadcast.0.to_be_bytes());
        body.extend_from_slice(&self.peer.0);
        body.push(addrs.len() as u8);
        for addr in addrs {
            match addr.ip() {
                IpAddr::V4(ip) => {
                    body.push(4);
                    body.extend_from_slice(&ip.octets());
                }
                IpAddr::V6(ip) => {
                    body.push(6);
                    body.extend_from_slice(&ip.octets());
                }
            }
            body.extend_from_slice(&addr.port().to_be_bytes());
        }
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

    #[test]
    fn links_round_trip_and_cut_links_are_refused() {
        let link = Link {
            channel: ChannelId([1; 32]),
            broadcast: BroadcastId(2),
            peer: PeerId([3; 32]),
            addrs: vec![
                ([10, 0, 0, 1], 4).into(),
                ([0, 0, 0, 0, 0, 0, 0, 1u16], 5).into(),
            ],
        };
        let text = link.to_string();
        assert_eq!(text.parse(), Ok(link));
        assert!((0..text.len()).all(|len| text[..len].parse::<Link>().is_err()));
        assert!(format!("{text}AAAA").parse::<Link>().is_err());
    }
}
