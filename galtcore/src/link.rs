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
/// Most servers that a link names.
pub const MAX_SERVERS: usize = 3;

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
    /// Names of the servers that introduce nodes to each other, if they are not the usual ones.
    pub servers: Vec<String>,
}

#[derive(Debug, PartialEq, Eq, Error)]
#[error("not a galtland link")]
pub struct InvalidLink;

/// Whether this can be the name of a server: a domain or an IPv4 address, and no port, path or anything else.
pub fn is_server(name: &str) -> bool {
    const LONGEST: usize = 253;

    let is_plain = |c: char| c.is_ascii_alphanumeric() || ".-".contains(c);
    (1..=LONGEST).contains(&name.len()) && name.chars().all(is_plain)
}

impl Link {
    const PREFIX: &str = "galt:";
    /// Without servers, and with them after the rest.
    const VERSION: u8 = 3;
    const VERSION_WITH_SERVERS: u8 = 4;

    fn decode(body: &[u8]) -> Option<Self> {
        let mut reader = Reader::new(body);
        let version = reader.u8()?;
        let mut link = Self {
            channel: ChannelId(reader.array()?),
            broadcast: BroadcastId(reader.u64()?),
            bitrate: reader.u32()?,
            root: reader.candidate()?,
            servers: Vec::new(),
        };
        match version {
            Self::VERSION => {}
            Self::VERSION_WITH_SERVERS => {
                let count = usize::from(reader.u8()?);
                if !(1..=MAX_SERVERS).contains(&count) {
                    return None;
                }
                for _ in 0..count {
                    let name = str::from_utf8(reader.u16_prefixed()?).ok()?;
                    if !is_server(name) {
                        return None;
                    }
                    link.servers.push(name.to_owned());
                }
            }
            _ => return None,
        }
        reader.finish(link)
    }

    /// How many children `upload_kbit` carries.
    pub fn slots(&self, upload_kbit: u32) -> u8 {
        slots(self.bitrate, u64::from(upload_kbit) * 1000)
    }
}

/// How many copies of a stream an upload carries. Both in bits per second.
pub fn slots(bitrate: u32, upload: u64) -> u8 {
    u8::try_from(upload / copy_takes(bitrate)).unwrap_or(u8::MAX)
}

/// The upload that one copy of a stream needs, in bits per second.
pub fn copy_takes(bitrate: u32) -> u64 {
    /// One copy costs about 1.08 times its payload on the wire. The rest is room for resends and catching up.
    const COPY_PERCENT: u64 = 120;
    /// What each child costs however small the stream is: heartbeats, acknowledgements, and tests of other paths.
    const CHILD: u64 = 60_000;

    u64::from(bitrate) * COPY_PERCENT / 100 + CHILD
}

impl fmt::Display for Link {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let servers = &self.servers[..self.servers.len().min(MAX_SERVERS)];
        let mut body = vec![if servers.is_empty() {
            Self::VERSION
        } else {
            Self::VERSION_WITH_SERVERS
        }];
        body.extend_from_slice(&self.channel.0);
        body.extend_from_slice(&self.broadcast.0.to_be_bytes());
        body.extend_from_slice(&self.bitrate.to_be_bytes());
        encode_candidate(&mut body, &self.root);
        if !servers.is_empty() {
            body.push(servers.len() as u8);
        }
        for name in servers {
            body.extend_from_slice(&(name.len() as u16).to_be_bytes());
            body.extend_from_slice(name.as_bytes());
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
            servers: Vec::new(),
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
    fn links_name_servers_and_nothing_else_in_their_place() {
        let with = |servers: &[&str]| Link {
            servers: servers.iter().map(|name| (*name).to_owned()).collect(),
            ..link()
        };
        let two = with(&["live.example.org", "192.0.2.1"]);
        let text = two.to_string();
        assert_eq!(text.parse(), Ok(two));
        // One that is cut after the first server would say less than its publisher meant.
        assert!((0..text.len()).all(|len| text[..len].parse::<Link>().is_err()));
        for name in ["", "a/b", "me@a", "a:1", "a b", &"a".repeat(254)] {
            assert_eq!(with(&[name]).to_string().parse::<Link>(), Err(InvalidLink));
        }
    }

    #[test]
    fn slots_leave_headroom() {
        assert_eq!(
            [0, 4_000, 5_000, 10_000, 12_000, u32::MAX].map(|kbit| link().slots(kbit)),
            [0, 0, 1, 2, 2, u8::MAX]
        );
        // Of a small stream, what does not depend on its size is a good part.
        assert_eq!(slots(300_000, 10_000_000), 23);
    }
}
