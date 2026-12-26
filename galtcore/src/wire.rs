// SPDX-License-Identifier: AGPL-3.0-only

//! Messages other than frames.
//!
//! The node that dials opens one bidirectional stream and sends [`Request`]s; the other answers with [`Notice`]s. Each
//! is a two-byte length followed by the body. A parent opens one unidirectional stream for each part of a group: a group
//! header followed by the frames of that part.

use std::net::{IpAddr, SocketAddr};

use crate::id::{BroadcastId, ChannelId, PeerId, RelayId, Track};
use crate::link::{Candidate, MAX_ADDRS};

pub const ALPN: &[u8] = b"galtland/swarm/4";
/// Longest body of a control message. A notice with the longest path and most candidates fits.
pub const MAX_CONTROL_LEN: usize = 2048;
/// Longest path from the publisher to a node, both included.
pub const MAX_PATH: usize = 32;
/// Most peers named in one message besides the path.
pub const MAX_NAMED: usize = 8;
/// Encoded group header: track, group number and number of the first frame in the stream.
pub const GROUP_HEADER_LEN: usize = 1 + 8 + 4;

/// What a node asks of one it dialed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Request {
    pub track: Track,
    pub ask: Ask,
    /// First frame the child lacks, as group and frame number. Without it, start where the parent sees fit.
    pub resume: Option<(u64, u32)>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Ask {
    pub want: Want,
    /// Children the sender says it can serve.
    pub slots: u8,
    pub reach: Reach,
    /// Where others can ask for the sender.
    pub relay: Option<RelayId>,
    /// Peers referred by the receiver that turned out useless to the sender.
    pub accused: Vec<PeerId>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Want {
    /// Stand by for a later subscription.
    Standby,
    /// Send the stream now.
    Stream,
    /// Say whether there is a slot. The stream itself has to wait for a direct path.
    Slot,
}

/// With whom a node can have a direct path.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Reach {
    /// Anyone, since it has a public address.
    Open,
    /// Those that are not confined, with the help of a relay.
    #[default]
    Usual,
    /// Only those that are open. Its router uses another port for each destination, so nobody can tell which.
    Confined,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Notice {
    pub kind: NoticeKind,
    /// Nodes from the publisher to the sender, both included.
    pub path: Vec<PeerId>,
    /// Where to look instead, or as well.
    pub candidates: Vec<Candidate>,
    /// Publisher's time up to which the sender has the stream without a hole. Only means something in
    /// [`NoticeKind::Alive`].
    pub complete_us: u64,
    /// The sender's clock.
    pub clock_us: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NoticeKind {
    /// The stream starts now.
    Accepted,
    /// The stream starts with a group a second or two from now, when the slot becomes free. The candidate is the child
    /// that has it until then and was told to move to the receiver.
    AcceptedLater,
    /// There is a free slot. The connection stays open for a later subscription.
    Ready,
    /// There is no free slot, or no longer.
    Refused,
    UnknownTrack,
    /// Nothing changed, except perhaps the path.
    Alive,
    /// The child has to subscribe to the candidate, or to a node of its choice if there is none. Its stream from here
    /// ends with a group about a second from now.
    Move,
    /// There is a slot. Nothing is reserved.
    Free,
}

impl NoticeKind {
    const ALL: [Self; 8] = [
        Self::Accepted,
        Self::AcceptedLater,
        Self::Ready,
        Self::Refused,
        Self::UnknownTrack,
        Self::Alive,
        Self::Move,
        Self::Free,
    ];
}

impl Want {
    const ALL: [Self; 3] = [Self::Standby, Self::Stream, Self::Slot];
}

impl Reach {
    const ALL: [Self; 3] = [Self::Open, Self::Usual, Self::Confined];

    /// Whether two nodes can have a direct path.
    pub fn joins(self, other: Self) -> bool {
        match (self, other) {
            (Self::Open, _) | (_, Self::Open) => true,
            _ => self != Self::Confined && other != Self::Confined,
        }
    }
}

impl Request {
    pub fn encode(&self) -> Vec<u8> {
        let Self { track, ask, resume } = self;
        let mut out = vec![1];
        out.extend_from_slice(&track.channel.0);
        out.extend_from_slice(&track.broadcast.0.to_be_bytes());
        out.push(track.track);
        out.push(ask.want as u8);
        out.push(ask.slots);
        out.push(ask.reach as u8);
        encode_relay(&mut out, ask.relay);
        out.push(resume.is_some().into());
        let (group, frame) = resume.unwrap_or_default();
        out.extend_from_slice(&group.to_be_bytes());
        out.extend_from_slice(&frame.to_be_bytes());
        encode_peers(&mut out, &ask.accused, MAX_NAMED);
        out
    }

    pub fn decode(body: &[u8]) -> Option<Self> {
        let mut reader = Reader::new(body);
        if reader.u8()? != 1 {
            return None;
        }
        let track = Track {
            channel: ChannelId(reader.array()?),
            broadcast: BroadcastId(reader.u64()?),
            track: reader.u8()?,
        };
        let want = *Want::ALL.get(usize::from(reader.u8()?))?;
        let slots = reader.u8()?;
        let reach = *Reach::ALL.get(usize::from(reader.u8()?))?;
        let relay = reader.relay()?;
        let resume = match (reader.bool()?, reader.u64()?, reader.u32()?) {
            (false, 0, 0) => None,
            (true, group, frame) => Some((group, frame)),
            _ => return None,
        };
        let ask = Ask {
            want,
            slots,
            reach,
            relay,
            accused: reader.peers(MAX_NAMED)?,
        };
        reader.finish(Self { track, ask, resume })
    }
}

impl Notice {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = vec![self.kind as u8];
        encode_peers(&mut out, &self.path, MAX_PATH);
        let candidates = &self.candidates[..self.candidates.len().min(MAX_NAMED)];
        out.push(candidates.len() as u8);
        for candidate in candidates {
            encode_candidate(&mut out, candidate);
        }
        out.extend_from_slice(&self.complete_us.to_be_bytes());
        out.extend_from_slice(&self.clock_us.to_be_bytes());
        out
    }

    pub fn decode(body: &[u8]) -> Option<Self> {
        let mut reader = Reader::new(body);
        let kind = *NoticeKind::ALL.get(usize::from(reader.u8()?))?;
        let path = reader.peers(MAX_PATH)?;
        let count = usize::from(reader.u8()?);
        if count > MAX_NAMED {
            return None;
        }
        let candidates = (0..count).map(|_| reader.candidate());
        let candidates = candidates.collect::<Option<_>>()?;
        let (complete_us, clock_us) = (reader.u64()?, reader.u64()?);
        reader.finish(Self {
            kind,
            path,
            candidates,
            complete_us,
            clock_us,
        })
    }
}

pub fn encode_group_header(track: u8, group: u64, first: u32) -> [u8; GROUP_HEADER_LEN] {
    let mut out = [track; GROUP_HEADER_LEN];
    out[1..9].copy_from_slice(&group.to_be_bytes());
    out[9..].copy_from_slice(&first.to_be_bytes());
    out
}

/// Returns the track, the group and the number of the first frame in the stream.
pub fn decode_group_header(raw: [u8; GROUP_HEADER_LEN]) -> Option<(u8, u64, u32)> {
    let mut reader = Reader::new(&raw);
    let header = (reader.u8()?, reader.u64()?, reader.u32()?);
    reader.finish(header)
}

fn encode_peers(out: &mut Vec<u8>, peers: &[PeerId], max: usize) {
    let peers = &peers[..peers.len().min(max)];
    out.push(peers.len() as u8);
    for peer in peers {
        out.extend_from_slice(&peer.0);
    }
}

pub(crate) fn encode_relay(out: &mut Vec<u8>, relay: Option<RelayId>) {
    out.push(relay.is_some().into());
    out.extend_from_slice(&relay.map_or([0; 8], |relay| relay.0));
}

pub(crate) fn encode_candidate(out: &mut Vec<u8>, candidate: &Candidate) {
    let Candidate { peer, relay, addrs } = candidate;
    out.extend_from_slice(&peer.0);
    encode_relay(out, *relay);
    encode_addrs(out, addrs, MAX_ADDRS);
}

pub(crate) fn encode_addrs(out: &mut Vec<u8>, addrs: &[SocketAddr], max: usize) {
    let addrs = &addrs[..addrs.len().min(max)];
    out.push(addrs.len() as u8);
    for addr in addrs {
        match addr.ip() {
            IpAddr::V4(ip) => {
                out.push(4);
                out.extend_from_slice(&ip.octets());
            }
            IpAddr::V6(ip) => {
                out.push(6);
                out.extend_from_slice(&ip.octets());
            }
        }
        out.extend_from_slice(&addr.port().to_be_bytes());
    }
}

/// Takes big-endian fields off the front of a slice.
pub(crate) struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    pub(crate) fn new(bytes: &'a [u8]) -> Self {
        Self(bytes)
    }

    pub(crate) fn array<const N: usize>(&mut self) -> Option<[u8; N]> {
        let (head, tail) = self.0.split_first_chunk()?;
        self.0 = tail;
        Some(*head)
    }

    pub(crate) fn array_ref<const N: usize>(&mut self) -> Option<&'a [u8; N]> {
        let (head, tail) = self.0.split_first_chunk()?;
        self.0 = tail;
        Some(head)
    }

    pub(crate) fn u8(&mut self) -> Option<u8> {
        self.array().map(u8::from_be_bytes)
    }

    pub(crate) fn u16(&mut self) -> Option<u16> {
        self.array().map(u16::from_be_bytes)
    }

    pub(crate) fn u32(&mut self) -> Option<u32> {
        self.array().map(u32::from_be_bytes)
    }

    pub(crate) fn u64(&mut self) -> Option<u64> {
        self.array().map(u64::from_be_bytes)
    }

    /// As many bytes as the number before them says.
    pub(crate) fn u16_prefixed(&mut self) -> Option<&'a [u8]> {
        let len = self.u16()?;
        let (head, tail) = self.0.split_at_checked(len.into())?;
        self.0 = tail;
        Some(head)
    }

    /// Everything that is left.
    pub(crate) fn rest(&self) -> &'a [u8] {
        self.0
    }

    pub(crate) fn bool(&mut self) -> Option<bool> {
        match self.u8()? {
            0 => Some(false),
            1 => Some(true),
            _ => None,
        }
    }

    fn peers(&mut self, max: usize) -> Option<Vec<PeerId>> {
        let count = usize::from(self.u8()?);
        if count > max {
            return None;
        }
        (0..count).map(|_| self.array().map(PeerId)).collect()
    }

    pub(crate) fn relay(&mut self) -> Option<Option<RelayId>> {
        match (self.bool()?, self.array()?) {
            (false, [0, 0, 0, 0, 0, 0, 0, 0]) => Some(None),
            (true, id) => Some(Some(RelayId(id))),
            _ => None,
        }
    }

    pub(crate) fn candidate(&mut self) -> Option<Candidate> {
        Some(Candidate {
            peer: PeerId(self.array()?),
            relay: self.relay()?,
            addrs: self.addrs()?,
        })
    }

    pub(crate) fn addrs(&mut self) -> Option<Vec<SocketAddr>> {
        let count = usize::from(self.u8()?);
        if count > MAX_ADDRS {
            return None;
        }
        let addr = |_| {
            let ip: IpAddr = match self.u8()? {
                4 => self.array::<4>()?.into(),
                6 => self.array::<16>()?.into(),
                _ => return None,
            };
            Some(SocketAddr::new(ip, self.u16()?))
        };
        (0..count).map(addr).collect()
    }

    /// Returns `value` if no bytes are left over.
    pub(crate) fn finish<T>(self, value: T) -> Option<T> {
        self.0.is_empty().then_some(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn exact<T: PartialEq + std::fmt::Debug>(
        value: T,
        mut body: Vec<u8>,
        decode: impl Fn(&[u8]) -> Option<T>,
    ) {
        assert!(body.len() <= MAX_CONTROL_LEN);
        assert_eq!(decode(&body), Some(value));
        assert!((0..body.len()).all(|len| decode(&body[..len]).is_none()));
        body.push(0);
        assert_eq!(decode(&body), None);
    }

    #[test]
    fn the_longest_messages_round_trip_and_no_other_length_does() {
        let track = Track {
            channel: ChannelId([7; 32]),
            broadcast: BroadcastId(9),
            track: 3,
        };
        for resume in [None, Some((0, 0)), Some((u64::MAX, u32::MAX))] {
            let ask = Ask {
                want: Want::Slot,
                slots: 2,
                reach: Reach::Confined,
                relay: resume.map(|_| RelayId([3; 8])),
                accused: vec![PeerId([1; 32]); MAX_NAMED],
            };
            let request = Request { track, ask, resume };
            exact(request.clone(), request.encode(), Request::decode);
        }
        for kind in NoticeKind::ALL {
            let candidate = Candidate {
                peer: PeerId([2; 32]),
                relay: Some(RelayId([4; 8])),
                addrs: vec![([0; 16], 5).into()],
            };
            let notice = Notice {
                kind,
                path: vec![PeerId([3; 32]); MAX_PATH],
                candidates: vec![candidate; MAX_NAMED],
                complete_us: u64::MAX,
                clock_us: u64::MAX,
            };
            exact(notice.clone(), notice.encode(), Notice::decode);
        }
        assert_eq!(Notice::decode(&[8, 0, 0]), None);
        assert_eq!(Notice::decode(&[5, MAX_PATH as u8 + 1]), None);
    }
}
