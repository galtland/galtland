// SPDX-License-Identifier: AGPL-3.0-only

//! Messages other than frames.
//!
//! A child opens one bidirectional stream and sends a [`Request`]; the parent answers with a [`Response`]. Each is a
//! two-byte length followed by the body. The parent then opens one unidirectional stream per group: a group header
//! followed by frames.

use thiserror::Error;

use crate::id::{BroadcastId, ChannelId, Track};

pub const ALPN: &[u8] = b"galtland/swarm/1";
/// Longest body of a control message.
pub const MAX_CONTROL_LEN: usize = 1024;
/// Encoded group header: track and group number.
pub const GROUP_HEADER_LEN: usize = 1 + 8;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Request {
    /// Send `track` from group `from` if still held, otherwise from the oldest held group after it. Without `from`,
    /// start at the newest group.
    Subscribe { track: Track, from: Option<u64> },
}

#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Response {
    Accepted,
    Refused(Refusal),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Error)]
pub enum Refusal {
    #[error("the node is full")]
    Full,
    #[error("the node does not carry this broadcast")]
    UnknownTrack,
}

impl Request {
    pub fn encode(&self) -> Vec<u8> {
        let Self::Subscribe { track, from } = self;
        let mut out = vec![1];
        out.extend_from_slice(&track.channel.0);
        out.extend_from_slice(&track.broadcast.0.to_be_bytes());
        out.push(track.track);
        out.push(from.is_some().into());
        out.extend_from_slice(&from.unwrap_or(0).to_be_bytes());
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
        let from = match (reader.u8()?, reader.u64()?) {
            (0, 0) => None,
            (1, group) => Some(group),
            _ => return None,
        };
        reader.finish(Self::Subscribe { track, from })
    }
}

impl Response {
    pub fn encode(&self) -> Vec<u8> {
        match self {
            Self::Accepted => vec![1],
            Self::Refused(Refusal::Full) => vec![2, 1],
            Self::Refused(Refusal::UnknownTrack) => vec![2, 2],
        }
    }

    pub fn decode(body: &[u8]) -> Option<Self> {
        match body {
            [1] => Some(Self::Accepted),
            [2, 1] => Some(Self::Refused(Refusal::Full)),
            [2, 2] => Some(Self::Refused(Refusal::UnknownTrack)),
            _ => None,
        }
    }
}

pub fn encode_group_header(track: u8, group: u64) -> [u8; GROUP_HEADER_LEN] {
    let mut out = [track; GROUP_HEADER_LEN];
    out[1..].copy_from_slice(&group.to_be_bytes());
    out
}

pub fn decode_group_header(raw: [u8; GROUP_HEADER_LEN]) -> (u8, u64) {
    let [track, group @ ..] = raw;
    (track, u64::from_be_bytes(group))
}

/// Takes fixed-width big-endian fields off the front of a slice.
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

    /// Returns `value` if no bytes are left over.
    pub(crate) fn finish<T>(self, value: T) -> Option<T> {
        self.0.is_empty().then_some(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn control_messages_round_trip_and_reject_any_other_length() {
        let track = Track {
            channel: ChannelId([7; 32]),
            broadcast: BroadcastId(9),
            track: 3,
        };
        for from in [None, Some(0), Some(u64::MAX)] {
            let request = Request::Subscribe { track, from };
            let mut body = request.encode();
            assert_eq!(Request::decode(&body), Some(request));
            assert!((0..body.len()).all(|len| Request::decode(&body[..len]).is_none()));
            body.push(0);
            assert_eq!(Request::decode(&body), None);
        }
        for response in [
            Response::Accepted,
            Response::Refused(Refusal::Full),
            Response::Refused(Refusal::UnknownTrack),
        ] {
            assert_eq!(Response::decode(&response.encode()), Some(response));
        }
        assert_eq!(Response::decode(&[1, 1]), None);
    }
}
