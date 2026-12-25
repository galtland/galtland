// SPDX-License-Identifier: AGPL-3.0-only

//! What a node checks about a peer that sends it frames.

use std::collections::{BTreeMap, BTreeSet};

use thiserror::Error;

use crate::frame::{
    FRAME_HEADER_LEN, Header, MAX_FRAMES_PER_GROUP, MAX_PAYLOAD, Position, VerifiedHeader,
};
use crate::id::Track;

/// How far any node's clock may be from the publisher's.
pub const CLOCK_SKEW_US: u64 = 2_000_000;
/// How long after publication a frame still counts as live, not counting clock skew. Honest nodes stop sending a group
/// well before this.
pub const MAX_AGE_US: u64 = 8_000_000;
/// How many groups behind the newest one a peer may still open.
pub const GROUP_WINDOW: u64 = 16;

/// Proof that a peer broke the protocol. The only answer is to drop and bar it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Error)]
pub enum Violation {
    #[error("malformed message")]
    Malformed,
    #[error("field exceeds its limit")]
    Oversized,
    #[error("frame or group out of place")]
    Position,
    #[error("group sent twice")]
    Repeated,
    #[error("bad signature")]
    Signature,
    #[error("payload does not match its signed hash")]
    Payload,
    #[error("frame too old to be live")]
    Stale,
    #[error("frame timestamp in the future")]
    Future,
    #[error("group ended before its signed last frame")]
    Truncated,
    #[error("stream the protocol does not allow")]
    UnexpectedStream,
}

/// Checks the frames of one group stream from one peer.
pub struct GroupReader {
    track: Track,
    group: u64,
    next_frame: u32,
    ended: bool,
}

impl GroupReader {
    pub fn new(track: Track, group: u64) -> Self {
        Self {
            track,
            group,
            next_frame: 0,
            ended: false,
        }
    }

    /// Checks everything except the payload, which the caller has not read or allocated yet.
    pub fn accept_header(
        &mut self,
        raw: &[u8; FRAME_HEADER_LEN],
        now_us: u64,
    ) -> Result<VerifiedHeader, Violation> {
        let header = Header::decode(self.group, raw)?;
        let position = header.position;
        if self.ended || position.frame != self.next_frame || position.frame >= MAX_FRAMES_PER_GROUP
        {
            return Err(Violation::Position);
        }
        if header.payload_len > MAX_PAYLOAD {
            return Err(Violation::Oversized);
        }
        let header = header.verify(&self.track)?;
        if position.timestamp_us > now_us.saturating_add(CLOCK_SKEW_US) {
            return Err(Violation::Future);
        }
        if position
            .timestamp_us
            .saturating_add(MAX_AGE_US + CLOCK_SKEW_US)
            < now_us
        {
            return Err(Violation::Stale);
        }
        self.next_frame += 1;
        self.ended = position.flags.ends_group();
        Ok(header)
    }

    /// Whether the signed last frame of the group was accepted.
    pub fn ended(&self) -> bool {
        self.ended
    }
}

/// Which groups were opened on one connection. A group is sent at most once.
#[derive(Default)]
pub struct GroupWindow {
    opened: BTreeSet<u64>,
}

impl GroupWindow {
    pub fn open(&mut self, group: u64) -> Result<(), Violation> {
        let newest = self
            .opened
            .last()
            .map_or(group, |newest| group.max(*newest));
        if newest - group >= GROUP_WINDOW {
            return Err(Violation::Position);
        }
        if !self.opened.insert(group) {
            return Err(Violation::Repeated);
        }
        self.opened.retain(|opened| newest - opened < GROUP_WINDOW);
        Ok(())
    }
}

/// Which verified frames a viewer already has, over all its connections. A second connection legitimately repeats
/// frames; they must not be played twice.
#[derive(Default)]
pub struct Timeline {
    groups: BTreeMap<u64, Progress>,
}

#[derive(Default)]
struct Progress {
    next_frame: u32,
    ended: bool,
}

impl Timeline {
    /// Records a verified frame. Returns whether it is new.
    pub fn insert(&mut self, position: Position) -> bool {
        let Position {
            group,
            frame,
            flags,
            ..
        } = position;
        let newest = self
            .groups
            .last_key_value()
            .map_or(group, |(newest, _)| group.max(*newest));
        if newest - group >= GROUP_WINDOW {
            return false;
        }
        let progress = self.groups.entry(group).or_default();
        let is_new = frame >= progress.next_frame;
        if is_new {
            *progress = Progress {
                next_frame: frame + 1,
                ended: flags.ends_group(),
            };
        }
        self.groups.retain(|group, _| newest - group < GROUP_WINDOW);
        is_new
    }

    /// The first group that is not complete, counting from the first one received. `None` before any frame.
    pub fn first_incomplete(&self) -> Option<u64> {
        let (first, _) = self.groups.first_key_value()?;
        let complete = |group: &u64| {
            self.groups
                .get(group)
                .is_some_and(|progress| progress.ended)
        };
        (*first..=u64::MAX).find(|group| !complete(group))
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;
    use crate::frame::{Flags, Frame};
    use crate::id::{BroadcastId, ChannelKey};

    const NOW: u64 = 1_800_000_000_000_000;

    fn key() -> ChannelKey {
        ChannelKey::from_bytes(&[1; 32])
    }

    fn track() -> Track {
        Track {
            channel: key().id(),
            broadcast: BroadcastId(5),
            track: 0,
        }
    }

    fn position(frame: u32) -> Position {
        Position {
            group: 3,
            frame,
            timestamp_us: NOW,
            flags: Flags::NONE,
        }
    }

    fn signed(position: Position, payload: &'static [u8]) -> Frame {
        Frame::sign(&key(), &track(), position, Bytes::from_static(payload))
    }

    /// Runs one frame through a fresh reader that expects `track`, group 3 and frame 0.
    fn receive(
        track: Track,
        header: &[u8],
        payload: &[u8],
        now_us: u64,
    ) -> Result<Frame, Violation> {
        GroupReader::new(track, 3)
            .accept_header(
                header
                    .try_into()
                    .expect("test headers have the right length"),
                now_us,
            )?
            .with_payload(Bytes::copy_from_slice(payload))
    }

    #[test]
    fn every_bit_is_covered() {
        let frame = signed(position(0), b"payload");
        let accepted = receive(track(), frame.header(), b"payload", NOW)
            .expect("the untouched frame is valid");
        assert_eq!(
            (accepted.position(), accepted.header()),
            (frame.position(), frame.header())
        );

        for bit in 0..FRAME_HEADER_LEN * 8 {
            let mut header = frame.header().to_vec();
            header[bit / 8] ^= 1 << (bit % 8);
            assert!(
                receive(track(), &header, b"payload", NOW).is_err(),
                "header bit {bit}"
            );
        }
        assert_eq!(
            receive(track(), frame.header(), b"Payload", NOW).err(),
            Some(Violation::Payload)
        );
        assert_eq!(
            receive(track(), frame.header(), b"payload!", NOW).err(),
            Some(Violation::Payload)
        );
    }

    #[test]
    fn frames_from_elsewhere_never_count() {
        let frame = signed(position(0), b"x");
        let other_channel = Track {
            channel: ChannelKey::from_bytes(&[2; 32]).id(),
            ..track()
        };
        let other_broadcast = Track {
            broadcast: BroadcastId(6),
            ..track()
        };
        let other_track = Track {
            track: 1,
            ..track()
        };
        for track in [other_channel, other_broadcast, other_track] {
            assert_eq!(
                receive(track, frame.header(), b"x", NOW).err(),
                Some(Violation::Signature)
            );
        }
        // The same frame offered as part of another group.
        let raw = frame
            .header()
            .as_ref()
            .try_into()
            .expect("a frame header has a fixed length");
        assert_eq!(
            GroupReader::new(track(), 4).accept_header(raw, NOW).err(),
            Some(Violation::Signature)
        );
    }

    /// Pins the signed encoding. A change here breaks every existing viewer and needs a new label.
    #[test]
    fn signed_encoding_is_stable() {
        let digest = blake3::hash(signed(position(0), b"x").header()).to_hex();
        assert_eq!(
            digest.as_str(),
            "fc2616b61f8d9382b9ce2ad05bd071f941891ecfe0de6cfebfd97b3509020a59"
        );
    }

    #[test]
    fn only_live_timestamps_count() {
        let at = |timestamp_us| {
            let frame = signed(
                Position {
                    timestamp_us,
                    ..position(0)
                },
                b"x",
            );
            receive(track(), frame.header(), b"x", NOW).map(|_| ())
        };
        assert_eq!(at(NOW + CLOCK_SKEW_US), Ok(()));
        assert_eq!(at(NOW + CLOCK_SKEW_US + 1), Err(Violation::Future));
        assert_eq!(at(NOW - MAX_AGE_US - CLOCK_SKEW_US), Ok(()));
        assert_eq!(
            at(NOW - MAX_AGE_US - CLOCK_SKEW_US - 1),
            Err(Violation::Stale)
        );
        assert_eq!(at(u64::MAX), Err(Violation::Future));
        assert_eq!(at(0), Err(Violation::Stale));
    }

    /// Everything here is correctly signed, so only the position and size checks can refuse it.
    #[test]
    fn signed_frames_out_of_place_are_refused() {
        let accept = |reader: &mut GroupReader, frame: &Frame| {
            let raw = frame
                .header()
                .as_ref()
                .try_into()
                .expect("a frame header has a fixed length");
            reader.accept_header(raw, NOW).map(|_| ())
        };
        let mut reader = GroupReader::new(track(), 3);
        assert_eq!(
            accept(&mut reader, &signed(position(1), b"")),
            Err(Violation::Position)
        );
        assert_eq!(accept(&mut reader, &signed(position(0), b"")), Ok(()));
        assert_eq!(
            accept(&mut reader, &signed(position(0), b"")),
            Err(Violation::Position)
        );
        assert_eq!(
            accept(&mut reader, &signed(position(2), b"")),
            Err(Violation::Position)
        );
        let last = Position {
            flags: Flags::END_OF_GROUP,
            ..position(1)
        };
        assert_eq!(accept(&mut reader, &signed(last, b"")), Ok(()));
        assert_eq!(
            accept(&mut reader, &signed(position(2), b"")),
            Err(Violation::Position)
        );

        reader = GroupReader {
            next_frame: MAX_FRAMES_PER_GROUP,
            ..GroupReader::new(track(), 3)
        };
        assert_eq!(
            accept(&mut reader, &signed(position(MAX_FRAMES_PER_GROUP), b"")),
            Err(Violation::Position)
        );

        let oversized = Bytes::from(vec![0; MAX_PAYLOAD as usize + 1]);
        let oversized = Frame::sign(&key(), &track(), position(0), oversized);
        assert_eq!(
            accept(&mut GroupReader::new(track(), 3), &oversized),
            Err(Violation::Oversized)
        );
    }

    #[test]
    fn a_group_opens_once_per_connection() {
        let mut window = GroupWindow::default();
        assert_eq!(window.open(100), Ok(()));
        assert_eq!(window.open(99), Ok(()));
        assert_eq!(window.open(100), Err(Violation::Repeated));
        assert_eq!(window.open(100 - GROUP_WINDOW), Err(Violation::Position));
        assert_eq!(window.open(u64::MAX), Ok(()));
        assert_eq!(window.open(0), Err(Violation::Position));
        assert_eq!(window.opened.len(), 1);
    }

    #[test]
    fn repeated_frames_play_once_and_gaps_are_known() {
        let at = |group, frame| Position {
            group,
            ..position(frame)
        };
        let last = |group, frame| Position {
            flags: Flags::END_OF_GROUP,
            ..at(group, frame)
        };
        let mut timeline = Timeline::default();
        assert_eq!(timeline.first_incomplete(), None);
        assert!(timeline.insert(at(5, 0)));
        assert!(!timeline.insert(at(5, 0)));
        assert_eq!(timeline.first_incomplete(), Some(5));
        assert!(timeline.insert(last(5, 1)));
        assert_eq!(timeline.first_incomplete(), Some(6));
        assert!(timeline.insert(last(7, 0)));
        assert_eq!(timeline.first_incomplete(), Some(6));
        assert!(timeline.insert(last(6, 0)));
        assert_eq!(timeline.first_incomplete(), Some(8));
        assert!(timeline.insert(at(5 + GROUP_WINDOW, 0)));
        assert!(!timeline.insert(at(5, 2)));
    }
}
