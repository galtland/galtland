// SPDX-License-Identifier: AGPL-3.0-only

//! What a node checks about a peer that sends it frames.

use std::collections::{BTreeMap, BTreeSet};

use thiserror::Error;

use crate::frame::{
    FRAME_HEADER_LEN, Header, MAX_FRAMES_PER_GROUP, MAX_PAYLOAD, PART_FRAMES, Position,
    VerifiedHeader,
};
use crate::id::Track;

/// How far any node's clock may be from the publisher's.
pub const CLOCK_SKEW_US: u64 = 2_000_000;
/// How long after publication a frame still counts as live, not counting clock skew.
pub const MAX_AGE_US: u64 = 8_000_000;
/// How long after publication, by its own clock, a node may still send a frame on. The receiver's clock may be ahead of
/// the sender's by twice the skew, and the frame needs time to arrive. A node that sent older frames could be barred
/// for what its parent held back.
pub const FORWARD_AGE_US: u64 = MAX_AGE_US + CLOCK_SKEW_US - 2 * CLOCK_SKEW_US - TRANSIT_US;
const TRANSIT_US: u64 = 1_000_000;
/// How many groups up to the newest one a node keeps track of.
pub const GROUP_WINDOW: u64 = 16;

/// A clock that is certainly this far off is wrong. A little less than [`CLOCK_SKEW_US`], because a frame may travel
/// faster than the answer that told the time, and must not look like an attack.
pub const WRONG_CLOCK_US: u64 = CLOCK_SKEW_US - 250_000;

/// By how much a node's clock is ahead of a peer's, or behind if negative, at the very least. The node `asked_us` and got
/// the answer at `received_us` on its own clock, and the peer's clock said `answered_us` in between.
pub fn clock_error_us(asked_us: u64, answered_us: u64, received_us: u64) -> i64 {
    let nearest = answered_us.clamp(asked_us, received_us.max(asked_us));
    nearest as i64 - answered_us as i64
}

/// Something no honest peer sends. The answer is to drop and bar it, unless [`Violation::is_publishers`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Error)]
pub enum Violation {
    #[error("malformed message")]
    Malformed,
    #[error("field exceeds its limit")]
    Oversized,
    #[error("frame or group out of place")]
    Position,
    #[error("part of a group sent twice")]
    Repeated,
    #[error("bad signature")]
    Signature,
    #[error("payload does not match its signed hash")]
    Payload,
    #[error("frame too old to be live")]
    Stale,
    #[error("frame timestamp in the future")]
    Future,
    #[error("part of a group ended before its last frame")]
    Truncated,
    #[error("stream the protocol does not allow")]
    UnexpectedStream,
}

impl Violation {
    /// Whether only the publisher can be at fault. It signs the timestamps, and a node cannot know that one it accepts
    /// is still in the future for a child with a slower clock.
    pub fn is_publishers(self) -> bool {
        self == Self::Future
    }
}

/// Checks the frames of one stream, which carries one part of a group.
pub struct PartReader {
    track: Track,
    group: u64,
    next_frame: u32,
    ended: bool,
}

impl PartReader {
    /// Expects frames from number `first` on.
    pub fn new(track: Track, group: u64, first: u32) -> Self {
        Self {
            track,
            group,
            next_frame: first,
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
        self.ended = position.ends_part();
        Ok(header)
    }

    /// Whether the last frame of the part was accepted.
    pub fn ended(&self) -> bool {
        self.ended
    }
}

/// Which parts of groups were opened on one connection, and whose turn it is. A part is sent at most once. Parts may
/// overtake each other on the way, but frames are passed on in order.
///
/// Groups too far behind the newest are not tracked. They may be honest ones overtaken on the way, and old frames in
/// them are refused for their age.
#[derive(Default)]
pub struct GroupWindow {
    groups: BTreeMap<u64, Parts>,
}

struct Parts {
    opened: BTreeSet<u32>,
    /// The first frame not passed on yet. `u32::MAX` if no more will be.
    next: u32,
}

impl GroupWindow {
    /// Opens the part that begins with frame `first`. `start` is the first frame wanted of this group.
    pub fn open(&mut self, group: u64, first: u32, start: u32) -> Result<(), Violation> {
        let begins_part = first == start || first > start && first.is_multiple_of(PART_FRAMES);
        if !begins_part || first >= MAX_FRAMES_PER_GROUP {
            return Err(Violation::Position);
        }
        let newest = self
            .groups
            .last_key_value()
            .map_or(group, |(newest, _)| group.max(*newest));
        if newest - group < GROUP_WINDOW {
            let parts = self.groups.entry(group).or_insert_with(|| Parts {
                opened: BTreeSet::new(),
                next: start,
            });
            if !parts.opened.insert(first / PART_FRAMES) {
                return Err(Violation::Repeated);
            }
        }
        self.groups.retain(|group, _| newest - group < GROUP_WINDOW);
        Ok(())
    }

    /// Whether the part that begins with frame `first` can be passed on. `None` while earlier frames may still come,
    /// false once they will not.
    pub fn turn(&self, group: u64, first: u32) -> Option<bool> {
        match self.groups.get(&group) {
            Some(parts) if parts.next < first => None,
            Some(parts) => Some(parts.next == first),
            None => Some(true),
        }
    }

    /// Records that the frames of a group before `next` were passed on, or with `None` that no more will be.
    pub fn pass(&mut self, group: u64, next: Option<u32>) {
        if let Some(parts) = self.groups.get_mut(&group) {
            parts.next = next.unwrap_or(u32::MAX);
        }
    }
}

/// Which verified frames a viewer already has, over all its connections. A second connection legitimately repeats
/// frames; they must not be played twice.
#[derive(Default)]
pub struct Timeline {
    groups: BTreeMap<u64, Progress>,
}

struct Progress {
    next_frame: u32,
    ended: bool,
    newest_us: u64,
}

impl Timeline {
    /// Records a verified frame. Returns whether it is the next one of its group.
    pub fn insert(&mut self, position: Position) -> bool {
        let Position {
            group,
            frame,
            flags,
            timestamp_us,
        } = position;
        let newest = self
            .groups
            .last_key_value()
            .map_or(group, |(newest, _)| group.max(*newest));
        let progress = self.groups.get(&group);
        let is_next = progress.map_or(frame == 0, |progress| {
            !progress.ended && frame == progress.next_frame
        });
        if newest - group >= GROUP_WINDOW || !is_next {
            return false;
        }
        let progress = Progress {
            next_frame: frame + 1,
            ended: flags.ends_group(),
            newest_us: timestamp_us,
        };
        self.groups.insert(group, progress);
        self.groups.retain(|group, _| newest - group < GROUP_WINDOW);
        true
    }

    /// The first frame that is missing, as group and frame number, counting from the first group received. `None`
    /// before any frame. Gives up on groups whose frames nobody would still send at `now_us`.
    pub fn resume(&self, now_us: u64) -> Option<(u64, u32)> {
        let expired =
            |progress: &Progress| progress.newest_us.saturating_add(FORWARD_AGE_US) < now_us;
        let mut groups = self.groups.iter();
        let last_expired = groups.rfind(|(_, progress)| expired(progress));
        let first = match last_expired {
            Some((group, _)) => group.saturating_add(1),
            None => *self.groups.first_key_value()?.0,
        };
        self.missing_from(first)
    }

    /// The same, but gives up on every group before `first`, and only on those.
    pub fn missing_from(&self, first: u64) -> Option<(u64, u32)> {
        let missing = |group| match self.groups.get(&group) {
            None => Some((group, 0)),
            Some(progress) => (!progress.ended).then_some((group, progress.next_frame)),
        };
        (first..=u64::MAX).find_map(missing)
    }

    /// Publisher's time of the newest frame up to that group.
    pub fn time_at(&self, group: u64) -> Option<u64> {
        let (_, progress) = self.groups.range(..=group).next_back()?;
        Some(progress.newest_us)
    }

    /// Whether nothing is missing from the first group received up to the end of `last`.
    pub fn is_complete(&self, last: u64) -> bool {
        self.resume(0).is_some_and(|(group, _)| group > last)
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
        PartReader::new(track, 3, 0)
            .accept_header(
                header
                    .try_into()
                    .expect("test headers have the right length"),
                now_us,
            )?
            .with_payload(Bytes::copy_from_slice(payload))
    }

    #[test]
    fn the_time_an_answer_takes_is_no_clock_error() {
        assert_eq!(clock_error_us(10, 10, 90), 0);
        assert_eq!(clock_error_us(10, 90, 90), 0);
        assert_eq!(clock_error_us(10, 7, 90), 3);
        assert_eq!(clock_error_us(10, 95, 90), -5);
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
            PartReader::new(track(), 4, 0).accept_header(raw, NOW).err(),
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
        let accept = |reader: &mut PartReader, frame: &Frame| {
            let raw = frame
                .header()
                .as_ref()
                .try_into()
                .expect("a frame header has a fixed length");
            reader.accept_header(raw, NOW).map(|_| ())
        };
        let mut reader = PartReader::new(track(), 3, 0);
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

        reader = PartReader::new(track(), 3, MAX_FRAMES_PER_GROUP);
        assert_eq!(
            accept(&mut reader, &signed(position(MAX_FRAMES_PER_GROUP), b"")),
            Err(Violation::Position)
        );

        let oversized = Bytes::from(vec![0; MAX_PAYLOAD as usize + 1]);
        let oversized = Frame::sign(&key(), &track(), position(0), oversized);
        assert_eq!(
            accept(&mut PartReader::new(track(), 3, 0), &oversized),
            Err(Violation::Oversized)
        );
    }

    #[test]
    fn a_part_opens_once_per_connection() {
        const NEXT: u32 = PART_FRAMES;

        let mut window = GroupWindow::default();
        assert_eq!(window.open(100, 0, 0), Ok(()));
        assert_eq!(window.open(100, NEXT, 0), Ok(()));
        assert_eq!(window.open(99, 0, 0), Ok(()));
        assert_eq!(window.open(100, 0, 0), Err(Violation::Repeated));
        assert_eq!(window.open(100, NEXT, 0), Err(Violation::Repeated));
        // Parts that overlap would repeat frames.
        assert_eq!(window.open(100, NEXT + 1, 0), Err(Violation::Position));
        // A resumed group starts anywhere, but not before the frame that was asked for.
        assert_eq!(window.open(101, NEXT + 1, NEXT + 1), Ok(()));
        assert_eq!(window.open(101, NEXT, NEXT + 1), Err(Violation::Position));
        assert_eq!(window.open(101, 2 * NEXT, NEXT + 1), Ok(()));
        let beyond = MAX_FRAMES_PER_GROUP.next_multiple_of(PART_FRAMES);
        assert_eq!(window.open(100, beyond, 0), Err(Violation::Position));
        assert_eq!(window.open(u64::MAX, 0, 0), Ok(()));
        // Far behind now, so it may have been overtaken on the way.
        assert_eq!(window.open(100, 0, 0), Ok(()));
        assert_eq!(window.groups.len(), 1);
    }

    /// What a node may still send is live for every honest receiver, a second later and with clocks as far apart as
    /// they may be.
    #[test]
    fn a_frame_fit_to_send_on_is_fit_to_receive() {
        let frame = signed(position(0), b"x");
        // The sender's clock is behind the publisher's, the receiver's ahead of it.
        let sent = NOW + FORWARD_AGE_US;
        let received = sent + 2 * CLOCK_SKEW_US + TRANSIT_US;
        assert!(receive(track(), frame.header(), b"x", received).is_ok());
        assert_eq!(
            receive(track(), frame.header(), b"x", received + 1).err(),
            Some(Violation::Stale)
        );
    }

    #[test]
    fn repeated_frames_play_once_and_gaps_are_known() {
        let at = |group, frame| Position {
            group,
            timestamp_us: group * 1_000_000,
            ..position(frame)
        };
        let last = |group, frame| Position {
            flags: Flags::END_OF_GROUP,
            ..at(group, frame)
        };
        let mut timeline = Timeline::default();
        assert_eq!(timeline.resume(0), None);
        assert!(!timeline.insert(at(5, 1)));
        assert!(timeline.insert(at(5, 0)));
        assert!(!timeline.insert(at(5, 0)));
        assert_eq!(timeline.resume(0), Some((5, 1)));
        assert!(timeline.insert(last(5, 1)));
        assert!(!timeline.insert(at(5, 2)));
        assert_eq!(timeline.resume(0), Some((6, 0)));
        assert!(timeline.insert(last(7, 0)));
        assert_eq!(timeline.resume(0), Some((6, 0)));
        assert!(!timeline.is_complete(7));
        assert!(timeline.insert(last(6, 0)));
        assert!(timeline.is_complete(7));
        assert!(timeline.insert(at(9, 0)));
        assert_eq!(timeline.resume(0), Some((8, 0)));
        // Groups 5 to 7 are too old by now, and with them any gap before group 8. Later so is group 9.
        assert_eq!(timeline.resume(7_000_001 + FORWARD_AGE_US), Some((8, 0)));
        assert_eq!(timeline.resume(9_000_001 + FORWARD_AGE_US), Some((10, 0)));
        assert!(timeline.insert(at(5 + GROUP_WINDOW, 0)));
        assert!(!timeline.insert(at(5, 2)));
    }
}
