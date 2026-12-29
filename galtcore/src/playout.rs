// SPDX-License-Identifier: AGPL-3.0-only

//! Verified frames on their way to a player: back in order, without what does not come, and on a clock without pauses.

use std::collections::BTreeMap;

use bytes::Bytes;

use crate::frame::Position;

/// Puts frames back in order. It holds no more than a few seconds, however slow the player is.
pub struct Playout {
    max_bytes: usize,
    groups: BTreeMap<u64, Group>,
    bytes: usize,
    /// Group and number of the frame that is due.
    next: Option<(u64, u32)>,
    /// Whether something before that frame was left out.
    has_skipped: bool,
    is_closed: bool,
}

struct Group {
    frames: BTreeMap<u32, (Position, Bytes)>,
    /// When its first frame came.
    begun_us: Option<u64>,
    /// Publisher's time of any of its frames.
    timestamp_us: u64,
}

/// A frame for the player.
pub struct Next {
    pub position: Position,
    pub payload: Bytes,
    /// Whether no frame is missing before it.
    pub follows: bool,
}

pub enum Take {
    Next(Next),
    /// There is nothing until another frame comes, or until this time.
    Wait(Option<u64>),
    Closed,
}

impl Playout {
    /// A player that falls further behind goes on with the newest group.
    const MAX_BEHIND_US: u64 = 4_000_000;
    /// How long a missing frame may still come after the next group has begun.
    pub const PATIENCE_US: u64 = 1_500_000;

    pub fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            groups: BTreeMap::new(),
            bytes: 0,
            next: None,
            has_skipped: false,
            is_closed: false,
        }
    }

    /// Nothing more will come.
    pub fn close(&mut self) {
        self.is_closed = true;
    }

    pub fn push(&mut self, position: Position, payload: Bytes, now_us: u64) {
        let at = (position.group, position.frame);
        if self.next.is_none() && position.frame == 0 {
            self.next = Some(at);
        }
        if self.next.is_none_or(|next| at < next) {
            return;
        }
        // More than a player that keeps up would leave here, or a frame is missing. What waits behind that can only be
        // played once a later group begins.
        if self.bytes + payload.len() > self.max_bytes {
            if position.frame == 0 {
                self.skip_to(position.group);
            }
            if self.bytes + payload.len() > self.max_bytes {
                return;
            }
        }
        let group = self.groups.entry(position.group).or_insert_with(|| Group {
            frames: BTreeMap::new(),
            begun_us: None,
            timestamp_us: position.timestamp_us,
        });
        if position.frame == 0 {
            group.begun_us = Some(now_us);
        }
        self.bytes += payload.len();
        group.frames.insert(position.frame, (position, payload));
        let oldest_us = self
            .groups
            .first_key_value()
            .map(|(_, oldest)| oldest.timestamp_us);
        let mut begun = self.groups.iter().rev();
        let newest = begun.find(|(_, group)| group.begun_us.is_some());
        if let (Some(oldest_us), Some((number, newest))) = (oldest_us, newest)
            && newest.timestamp_us > oldest_us.saturating_add(Self::MAX_BEHIND_US)
        {
            self.skip_to(*number);
        }
    }

    pub fn take(&mut self, now_us: u64) -> Take {
        let wait = |due_us, is_closed| {
            if is_closed {
                Take::Closed
            } else {
                Take::Wait(due_us)
            }
        };
        loop {
            let Some((number, frame)) = self.next else {
                return wait(None, self.is_closed);
            };
            if let Some(group) = self.groups.get_mut(&number)
                && let Some((position, payload)) = group.frames.remove(&frame)
            {
                self.bytes -= payload.len();
                self.next = Some((number, frame.saturating_add(1)));
                if position.flags.ends_group() {
                    self.groups.remove(&number);
                    self.next = Some((number.saturating_add(1), 0));
                }
                return Take::Next(Next {
                    position,
                    payload,
                    follows: !std::mem::take(&mut self.has_skipped),
                });
            }
            let mut later = self.groups.range(number.saturating_add(1)..);
            let later = later.find_map(|(number, group)| Some((*number, group.begun_us?)));
            let Some((number, begun_us)) = later else {
                return wait(None, self.is_closed);
            };
            let due_us = begun_us + Self::PATIENCE_US;
            if now_us < due_us && !self.is_closed {
                return Take::Wait(Some(due_us));
            }
            self.skip_to(number);
        }
    }

    fn skip_to(&mut self, number: u64) {
        self.groups = self.groups.split_off(&number);
        let left = self.groups.values().flat_map(|group| group.frames.values());
        self.bytes = left.map(|(_, payload)| payload.len()).sum();
        self.next = Some((number, 0));
        self.has_skipped = true;
    }
}

/// Keeps the player's time going when there is a hole in the broadcast's, so that it does not wait it out again. Both
/// count in milliseconds.
#[derive(Default)]
pub struct Clock {
    /// The broadcast's time and the player's of the newest frame.
    newest: Option<(u32, u32)>,
    /// Whether frames before the next one are missing.
    has_hole: bool,
}

impl Clock {
    /// Frames before the next one are missing.
    pub fn skip(&mut self) {
        self.has_hole = true;
    }

    pub fn time(&mut self, time_ms: u32) -> u32 {
        /// Audio and video may arrive in turns of about this length.
        const MAX_STEP_MS: i32 = 500;
        /// If nothing is missing, the pictures are that far apart. A little more than may lie between key frames.
        const MAX_PAUSE_MS: i32 = 2_500;
        const NEXT_MS: u32 = 33;

        let has_hole = std::mem::take(&mut self.has_hole);
        let Some((newest_ms, shown_ms)) = self.newest else {
            // Room for what belongs a little earlier.
            let begin_ms = MAX_STEP_MS.unsigned_abs();
            self.newest = Some((time_ms, begin_ms));
            return begin_ms;
        };
        let step = time_ms.wrapping_sub(newest_ms).cast_signed();
        let longest = if has_hole { MAX_STEP_MS } else { MAX_PAUSE_MS };
        let shown = if (-MAX_STEP_MS..=longest).contains(&step) {
            shown_ms.saturating_add_signed(step)
        } else {
            shown_ms.saturating_add(NEXT_MS)
        };
        if !(-MAX_STEP_MS..=0).contains(&step) {
            self.newest = Some((time_ms, shown));
        }
        shown
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frame::Flags;

    const LAST: u32 = 9;

    /// Groups of ten frames, one second long.
    fn push(playout: &mut Playout, group: u64, frame: u32, len: usize, now_us: u64) {
        let flags = if frame == LAST {
            Flags::END_OF_GROUP
        } else {
            Flags::NONE
        };
        let position = Position {
            group,
            frame,
            timestamp_us: group * 1_000_000 + u64::from(frame) * 100_000,
            flags,
        };
        playout.push(position, vec![0; len].into(), now_us);
    }

    fn taken(playout: &mut Playout, now_us: u64) -> Vec<(u64, u32, bool)> {
        let frames = std::iter::from_fn(|| match playout.take(now_us) {
            Take::Next(next) => Some((next.position.group, next.position.frame, next.follows)),
            Take::Wait(_) | Take::Closed => None,
        });
        frames.collect()
    }

    #[test]
    fn frames_come_out_in_order_and_a_hole_is_skipped_after_a_while() {
        let (mut playout, now) = (Playout::new(1000), 7);
        for (group, frame) in [(5, 0), (6, 0), (5, 1), (5, 3)] {
            push(&mut playout, group, frame, 1, now);
        }
        assert_eq!(taken(&mut playout, now), [(5, 0, true), (5, 1, true)]);
        let Take::Wait(Some(due)) = playout.take(now) else {
            panic!("there is a later group");
        };
        push(&mut playout, 5, 2, 1, now);
        assert_eq!(taken(&mut playout, now), [(5, 2, true), (5, 3, true)]);
        assert!(taken(&mut playout, due - 1).is_empty());
        assert_eq!(taken(&mut playout, due), [(6, 0, false)]);
        push(&mut playout, 5, 4, 1, now);
        push(&mut playout, 6, 1, 1, now);
        assert_eq!(taken(&mut playout, now), [(6, 1, true)]);
        assert_eq!(playout.bytes, 0);
        playout.close();
        assert!(matches!(playout.take(now), Take::Closed));
    }

    #[test]
    fn a_player_that_takes_nothing_gets_the_newest_group_and_no_more_memory() {
        const LARGE: usize = 1024 * 1024;
        const MAX_BYTES: usize = 64 * LARGE;

        let (mut playout, now) = (Playout::new(MAX_BYTES), 0);
        for group in 0..60 {
            for frame in 0..=LAST {
                push(&mut playout, group, frame, 1, now);
            }
        }
        assert!(playout.groups.len() <= 5, "{}", playout.groups.len());
        let groups: Vec<u64> = taken(&mut playout, now).iter().map(|next| next.0).collect();
        assert!(groups[0] >= 55 && groups.ends_with(&[59]), "{groups:?}");

        let mut playout = Playout::new(MAX_BYTES);
        for frame in 0..1000 {
            push(&mut playout, 0, 1000 - frame, LARGE, now);
            push(&mut playout, 1, frame, LARGE, now);
        }
        assert!(playout.bytes <= MAX_BYTES);
    }

    #[test]
    fn a_hole_in_a_group_that_fills_the_memory_ends_with_the_next_one() {
        let (mut playout, now) = (Playout::new(100), 0);
        push(&mut playout, 1, 0, 10, now);
        for frame in 2..=LAST {
            push(&mut playout, 1, frame, 20, now);
        }
        assert_eq!(taken(&mut playout, now), [(1, 0, true)]);
        push(&mut playout, 2, 0, 30, now);
        push(&mut playout, 2, 1, 20, now);
        assert_eq!(taken(&mut playout, now), [(2, 0, false), (2, 1, true)]);
        assert_eq!(playout.bytes, 0);
    }

    #[test]
    fn the_players_clock_leaves_out_pauses() {
        let mut clock = Clock::default();
        let times = [1000, 1033, 1020, 9000, 9010, 9033, 40, 80];
        let shown = times.map(|time_ms| clock.time(time_ms));
        assert_eq!(shown, [500, 533, 520, 566, 576, 599, 632, 672]);
        // Whatever is missing before the first one does not matter to the second.
        let mut clock = Clock::default();
        clock.skip();
        assert_eq!([80, 1_080].map(|time_ms| clock.time(time_ms)), [500, 1_500]);
        // Slides, one of which got lost.
        clock.skip();
        assert_eq!(
            [3_080, 4_080].map(|time_ms| clock.time(time_ms)),
            [1_533, 2_533]
        );
    }
}
