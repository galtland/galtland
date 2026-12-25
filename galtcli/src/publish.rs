// SPDX-License-Identifier: AGPL-3.0-only

use std::time::Duration;

use bytes::Bytes;
use galtcore::frame::{Flags, Frame, MAX_FRAMES_PER_GROUP, MAX_PAYLOAD, Position};
use galtcore::id::{ChannelKey, Track};
use tokio::sync::watch;
use tokio::time::interval;

use crate::cache::LiveCache;
use crate::net::now_us;

/// A generated stream: one-second groups whose first frame is larger, as a video keyframe would be.
#[derive(Clone, Copy, Debug)]
pub struct Signal {
    bitrate: u32,
    frames_per_second: u32,
}

impl Signal {
    /// Size of a group's first frame, in ordinary frames.
    const FIRST_FRAME_WEIGHT: u32 = 4;

    /// `bitrate` counts payload bits per second. Fails if viewers would refuse the frames.
    pub fn new(bitrate: u32, frames_per_second: u32) -> anyhow::Result<Self> {
        anyhow::ensure!(
            (1..=MAX_FRAMES_PER_GROUP).contains(&frames_per_second),
            "{frames_per_second} frames per second is out of range"
        );
        let signal = Self {
            bitrate,
            frames_per_second,
        };
        let largest = signal.payload_len(0);
        anyhow::ensure!(
            largest <= MAX_PAYLOAD as usize,
            "at this bitrate and frame rate a frame has {largest} bytes, more than the limit of {MAX_PAYLOAD}"
        );
        Ok(signal)
    }

    fn payload_len(self, frame: u32) -> usize {
        let group = self.bitrate / 8;
        let ordinary = group / (self.frames_per_second - 1 + Self::FIRST_FRAME_WEIGHT);
        let first = group - ordinary * (self.frames_per_second - 1);
        (if frame == 0 { first } else { ordinary }) as usize
    }

    /// Incompressible bytes that differ in every frame.
    fn payload(self, group: u64, frame: u32) -> Bytes {
        let mut payload = vec![0; self.payload_len(frame)];
        let mut hasher = blake3::Hasher::new();
        hasher
            .update(&group.to_be_bytes())
            .update(&frame.to_be_bytes());
        hasher.finalize_xof().fill(&mut payload);
        payload.into()
    }
}

/// Signs and caches the signal in real time until `stop` turns true, then marks the end of the broadcast.
pub async fn generate(
    key: &ChannelKey,
    track: &Track,
    signal: Signal,
    cache: &LiveCache,
    stop: watch::Receiver<bool>,
    mut published: impl FnMut(&Frame),
) {
    let mut ticks = interval(Duration::from_secs(1) / signal.frames_per_second);
    for group in 0.. {
        for frame in 0..signal.frames_per_second {
            ticks.tick().await;
            let flags = match (*stop.borrow(), frame + 1 == signal.frames_per_second) {
                (true, _) => Flags::END_OF_BROADCAST,
                (false, true) => Flags::END_OF_GROUP,
                (false, false) => Flags::NONE,
            };
            let position = Position {
                group,
                frame,
                timestamp_us: now_us(),
                flags,
            };
            let frame = Frame::sign(key, track, position, signal.payload(group, frame));
            published(&frame);
            cache.push(frame);
            if flags.ends_broadcast() {
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_group_carries_exactly_one_second_of_payload() -> anyhow::Result<()> {
        let signal = Signal::new(4_000_000, 30)?;
        assert_eq!(
            (0..30)
                .map(|frame| signal.payload_len(frame))
                .sum::<usize>(),
            500_000
        );
        assert!(signal.payload_len(0) > 3 * signal.payload_len(1));
        Ok(())
    }

    #[test]
    fn a_signal_viewers_would_refuse_is_an_error() {
        assert!(Signal::new(100_000_000, 2).is_err());
        assert!(Signal::new(4_000_000, 0).is_err());
    }
}
