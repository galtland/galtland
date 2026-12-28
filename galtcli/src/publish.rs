// SPDX-License-Identifier: AGPL-3.0-only

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use galtcore::frame::{Flags, Frame, MAX_FRAMES_PER_GROUP, MAX_PAYLOAD, Position};
use galtcore::id::{ChannelKey, Track};
use galtcore::media::Media;
use tokio::sync::{mpsc, watch};
use tokio::time::{Instant, interval, timeout};
use tracing::warn;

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

/// Signs frames one after the other and hands them to the node.
pub struct Publisher<F> {
    key: ChannelKey,
    track: Track,
    cache: Arc<LiveCache>,
    published: F,
    group: u64,
    frame: u32,
}

impl<F: FnMut(&Frame)> Publisher<F> {
    /// `published` sees every frame.
    pub fn new(key: ChannelKey, track: Track, cache: Arc<LiveCache>, published: F) -> Self {
        Self {
            key,
            track,
            cache,
            published,
            group: 0,
            frame: 0,
        }
    }

    /// Returns whether this ended the group only because no more fits into it.
    pub fn publish(&mut self, payload: Bytes, flags: Flags) -> bool {
        let is_full = self.frame + 1 == MAX_FRAMES_PER_GROUP && !flags.ends_group();
        let flags = if is_full { Flags::END_OF_GROUP } else { flags };
        let position = Position {
            group: self.group,
            frame: self.frame,
            timestamp_us: now_us(),
            flags,
        };
        let frame = Frame::sign(&self.key, &self.track, position, payload);
        (self.published)(&frame);
        self.cache.push(frame);
        self.frame += 1;
        if flags.ends_group() {
            (self.group, self.frame) = (self.group + 1, 0);
        }
        is_full
    }
}

/// Publishes the signal in real time until `stop` turns true, then marks the end of the broadcast.
pub async fn generate(
    mut publisher: Publisher<impl FnMut(&Frame)>,
    signal: Signal,
    stop: watch::Receiver<bool>,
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
            publisher.publish(signal.payload(group, frame), flags);
            if flags.ends_broadcast() {
                return;
            }
        }
    }
}

/// What a source outside this program sends.
pub enum Input {
    Media(Media),
    /// It is gone. Another one may follow.
    Gone,
}

/// Publishes what arrives, each key frame at the start of a group, until `stop` turns true. While nothing arrives, empty
/// frames go out, so that viewers can tell a pause from a parent that failed.
pub async fn forward(
    mut publisher: Publisher<impl FnMut(&Frame)>,
    bitrate: u32,
    mut inputs: mpsc::Receiver<Input>,
    mut stop: watch::Receiver<bool>,
) {
    /// More often than this, a key frame does not start a group: nodes keep track of a certain number of groups.
    const MIN_GROUP: Duration = Duration::from_millis(500);
    /// Well below the time after which a node gives up a parent without new frames.
    const QUIET: Duration = Duration::from_millis(200);
    /// While there is no source, viewers can join this often.
    const PAUSE_GROUP: Duration = Duration::from_secs(1);
    /// A group with media is left open for longer than any key frame may take to come.
    const MEDIA_GROUP: Duration = Duration::from_secs(3);

    let mut begun = Instant::now();
    let mut group_len = PAUSE_GROUP;
    let mut rate = Rate::new(bitrate);
    loop {
        let input = tokio::select! {
            input = timeout(QUIET, inputs.recv()) => input.unwrap_or(None),
            _ = stop.wait_for(|stop| *stop) => {
                publisher.publish(Bytes::new(), Flags::END_OF_BROADCAST);
                return;
            }
        };
        let is_full = match input {
            Some(Input::Media(media)) => {
                let is_key = matches!(media, Media::Key(..));
                let is_due = group_len != MEDIA_GROUP || begun.elapsed() >= MIN_GROUP;
                // What a source held back can come all at once. Such a group in between does not put off the next one.
                let is_long = publisher.frame >= MAX_FRAMES_PER_GROUP / 2;
                if is_key && (is_due || is_long) && publisher.frame > 0 {
                    publisher.publish(Bytes::new(), Flags::END_OF_GROUP);
                }
                if is_key && is_due {
                    (begun, group_len) = (Instant::now(), MEDIA_GROUP);
                }
                // No viewer could begin with what is left of a group that was too long.
                let is_of_use = is_key || group_len == MEDIA_GROUP;
                let media = if is_of_use { media } else { Media::Nothing };
                let payload = media.encode();
                rate.count(payload.len());
                publisher.publish(payload, Flags::NONE)
            }
            Some(Input::Gone) => {
                publisher.publish(Bytes::new(), Flags::END_OF_GROUP);
                (begun, group_len) = (Instant::now(), PAUSE_GROUP);
                rate = Rate::new(bitrate);
                false
            }
            None if begun.elapsed() >= group_len => {
                publisher.publish(Bytes::new(), Flags::END_OF_GROUP);
                begun = Instant::now();
                false
            }
            None => publisher.publish(Bytes::new(), Flags::NONE),
        };
        if is_full {
            (begun, group_len) = (Instant::now(), PAUSE_GROUP);
        }
    }
}

/// Tells the publisher once if the source sends more than the link says.
struct Rate {
    bitrate: u32,
    since: Instant,
    bytes: u64,
    was_told: bool,
}

impl Rate {
    fn new(bitrate: u32) -> Self {
        Self {
            bitrate,
            since: Instant::now(),
            bytes: 0,
            was_told: false,
        }
    }

    fn count(&mut self, bytes: usize) {
        const SPAN: Duration = Duration::from_secs(10);
        const TOLERATED_PERCENT: u64 = 110;

        self.bytes += bytes as u64;
        let elapsed = self.since.elapsed();
        if elapsed < SPAN {
            return;
        }
        let bitrate = self.bytes * 8_000 / elapsed.as_millis() as u64;
        if !self.was_told && bitrate * 100 > u64::from(self.bitrate) * TOLERATED_PERCENT {
            self.was_told = true;
            warn!(
                "the stream has {} kbit/s, but the link says {}. Viewers that share it may fall behind. Lower the bitrate \
                 in OBS, or start again with --bitrate {bitrate}",
                bitrate / 1000,
                self.bitrate / 1000
            );
        }
        (self.since, self.bytes) = (Instant::now(), 0);
    }
}

#[cfg(test)]
mod tests {
    use galtcore::id::BroadcastId;
    use galtcore::media::{AvcConfig, Config, Video};
    use tokio::time::sleep;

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

    /// Publishes media, with pauses in between, and checks that each group begins with a key frame and is not too long.
    /// `K` stands for a key frame, `.` for any other. Returns how many frames of the source were published.
    async fn published(parts: &[(u64, &str)]) -> usize {
        let avc =
            Bytes::from_static(b"\x01\x64\0\x1f\xff\xe1\0\x04\x67\x64\0\x1f\x01\0\x02\x68\xee");
        let config = Config {
            video: AvcConfig::new(avc).expect("from an encoder"),
            audio: None,
        };
        let key = ChannelKey::from_bytes(&[1; 32]);
        let track = Track {
            channel: key.id(),
            broadcast: BroadcastId(7),
            track: 0,
        };
        let mut positions: Vec<Position> = Vec::new();
        let (mut count, mut has_key) = (0, false);
        let publisher = Publisher::new(key, track, Arc::default(), |frame| {
            positions.push(frame.position());
            has_key &= frame.position().frame > 0;
            let media = Media::decode(frame.payload()).expect("it was encoded");
            has_key |= matches!(media, Media::Key(..));
            assert!(has_key || media == Media::Nothing);
            count += usize::from(media != Media::Nothing);
        });
        let (inputs, received) = mpsc::channel(4_000);
        let (stop, stopped) = watch::channel(false);
        let source = async {
            for (pause_ms, frames) in parts {
                sleep(Duration::from_millis(*pause_ms)).await;
                for kind in frames.chars() {
                    let video = Video {
                        time_ms: 0,
                        delay_ms: 0,
                        data: Bytes::from_static(b"\0\0\0\x01\x65"),
                    };
                    let media = match kind {
                        'K' => Media::Key(config.clone(), video),
                        _ => Media::Video(video),
                    };
                    assert!(inputs.send(Input::Media(media)).await.is_ok());
                }
            }
            sleep(Duration::from_millis(50)).await;
            stop.send_replace(true);
        };
        tokio::join!(forward(publisher, 4_000_000, received, stopped), source);
        assert!(positions.iter().all(|at| at.frame < MAX_FRAMES_PER_GROUP));
        let ends = positions.iter().filter(|at| at.flags.ends_group()).count();
        assert_eq!(
            ends as u64,
            positions.last().map_or(0, |at| at.group) + 1,
            "one end for each group"
        );
        count
    }

    fn second(frames: usize) -> String {
        format!("K{}", ".".repeat(frames - 1))
    }

    #[tokio::test(start_paused = true)]
    async fn what_a_source_held_back_never_makes_a_group_too_long() {
        // All at once.
        assert_eq!(published(&[(0, &second(107).repeat(30))]).await, 30 * 107);
        // A group in between does not make the ones after it longer.
        let parts = [(0, second(520)), (400, second(160)), (200, second(900))];
        let parts = parts.each_ref().map(|(ms, frames)| (*ms, frames.as_str()));
        assert_eq!(published(&parts).await, 520 + 160 + 900);
    }

    #[tokio::test(start_paused = true)]
    async fn after_a_group_that_was_cut_off_the_next_begins_with_a_key_frame() {
        let most = MAX_FRAMES_PER_GROUP as usize;
        let parts = [(0, second(3_000)), (0, second(30))];
        let parts = parts.each_ref().map(|(ms, frames)| (*ms, frames.as_str()));
        assert_eq!(published(&parts).await, most + 30);
        // An empty frame in a pause can be the last that fits, too.
        let full = second(most - 1);
        let parts = [(0, full.as_str()), (250, "...K..")];
        assert_eq!(published(&parts).await, most - 1 + 3);
    }

    #[test]
    fn a_signal_viewers_would_refuse_is_an_error() {
        assert!(Signal::new(100_000_000, 2).is_err());
        assert!(Signal::new(4_000_000, 0).is_err());
    }
}
