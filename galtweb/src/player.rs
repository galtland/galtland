// SPDX-License-Identifier: AGPL-3.0-only

//! Turns verified frames into what `player.js` hands to the browser's decoders. No I/O and no clock.

use std::collections::VecDeque;

use bytes::Bytes;
use galtcore::frame::Position;
use galtcore::media::{Config, InvalidMedia, Media, Video};
use galtcore::playout::{Clock, Next, Playout, Take};

use crate::mp4::{self, AAC_FRAME, Description, Sample};

/// What to do next with the source buffers.
#[derive(Debug, PartialEq, Eq)]
pub enum Output {
    /// Begin anew, with a source buffer of each of these types.
    Begin(Vec<String>),
    /// For the source buffer with this index.
    Append(usize, Vec<u8>, Span),
    /// The broadcast is over.
    End,
}

/// The time that a fragment takes in the player, in milliseconds.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Span {
    pub end_ms: u32,
    /// Of the picture or sound in it that lasts longest.
    pub longest_ms: u32,
}

pub struct Player {
    playout: Playout,
    clock: Clock,
    config: Option<Config>,
    /// Video, and audio if there is any.
    lanes: Vec<Lane>,
    /// Whether nothing is missing since the last key frame.
    can_decode: bool,
    /// When each picture is shown, in the player's milliseconds, and when it was published.
    pictures: VecDeque<(u32, u64)>,
    outputs: VecDeque<Output>,
    has_ended: bool,
}

/// One track on its way into fragments.
struct Lane {
    scale: u32,
    fragments: u32,
    /// The last one stays until the next says how long it lasts.
    waiting: Vec<Unit>,
}

struct Unit {
    time: u64,
    delay: u32,
    is_key: bool,
    data: Bytes,
}

impl Default for Player {
    fn default() -> Self {
        /// Seconds of the best picture that a phone could take.
        const MAX_BYTES: usize = 16 * 1024 * 1024;

        Self {
            playout: Playout::new(MAX_BYTES),
            clock: Clock::default(),
            config: None,
            lanes: Vec::new(),
            can_decode: false,
            pictures: VecDeque::new(),
            outputs: VecDeque::new(),
            has_ended: false,
        }
    }
}

impl Player {
    pub fn push(&mut self, position: Position, payload: Bytes, now_us: u64) {
        self.playout.push(position, payload, now_us);
        if position.flags.ends_broadcast() {
            self.playout.close();
        }
    }

    /// Everything that can be played by now, in one fragment for each track.
    pub fn next_output(&mut self, now_us: u64) -> Result<Option<Output>, InvalidMedia> {
        if self.outputs.is_empty() && !self.has_ended {
            self.take(now_us)?;
        }
        Ok(self.outputs.pop_front())
    }

    /// When the picture that is shown at this time of the player was published.
    pub fn published_us(&self, shown_ms: u32) -> Option<u64> {
        let mut pictures = self.pictures.iter().rev();
        let picture = pictures.find(|(at_ms, _)| *at_ms <= shown_ms);
        picture.map(|(_, published_us)| *published_us)
    }

    fn take(&mut self, now_us: u64) -> Result<(), InvalidMedia> {
        let is_over = loop {
            match self.playout.take(now_us) {
                Take::Next(next) => self.add(next)?,
                Take::Wait(_) => break false,
                Take::Closed => break true,
            }
        };
        self.cut(is_over);
        if is_over {
            self.has_ended = true;
            self.outputs.push_back(Output::End);
        }
        Ok(())
    }

    fn add(&mut self, next: Next) -> Result<(), InvalidMedia> {
        let media = Media::decode(&next.payload)?;
        self.can_decode &= next.follows;
        if !next.follows {
            self.clock.skip();
        }
        if let Media::Key(config, _) = &media {
            self.can_decode = true;
            if self.config.as_ref() != Some(config) {
                self.begin(config)?;
            }
        }
        if !self.can_decode {
            return Ok(());
        }
        let is_key = matches!(media, Media::Key(..));
        match media {
            Media::Nothing => {}
            Media::Key(_, video) | Media::Video(video) => {
                self.add_video(video, is_key, next.position.timestamp_us);
            }
            Media::Audio(audio) => {
                let time_ms = self.clock.time(audio.time_ms);
                if let Some(lane) = self.lanes.get_mut(1) {
                    lane.add_audio(time_ms, audio.data);
                }
            }
        }
        Ok(())
    }

    fn begin(&mut self, config: &Config) -> Result<(), InvalidMedia> {
        self.cut(true);
        let video = mp4::video(&config.video).ok_or(InvalidMedia::AvcConfig)?;
        let tracks: Vec<Description> = [video]
            .into_iter()
            .chain(config.audio.as_ref().map(mp4::audio))
            .collect();
        let mimes = tracks.iter().map(|track| track.mime.clone());
        self.outputs.push_back(Output::Begin(mimes.collect()));
        self.lanes.clear();
        for (index, track) in tracks.into_iter().enumerate() {
            self.outputs
                .push_back(Output::Append(index, track.init, Span::default()));
            self.lanes.push(Lane {
                scale: track.scale,
                fragments: 0,
                waiting: Vec::new(),
            });
        }
        self.config = Some(config.clone());
        self.clock = Clock::default();
        self.pictures.clear();
        Ok(())
    }

    fn add_video(&mut self, video: Video, is_key: bool, published_us: u64) {
        /// More than a page ever keeps.
        const MAX_PICTURES: usize = 4_000;

        let time_ms = self.clock.time(video.time_ms);
        let lane = &mut self.lanes[0];
        // Two at the same time would leave one without a duration.
        let after = lane.waiting.last().map_or(0, |last| last.time + 1);
        lane.waiting.push(Unit {
            time: u64::from(time_ms).max(after),
            delay: video.delay_ms.into(),
            is_key,
            data: video.data,
        });
        if self.pictures.len() == MAX_PICTURES {
            self.pictures.pop_front();
        }
        let shown_ms = time_ms.saturating_add(video.delay_ms.into());
        self.pictures.push_back((shown_ms, published_us));
    }

    fn cut(&mut self, is_last: bool) {
        for (index, lane) in self.lanes.iter_mut().enumerate() {
            let fragment = lane.cut(is_last);
            self.outputs
                .extend(fragment.map(|(bytes, span)| Output::Append(index, bytes, span)));
        }
    }
}

impl Lane {
    /// The publisher counts in whole milliseconds, which would leave a hole or an overlap at nearly every frame. So
    /// audio goes on where it ended, unless that is too far off for the lips.
    fn add_audio(&mut self, time_ms: u32, data: Bytes) {
        const MAX_ERROR_MS: u64 = 45;

        let scale = u64::from(self.scale);
        let mut time = u64::from(time_ms) * scale / 1_000;
        if let Some(last) = self.waiting.last() {
            let next = last.time + u64::from(AAC_FRAME);
            let max_error = MAX_ERROR_MS * scale / 1_000;
            if time + max_error < next {
                // Too much sound for the time. Leave some out.
                return;
            }
            if time <= next + max_error {
                time = next;
            }
        }
        self.waiting.push(Unit {
            time,
            delay: 0,
            is_key: true,
            data,
        });
    }

    /// A fragment of what waits.
    fn cut(&mut self, is_last: bool) -> Option<(Vec<u8>, Span)> {
        /// Of the last picture. Nobody knows better.
        const LAST_MS: u32 = 33;

        let last = self.waiting.last()?.time;
        let last_duration = u64::from(LAST_MS * self.scale / 1_000);
        let count = self.waiting.len() - usize::from(!is_last);
        let ends = self.waiting.iter().skip(1).map(|unit| unit.time);
        let ends = ends.chain([last + last_duration]);
        let units = self.waiting.iter().zip(ends).take(count);
        let samples: Vec<Sample> = units
            .map(|(unit, end)| Sample {
                duration: (end - unit.time) as u32,
                delay: unit.delay,
                is_key: unit.is_key,
                data: &unit.data,
            })
            .collect();
        let longest = samples.iter().map(|sample| sample.duration).max()?;
        self.fragments += 1;
        let fragment = mp4::fragment(self.fragments, self.waiting[0].time, &samples);
        self.waiting.drain(..count);
        let end = self
            .waiting
            .first()
            .map_or(last + last_duration, |next| next.time);
        let ms = |ticks| (ticks * 1_000 / u64::from(self.scale)) as u32;
        let span = Span {
            end_ms: ms(end),
            longest_ms: ms(longest.into()),
        };
        Some((fragment, span))
    }
}

#[cfg(test)]
mod tests {
    use galtcore::frame::Flags;
    use galtcore::media::{AacConfig, Audio, AvcConfig};

    use super::*;

    /// Publishing time of the first frame.
    const NOW: u64 = 1_800_000_000_000_000;

    fn config() -> Config {
        let record = b"\x01\x42\xc0\x0d\xff\xe1\x00\x18\x67\x42\xc0\x0d\xd9\x01\x41\xfb\x01\x10\x00\x00\x03\x00\x10\x00\x00\x03\x03\xc0\xf1\x42\xa4\x80\x01\x00\x02\x68\x00";
        Config {
            video: AvcConfig::new(Bytes::from_static(record)).expect("from an encoder"),
            // 48 kHz, stereo.
            audio: Some(AacConfig::new(Bytes::from_static(&[0x11, 0x90])).expect("usual")),
        }
    }

    /// A second of 25 pictures and 47 pieces of sound, or only what `keep` lets through.
    fn push(player: &mut Player, group: u64, keep: impl Fn(u32) -> bool) {
        let begin_ms = group as u32 * 1_000;
        let slice = |kind| Bytes::copy_from_slice(&[0, 0, 0, 2, kind, 0]);
        let video = (0..25).map(|index| {
            let time_ms = begin_ms + index * 40;
            let video = Video {
                time_ms,
                delay_ms: 0,
                data: slice(if index == 0 { 0x65 } else { 0x41 }),
            };
            let media = if index == 0 {
                Media::Key(config(), video)
            } else {
                Media::Video(video)
            };
            (time_ms, media)
        });
        // The time is rounded to milliseconds, as over RTMP.
        let before = (group * 48_000).div_ceil(1_024);
        let audio = (before..).map(|index| (index * 1_024 / 48) as u32);
        let audio = audio.take_while(|time_ms| *time_ms < begin_ms + 1_000);
        let audio = audio.map(|time_ms| {
            let data = Bytes::from_static(b"sound");
            (time_ms, Media::Audio(Audio { time_ms, data }))
        });
        let mut frames: Vec<_> = video.chain(audio).collect();
        frames.sort_by_key(|(time_ms, media)| (*time_ms, !matches!(media, Media::Key(..))));
        let last = frames.len() as u32 - 1;
        for (index, (time_ms, media)) in (0..).zip(frames).filter(|(index, _)| keep(*index)) {
            let timestamp_us = NOW + u64::from(time_ms) * 1_000;
            let position = Position {
                group,
                frame: index,
                timestamp_us,
                flags: if index == last {
                    Flags::END_OF_GROUP
                } else {
                    Flags::NONE
                },
            };
            player.push(position, media.encode(), timestamp_us);
        }
    }

    /// Begin and end of each fragment that is there by now, in ticks, by track.
    fn spans(player: &mut Player, now_us: u64) -> [Vec<(u64, u64)>; 2] {
        let mut spans = [Vec::new(), Vec::new()];
        while let Some(output) = player.next_output(now_us).expect("it is playable") {
            let Output::Append(lane, bytes, _) = output else {
                continue;
            };
            let find = |kind: &[u8]| bytes.windows(4).position(|window| window == kind);
            let number = |at: usize, len| {
                let bytes = bytes[at..at + len].iter();
                bytes.fold(0, |number, byte| number << 8 | u64::from(*byte))
            };
            let (Some(time), Some(samples)) = (find(b"tfdt"), find(b"trun")) else {
                continue;
            };
            let begin = number(time + 8, 8);
            let count = number(samples + 8, 4) as usize;
            let durations = (0..count).map(|index| number(samples + 16 + 16 * index, 4));
            spans[lane].push((begin, begin + durations.sum::<u64>()));
        }
        spans
    }

    #[test]
    fn both_tracks_go_on_without_a_hole() {
        let mut player = Player::default();
        let mut all = [Vec::new(), Vec::new()];
        for group in 0..20 {
            // One is lost, and of another the second half.
            push(&mut player, group, |index| {
                group != 7 && (group != 12 || index < 40)
            });
            // The rest of a group may still come for a while, so ask late.
            let spans = spans(&mut player, NOW + group * 1_000_000 + 2_600_000);
            for (all, spans) in all.iter_mut().zip(spans) {
                all.extend(spans);
            }
        }
        // Every piece of sound lasts exactly as long as it plays, except where one was lost.
        let uneven = all[1]
            .iter()
            .filter(|(begin, end)| (end - begin) % 1_024 != 0);
        assert!(uneven.count() <= 2, "{:?}", all[1]);
        for (all, ticks) in all.iter().zip([1_000, 48_000]) {
            assert!(all.len() >= 18);
            // Sound may be off by less than two of its frames after a loss, which no lips show.
            for pair in all.windows(2) {
                assert_eq!(pair[0].1, pair[1].0, "{all:?}");
            }
            let (first, last) = (all[0].0, all[all.len() - 1].1);
            // A whole group that was lost takes no time. Half of one is short enough to wait for the next.
            let seconds = (last - first) as f64 / f64::from(ticks);
            assert!((18.9..19.1).contains(&seconds), "{seconds}");
        }
    }

    #[test]
    fn it_plays_nothing_before_a_key_frame() {
        let mut player = Player::default();
        push(&mut player, 0, |_| true);
        assert!(!spans(&mut player, NOW)[0].is_empty());
        // One is lost, and the next does not begin as it should.
        let video = Video {
            time_ms: 2_000,
            delay_ms: 0,
            data: Bytes::from_static(&[0, 0, 0, 2, 0x41, 0]),
        };
        let position = Position {
            group: 2,
            frame: 0,
            timestamp_us: NOW + 2_000_000,
            flags: Flags::END_OF_GROUP,
        };
        player.push(position, Media::Video(video).encode(), NOW + 2_000_000);
        assert_eq!(player.next_output(NOW + 9_000_000), Ok(None));
        push(&mut player, 3, |_| true);
        assert!(!spans(&mut player, NOW + 9_000_000)[0].is_empty());
    }

    #[test]
    fn it_says_how_long_a_slow_picture_lasts() {
        let mut player = Player::default();
        let mut spans = Vec::new();
        for group in 0..4 {
            let video = Video {
                time_ms: group * 2_500,
                delay_ms: 0,
                data: Bytes::from_static(&[0, 0, 0, 2, 0x65, 0]),
            };
            let position = Position {
                group: group.into(),
                frame: 0,
                timestamp_us: NOW + u64::from(group) * 2_500_000,
                flags: Flags::END_OF_GROUP,
            };
            let payload = Media::Key(config(), video).encode();
            player.push(position, payload, position.timestamp_us);
            while let Some(output) = player.next_output(position.timestamp_us).expect("it plays") {
                if let Output::Append(0, _, span) = output {
                    spans.push((span.end_ms, span.longest_ms));
                }
            }
        }
        // The first one is half a second into the player's time.
        let expected = [(0, 0), (3_000, 2_500), (5_500, 2_500), (8_000, 2_500)];
        assert_eq!(spans, expected);
    }

    #[test]
    fn it_knows_when_a_picture_was_published() {
        let mut player = Player::default();
        push(&mut player, 0, |_| true);
        spans(&mut player, NOW);
        // The first picture is half a second into the player's time.
        assert_eq!(player.published_us(499), None);
        assert_eq!(player.published_us(500), Some(NOW));
        assert_eq!(player.published_us(585), Some(NOW + 80_000));
    }
}
