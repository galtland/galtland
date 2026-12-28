// SPDX-License-Identifier: AGPL-3.0-only

//! Takes a stream from OBS or another encoder over RTMP, and refuses what viewers could not play.
//!
//! RTMP is neither signed nor encrypted, and whatever comes in is signed for the channel. So only this computer can
//! connect unless the user says otherwise, and always only with the stream key.

use std::io;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Buf, Bytes};
use galtcore::media::{
    AacConfig, Audio, AvcConfig, Config, InvalidMedia, Media, Video, starts_decoding,
};
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, OwnedMutexGuard, Semaphore, mpsc};
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep, timeout, timeout_at};
use tracing::{info, warn};

use crate::publish::Input;
use crate::rtmp::{Event, RtmpError, Session};

/// Longest time between two key frames. Viewers can join, and go on after a loss, only at one.
const MAX_KEY_INTERVAL_MS: u32 = 2_000;
/// Key frames 2 seconds apart are a little more at 29.97 frames per second.
const KEY_TOLERANCE_MS: u32 = 100;

/// Why a stream is not taken.
#[derive(Debug, Error)]
pub enum Refused {
    #[error(transparent)]
    Rtmp(#[from] RtmpError),
    #[error(
        "the stream key is wrong. Copy the one that galt shows into OBS, under Settings > Stream"
    )]
    Key,
    #[error("another program is streaming already. Stop that one first")]
    Busy,
    #[error(
        "the video is {0}, but only H.264 is supported. In OBS, choose an H.264 (x264) encoder"
    )]
    VideoCodec(String),
    #[error("the audio is {0}, but only AAC is supported. In OBS, choose an AAC audio encoder")]
    AudioCodec(String),
    #[error(transparent)]
    Media(#[from] InvalidMedia),
    #[error("audio or video without its configuration")]
    NoConfig,
    #[error("no video arrives")]
    NoVideo,
    #[error(
        "there is no key frame for over 2 seconds, and viewers can only join at one. In OBS, open Settings > Output, set \
         Output Mode to Advanced, and under Streaming set Keyframe Interval to 1 s. Or stay in Simple mode, tick \
         \"Enable Custom Encoder Settings (Advanced)\", and enter keyint=30 for 30 frames per second"
    )]
    KeyInterval,
    #[error("too many frames without a key frame")]
    TooManyFrames,
    #[error("the stream comes faster than real time. With ffmpeg, put -re before the input")]
    TooFast,
    #[error("this broadcast can carry no more: its clock ends after 49 days. Start a new one")]
    TooLong,
    #[error("the sender fell silent")]
    Silent,
    #[error("the connection broke: {0}")]
    Lost(#[from] io::Error),
}

/// Turns the tags of one source into media, on the clock of the broadcast.
#[derive(Default)]
pub struct Source {
    video: Option<AvcConfig>,
    audio: Option<AacConfig>,
    /// Whether the last key frame came with the present configuration of the audio.
    announced_audio: bool,
    /// What to add to the source's time, which begins anew after 49 days, and the broadcast's time of the first key frame.
    origin: Option<(u32, u64)>,
    /// The source's time of the last key frame, or of the first tag if there was none yet.
    key_ms: Option<u32>,
    frames: u32,
}

impl Source {
    /// Takes the body of a video tag. `now_ms` is the time of the broadcast.
    pub fn video(
        &mut self,
        time_ms: u32,
        mut tag: Bytes,
        now_ms: u64,
    ) -> Result<Option<Media>, Refused> {
        const AVC: u8 = 7;
        /// Not a picture, but a command to a player.
        const COMMAND: u8 = 5;

        let Ok(first) = tag.try_get_u8() else {
            return Ok(None);
        };
        if first & 0x80 != 0 {
            return Err(Refused::VideoCodec(four_letters(&tag)));
        }
        if first >> 4 == COMMAND {
            return Ok(None);
        }
        match first & 0b1111 {
            AVC => {}
            2 => return Err(Refused::VideoCodec("H.263".into())),
            4 | 5 => return Err(Refused::VideoCodec("VP6".into())),
            12 => return Err(Refused::VideoCodec("HEVC".into())),
            other => return Err(Refused::VideoCodec(format!("of unknown kind {other}"))),
        }
        if tag.len() < 4 {
            return Err(InvalidMedia::Malformed.into());
        }
        let kind = tag.get_u8();
        let delay_ms = tag.get_int(3);
        match kind {
            0 => {
                self.video = Some(AvcConfig::new(tag)?);
                return Ok(None);
            }
            1 => {}
            _ => return Ok(None),
        }
        let config = self.video.clone().ok_or(Refused::NoConfig)?;
        let is_key = starts_decoding(&tag)?;
        if is_key {
            (self.key_ms, self.frames) = (Some(time_ms), 0);
            self.origin
                .get_or_insert(((now_ms as u32).wrapping_sub(time_ms), now_ms));
            self.announced_audio = self.audio.is_some();
        }
        self.check_key_interval(time_ms, Refused::KeyInterval)?;
        let Some(time_ms) = self.time(time_ms, now_ms)? else {
            return Ok(None);
        };
        let video = Video {
            time_ms,
            delay_ms: u16::try_from(delay_ms).map_err(|_| InvalidMedia::Malformed)?,
            data: tag,
        };
        let config = Config {
            video: config,
            audio: self.audio.clone(),
        };
        Ok(Some(if is_key {
            Media::Key(config, video)
        } else {
            Media::Video(video)
        }))
    }

    /// The same for the body of an audio tag.
    pub fn audio(
        &mut self,
        time_ms: u32,
        mut tag: Bytes,
        now_ms: u64,
    ) -> Result<Option<Media>, Refused> {
        let Ok(first) = tag.try_get_u8() else {
            return Ok(None);
        };
        match first >> 4 {
            10 => {}
            2 | 14 => return Err(Refused::AudioCodec("MP3".into())),
            9 => return Err(Refused::AudioCodec(four_letters(&tag))),
            11 => return Err(Refused::AudioCodec("Speex".into())),
            other => return Err(Refused::AudioCodec(format!("of unknown kind {other}"))),
        }
        let kind = tag.try_get_u8().map_err(|_| InvalidMedia::Malformed)?;
        if kind == 0 {
            let config = AacConfig::new(tag)?;
            if self.audio.as_ref() != Some(&config) {
                self.announced_audio = false;
                self.audio = Some(config);
            }
            return Ok(None);
        }
        if self.audio.is_none() {
            return Err(Refused::NoConfig);
        }
        let without = if self.video.is_some() {
            Refused::KeyInterval
        } else {
            Refused::NoVideo
        };
        self.check_key_interval(time_ms, without)?;
        if tag.is_empty() || !self.announced_audio {
            return Ok(None);
        }
        let time_ms = self.time(time_ms, now_ms)?;
        Ok(time_ms.map(|time_ms| Media::Audio(Audio { time_ms, data: tag })))
    }

    fn check_key_interval(&mut self, time_ms: u32, refused: Refused) -> Result<(), Refused> {
        /// A little less than fits in a group.
        const MAX_FRAMES: u32 = 1000;

        self.frames += 1;
        if self.frames > MAX_FRAMES {
            return Err(Refused::TooManyFrames);
        }
        let key_ms = *self.key_ms.get_or_insert(time_ms);
        let elapsed_ms = time_ms.wrapping_sub(key_ms).cast_signed();
        if elapsed_ms > (MAX_KEY_INTERVAL_MS + KEY_TOLERANCE_MS).cast_signed() {
            return Err(refused);
        }
        Ok(())
    }

    /// The broadcast's time for a time of the source. `None` for what comes before the first key frame.
    fn time(&self, time_ms: u32, now_ms: u64) -> Result<Option<u32>, Refused> {
        const MAX_AHEAD_MS: i32 = 5_000;

        let Some((offset_ms, first_ms)) = self.origin else {
            return Ok(None);
        };
        // Compared with now, not with the first key frame, which can be longer ago than the difference can say.
        let time_ms = time_ms.wrapping_add(offset_ms);
        let ahead_ms = time_ms.wrapping_sub(now_ms as u32).cast_signed();
        if ahead_ms > MAX_AHEAD_MS {
            return Err(Refused::TooFast);
        }
        let time_ms = now_ms.checked_add_signed(ahead_ms.into());
        let time_ms = time_ms.filter(|time_ms| *time_ms >= first_ms);
        let time_ms = time_ms.map(u32::try_from).transpose();
        time_ms.map_err(|_| Refused::TooLong)
    }
}

/// How newer versions of RTMP name a codec.
fn four_letters(tag: &[u8]) -> String {
    let name = &tag[..tag.len().min(4)];
    match name {
        b"hvc1" => "HEVC".into(),
        b"av01" => "AV1".into(),
        b"vp09" => "VP9".into(),
        name => name.escape_ascii().to_string(),
    }
}

/// Takes one source at a time from `listener`, for as long as it is polled.
pub async fn listen(listener: TcpListener, key: String, inputs: mpsc::Sender<Input>) {
    /// Connections that may be there at once. One of them can publish.
    const MAX_CONNECTIONS: usize = 8;

    let gate = Gate {
        key: blake3::hash(key.as_bytes()),
        started: Instant::now(),
        slot: Arc::default(),
        inputs,
    };
    let connections = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    let mut tasks = JoinSet::new();
    loop {
        let stream = tokio::select! {
            stream = listener.accept() => stream,
            Some(_) = tasks.join_next() => continue,
        };
        let Ok((stream, _)) = stream else {
            // Out of files, most likely.
            sleep(Duration::from_millis(100)).await;
            continue;
        };
        if let Ok(permit) = connections.clone().try_acquire_owned() {
            let gate = gate.clone();
            tasks.spawn(async move {
                if let Err(why) = gate.receive(stream).await {
                    warn!("not taking this stream: {why}");
                }
                drop(permit);
            });
        }
    }
}

#[derive(Clone)]
struct Gate {
    key: blake3::Hash,
    started: Instant,
    /// Held by the one that publishes.
    slot: Arc<Mutex<()>>,
    inputs: mpsc::Sender<Input>,
}

impl Gate {
    /// Runs until the sender leaves or is refused.
    async fn receive(self, mut stream: TcpStream) -> Result<(), Refused> {
        /// How long a stranger may take to show the key.
        const SETUP: Duration = Duration::from_secs(5);
        const SILENT: Duration = Duration::from_secs(10);

        let _ = stream.set_nodelay(true);
        let setup = Instant::now() + SETUP;
        let mut session = Session::default();
        let mut source: Option<(Source, OwnedMutexGuard<()>)> = None;
        let mut buffer = vec![0; 64 * 1024];
        let ended = loop {
            let deadline = if source.is_some() {
                Instant::now() + SILENT
            } else {
                setup
            };
            let len = match timeout_at(deadline, stream.read(&mut buffer)).await {
                Err(_) => break Err(Refused::Silent),
                Ok(Err(error)) => break Err(error.into()),
                Ok(Ok(0)) => break Ok(()),
                Ok(Ok(len)) => len,
            };
            session.receive(&buffer[..len]);
            let went_on = self.handle(&mut session, &mut source).await;
            // Also the reason for a refusal.
            let output = session.take_output();
            let sent = timeout(SETUP, stream.write_all(&output)).await;
            match went_on {
                Ok(true) if matches!(sent, Ok(Ok(()))) => {}
                Ok(_) => break Ok(()),
                Err(why) => break Err(why),
            }
        };
        if source.is_some() {
            let _ = self.inputs.send(Input::Gone).await;
            if ended.is_ok() {
                info!(
                    "the source stopped. The link stays valid: viewers go on when it starts again"
                );
            }
        }
        ended
    }

    /// Returns whether there is more to come.
    async fn handle(
        &self,
        session: &mut Session,
        source: &mut Option<(Source, OwnedMutexGuard<()>)>,
    ) -> Result<bool, Refused> {
        while let Some(event) = session.next_event()? {
            let now_ms = self.started.elapsed().as_millis() as u64;
            let media = match (event, &mut *source) {
                (Event::Publish(key), _) => {
                    let refused = if blake3::hash(key.as_bytes()) != self.key {
                        Refused::Key
                    } else if let Ok(slot) = self.slot.clone().try_lock_owned() {
                        *source = Some((Source::default(), slot));
                        session.accept();
                        info!("a source is connected");
                        continue;
                    } else {
                        Refused::Busy
                    };
                    session.refuse(&refused.to_string());
                    return Err(refused);
                }
                (Event::Video { time_ms, data }, Some((source, _))) => {
                    source.video(time_ms, data, now_ms)?
                }
                (Event::Audio { time_ms, data }, Some((source, _))) => {
                    source.audio(time_ms, data, now_ms)?
                }
                (Event::Stop, _) => return Ok(false),
                _ => None,
            };
            if let Some(media) = media
                && self.inputs.send(Input::Media(media)).await.is_err()
            {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const AVC_CONFIG: &[u8] = &[
        0x17, 0, 0, 0, 0, 1, 100, 0, 31, 0xff, 0xe1, 0, 4, 0x67, 100, 0, 31, 1, 0, 2, 0x68, 0xee,
    ];
    const KEY: &[u8] = &[0x17, 1, 0, 0, 66, 0, 0, 0, 1, 0x65];
    const SLICE: &[u8] = &[0x27, 1, 0, 0, 0, 0, 0, 0, 1, 0x41];
    const AAC_CONFIG: &[u8] = &[0xaf, 0, 0x11, 0x90];
    const SOUND: &[u8] = &[0xaf, 1, 1, 2];

    /// Feeds tags with their times. The broadcast runs as fast as the source, 10 s ahead of it.
    fn feed(source: &mut Source, tags: &[(u32, &'static [u8])]) -> Result<Vec<Media>, Refused> {
        let mut out = Vec::new();
        for (time_ms, tag) in tags {
            let (tag, now_ms) = (Bytes::from_static(tag), time_ms.wrapping_add(10_000).into());
            let is_audio = tag[0] >> 4 == 10 || tag[0] >> 4 == 2 && tag.len() == 1;
            out.extend(if is_audio {
                source.audio(*time_ms, tag, now_ms)?
            } else {
                source.video(*time_ms, tag, now_ms)?
            });
        }
        Ok(out)
    }

    #[test]
    fn a_stream_begins_with_a_key_frame_and_keeps_audio_and_video_together() {
        let start = u32::MAX - 10;
        let tags = [
            (start, AVC_CONFIG),
            (start, AAC_CONFIG),
            (start, SOUND),
            (start, SLICE),
            (start.wrapping_add(5), KEY),
            (start.wrapping_add(3), SOUND),
            (start.wrapping_add(25), SOUND),
            (start.wrapping_add(38), SLICE),
        ];
        let media = feed(&mut Source::default(), &tags).expect("a good stream");
        let [
            Media::Key(config, key),
            Media::Audio(sound),
            Media::Video(video),
        ] = &media[..]
        else {
            panic!("{media:?}")
        };
        assert!(config.audio.is_some());
        assert_eq!(key.delay_ms, 66);
        let begin_ms = start.wrapping_add(5).wrapping_add(10_000);
        assert_eq!(key.time_ms, begin_ms);
        assert_eq!(
            (sound.time_ms, video.time_ms),
            (begin_ms + 20, begin_ms + 33)
        );
    }

    #[test]
    fn what_viewers_could_not_play_is_refused_by_name() {
        let refused = |tags: &[(u32, &'static [u8])]| {
            let result = feed(&mut Source::default(), tags);
            result.expect_err("it is refused").to_string()
        };
        assert!(refused(&[(0, b"\x1c\0\0\0\0")]).contains("HEVC"));
        assert!(refused(&[(0, b"\x90av01")]).contains("AV1"));
        assert!(refused(&[(0, b"\x2f")]).contains("MP3"));
        let mut source = Source::default();
        let opus = source.audio(0, Bytes::from_static(b"\x90Opus"), 0);
        assert!(opus.expect_err("not AAC").to_string().contains("Opus"));
        assert!(matches!(
            feed(&mut Source::default(), &[(0, KEY)]),
            Err(Refused::NoConfig)
        ));
        assert!(refused(&[(0, AAC_CONFIG), (0, SOUND), (2200, SOUND)]).contains("no video"));
    }

    #[test]
    fn key_frames_have_to_come_every_two_seconds() {
        let begin = [(0, AVC_CONFIG), (0, KEY)];
        let mut source = Source::default();
        feed(&mut source, &begin).expect("a good start");
        feed(&mut source, &[(2002, KEY), (4100, SLICE)]).expect("2 seconds are fine");
        let late = feed(&mut source, &[(4103, SLICE)]).expect_err("too late");
        assert!(late.to_string().contains("Keyframe Interval"), "{late}");
        // Also if no picture comes at all, or the clock of the sender stands still.
        let mut source = Source::default();
        feed(&mut source, &begin).expect("a good start");
        feed(&mut source, &[(0, AAC_CONFIG)]).expect("a good start");
        assert!(feed(&mut source, &[(2200, SOUND)]).is_err());
        let still = [(0, SLICE); 1001];
        let mut source = Source::default();
        feed(&mut source, &begin).expect("a good start");
        assert!(matches!(
            feed(&mut source, &still),
            Err(Refused::TooManyFrames)
        ));
    }

    #[test]
    fn a_source_may_stay_for_weeks() {
        const DAY_MS: u32 = 24 * 3_600 * 1_000;

        let mut source = Source::default();
        let begin = [(0, AVC_CONFIG), (0, AAC_CONFIG), (0, KEY)];
        feed(&mut source, &begin).expect("a good start");
        for time_ms in (1..=49).map(|day| day * DAY_MS) {
            // Sound can come after a picture that belongs a little later.
            let media = feed(&mut source, &[(time_ms, KEY), (time_ms - 10, SOUND)]);
            let media = media.expect("a good stream");
            let [Media::Key(_, video), Media::Audio(sound)] = &media[..] else {
                panic!("{media:?}")
            };
            let shown_ms = time_ms + 10_000;
            assert_eq!((video.time_ms, sound.time_ms), (shown_ms, shown_ms - 10));
        }
        let day_50_ms = 50 * u64::from(DAY_MS);
        let key = source.video(
            day_50_ms as u32,
            Bytes::from_static(KEY),
            day_50_ms + 10_000,
        );
        assert!(matches!(key, Err(Refused::TooLong)));
    }

    #[test]
    fn a_source_cannot_run_ahead() {
        let mut source = Source::default();
        feed(&mut source, &[(0, AVC_CONFIG), (0, KEY)]).expect("a good start");
        let early = source.video(1000, Bytes::from_static(SLICE), 10_000);
        assert!(early.is_ok());
        for time_ms in [2000, 4000] {
            let key = source.video(time_ms, Bytes::from_static(KEY), 10_000);
            assert!(key.is_ok());
        }
        let ahead = source.video(5001, Bytes::from_static(KEY), 10_000);
        assert!(matches!(ahead, Err(Refused::TooFast)));
    }
}
