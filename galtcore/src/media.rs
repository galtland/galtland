// SPDX-License-Identifier: AGPL-3.0-only

//! What the payload of a frame holds: one access unit of H.264 video or of AAC audio, or nothing.
//!
//! Decoders in phones take both as they are here, without a transcode. A group starts with a key frame, which carries
//! the configuration of both decoders, so a viewer can join or go on at any group.
//!
//! The signature on a frame only proves who sent it. So everything here is checked by whoever plays it.

use bytes::{BufMut, Bytes};
use thiserror::Error;

use crate::wire::Reader;

/// Longest configuration of the video decoder. Usual ones have about 50 bytes.
const MAX_AVC_CONFIG: usize = 1024;
const MAX_AAC_CONFIG: usize = 64;

/// One payload. Times count in milliseconds from the start of the broadcast, for audio and video alike.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Media {
    /// The source is silent or gone, or the group ends. It keeps the stream alive.
    Nothing,
    Key(Config, Video),
    Video(Video),
    Audio(Audio),
}

/// What the decoders need before the first access unit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    pub video: AvcConfig,
    pub audio: Option<AacConfig>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Video {
    /// When to decode it.
    pub time_ms: u32,
    /// How much later to show it. Only streams with B-frames need this.
    pub delay_ms: u16,
    /// NAL units, each after its length in four bytes.
    pub data: Bytes,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Audio {
    pub time_ms: u32,
    /// One raw AAC frame.
    pub data: Bytes,
}

/// An `AVCDecoderConfigurationRecord` (ISO/IEC 14496-15), as in MP4 and FLV files.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AvcConfig(Bytes);

/// An `AudioSpecificConfig` (ISO/IEC 14496-3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AacConfig(Bytes);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Error)]
pub enum InvalidMedia {
    #[error("malformed media")]
    Malformed,
    #[error("malformed H.264 configuration")]
    AvcConfig,
    #[error(
        "H.264 profile {0} is not one that phones decode. Use High, Main or Baseline, with 8 bits and 4:2:0 color"
    )]
    Profile(u8),
    #[error("malformed H.264 access unit")]
    AccessUnit,
    #[error("malformed AAC configuration")]
    AacConfig,
    #[error("AAC object type {0} is not supported. Use AAC-LC")]
    AacType(u8),
}

impl AvcConfig {
    pub fn new(record: Bytes) -> Result<Self, InvalidMedia> {
        const SPS: u8 = 7;
        const PPS: u8 = 8;
        const BASELINE: u8 = 66;
        const MAIN: u8 = 77;
        const HIGH: u8 = 100;

        if record.len() > MAX_AVC_CONFIG {
            return Err(InvalidMedia::AvcConfig);
        }
        let mut reader = Reader::new(&record);
        let mut read = || {
            let [version, _, _, _, lengths, count] = reader.array()?;
            // Each NAL unit comes after its length in four bytes.
            if (version, lengths & 0b11) != (1, 3) || count & 0b1_1111 == 0 {
                return None;
            }
            let mut profiles = Vec::new();
            for _ in 0..count & 0b1_1111 {
                let unit = reader.u16_prefixed()?;
                // This decides, whatever the record says.
                profiles.push(*unit.get(1)?);
                (unit[0] & 0b1_1111 == SPS).then_some(())?;
            }
            let count = reader.u8()?;
            for _ in 0..count {
                let unit = reader.u16_prefixed()?;
                (unit.first()? & 0b1_1111 == PPS).then_some(())?;
            }
            (count > 0).then_some(profiles)
        };
        let mut profiles = read().ok_or(InvalidMedia::AvcConfig)?.into_iter();
        match profiles.find(|profile| ![BASELINE, MAIN, HIGH].contains(profile)) {
            Some(profile) => Err(InvalidMedia::Profile(profile)),
            None => Ok(Self(record)),
        }
    }

    pub fn as_bytes(&self) -> &Bytes {
        &self.0
    }
}

impl AacConfig {
    pub fn new(config: Bytes) -> Result<Self, InvalidMedia> {
        const LOW_COMPLEXITY: u8 = 2;
        /// The codes above are reserved, or say that the rate follows.
        const RATES: u8 = 13;

        let &[first, second, ..] = &config[..] else {
            return Err(InvalidMedia::AacConfig);
        };
        let (kind, rate) = (first >> 3, (first & 0b111) << 1 | second >> 7);
        let channels = second >> 3 & 0b1111;
        if kind != LOW_COMPLEXITY {
            return Err(InvalidMedia::AacType(kind));
        }
        if config.len() > MAX_AAC_CONFIG || rate >= RATES || !(1..=7).contains(&channels) {
            return Err(InvalidMedia::AacConfig);
        }
        Ok(Self(config))
    }

    pub fn as_bytes(&self) -> &Bytes {
        &self.0
    }
}

/// Checks that these are whole NAL units with a picture. Returns whether decoding can start here.
pub fn starts_decoding(mut access_unit: &[u8]) -> Result<bool, InvalidMedia> {
    const SLICE: u8 = 1;
    const IDR_SLICE: u8 = 5;

    let (mut has_picture, mut is_start) = (false, false);
    while !access_unit.is_empty() {
        let unit = access_unit.split_first_chunk().and_then(|(len, rest)| {
            let len = u32::from_be_bytes(*len) as usize;
            rest.split_at_checked(len)
                .filter(|(unit, _)| !unit.is_empty())
        });
        let (unit, rest) = unit.ok_or(InvalidMedia::AccessUnit)?;
        let kind = unit[0] & 0b1_1111;
        has_picture |= kind == SLICE || kind == IDR_SLICE;
        is_start |= kind == IDR_SLICE;
        access_unit = rest;
    }
    has_picture
        .then_some(is_start)
        .ok_or(InvalidMedia::AccessUnit)
}

impl Media {
    const AUDIO: u8 = 3;
    const KEY: u8 = 1;
    const VIDEO: u8 = 2;

    pub fn encode(&self) -> Bytes {
        let mut out = Vec::new();
        let data = match self {
            Self::Nothing => return Bytes::new(),
            Self::Key(config, video) => {
                out.put_u8(Self::KEY);
                out.put_u32(video.time_ms);
                out.put_u16(video.delay_ms);
                let audio = config.audio.as_ref().map_or(&[][..], |audio| &audio.0);
                for config in [&config.video.0, audio] {
                    out.put_u16(config.len() as u16);
                    out.put_slice(config);
                }
                &video.data
            }
            Self::Video(video) => {
                out.put_u8(Self::VIDEO);
                out.put_u32(video.time_ms);
                out.put_u16(video.delay_ms);
                &video.data
            }
            Self::Audio(audio) => {
                out.put_u8(Self::AUDIO);
                out.put_u32(audio.time_ms);
                &audio.data
            }
        };
        out.put_slice(data);
        out.into()
    }

    /// Checks everything that can be checked without decoding. Copies nothing.
    pub fn decode(payload: &Bytes) -> Result<Self, InvalidMedia> {
        if payload.is_empty() {
            return Ok(Self::Nothing);
        }
        let mut reader = Reader::new(payload);
        let mut header = || Some((reader.u8()?, reader.u32()?));
        let (kind, time_ms) = header().ok_or(InvalidMedia::Malformed)?;
        if kind == Self::AUDIO {
            let data = payload.slice_ref(reader.rest());
            if data.is_empty() {
                return Err(InvalidMedia::Malformed);
            }
            return Ok(Self::Audio(Audio { time_ms, data }));
        }
        let delay_ms = reader.u16().ok_or(InvalidMedia::Malformed)?;
        let config = match kind {
            Self::VIDEO => None,
            Self::KEY => {
                let mut part = || reader.u16_prefixed().ok_or(InvalidMedia::Malformed);
                let video = AvcConfig::new(payload.slice_ref(part()?))?;
                let audio = Some(part()?).filter(|audio| !audio.is_empty());
                let audio = audio.map(|audio| AacConfig::new(payload.slice_ref(audio)));
                Some(Config {
                    video,
                    audio: audio.transpose()?,
                })
            }
            _ => return Err(InvalidMedia::Malformed),
        };
        let video = Video {
            time_ms,
            delay_ms,
            data: payload.slice_ref(reader.rest()),
        };
        let is_start = starts_decoding(&video.data)?;
        match config {
            None => Ok(Self::Video(video)),
            Some(config) if is_start => Ok(Self::Key(config, video)),
            Some(_) => Err(InvalidMedia::AccessUnit),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SPS: &[u8] = &[0x67, 100, 0, 31, 0xac];

    fn record(sps: &[u8]) -> Bytes {
        let head = [1, sps[1], 0, 31, 0xff, 0xe1, 0, sps.len() as u8];
        [&head, sps, &[1, 0, 2, 0x68, 0xee]].concat().into()
    }

    fn key() -> Media {
        let config = Config {
            video: AvcConfig::new(record(SPS)).expect("a valid record"),
            audio: Some(AacConfig::new(Bytes::from_static(&[0x11, 0x90])).expect("48 kHz stereo")),
        };
        let data = Bytes::from_static(&[0, 0, 0, 2, 0x06, 1, 0, 0, 0, 3, 0x65, 2, 3]);
        Media::Key(config, video(data))
    }

    fn video(data: Bytes) -> Video {
        Video {
            time_ms: u32::MAX,
            delay_ms: 66,
            data,
        }
    }

    #[test]
    fn media_round_trips_and_cut_media_is_refused() {
        let slice = Bytes::from_static(&[0, 0, 0, 3, 0x41, 2, 3]);
        let sound = Audio {
            time_ms: 7,
            data: Bytes::from_static(&[1]),
        };
        for media in [key(), Media::Video(video(slice)), Media::Audio(sound)] {
            let payload = media.encode();
            assert_eq!(Media::decode(&payload), Ok(media));
            for len in 1..payload.len() {
                // Where a NAL unit ends, it is the picture that is missing.
                assert!(Media::decode(&payload.slice(..len)).is_err(), "{len}");
            }
        }
        assert_eq!(Media::decode(&Media::Nothing.encode()), Ok(Media::Nothing));
    }

    /// Whatever a publisher signs, it is refused or decoded to what was sent, and never brings the viewer down.
    #[test]
    fn altered_media_never_panics() {
        let payload = key().encode();
        for at in 0..payload.len() {
            for value in 0..=u8::MAX {
                let mut altered = payload.to_vec();
                altered[at] = value;
                let altered = altered.into();
                if let Ok(media) = Media::decode(&altered) {
                    assert_eq!(media.encode(), altered, "byte {at} is {value}");
                }
            }
        }
    }

    #[test]
    fn what_phones_cannot_decode_is_refused() {
        const HIGH_444: u8 = 244;
        let sps = [0x67, HIGH_444, 0, 31, 0xac];
        assert_eq!(
            AvcConfig::new(record(&sps)),
            Err(InvalidMedia::Profile(HIGH_444))
        );
        // The record claims another profile than the stream has.
        let mut lie = record(&sps).to_vec();
        lie[1] = 100;
        assert_eq!(
            AvcConfig::new(lie.into()),
            Err(InvalidMedia::Profile(HIGH_444))
        );
        let long = [&record(SPS)[..], &[0; MAX_AVC_CONFIG]].concat();
        assert_eq!(AvcConfig::new(long.into()), Err(InvalidMedia::AvcConfig));
        // Main profile AAC, and one without a channel count.
        let aac = |config: [u8; 2]| AacConfig::new(Bytes::copy_from_slice(&config));
        assert_eq!(aac([0x09, 0x90]), Err(InvalidMedia::AacType(1)));
        assert_eq!(aac([0x11, 0x80]), Err(InvalidMedia::AacConfig));
        // A key frame has to be one.
        let Media::Key(config, _) = key() else {
            unreachable!("made above")
        };
        let slice = Bytes::from_static(&[0, 0, 0, 1, 0x41]);
        let fake = Media::Key(config, video(slice)).encode();
        assert_eq!(Media::decode(&fake), Err(InvalidMedia::AccessUnit));
    }
}
