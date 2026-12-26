// SPDX-License-Identifier: AGPL-3.0-only

//! Puts access units into fragmented MP4 (ISO/IEC 14496-12), which is what browsers take. Encodes nothing.

use bytes::BufMut;
use galtcore::media::{AacConfig, AvcConfig};

/// Ticks of a second of video. The publisher counts in milliseconds.
const VIDEO_SCALE: u32 = 1_000;
/// Samples in one AAC frame.
pub const AAC_FRAME: u32 = 1_024;

/// What a decoder has to know of a track.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Description {
    /// For `MediaSource.isTypeSupported()`.
    pub mime: String,
    /// The first bytes for the source buffer.
    pub init: Vec<u8>,
    /// Ticks of a second.
    pub scale: u32,
}

/// One access unit.
pub struct Sample<'a> {
    pub duration: u32,
    /// How much later than decoded it is shown.
    pub delay: u32,
    pub is_key: bool,
    pub data: &'a [u8],
}

/// Returns `None` if there is no sense in its picture size.
pub fn video(config: &AvcConfig) -> Option<Description> {
    let record = config.as_bytes();
    // `AvcConfig` made sure that there is one.
    let len = usize::from(u16::from_be_bytes([record[6], record[7]]));
    let sps = &record[8..8 + len];
    let (width, height) = picture_size(sps)?;
    let [_, profile, compatibility, level, ..] = *sps else {
        return None;
    };
    let mut entry = Vec::new();
    entry.put_bytes(0, 6);
    entry.put_u16(1);
    entry.put_bytes(0, 16);
    entry.put_u16(width);
    entry.put_u16(height);
    // 72 dots per inch, as every file says.
    entry.put_u32(0x0048_0000);
    entry.put_u32(0x0048_0000);
    entry.put_u32(0);
    // One frame per sample, no name, 24 bits of color, no color table.
    entry.put_u16(1);
    entry.put_bytes(0, 32);
    entry.put_u16(24);
    entry.put_u16(0xffff);
    put_box(&mut entry, b"avcC", |out| out.put_slice(record));
    let track = Track {
        handler: b"vide",
        header: (b"vmhd", 1, &[0; 8]),
        scale: VIDEO_SCALE,
        size: (width, height),
        volume: 0,
        kind: b"avc1",
        entry,
    };
    Some(Description {
        mime: format!("video/mp4; codecs=\"avc1.{profile:02x}{compatibility:02x}{level:02x}\""),
        init: track.init(),
        scale: VIDEO_SCALE,
    })
}

pub fn audio(config: &AacConfig) -> Description {
    const RATES: [u32; 13] = [
        96_000, 88_200, 64_000, 48_000, 44_100, 32_000, 24_000, 22_050, 16_000, 12_000, 11_025,
        8_000, 7_350,
    ];

    let config = config.as_bytes();
    // `AacConfig` made sure of the bounds.
    let rate = RATES[usize::from((config[0] & 0b111) << 1 | config[1] >> 7)];
    let channels = u16::from(config[1] >> 3 & 0b1111);
    let mut entry = Vec::new();
    entry.put_bytes(0, 6);
    entry.put_u16(1);
    entry.put_bytes(0, 8);
    entry.put_u16(channels);
    entry.put_u16(16);
    entry.put_bytes(0, 4);
    // The whole part of a 16.16 number. Higher rates do not fit, and the configuration has them as well.
    entry.put_u16(u16::try_from(rate).unwrap_or(0));
    entry.put_u16(0);
    put_box(&mut entry, b"esds", |out| {
        let len = config.len() as u8;
        out.put_u32(0);
        // The stream, its decoder (MPEG-4 audio), the configuration, and that nothing is unusual.
        out.put_slice(&[3, 23 + len, 0, 0, 0, 4, 15 + len, 0x40, 0x15]);
        out.put_bytes(0, 11);
        out.put_slice(&[5, len]);
        out.put_slice(config);
        out.put_slice(&[6, 1, 2]);
    });
    let track = Track {
        handler: b"soun",
        header: (b"smhd", 0, &[0; 4]),
        scale: rate,
        size: (0, 0),
        volume: 0x0100,
        kind: b"mp4a",
        entry,
    };
    Description {
        mime: "audio/mp4; codecs=\"mp4a.40.2\"".into(),
        init: track.init(),
        scale: rate,
    }
}

/// A fragment of samples that follow each other. `time` is that of the first, in ticks.
pub fn fragment(number: u32, time: u64, samples: &[Sample]) -> Vec<u8> {
    /// The offset of the data, and duration, size, flags and delay of each sample.
    const FIELDS: u32 = 0x00_0f01;
    const DEPENDS_ON_NONE: u32 = 0x0200_0000;
    const IS_NOT_KEY: u32 = 0x0101_0000;
    /// Times count from the start of the track, and data from the start of the `moof`.
    const BASE_IS_MOOF: u32 = 0x02_0000;

    let len: usize = samples.iter().map(|sample| sample.data.len()).sum();
    let mut out = Vec::with_capacity(len + 128 + 16 * samples.len());
    let mut offset_at = 0;
    put_box(&mut out, b"moof", |out| {
        put_box(out, b"mfhd", |out| {
            out.put_u32(0);
            out.put_u32(number);
        });
        put_box(out, b"traf", |out| {
            put_box(out, b"tfhd", |out| {
                out.put_u32(BASE_IS_MOOF);
                out.put_u32(1);
            });
            put_box(out, b"tfdt", |out| {
                out.put_u32(1 << 24);
                out.put_u64(time);
            });
            put_box(out, b"trun", |out| {
                out.put_u32(FIELDS);
                out.put_u32(samples.len() as u32);
                offset_at = out.len();
                out.put_u32(0);
                for sample in samples {
                    out.put_u32(sample.duration);
                    out.put_u32(sample.data.len() as u32);
                    out.put_u32(if sample.is_key {
                        DEPENDS_ON_NONE
                    } else {
                        IS_NOT_KEY
                    });
                    out.put_u32(sample.delay);
                }
            });
        });
    });
    // After the header of the `mdat`.
    let offset = out.len() as u32 + 8;
    out[offset_at..offset_at + 4].copy_from_slice(&offset.to_be_bytes());
    put_box(&mut out, b"mdat", |out| {
        for sample in samples {
            out.put_slice(sample.data);
        }
    });
    out
}

/// The only track of its file.
struct Track<'a> {
    handler: &'a [u8; 4],
    /// Kind, flags and content of the box that only this kind of track has.
    header: (&'a [u8; 4], u32, &'a [u8]),
    scale: u32,
    size: (u16, u16),
    volume: u16,
    kind: &'a [u8; 4],
    entry: Vec<u8>,
}

impl Track<'_> {
    fn init(&self) -> Vec<u8> {
        let mut out = Vec::new();
        put_box(&mut out, b"ftyp", |out| {
            out.put_slice(b"iso5\0\0\0\0iso5iso6mp41");
        });
        put_box(&mut out, b"moov", |out| {
            put_box(out, b"mvhd", |out| {
                out.put_bytes(0, 12);
                out.put_u32(1_000);
                out.put_u32(0);
                // Normal speed and volume.
                out.put_u32(0x0001_0000);
                out.put_u16(0x0100);
                out.put_bytes(0, 10);
                put_matrix(out);
                out.put_bytes(0, 24);
                out.put_u32(2);
            });
            put_box(out, b"trak", |out| self.put_track(out));
            put_box(out, b"mvex", |out| {
                put_box(out, b"trex", |out| {
                    for field in [0, 1, 1, 0, 0, 0] {
                        out.put_u32(field);
                    }
                });
            });
        });
        out
    }

    fn put_track(&self, out: &mut Vec<u8>) {
        put_box(out, b"tkhd", |out| {
            // Enabled, and part of the movie.
            out.put_u32(3);
            out.put_bytes(0, 8);
            out.put_u32(1);
            out.put_bytes(0, 20);
            out.put_u16(self.volume);
            out.put_u16(0);
            put_matrix(out);
            for side in [self.size.0, self.size.1] {
                out.put_u32(u32::from(side) << 16);
            }
        });
        put_box(out, b"mdia", |out| {
            put_box(out, b"mdhd", |out| {
                out.put_bytes(0, 12);
                out.put_u32(self.scale);
                out.put_u32(0);
                // No language.
                out.put_u16(0x55c4);
                out.put_u16(0);
            });
            put_box(out, b"hdlr", |out| {
                out.put_bytes(0, 8);
                out.put_slice(self.handler);
                out.put_bytes(0, 13);
            });
            put_box(out, b"minf", |out| {
                let (kind, flags, content) = self.header;
                put_box(out, kind, |out| {
                    out.put_u32(flags);
                    out.put_slice(content);
                });
                put_box(out, b"dinf", |out| {
                    put_box(out, b"dref", |out| {
                        out.put_u32(0);
                        out.put_u32(1);
                        // The data is in this file.
                        put_box(out, b"url ", |out| out.put_u32(1));
                    });
                });
                put_box(out, b"stbl", |out| {
                    put_box(out, b"stsd", |out| {
                        out.put_u32(0);
                        out.put_u32(1);
                        put_box(out, self.kind, |out| out.put_slice(&self.entry));
                    });
                    // All samples are in fragments.
                    put_box(out, b"stts", |out| out.put_bytes(0, 8));
                    put_box(out, b"stsc", |out| out.put_bytes(0, 8));
                    put_box(out, b"stsz", |out| out.put_bytes(0, 12));
                    put_box(out, b"stco", |out| out.put_bytes(0, 8));
                });
            });
        });
    }
}

fn put_box(out: &mut Vec<u8>, kind: &[u8; 4], put: impl FnOnce(&mut Vec<u8>)) {
    let start = out.len();
    out.put_u32(0);
    out.put_slice(kind);
    put(out);
    let len = (out.len() - start) as u32;
    out[start..start + 4].copy_from_slice(&len.to_be_bytes());
}

/// Neither turned nor scaled.
fn put_matrix(out: &mut Vec<u8>) {
    for field in [0x0001_0000, 0, 0, 0, 0x0001_0000, 0, 0, 0, 0x4000_0000] {
        out.put_u32(field);
    }
}

/// Width and height from a sequence parameter set (ITU-T H.264, 7.3.2.1.1) of a profile that [`AvcConfig`] lets through.
fn picture_size(sps: &[u8]) -> Option<(u16, u16)> {
    const HIGH: u8 = 100;
    /// As for `mpv`: four times 4K. A small stream can claim to be a huge picture.
    const MAX_PIXELS: u32 = 33_177_600;

    let mut bits = Bits::new(sps.get(1..)?);
    let profile = bits.take(8)? as u8;
    bits.take(16)?;
    bits.number()?;
    if profile == HIGH {
        // 4:2:0 with 8 bits, which is all that phones decode.
        if (bits.number()?, bits.number()?, bits.number()?) != (1, 0, 0) {
            return None;
        }
        bits.take(1)?;
        if bits.take(1)? == 1 {
            for list in 0..8 {
                if bits.take(1)? == 1 {
                    bits.skip_scaling_list(if list < 6 { 16 } else { 64 })?;
                }
            }
        }
    }
    bits.number()?;
    match bits.number()? {
        0 => {
            bits.number()?;
        }
        1 => {
            bits.take(1)?;
            bits.number()?;
            bits.number()?;
            for _ in 0..bits.number().filter(|count| *count < 256)? {
                bits.number()?;
            }
        }
        2 => {}
        _ => return None,
    }
    bits.number()?;
    bits.take(1)?;
    let width = bits.number()?.checked_add(1)?.checked_mul(16)?;
    let lines = bits.number()?.checked_add(1)?.checked_mul(16)?;
    // Without this bit it counts pairs of lines.
    let factor = 2 - bits.take(1)?;
    let height = lines.checked_mul(factor)?;
    if factor == 2 {
        bits.take(1)?;
    }
    bits.take(1)?;
    let (mut across, mut down) = (0u32, 0u32);
    if bits.take(1)? == 1 {
        across = bits.number()?.checked_add(bits.number()?)?.checked_mul(2)?;
        down = bits.number()?.checked_add(bits.number()?)?;
        down = down.checked_mul(2 * factor)?;
    }
    let (width, height) = (width.checked_sub(across)?, height.checked_sub(down)?);
    let pixels = width.checked_mul(height)?;
    (1..=MAX_PIXELS).contains(&pixels).then_some(())?;
    Some((width.try_into().ok()?, height.try_into().ok()?))
}

/// Reads a NAL unit bit by bit, without the bytes that only keep it from looking like a start code.
struct Bits {
    bytes: Vec<u8>,
    at: usize,
}

impl Bits {
    fn new(unit: &[u8]) -> Self {
        let mut bytes = Vec::with_capacity(unit.len());
        let mut zeros = 0;
        for byte in unit {
            if zeros >= 2 && *byte == 3 {
                zeros = 0;
                continue;
            }
            zeros = if *byte == 0 { zeros + 1 } else { 0 };
            bytes.push(*byte);
        }
        Self { bytes, at: 0 }
    }

    /// Up to 32 bits.
    fn take(&mut self, count: usize) -> Option<u32> {
        let mut value = 0;
        for _ in 0..count {
            let byte = self.bytes.get(self.at / 8)?;
            value = value << 1 | u32::from(byte >> (7 - self.at % 8) & 1);
            self.at += 1;
        }
        Some(value)
    }

    /// An Exp-Golomb code.
    fn number(&mut self) -> Option<u32> {
        let mut zeros = 0;
        while self.take(1)? == 0 {
            zeros += 1;
        }
        // More would not fit, and nothing here is that large.
        (zeros < 32).then_some(())?;
        Some(((1u64 << zeros) - 1) as u32 + self.take(zeros)?)
    }

    fn skip_scaling_list(&mut self, len: usize) -> Option<()> {
        let (mut last, mut next) = (8i64, 8i64);
        for _ in 0..len {
            if next != 0 {
                let code = i64::from(self.number()?);
                let delta = if code % 2 == 0 {
                    -code / 2
                } else {
                    code / 2 + 1
                };
                next = (last + delta).rem_euclid(256);
            }
            last = if next == 0 { last } else { next };
        }
        Some(())
    }
}

#[cfg(test)]
mod tests {
    use data_encoding::HEXLOWER;

    use super::*;

    #[test]
    fn the_picture_size_comes_from_what_encoders_write() {
        // From x264: 1280x720 High, 1920x1080 High with cropping, 320x240 Baseline, 640x480 Main with interlacing.
        let sets = [
            (
                "6764001facd9405005bb0110000003001000000303c0f1831960",
                (1280, 720),
            ),
            (
                "67640028acd940780227e5c044000003000400000300f03c60c658",
                (1920, 1080),
            ),
            (
                "6742c00dd90141fb0110000003001000000303c0f142a480",
                (320, 240),
            ),
            (
                "674d401eeca0503db0110000030001000003003c1f142996",
                (640, 480),
            ),
        ];
        for (set, size) in sets {
            let set = HEXLOWER.decode(set.as_bytes()).expect("hexadecimal");
            assert_eq!(picture_size(&set), Some(size));
            // It never reads past the end.
            for len in 0..8 {
                assert_eq!(picture_size(&set[..len]), None);
            }
        }
    }
}
