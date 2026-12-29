// SPDX-License-Identifier: AGPL-3.0-only

//! Shows a broadcast in a window of `mpv`.
//!
//! There are two. One decodes, and is locked in, see [`crate::decoder`]. The other has the window, and so all rights of
//! the user. It gets raw pictures and sound from the first, and has to take nothing else, in case that somebody took that
//! one over. Both get one pipe, and no configuration, scripts or address to open.

use std::cell::RefCell;
use std::process::Stdio;
use std::time::Duration;

use anyhow::Context;
use bytes::BufMut;
use galtcore::frame::{Frame, Position};
use galtcore::media::{Config, Media};
use galtcore::playout::{Clock, Next, Playout, Take};
use tokio::io::AsyncWriteExt;
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::Notify;
use tokio::time::{Instant, sleep, sleep_until, timeout};
use tracing::info;

use crate::decoder;
use crate::net::now_us;

/// Verified frames on their way to the player.
pub struct Queue {
    playout: RefCell<Playout>,
    changed: Notify,
}

impl Default for Queue {
    fn default() -> Self {
        /// The largest groups anyone could send.
        const MAX_BYTES: usize = 64 * 1024 * 1024;

        Self {
            playout: RefCell::new(Playout::new(MAX_BYTES)),
            changed: Notify::new(),
        }
    }
}

impl Queue {
    pub fn push(&self, frame: &Frame) {
        let (position, payload) = (frame.position(), frame.payload().clone());
        self.playout.borrow_mut().push(position, payload, now_us());
        self.changed.notify_one();
    }

    /// Nothing more will come.
    pub fn close(&self) {
        self.playout.borrow_mut().close();
        self.changed.notify_one();
    }

    /// `None` after the last frame.
    async fn next(&self) -> Option<Next> {
        loop {
            let wait = match self.playout.borrow_mut().take(now_us()) {
                Take::Next(next) => return Some(next),
                Take::Closed => return None,
                Take::Wait(due_us) => due_us,
            };
            let wait = wait.map(|due_us| Duration::from_micros(due_us.saturating_sub(now_us())));
            tokio::select! {
                () = self.changed.notified() => {}
                () = sleep(wait.unwrap_or_default()), if wait.is_some() => {}
            }
        }
    }
}

/// Fails if there is no `mpv`, or if it cannot be locked in. The reason is on the screen then.
pub async fn check() -> anyhow::Result<()> {
    let status = decoder::command(true).status().await?;
    anyhow::ensure!(status.success(), "nothing here can play the stream");
    Ok(())
}

/// Shows what is in the queue until that is closed and played, or until the user closes the window. `played` sees what
/// goes to the player.
pub async fn run(queue: &Queue, mut played: impl FnMut(Position, &Media)) -> anyhow::Result<()> {
    /// Between two windows, or a publisher could have programs started all the time.
    const PAUSE: Duration = Duration::from_secs(1);

    let mut window: Option<Window> = None;
    let mut may_open = Instant::now();
    let mut can_decode = false;
    loop {
        let next = tokio::select! {
            next = queue.next() => next,
            ended = async { window.as_mut().expect("checked below").players.end().await }, if window.is_some() => {
                return ended;
            }
        };
        let Some(next) = next else { break };
        let media = Media::decode(&next.payload)
            .context("this broadcast holds nothing that galt can play")?;
        can_decode &= next.follows;
        if let Media::Key(config, _) = &media {
            can_decode = true;
            if window
                .as_ref()
                .is_none_or(|window| window.config != *config)
            {
                // Ends the old one first.
                drop(window.take());
                sleep_until(may_open).await;
                may_open = Instant::now() + PAUSE;
                window = Some(Window::open(config.clone())?);
            }
        }
        if let Some(window) = window.as_mut().filter(|_| !next.follows) {
            window.clock.skip();
        }
        let Some(window) = window.as_mut().filter(|_| can_decode) else {
            continue;
        };
        let tag = window.tag(&media);
        let is_written = tokio::select! {
            written = window.input.write_all(&tag) => written.is_ok(),
            _ = window.players.screen.wait() => false,
        };
        if !is_written {
            return window.players.end().await;
        }
        if media != Media::Nothing {
            played(next.position, &media);
        }
    }
    if let Some(Window {
        mut players, input, ..
    }) = window
    {
        drop(input);
        return players.end().await;
    }
    Ok(())
}

/// The two processes. They are killed when this is dropped.
struct Players {
    decoder: Child,
    screen: Child,
}

impl Players {
    /// Waits until the user closes the window, or everything is played. Fails if one of the two does.
    async fn end(&mut self) -> anyhow::Result<()> {
        /// When the window is gone, so is the decoder, which nobody listens to any more. If the window stays longer, the
        /// decoder has another reason.
        const BOTH: Duration = Duration::from_millis(500);

        let decoded = tokio::select! {
            biased;
            _ = self.screen.wait() => None,
            status = self.decoder.wait() => Some(status?),
        };
        if decoded.is_some_and(|status| !status.success())
            && timeout(BOTH, self.screen.wait()).await.is_err()
        {
            anyhow::bail!("mpv could not decode this stream");
        }
        let status = self.screen.wait().await?;
        anyhow::ensure!(status.success(), "mpv failed: {status}");
        Ok(())
    }
}

/// A running player.
struct Window {
    players: Players,
    input: ChildStdin,
    config: Config,
    clock: Clock,
    /// What is still to be sent before the first frame.
    head: Vec<u8>,
}

impl Window {
    fn open(config: Config) -> anyhow::Result<Self> {
        const ARGS: &[&str] = &[
            "--no-config",
            "--load-scripts=no",
            "--osc=no",
            "--ytdl=no",
            "--input-terminal=no",
            "--quiet",
            "--msg-level=all=error",
            "--title=galt",
            "--force-window=yes",
            "--idle=no",
            "--keep-open=no",
            "--sid=no",
            // Raw pictures and sound, and nothing that has to be parsed or decoded.
            "--demuxer=lavf",
            "--demuxer-lavf-format=nut",
            "--demuxer-lavf-probe-info=no",
            "--demuxer-lavf-o=fflags=+noparse",
            "--vd-lavc-o=codec_whitelist=rawvideo",
            "--ad-lavc-o=codec_whitelist=pcm_s16le",
            // Enough to bridge small hiccups. The size is for a second of 1080p with 60 pictures.
            "--cache=yes",
            "--cache-secs=1",
            "--cache-pause-initial=yes",
            "--cache-pause-wait=0.7",
            "--demuxer-max-bytes=192MiB",
            "--demuxer-max-back-bytes=0",
            // Not "-": where it finds no graphics driver, mpv 0.39 closes the standard input by mistake while it looks
            // for another one. This opens it once more.
            "--",
            "/dev/stdin",
        ];

        let mut decoder = decoder::command(false);
        // Its words can come from whoever took it over, and the terminal obeys some.
        let decoder = decoder.stdin(Stdio::piped()).stdout(Stdio::piped());
        let mut decoder = decoder.stderr(Stdio::null()).kill_on_drop(true).spawn()?;
        let input = decoder.stdin.take().expect("it is piped");
        let raw: Stdio = decoder.stdout.take().expect("it is piped").try_into()?;
        let mut screen = Command::new("mpv");
        let screen = screen.args(ARGS).stdin(raw).stdout(Stdio::null());
        let screen = screen.kill_on_drop(true).spawn()?;
        info!("the picture is here. Close its window to stop");
        Ok(Self {
            players: Players { decoder, screen },
            input,
            head: head(&config),
            config,
            clock: Clock::default(),
        })
    }

    fn tag(&mut self, media: &Media) -> Vec<u8> {
        let mut out = std::mem::take(&mut self.head);
        match media {
            Media::Nothing => {}
            Media::Key(_, video) | Media::Video(video) => {
                let is_key = matches!(media, Media::Key(..));
                let [_, high, low] = u32::from(video.delay_ms).to_be_bytes()[1..] else {
                    unreachable!("three bytes are left of four")
                };
                let kind = if is_key { 0x17 } else { 0x27 };
                let time_ms = self.clock.time(video.time_ms);
                put_tag(
                    &mut out,
                    VIDEO,
                    time_ms,
                    &[kind, 1, 0, high, low],
                    &video.data,
                );
            }
            Media::Audio(audio) => {
                let time_ms = self.clock.time(audio.time_ms);
                put_tag(&mut out, AUDIO, time_ms, &[AAC, 1], &audio.data);
            }
        }
        out
    }
}

const AUDIO: u8 = 8;
const VIDEO: u8 = 9;
/// AAC, and three fields that do not count for it.
const AAC: u8 = 0xaf;

/// The start of an FLV file, and what the decoders need.
fn head(config: &Config) -> Vec<u8> {
    let has_audio = u8::from(config.audio.is_some());
    let mut out = [b"FLV", &[1, 1 | has_audio << 2, 0, 0, 0, 9, 0, 0, 0, 0][..]].concat();
    put_tag(
        &mut out,
        VIDEO,
        0,
        &[0x17, 0, 0, 0, 0],
        config.video.as_bytes(),
    );
    if let Some(audio) = &config.audio {
        put_tag(&mut out, AUDIO, 0, &[AAC, 0], audio.as_bytes());
    }
    out
}

fn put_tag(out: &mut Vec<u8>, kind: u8, time_ms: u32, head: &[u8], data: &[u8]) {
    const TAG_HEADER_LEN: usize = 11;

    let len = head.len() + data.len();
    let [highest, time @ ..] = time_ms.to_be_bytes();
    out.put_u8(kind);
    out.put_uint(len as u64, 3);
    out.put_slice(&time);
    out.put_u8(highest);
    out.put_uint(0, 3);
    out.put_slice(head);
    out.put_slice(data);
    out.put_u32((TAG_HEADER_LEN + len) as u32);
}
