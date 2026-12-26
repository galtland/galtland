// SPDX-License-Identifier: AGPL-3.0-only

//! Shows a broadcast in the window of `mpv`, a process of its own.
//!
//! Decoders are large, and what they get comes from strangers. So `mpv` gets one pipe with checked media and nothing
//! else: no configuration, no scripts and no address to open.

use std::cell::RefCell;
use std::io;
use std::process::{ExitStatus, Stdio};
use std::time::Duration;

use anyhow::Context;
use bytes::BufMut;
use galtcore::frame::{Frame, Position};
use galtcore::media::{Config, Media};
use galtcore::playout::{Clock, Next, Playout, Take};
use tokio::io::AsyncWriteExt;
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::Notify;
use tokio::time::sleep;
use tracing::info;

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

/// Fails with advice if there is no `mpv`.
pub async fn check() -> anyhow::Result<()> {
    let mut mpv = Command::new("mpv");
    let mpv = mpv.args(["--no-config", "--version"]).stdout(Stdio::null());
    mpv.status().await.context(
        "galt shows the picture with mpv, which could not be started. Install mpv, and try again",
    )?;
    Ok(())
}

/// Shows what is in the queue until that is closed and played, or until the user closes the window. `played` sees what
/// goes to the player.
pub async fn run(queue: &Queue, mut played: impl FnMut(Position, &Media)) -> anyhow::Result<()> {
    let mut window: Option<Window> = None;
    let mut can_decode = false;
    loop {
        let next = tokio::select! {
            next = queue.next() => next,
            status = async { window.as_mut().expect("checked below").child.wait().await }, if window.is_some() => {
                return judge(status?);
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
                window = Some(Window::open(config.clone())?);
            }
        }
        let Some(window) = window.as_mut().filter(|_| can_decode) else {
            continue;
        };
        let tag = window.tag(&media);
        let is_written = tokio::select! {
            written = window.input.write_all(&tag) => written.is_ok(),
            _ = window.child.wait() => false,
        };
        if !is_written {
            return judge(window.child.wait().await?);
        }
        if media != Media::Nothing {
            played(next.position, &media);
        }
    }
    if let Some(Window {
        mut child, input, ..
    }) = window
    {
        drop(input);
        return judge(child.wait().await?);
    }
    Ok(())
}

fn judge(status: ExitStatus) -> anyhow::Result<()> {
    anyhow::ensure!(status.success(), "mpv failed: {status}");
    Ok(())
}

/// A running player. It is killed when this is dropped.
struct Window {
    child: Child,
    input: ChildStdin,
    config: Config,
    clock: Clock,
    /// What is still to be sent before the first frame.
    head: Vec<u8>,
}

impl Window {
    fn open(config: Config) -> io::Result<Self> {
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
            "--demuxer=lavf",
            "--demuxer-lavf-format=flv",
            "--demuxer-lavf-analyzeduration=1",
            // Enough to bridge small hiccups. What it does not take in waits here, where it can be skipped.
            "--cache=yes",
            "--cache-secs=2",
            "--cache-pause-initial=yes",
            "--cache-pause-wait=0.7",
            "--demuxer-max-bytes=32MiB",
            "--demuxer-max-back-bytes=0",
            // Four times 4K. A small stream can claim to be a huge picture.
            "--vd-lavc-o=max_pixels=33177600",
            "--",
            "-",
        ];

        let mut mpv = Command::new("mpv");
        let mpv = mpv.args(ARGS).stdin(Stdio::piped()).stdout(Stdio::null());
        let mut child = mpv.kill_on_drop(true).spawn()?;
        let input = child.stdin.take().expect("it is piped");
        info!("the picture is here. Close its window to stop");
        Ok(Self {
            child,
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
