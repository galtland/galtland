// SPDX-License-Identifier: AGPL-3.0-only

use std::fs::File;
use std::io::{LineWriter, Write};
use std::path::Path;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use anyhow::Context;
use galtcore::media::Media;

use crate::net::now_us;
use crate::node::Observed;

/// A CSV file with what a node saw. Every line starts with its kind and the local time in microseconds:
///
/// - `node`, time, own peer id
/// - `frame`, time, publisher's time, group, frame, payload bytes, payload hash
/// - `played`, time, publisher's time, `key`, `video` or `audio`, time in the broadcast in milliseconds
/// - `parent`, time, peer
/// - `barred`, time, peer, reason
///
/// A thread of its own writes it, because a write to a busy disk can take seconds.
pub struct Log(Option<Writer>);

struct Writer {
    lines: mpsc::Sender<String>,
    /// Closed when everything is written.
    done: mpsc::Receiver<()>,
}

impl Log {
    /// Without a path, nothing is written.
    pub fn create(path: Option<&Path>) -> anyhow::Result<Self> {
        let Some(path) = path else {
            return Ok(Self(None));
        };
        let file = File::create(path).context("could not create the log")?;
        let mut file = LineWriter::new(file);
        let (lines, received) = mpsc::channel::<String>();
        let (is_done, done) = mpsc::channel();
        thread::spawn(move || {
            let _is_done: mpsc::Sender<()> = is_done;
            for line in received {
                if let Err(error) = writeln!(file, "{line}") {
                    return tracing::error!("the log is incomplete: {error}");
                }
            }
        });
        Ok(Self(Some(Writer { lines, done })))
    }

    pub fn write(&mut self, observed: &Observed<'_>) {
        let Some(writer) = &self.0 else { return };
        let now = now_us();
        let line = match observed {
            Observed::Frame(frame) => {
                let position = frame.position();
                // Of the bytes themselves, so that a broken check would show.
                let hash = blake3::hash(frame.payload()).to_hex();
                format!(
                    "frame,{now},{},{},{},{},{}",
                    position.timestamp_us,
                    position.group,
                    position.frame,
                    frame.payload().len(),
                    &hash[..16]
                )
            }
            Observed::Played(position, media) => {
                let (kind, time_ms) = match media {
                    Media::Nothing => ("nothing", 0),
                    Media::Key(_, video) => ("key", video.time_ms),
                    Media::Video(video) => ("video", video.time_ms),
                    Media::Audio(audio) => ("audio", audio.time_ms),
                };
                format!("played,{now},{},{kind},{time_ms}", position.timestamp_us)
            }
            Observed::Started(peer) => format!("node,{now},{peer:?}"),
            Observed::Parent(peer) => format!("parent,{now},{peer:?}"),
            Observed::Barred(peer, why) => format!("barred,{now},{peer:?},{why}"),
        };
        if writer.lines.send(line).is_err() {
            // The thread said why.
            self.0 = None;
        }
    }
}

impl Drop for Log {
    /// Gives the disk a moment to take the rest.
    fn drop(&mut self) {
        if let Some(Writer { lines, done }) = self.0.take() {
            drop(lines);
            if done.recv_timeout(Duration::from_secs(5)) == Err(mpsc::RecvTimeoutError::Timeout) {
                tracing::error!("the log is incomplete: the disk is too slow");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Read;
    use std::os::fd::AsRawFd;

    use galtcore::id::PeerId;

    use super::*;

    #[test]
    fn a_disk_that_hangs_holds_nobody_up_and_loses_nothing() -> anyhow::Result<()> {
        const LINES: usize = 10_000;

        // Far less than the lines need fits in a pipe that nobody reads.
        let (mut disk, end) = std::io::pipe()?;
        let path = format!("/proc/self/fd/{}", end.as_raw_fd());
        let mut log = Log::create(Some(path.as_ref()))?;
        drop(end);
        let (written, is_written) = mpsc::channel();
        thread::spawn(move || {
            for _ in 0..LINES {
                log.write(&Observed::Started(PeerId([1; 32])));
            }
            let _ = written.send(log);
        });
        let log = is_written
            .recv_timeout(Duration::from_secs(10))
            .context("the node waits for its log")?;
        let reader = thread::spawn(move || {
            let mut text = String::new();
            disk.read_to_string(&mut text).map(|_| text)
        });
        drop(log);
        let text = reader.join().expect("the reader does not panic")?;
        assert_eq!(text.lines().count(), LINES);
        Ok(())
    }
}
