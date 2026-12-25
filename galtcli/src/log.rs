// SPDX-License-Identifier: AGPL-3.0-only

use std::fs::File;
use std::io::{LineWriter, Write};
use std::path::Path;

use anyhow::Context;

use crate::net::now_us;
use crate::node::Observed;

/// A CSV file with what a node saw. Every line starts with its kind and the local time in microseconds:
///
/// - `node`, time, own peer id
/// - `frame`, time, publisher's time, group, frame, payload bytes, payload hash
/// - `parent`, time, peer
/// - `barred`, time, peer, reason
pub struct Log(Option<LineWriter<File>>);

impl Log {
    /// Without a path, nothing is written.
    pub fn create(path: Option<&Path>) -> anyhow::Result<Self> {
        let file = path
            .map(File::create)
            .transpose()
            .context("could not create the log")?;
        Ok(Self(file.map(LineWriter::new)))
    }

    pub fn write(&mut self, observed: &Observed<'_>) {
        let Some(file) = &mut self.0 else { return };
        let now = now_us();
        let line = match observed {
            Observed::Frame(frame) => {
                let position = frame.position();
                // Of the bytes themselves, so that a broken check would show.
                let hash = blake3::hash(frame.payload()).to_hex();
                writeln!(
                    file,
                    "frame,{now},{},{},{},{},{}",
                    position.timestamp_us,
                    position.group,
                    position.frame,
                    frame.payload().len(),
                    &hash[..16]
                )
            }
            Observed::Started(peer) => writeln!(file, "node,{now},{peer:?}"),
            Observed::Parent(peer) => writeln!(file, "parent,{now},{peer:?}"),
            Observed::Barred(peer, why) => writeln!(file, "barred,{now},{peer:?},{why}"),
        };
        if let Err(error) = line {
            tracing::error!("the log is incomplete: {error}");
            self.0 = None;
        }
    }
}
