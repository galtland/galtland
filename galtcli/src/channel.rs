// SPDX-License-Identifier: AGPL-3.0-only

use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

use anyhow::Context;
use galtcore::id::{BroadcastId, ChannelKey};
use iroh::SecretKey;

use crate::net::now_us;

/// A channel key and the id of its next broadcast.
///
/// With a key file, the key is created on first use, and the last broadcast id is kept beside it so that ids grow
/// even if the clock goes back. Without one, the channel lives as long as the process.
pub fn open(key_file: Option<&Path>) -> anyhow::Result<(ChannelKey, BroadcastId)> {
    let Some(key_file) = key_file else {
        return Ok((
            ChannelKey::from_bytes(&SecretKey::generate().to_bytes()),
            BroadcastId(now_us()),
        ));
    };
    let secret: [u8; 32] = match fs::read(key_file) {
        Ok(secret) => secret
            .try_into()
            .ok()
            .context("a channel key file holds exactly 32 bytes")?,
        Err(error) if error.kind() == ErrorKind::NotFound => {
            let secret = SecretKey::generate().to_bytes();
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(key_file)?;
            file.write_all(&secret)?;
            file.sync_all()?;
            secret
        }
        Err(error) => return Err(error).context("could not read the channel key"),
    };

    let last_file = key_file.with_added_extension("broadcast");
    let last = match fs::read_to_string(&last_file) {
        Ok(last) => Some(BroadcastId(
            last.trim()
                .parse()
                .context("the last broadcast id is not a number")?,
        )),
        Err(error) if error.kind() == ErrorKind::NotFound => None,
        Err(error) => return Err(error).context("could not read the last broadcast id"),
    };
    let broadcast = BroadcastId::next(now_us(), last);
    let new_file = key_file.with_added_extension("broadcast.new");
    fs::write(&new_file, broadcast.0.to_string())?;
    fs::rename(&new_file, &last_file).context("could not record the broadcast id")?;
    Ok((ChannelKey::from_bytes(&secret), broadcast))
}
