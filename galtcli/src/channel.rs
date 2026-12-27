// SPDX-License-Identifier: AGPL-3.0-only

use std::env;
use std::fs::{self, DirBuilder, OpenOptions};
use std::io::{ErrorKind, Write};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

use anyhow::Context;
use galtcore::id::{BroadcastId, ChannelKey};
use iroh::SecretKey;

use crate::net::now_us;

/// Where the key is that a user gets without saying anything. Makes its folder.
pub fn usual_file() -> anyhow::Result<PathBuf> {
    let absolute = |name| {
        env::var_os(name)
            .map(PathBuf::from)
            .filter(|path| path.is_absolute())
    };
    let data = absolute("XDG_DATA_HOME")
        .or_else(|| Some(absolute("HOME")?.join(".local/share")))
        .context("this user has no home folder to keep the channel's key in. Say where with --key FILE, or take --new-channel")?;
    let dir = data.join("galtland");
    DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&dir)
        .with_context(|| {
            format!(
                "could not make the folder {} for the channel's key. Say where with --key FILE, or take --new-channel",
                dir.display()
            )
        })?;
    Ok(dir.join("channel.key"))
}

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
                .open(key_file)
                .with_context(|| {
                    format!(
                        "could not write the channel's key to {}",
                        key_file.display()
                    )
                })?;
            let written = file.write_all(&secret).and_then(|()| file.sync_all());
            if written.is_err() {
                // Half a key would be in the way when there is room again.
                let _ = fs::remove_file(key_file);
            }
            written.context("could not write the channel's key")?;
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

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    #[test]
    fn a_key_file_keeps_the_channel_and_broadcast_ids_grow() -> anyhow::Result<()> {
        let dir =
            std::env::temp_dir().join(format!("galt-channel-{}-{}", std::process::id(), now_us()));
        fs::create_dir(&dir)?;
        let file = dir.join("key");
        let (first_key, first) = open(Some(&file))?;
        assert_eq!(fs::metadata(&file)?.permissions().mode() & 0o777, 0o600);
        // As if the clock had been far ahead during an earlier run.
        let ahead = first.0 + 1_000_000_000_000;
        fs::write(dir.join("key.broadcast"), ahead.to_string())?;
        let (second_key, second) = open(Some(&file))?;
        assert_eq!(first_key.id(), second_key.id());
        assert_eq!(second, BroadcastId(ahead + 1));
        fs::remove_dir_all(&dir)?;
        Ok(())
    }
}
