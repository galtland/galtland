// SPDX-License-Identifier: AGPL-3.0-only

use std::env;
use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io::{self, ErrorKind, Write};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

use anyhow::Context;
use galtcore::id::{BroadcastId, ChannelKey};
use iroh::SecretKey;
use tracing::warn;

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
    // Two publishers that begin at once must not take the same id. The files are replaced, and any other name could be
    // that of a key. Some file systems cannot lock a folder, and some users cannot read it.
    let folder = folder_of(key_file);
    let lock = File::open(folder).and_then(|folder| folder.lock().map(|()| folder));
    if let Err(error) = &lock {
        let folder = folder.display();
        warn!("never start two streams of one channel at once: could not lock {folder}: {error}");
    }

    let secret: [u8; 32] = match fs::read(key_file) {
        Ok(secret) => {
            let secret = <[u8; 32]>::try_from(secret).ok();
            // A power cut can leave zeros where the key should have come, and everybody could guess those.
            let secret = secret.filter(|secret| *secret != [0; 32]);
            secret.with_context(|| {
                let file = key_file.display();
                format!(
                    "a channel key file holds exactly 32 bytes, not all zero, and {file} does not"
                )
            })?
        }
        Err(error) if error.kind() == ErrorKind::NotFound => {
            let secret = SecretKey::generate().to_bytes();
            write_new(key_file, &secret)
                .with_context(|| at("write the channel's key to", key_file))?;
            secret
        }
        Err(error) => return Err(error).with_context(|| at("read the channel key in", key_file)),
    };

    // Nobody may hear of a channel whose key could still get lost. Whoever wrote it may have been stopped before this.
    let synced = File::open(key_file).and_then(|file| file.sync_all());
    synced.with_context(|| at("make sure of the channel's key in", key_file))?;
    let real_file = fs::canonicalize(key_file).with_context(|| at("find", key_file))?;
    for name in key_file.ancestors().chain(real_file.ancestors()) {
        keep_name(name)?;
    }

    let last_file = key_file.with_added_extension("broadcast");
    let last = match fs::read_to_string(&last_file) {
        Ok(last) => Some(BroadcastId(last.trim().parse().with_context(|| {
            let file = last_file.display();
            format!(
                "the last broadcast id, in {file}, is not a number. If this computer's clock is right, remove that file"
            )
        })?)),
        Err(error) if error.kind() == ErrorKind::NotFound => None,
        Err(error) => {
            return Err(error).with_context(|| at("read the last broadcast id in", &last_file));
        }
    };
    let broadcast = BroadcastId::next(now_us(), last);
    let id = broadcast.0.to_string();
    // Short, since the name of the key may be as long as names can be.
    let new_file = format!(".galt-{}-{}.new", std::process::id(), now_us());
    let new_file = last_file.with_file_name(new_file);
    write_new(&new_file, id.as_bytes())
        .with_context(|| at("write the broadcast id to", &new_file))?;
    if let Err(error) = fs::rename(&new_file, &last_file) {
        let _ = fs::remove_file(&new_file);
        return Err(error).with_context(|| at("write the broadcast id to", &last_file));
    }
    keep_name(&last_file)?;
    Ok((ChannelKey::from_bytes(&secret), broadcast))
}

fn at(what: &str, file: &Path) -> String {
    format!("could not {what} {}", file.display())
}

/// Writes a file that was not there, for this user only, and waits until it is on the disk.
fn write_new(file: &Path, content: &[u8]) -> io::Result<()> {
    let mut options = OpenOptions::new();
    let mut opened = options
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(file)?;
    let written = opened.write_all(content).and_then(|()| opened.sync_all());
    if written.is_err() {
        // A part of it would be in the way when there is room again.
        let _ = fs::remove_file(file);
    }
    written
}

fn folder_of(file: &Path) -> &Path {
    let folder = file.parent();
    let folder = folder.filter(|folder| !folder.as_os_str().is_empty());
    folder.unwrap_or(Path::new("."))
}

/// Waits until the name of this file or folder is on the disk, which is in the folder around it.
fn keep_name(file: &Path) -> anyhow::Result<()> {
    let folder = folder_of(file);
    match File::open(folder).and_then(|folder| folder.sync_all()) {
        // Some file systems have no such thing, and some folders above are not for this user to read.
        Err(error)
            if [
                ErrorKind::InvalidInput,
                ErrorKind::Unsupported,
                ErrorKind::PermissionDenied,
            ]
            .contains(&error.kind()) =>
        {
            Ok(())
        }
        synced => synced.with_context(|| at("make sure of the names in", folder)),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    #[test]
    fn a_key_file_keeps_the_channel_and_broadcast_ids_grow() -> anyhow::Result<()> {
        let dir =
            std::env::temp_dir().join(format!("galt-channel-{}-{}", std::process::id(), now_us()));
        fs::create_dir(&dir)?;
        // As long as it can be with the file beside it.
        let name = "k".repeat(255 - ".broadcast".len());
        let file = dir.join(&name);
        let last_file = dir.join(name + ".broadcast");
        let (first_key, first) = open(Some(&file))?;
        assert_eq!(fs::metadata(&file)?.permissions().mode() & 0o777, 0o600);
        // As if the clock had been far ahead during an earlier run.
        let ahead = first.0 + 1_000_000_000_000;
        fs::write(&last_file, ahead.to_string())?;
        let (second_key, second) = open(Some(&file))?;
        assert_eq!(first_key.id(), second_key.id());
        assert_eq!(second, BroadcastId(ahead + 1));
        // The key and the last id.
        assert_eq!(fs::read_dir(&dir)?.count(), 2);
        // Whoever begins at the same time gets another id.
        let ids = std::thread::scope(|scope| {
            let begin = || open(Some(&file)).map(|(_, id)| id.0);
            let begun = [(); 8].map(|()| scope.spawn(begin));
            begun.map(|one| one.join().expect("no panic").expect("an id"))
        });
        assert_eq!(BTreeSet::from(ids).len(), ids.len());
        let last: u64 = fs::read_to_string(&last_file)?.parse()?;
        assert_eq!(ids.into_iter().max(), Some(last));
        fs::write(&file, [0; 32])?;
        assert!(open(Some(&file)).is_err());
        fs::remove_dir_all(&dir)?;
        Ok(())
    }
}
