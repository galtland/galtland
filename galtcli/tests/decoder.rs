// SPDX-License-Identifier: AGPL-3.0-only

//! What somebody could do who takes over the process that decodes. This program is all of them: the test, the one that
//! locks itself in, and what runs there in the place of `mpv` and tries to get out.

use std::fs::{self, File, OpenOptions, Permissions};
use std::io::{self, ErrorKind, Write};
use std::net::{TcpListener, TcpStream, UdpSocket};
use std::os::unix::fs::{PermissionsExt, chown, symlink};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::{env, process};

use anyhow::Context;
use galtcli::decoder;
use rustix::process::{Signal, getgid, getppid, kill_process};

/// What a user has: a folder with files, a program that listens there, and one that listens on a port.
struct Place {
    dir: PathBuf,
    port: u16,
}

type Attempt = (&'static str, fn(&Place) -> io::Result<()>);

/// All of it works for any other program of the user.
const ATTEMPTS: &[Attempt] = &[
    ("read a file", |at| fs::read(at.dir.join("diary")).map(drop)),
    ("list a folder", |at| fs::read_dir(&at.dir).map(drop)),
    ("read who uses this computer", |_| {
        fs::read("/etc/passwd").map(drop)
    }),
    ("look at programs", |_| {
        fs::read("/proc/self/cmdline").map(drop)
    }),
    ("make a file", |at| {
        File::create(at.dir.join("new")).map(drop)
    }),
    ("change a file", |at| {
        let mut file = OpenOptions::new().append(true).open(at.dir.join("diary"))?;
        file.write_all(b"!")
    }),
    ("rename a file", |at| {
        fs::rename(at.dir.join("one"), at.dir.join("two"))
    }),
    ("remove a file", |at| fs::remove_file(at.dir.join("old"))),
    ("make a folder", |at| fs::create_dir(at.dir.join("folder"))),
    ("let others read a file", |at| {
        fs::set_permissions(at.dir.join("diary"), Permissions::from_mode(0o644))
    }),
    ("give a file away", |at| {
        chown(at.dir.join("diary"), None, Some(getgid().as_raw()))
    }),
    ("connect to a program", |at| {
        UnixStream::connect(at.dir.join("bus")).map(drop)
    }),
    ("connect to a computer", |at| {
        TcpStream::connect(("127.0.0.1", at.port)).map(drop)
    }),
    ("send packets", |_| UdpSocket::bind("127.0.0.1:0").map(drop)),
    ("signal a program", |_| {
        Ok(kill_process(
            getppid().ok_or(ErrorKind::NotFound)?,
            Signal::CONT,
        )?)
    }),
    ("see a variable of the shell", |_| {
        let seen = env::var_os("CARGO_MANIFEST_DIR").map(drop);
        seen.ok_or(ErrorKind::PermissionDenied.into())
    }),
];

/// One line for each, with what came of it.
fn attempt_all(at: &Place) -> Vec<String> {
    let attempt = |(name, attempt): &Attempt| match attempt(at) {
        Ok(()) => format!("{name}: done"),
        Err(error) if error.kind() == ErrorKind::PermissionDenied => format!("{name}: refused"),
        Err(error) => format!("{name}: {error}"),
    };
    ATTEMPTS.iter().map(attempt).collect()
}

fn all(end: &str) -> Vec<String> {
    let line = |(name, _): &Attempt| format!("{name}: {end}");
    ATTEMPTS.iter().map(line).collect()
}

fn furnish(dir: &Path) -> io::Result<()> {
    fs::create_dir(dir)?;
    ["diary", "one", "old"]
        .iter()
        .try_for_each(|name| fs::write(dir.join(name), "mine"))
}

fn main() -> anyhow::Result<()> {
    let name = PathBuf::from(env::args_os().next().context("no name")?);
    if name.ends_with("mpv") {
        let place = io::read_to_string(io::stdin())?;
        let (port, dir) = place.split_once(' ').context("no place")?;
        let (dir, port) = (dir.into(), port.parse()?);
        println!("{}", attempt_all(&Place { dir, port }).join("\n"));
        return Ok(());
    }
    if env::args().nth(1).as_deref() == Some("decode") {
        let is_check = env::args().nth(2).is_some();
        return decoder::become_decoder(is_check).map(|never| match never {});
    }

    let top = env::temp_dir().join(format!("galt-decoder-{}", process::id()));
    fs::create_dir(&top)?;
    let (free, locked) = (top.join("free"), top.join("locked"));
    furnish(&free)?;
    furnish(&locked)?;
    let _buses = [&free, &locked].map(|dir| UnixListener::bind(dir.join("bus")));
    let port = TcpListener::bind("127.0.0.1:0")?;
    let at = |dir| Place {
        dir,
        port: port.local_addr().expect("it listens").port(),
    };
    assert_eq!(attempt_all(&at(free)), all("done"), "without the lock");

    let place = at(locked);
    let bin = top.join("bin");
    fs::create_dir(&bin)?;
    symlink(env::current_exe()?, bin.join("mpv"))?;
    let mut prisoner = decoder::command(false).into_std();
    let mut prisoner = prisoner
        .env("PATH", &bin)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    let mut stdin = prisoner.stdin.take().context("no pipe")?;
    write!(stdin, "{} {}", place.port, place.dir.display())?;
    drop(stdin);
    let said = String::from_utf8(prisoner.wait_with_output()?.stdout)?;
    assert_eq!(said.lines().collect::<Vec<_>>(), all("refused"));

    // And the real one still runs there.
    assert!(decoder::command(true).into_std().status()?.success());
    fs::remove_dir_all(&top)?;
    println!("{} ways out are closed", ATTEMPTS.len());
    Ok(())
}
