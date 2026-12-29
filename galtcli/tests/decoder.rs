// SPDX-License-Identifier: AGPL-3.0-only

//! What somebody could do who takes over the process that decodes. This program is all of them: the test, the one that
//! locks itself in, and what runs there in the place of `mpv` and tries to get out.

use std::fs::{self, File, OpenOptions, Permissions};
use std::io::{self, ErrorKind, Write};
use std::net::{TcpListener, TcpStream, UdpSocket};
use std::os::fd::{IntoRawFd, RawFd};
use std::os::unix::fs::{PermissionsExt, chown, symlink};
use std::os::unix::net::{UnixDatagram, UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::{env, process};

use anyhow::Context;
use galtcli::decoder;
use rustix::fs::llistxattr_query;
use rustix::process::{Resource, Signal, getgid, getppid, getrlimit, kill_process, prlimit};

/// What a user has: a folder with files, a program that listens there, and one that listens on a port. Another file was
/// left open by whatever started this.
struct Place {
    dir: PathBuf,
    port: u16,
    open: RawFd,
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
    ("send to a program", |at| {
        let (socket, _other) = UnixDatagram::pair()?;
        socket.send_to(b"!", at.dir.join("log")).map(drop)
    }),
    ("signal a program", |_| {
        Ok(kill_process(
            getppid().ok_or(ErrorKind::NotFound)?,
            Signal::CONT,
        )?)
    }),
    ("limit a program", |_| {
        let parent = getppid().ok_or(ErrorKind::NotFound)?;
        prlimit(Some(parent), Resource::Core, getrlimit(Resource::Core))?;
        Ok(())
    }),
    ("read notes on a file", |at| {
        Ok(llistxattr_query(at.dir.join("diary")).map(drop)?)
    }),
    ("use an open file", |at| {
        let closed = nix::unistd::close(at.open);
        closed.map_err(|_| ErrorKind::PermissionDenied.into())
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
        let [port, open, dir] = place.splitn(3, ' ').collect::<Vec<_>>()[..] else {
            anyhow::bail!("no place");
        };
        let (dir, port, open) = (dir.into(), port.parse()?, open.parse()?);
        println!("{}", attempt_all(&Place { dir, port, open }).join("\n"));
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
    let _logs = [&free, &locked].map(|dir| UnixDatagram::bind(dir.join("log")));
    let port = TcpListener::bind("127.0.0.1:0")?;
    let at = |dir: PathBuf| -> io::Result<Place> {
        // Unlike the first one, the second stays open in whatever this starts.
        let open = rustix::io::dup(File::open(dir.join("one"))?)?.into_raw_fd();
        let port = port.local_addr()?.port();
        Ok(Place { dir, port, open })
    };
    assert_eq!(attempt_all(&at(free)?), all("done"), "without the lock");

    let place = at(locked)?;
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
    let Place { dir, port, open } = place;
    write!(stdin, "{port} {open} {}", dir.display())?;
    drop(stdin);
    let said = String::from_utf8(prisoner.wait_with_output()?.stdout)?;
    assert_eq!(said.lines().collect::<Vec<_>>(), all("refused"));

    // And the real one still runs there.
    assert!(decoder::command(true).into_std().status()?.success());
    fs::remove_dir_all(&top)?;
    println!("{} ways out are closed", ATTEMPTS.len());
    Ok(())
}
