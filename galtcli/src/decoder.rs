// SPDX-License-Identifier: AGPL-3.0-only

//! The process that decodes what strangers send.
//!
//! Decoders are large, and somebody could send pictures made to take one over. So it is locked in before it sees any. It
//! reads coded media from one pipe and writes raw pictures and sound to another. It has no network, no sockets, and none
//! of the user's files, neither to read nor to change. That also keeps it from the display, so another process shows what
//! comes out of the pipe, see [`crate::play`].

use std::convert::Infallible;
use std::os::fd::RawFd;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{self, Command, Stdio};
use std::{env, fs, io};

use anyhow::Context;
use landlock::{
    ABI, Access, AccessFs, AccessNet, Ruleset, RulesetAttr, RulesetCreatedAttr, RulesetStatus,
    Scope, path_beneath_rules,
};
use seccompiler::{
    BpfProgram, SeccompAction, SeccompCmpArgLen, SeccompCmpOp, SeccompCondition, SeccompFilter,
    SeccompRule,
};

/// For `mpv`, which writes the format that the other one reads.
const ARGS: &[&str] = &[
    "--no-config",
    "--load-scripts=no",
    "--ytdl=no",
    "--input-terminal=no",
    "--quiet",
    "--demuxer=lavf",
    "--demuxer-lavf-format=flv",
    "--demuxer-lavf-analyzeduration=1",
    // What it does not take in waits in this program, where it can be skipped.
    "--cache=no",
    "--demuxer-max-bytes=32MiB",
    "--demuxer-max-back-bytes=0",
    // Four times 4K. A small stream can claim to be a huge picture.
    "--vd-lavc-o=max_pixels=33177600",
    "--o=-",
    "--of=nut",
    "--ovc=rawvideo",
    "--oac=pcm_s16le",
    "--",
    "-",
];

/// Starts this program anew, to lock itself in and become `mpv`. With `is_check`, that only says its version.
pub fn command(is_check: bool) -> tokio::process::Command {
    // Also if the file was replaced by a newer one meanwhile.
    let mut command = Command::new("/proc/self/exe");
    command.arg("decode");
    if is_check {
        command.arg("--check");
    }
    // Others can hold secrets.
    command
        .env_clear()
        .envs(env::var_os("PATH").map(|path| ("PATH", path)))
        .stdin(Stdio::null())
        .stdout(Stdio::null());
    command.into()
}

/// Locks this process in, and turns it into `mpv`. Returns only if that fails.
pub fn become_decoder(is_check: bool) -> anyhow::Result<Infallible> {
    let mpv = find("mpv").context(
        "galt shows the picture with mpv, which is not here. Install mpv, and try again",
    )?;
    let open = open_files().context("could not see what is open here")?;
    lock_in(&mpv).context(
        "galt could not lock in mpv, which decodes what strangers send, and does not play without that. Watch in a \
         browser instead, or on a Linux newer than 2021",
    )?;
    let mut command = Command::new(&mpv);
    if is_check {
        command.args(["--no-config", "--version"]);
    } else {
        command.args(ARGS);
    }
    // Whoever started galt may have left some open, and no lock holds for those.
    for file in open {
        let _ = nix::unistd::close(file);
    }
    Err(command.exec()).context("mpv could not be started")
}

/// All but the standard ones.
fn open_files() -> io::Result<Vec<RawFd>> {
    let names = fs::read_dir("/proc/self/fd")?.map(|entry| Ok(entry?.file_name()));
    let names = names.collect::<io::Result<Vec<_>>>()?;
    let numbers = names.iter().filter_map(|name| name.to_str()?.parse().ok());
    Ok(numbers.filter(|number| *number > 2).collect())
}

fn find(program: &str) -> Option<PathBuf> {
    let path = env::var_os("PATH")?;
    let mut files = env::split_paths(&path).map(|dir| dir.join(program));
    files.find(|file| file.is_file())
}

/// From here on, this process can use what is open already, unless it closes that, read what belongs to the system, and little else. That holds
/// for any program that it becomes or starts, too.
fn lock_in(program: &Path) -> anyhow::Result<()> {
    /// Programs and libraries. Nothing in them is personal.
    const SYSTEM: &[&str] = &[
        "/usr",
        "/bin",
        "/lib",
        "/lib64",
        "/nix/store",
        "/gnu/store",
        "/etc/ld.so.cache",
    ];

    let paths = SYSTEM.iter().map(Path::new).chain([program]);
    let abi = ABI::V6;
    let status = Ruleset::default()
        .handle_access(AccessFs::from_all(abi))?
        .handle_access(AccessNet::from_all(abi))?
        .scope(Scope::from_all(abi))?
        .create()?
        .add_rules(path_beneath_rules(paths, AccessFs::from_read(abi)))?
        .restrict_self()?;
    anyhow::ensure!(
        status.ruleset != RulesetStatus::NotEnforced,
        "this kernel has no Landlock"
    );
    seccompiler::apply_filter(&filter()?)?;
    Ok(())
}

/// Refuses what Landlock leaves open, in some versions or in all.
fn filter() -> anyhow::Result<BpfProgram> {
    /// The same calls have these numbers as well, on kernels that know programs with short pointers.
    const X32: i64 = 0x4000_0000;
    /// Those that have a number of their own there. Nothing here uses them.
    const ONLY_X32: std::ops::RangeInclusive<i64> = 512..=547;

    let refused = [
        // Sockets lead to the network, and to programs that do things for the user, such as the session bus.
        libc::SYS_socket,
        // One of a pair can send to a named one as well.
        libc::SYS_socketpair,
        libc::SYS_io_uring_setup,
        // Changes to files without opening them.
        libc::SYS_truncate,
        libc::SYS_fchmod,
        libc::SYS_fchmodat,
        libc::SYS_fchmodat2,
        libc::SYS_fchown,
        libc::SYS_fchownat,
        libc::SYS_utimensat,
        libc::SYS_setxattr,
        libc::SYS_lsetxattr,
        libc::SYS_fsetxattr,
        libc::SYS_removexattr,
        libc::SYS_lremovexattr,
        libc::SYS_fremovexattr,
        // setxattrat, removexattrat and file_setattr.
        463,
        466,
        469,
        // One way to open files whose options cannot be seen from here.
        libc::SYS_openat2,
        // Notes that people and programs attach to files. The last two are getxattrat and listxattrat.
        libc::SYS_getxattr,
        libc::SYS_lgetxattr,
        libc::SYS_fgetxattr,
        libc::SYS_listxattr,
        libc::SYS_llistxattr,
        libc::SYS_flistxattr,
        464,
        465,
        // Signals to other programs, their shared memory and queues, and keys.
        libc::SYS_kill,
        libc::SYS_tkill,
        libc::SYS_rt_sigqueueinfo,
        libc::SYS_rt_tgsigqueueinfo,
        libc::SYS_pidfd_send_signal,
        libc::SYS_shmget,
        libc::SYS_shmat,
        libc::SYS_shmctl,
        libc::SYS_msgget,
        libc::SYS_msgsnd,
        libc::SYS_msgrcv,
        libc::SYS_msgctl,
        libc::SYS_semget,
        libc::SYS_semop,
        libc::SYS_semtimedop,
        libc::SYS_semctl,
        libc::SYS_mq_open,
        libc::SYS_mq_unlink,
        libc::SYS_add_key,
        libc::SYS_request_key,
        libc::SYS_keyctl,
        // Parts of the kernel that no decoder needs, and that had many defects.
        libc::SYS_unshare,
        libc::SYS_setns,
        libc::SYS_bpf,
        libc::SYS_perf_event_open,
        libc::SYS_userfaultfd,
    ];
    #[cfg(target_arch = "x86_64")]
    let older = [
        libc::SYS_chmod,
        libc::SYS_chown,
        libc::SYS_lchown,
        libc::SYS_utime,
        libc::SYS_utimes,
        libc::SYS_futimesat,
    ];
    #[cfg(not(target_arch = "x86_64"))]
    let older = [];
    // A program that gives up sends itself a signal, and nobody else.
    let own = SeccompCondition::new(
        0,
        SeccompCmpArgLen::Dword,
        SeccompCmpOp::Ne,
        process::id().into(),
    )?;
    let refused = refused.into_iter().chain(older).map(|call| (call, vec![]));
    let to_others = (libc::SYS_tgkill, vec![SeccompRule::new(vec![own])?]);
    // A limit on processor time ends a program.
    let other = SeccompCondition::new(0, SeccompCmpArgLen::Dword, SeccompCmpOp::Ne, 0)?;
    let limits = (libc::SYS_prlimit64, vec![SeccompRule::new(vec![other])?]);
    // Whoever may read a file can empty it by opening it, before the third version of Landlock.
    let empties = |options| {
        let bit = libc::O_TRUNC as u64;
        let is_set = SeccompCmpOp::MaskedEq(bit);
        let is_set = SeccompCondition::new(options, SeccompCmpArgLen::Dword, is_set, bit)?;
        SeccompRule::new(vec![is_set]).map(|rule| vec![rule])
    };
    let mut in_part = vec![to_others, limits, (libc::SYS_openat, empties(2)?)];
    #[cfg(target_arch = "x86_64")]
    in_part.push((libc::SYS_open, empties(1)?));
    let rules = refused
        .chain(in_part)
        .flat_map(|(call, rules)| [(call, rules.clone()), (call | X32, rules)])
        .chain(ONLY_X32.map(|call| (call | X32, vec![])));
    let filter = SeccompFilter::new(
        rules.collect(),
        SeccompAction::Allow,
        SeccompAction::Errno(libc::EPERM as u32),
        env::consts::ARCH.try_into()?,
    )?;
    Ok(filter.try_into()?)
}
