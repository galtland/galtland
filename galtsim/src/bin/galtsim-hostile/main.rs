// SPDX-License-Identifier: AGPL-3.0-only

//! A node that joins like any other and serves its children well, until it is told to turn on them. Or a gateway that
//! spoils what it sends to browsers, or browsers that attack a gateway.

mod browsers;
mod gateway;
mod relay;

use std::fs::File;
use std::io::{LineWriter, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use anyhow::Context;
use clap::{Parser, ValueEnum};
use galtcli::child::{GroupJob, send_group};
use galtcli::log::Log;
use galtcli::net::{CLOSE_VIOLATION, NetConfig, bind, now_us, peer_id};
use galtcli::node::{self, Config, MEDIA_TRACK};
use galtcli::relays::Relays;
use galtcore::browser::WebLink;
use galtcore::frame::{Frame, PART_FRAMES, Position};
use galtcore::id::{ChannelKey, Track};
use galtcore::link::Link;
use galtcore::wire::encode_group_header;
use iroh::RelayUrl;
use iroh::endpoint::{Connection, ConnectionError, SendStream};
use tokio::time::sleep;

#[derive(Parser)]
struct Cli {
    link: Link,
    #[arg(long)]
    upload_kbit: u32,
    /// Behave until this file names a behaviour.
    #[arg(long)]
    turn: Option<PathBuf>,
    /// Serve browsers as well, and spoil some of their frames.
    #[arg(long)]
    gateway: Option<gateway::Spoil>,
    /// Attack this gateway as many browsers, instead of being a node.
    #[arg(long)]
    attack: Option<WebLink>,
    /// Be so many browsers that watch there and take all the room, instead of trying different attacks.
    #[arg(long)]
    crowd: Option<usize>,
    /// Send media through the first relay over so many connections.
    #[arg(long)]
    push: Option<u8>,
    /// Receive that, and write to `--taken` how many bytes came each second.
    #[arg(long, requires = "taken")]
    take: Option<u8>,
    #[arg(long)]
    taken: Option<PathBuf>,
    /// Flood the node of the link with introductions through the first relay.
    #[arg(long)]
    knock: bool,
    #[arg(long = "relay")]
    relays: Vec<RelayUrl>,
    #[arg(long)]
    relay_ca: Vec<PathBuf>,
    /// The same log as any node's.
    #[arg(long)]
    log: PathBuf,
    /// One line per attack: the child, and whether it barred this node, left for another reason or kept it.
    #[arg(long)]
    attacks: Option<PathBuf>,
    #[arg(long)]
    no_offload: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Behaviour {
    /// Change a byte of a payload.
    Alter,
    /// Swap two frames.
    Reorder,
    /// Send the first part of a group again when the group is over.
    Replay,
    /// Sign a frame with another key.
    Forge,
    /// Send no more frames, but stay in touch.
    Stall,
}

type Attacks = Arc<Mutex<LineWriter<File>>>;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let Cli {
        link,
        upload_kbit,
        turn,
        gateway,
        attack: target,
        crowd,
        push,
        take,
        taken,
        knock,
        relays,
        relay_ca,
        log,
        attacks,
        no_offload,
    } = Cli::parse();
    let first = relays.first().cloned();
    let mut authorities = relay_ca.iter();
    let relays = authorities.try_fold(Relays::new(relays), |relays, file| relays.with_ca(file))?;
    if let Some(target) = target {
        return match crowd {
            Some(count) => browsers::crowd(target, relays, count).await,
            None => browsers::attack(target, relays).await,
        };
    }
    let first = || first.context("no relay");
    if let Some(count) = push {
        return relay::push(relays, first()?, count).await;
    }
    if let (Some(count), Some(taken)) = (take, taken) {
        return relay::take(relays, first()?, count, &taken).await;
    }
    if knock {
        return relay::knock(relays, first()?, link.root.peer).await;
    }
    let endpoint = bind(NetConfig {
        no_offload,
        relays: relays.clone(),
        browsers: gateway.is_some(),
        ..NetConfig::default()
    })
    .await?;
    let track = Track {
        channel: link.channel,
        broadcast: link.broadcast,
        track: MEDIA_TRACK,
    };
    if let Some(spoil) = gateway {
        return gateway::run(&endpoint, spoil, track, link.root, relays, &log).await;
    }
    let slots = link.slots(upload_kbit);
    let (turn, attacks) = turn
        .zip(attacks)
        .context("--turn and --attacks are missing")?;
    let attacks: Attacks = Arc::new(Mutex::new(LineWriter::new(File::create(attacks)?)));
    let config = Config {
        send_group: Arc::new(move |job| {
            let attacks = attacks.clone();
            let behaviour = std::fs::read_to_string(&turn).ok();
            let behaviour = behaviour.and_then(|name| Behaviour::from_str(&name, false).ok());
            Box::pin(async move {
                let Some(behaviour) = behaviour else {
                    return send_group(job).await;
                };
                // On its own, because this future is dropped as soon as the child leaves.
                tokio::spawn(attack(behaviour, track, job, attacks)).await?
            })
        }),
        ..Config::new(track, Some(link.root), slots)
    };
    let mut log = Log::create(Some(&log))?;
    node::run(&endpoint, config, Arc::default(), |observed| {
        log.write(&observed);
    })
    .await
}

/// Spoils frames 5 and 6 of what it sends of a group, or repeats what it sent, so that the child has something to play
/// first.
async fn attack(
    behaviour: Behaviour,
    track: Track,
    job: GroupJob,
    attacks: Attacks,
) -> anyhow::Result<()> {
    const SPOILED: usize = 5;

    if behaviour == Behaviour::Stall {
        let ended = job.conn.closed().await;
        record(&attacks, &job.conn, &ended);
        return Ok(());
    }
    let GroupJob {
        conn,
        group,
        first,
        mut frames,
        ..
    } = job;
    let first = first as usize;
    let spoiled = first + SPOILED;
    let mut has_attacked = false;
    let mut stream = open(&conn, track, group, first).await?;
    let mut sent = Vec::new();
    for next in first.. {
        let ready = if next == spoiled { next + 1 } else { next };
        let held = frames.wait_for(|frames| {
            let has_ended = frames
                .last()
                .is_some_and(|last| last.position().flags.ends_group());
            frames.len() > ready || has_ended && frames.len() > next
        });
        let held = held.await?.clone();
        has_attacked |= match behaviour {
            Behaviour::Alter | Behaviour::Forge => next == spoiled,
            Behaviour::Reorder => next == spoiled && held.len() > next + 1,
            Behaviour::Replay | Behaviour::Stall => false,
        };
        let frame = match behaviour {
            Behaviour::Reorder if next == spoiled && held.len() > next + 1 => &held[next + 1],
            Behaviour::Forge if next == spoiled => &forge(track, &held[next]),
            _ => &held[next],
        };
        let mut bytes = [&frame.header()[..], frame.payload()].concat();
        if let (Behaviour::Alter, true, Some(last)) = (behaviour, next == spoiled, bytes.last_mut())
        {
            *last ^= 1;
        }
        // The child may leave at any point.
        if stream.write_all(&bytes).await.is_err() {
            break;
        }
        sent.push(bytes);
        let position = held[next].position();
        if position.ends_part() {
            let _ = stream.finish();
            if position.flags.ends_group() {
                break;
            }
            match open(&conn, track, group, next + 1).await {
                Ok(next) => stream = next,
                Err(_) => break,
            }
        }
    }
    if behaviour == Behaviour::Replay
        && let Ok(mut again) = open(&conn, track, group, first).await
    {
        has_attacked = true;
        sent.truncate(PART_FRAMES as usize - first % PART_FRAMES as usize);
        let _ = again.write_all(&sent.concat()).await;
        let _ = again.finish();
        let _ = again.stopped().await;
    }
    if !has_attacked {
        return Ok(());
    }
    // Long enough for the bad frame to arrive and the answer to come back. The next group does the same meanwhile.
    tokio::select! {
        ended = conn.closed() => record(&attacks, &conn, &ended),
        () = sleep(Duration::from_secs(10)) => {
            let mut attacks = attacks.lock().unwrap_or_else(PoisonError::into_inner);
            writeln!(attacks, "{:?},kept", peer_id(&conn))?;
        }
    }
    Ok(())
}

async fn open(
    conn: &Connection,
    track: Track,
    group: u64,
    first: usize,
) -> anyhow::Result<SendStream> {
    let mut stream = conn.open_uni().await?;
    let header = encode_group_header(track.track, group, first as u32);
    stream.write_all(&header).await?;
    Ok(stream)
}

fn forge(track: Track, frame: &Frame) -> Frame {
    let position = Position {
        timestamp_us: now_us(),
        ..frame.position()
    };
    let key = ChannelKey::from_bytes(&[42; 32]);
    Frame::sign(&key, &track, position, frame.payload().clone())
}

/// How the child ended the connection after it was sent a bad frame, or none.
fn record(attacks: &Attacks, conn: &Connection, ended: &ConnectionError) {
    let is_violation = matches!(ended, ConnectionError::ApplicationClosed(closed) if closed.error_code == CLOSE_VIOLATION);
    let how = if is_violation { "barred" } else { "left" };
    let mut attacks = attacks.lock().unwrap_or_else(PoisonError::into_inner);
    if let Err(error) = writeln!(attacks, "{:?},{how}", peer_id(conn)) {
        eprintln!("the attack log is incomplete: {error}");
    }
}
