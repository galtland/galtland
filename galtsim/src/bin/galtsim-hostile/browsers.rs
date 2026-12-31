// SPDX-License-Identifier: AGPL-3.0-only

//! Many browsers at once that want everything a gateway has.

use std::time::Duration;

use anyhow::Context;
use galtcli::browsers::client::{Browser, Talk};
use galtcli::browsers::rtc::Identity;
use galtcli::relays::Relays;
use galtcore::browser::{Ask, CONFIRM_EVERY, Down, Gateway, Reply, Up, WebLink};
use galtcore::id::Track;
use galtcore::random::Random;
use tokio::net::UdpSocket;
use tokio::task::LocalSet;
use tokio::time::{MissedTickBehavior, interval, sleep, timeout};

/// The first gateway of a link, and what to ask it for.
fn aim(target: &WebLink) -> anyhow::Result<(Gateway, Track)> {
    let track = Track {
        channel: target.channel,
        broadcast: target.broadcast,
        track: 0,
    };
    let gateway = target.gateways.first().context("no gateway in the link")?;
    Ok((*gateway, track))
}

/// Watches as so many browsers, until it is stopped. Whoever finds no slot is in the way of others who look for a path,
/// and tries again. All have new keys each time. Prints every frame that one of them got whole, with a hash of
/// its payload as in the log of a node.
pub async fn crowd(target: WebLink, relays: Relays, count: usize) -> anyhow::Result<()> {
    let (gateway, track) = aim(&target)?;
    let crowd = LocalSet::new();
    for viewer in 0..count {
        let relays = relays.clone();
        crowd.spawn_local(async move {
            loop {
                let _ = watch(&relays, gateway, track, viewer).await;
                let _ = offer_and_wait(&relays, gateway).await;
                sleep(Duration::from_millis(100)).await;
            }
        });
    }
    crowd.await;
    Ok(())
}

/// Takes the stream as a viewer does.
async fn watch(
    relays: &Relays,
    gateway: Gateway,
    track: Track,
    viewer: usize,
) -> anyhow::Result<()> {
    const PATIENCE: Duration = Duration::from_secs(3);

    let connects = Browser::connect(relays, gateway, track);
    let mut browser = timeout(PATIENCE, connects).await??;
    browser.say(Up::Start(None))?;
    let (mut taken, mut confirmed) = (0, 0);
    let mut frame = None;
    loop {
        let message = timeout(PATIENCE, browser.message()).await??;
        taken += message.len() as u64;
        match Down::decode(&message) {
            Some(Down::Frame {
                group,
                header,
                payload,
            }) => {
                // Its number comes first, and the length of its payload after a time and a byte of flags.
                let number = u32::from_be_bytes(header[..4].try_into()?);
                let len = u32::from_be_bytes(header[13..17].try_into()?) as usize;
                frame = Some((group, number, len, payload.to_vec()));
            }
            Some(Down::More(more)) => {
                let (.., payload) = frame.as_mut().context("the rest of no frame")?;
                payload.extend_from_slice(more);
            }
            _ => {}
        }
        if let Some((group, number, _, payload)) =
            frame.take_if(|(.., len, payload)| payload.len() >= *len)
        {
            let hash = blake3::hash(&payload).to_hex();
            println!("taken,{viewer},{group},{number},{}", &hash[..16]);
        }
        if taken - confirmed >= CONFIRM_EVERY {
            confirmed = taken;
            browser.say(Up::Confirm(taken))?;
        }
    }
}

async fn offer_and_wait(relays: &Relays, gateway: Gateway) -> anyhow::Result<()> {
    let mut talk = Talk::begin(relays, gateway).await?;
    let offer = Identity::generate()?.describe(&[6; 32]);
    talk.ask(Ask::Offer(offer, false)).await?;
    talk.conn.closed().await;
    Ok(())
}

/// Attacks the first gateway of the link until it is stopped. All of these have new keys each time.
pub async fn attack(target: WebLink, relays: Relays) -> anyhow::Result<()> {
    const EACH: usize = 6;

    let (gateway, track) = aim(&target)?;
    let attackers = LocalSet::new();
    for _ in 0..EACH {
        let of_greedy = relays.clone();
        attackers.spawn_local(async move {
            loop {
                let _ = take_and_never_confirm(&of_greedy, gateway, track).await;
                sleep(Duration::from_millis(100)).await;
            }
        });
        let of_absent = relays.clone();
        attackers.spawn_local(async move {
            loop {
                let _ = offer_and_stay_away(&of_absent, gateway).await;
                sleep(Duration::from_millis(100)).await;
            }
        });
    }
    attackers.spawn_local(async move {
        loop {
            let _ = flood(&relays, gateway, track).await;
            sleep(Duration::from_secs(1)).await;
        }
    });
    attackers.await;
    Ok(())
}

async fn take_and_never_confirm(
    relays: &Relays,
    gateway: Gateway,
    track: Track,
) -> anyhow::Result<()> {
    let mut browser = Browser::connect(relays, gateway, track).await?;
    browser.say(Up::Start(Some((0, 0))))?;
    browser.count(Duration::from_secs(30)).await?;
    Ok(())
}

async fn offer_and_stay_away(relays: &Relays, gateway: Gateway) -> anyhow::Result<()> {
    let mut talk = Talk::begin(relays, gateway).await?;
    let offer = Identity::generate()?.describe(&[7; 32]);
    talk.ask(Ask::Offer(offer, false)).await?;
    // It would like more addresses than there are.
    for port in 1..=100 {
        talk.tell(Ask::Addr(([198, 18, 0, 9], port).into())).await?;
    }
    Ok(())
}

/// Sends the gateway's socket as many packets as fit through 10 Mbit/s. Each looks like the start of something.
async fn flood(relays: &Relays, gateway: Gateway, track: Track) -> anyhow::Result<()> {
    const PACKETS_PER_MS: usize = 10;

    let mut talk = Talk::begin(relays, gateway).await?;
    talk.has_slot(track).await?;
    let offer = Identity::generate()?.describe(&[8; 32]);
    let Reply::Answer(answer) = talk.ask(Ask::Offer(offer, false)).await? else {
        anyhow::bail!("turned away");
    };
    let socket = UdpSocket::bind("0.0.0.0:0").await?;
    let mut random = Random(1);
    let mut ticks = interval(Duration::from_millis(1));
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        ticks.tick().await;
        for _ in 0..PACKETS_PER_MS {
            let mut packet: Vec<u8> = (0..10).flat_map(|_| random.bits().to_be_bytes()).collect();
            // STUN with its cookie, DTLS, or either kind of QUIC.
            packet[0] = [0, 22, 0x45, 0xc3][random.below(4) as usize];
            if packet[0] == 0 {
                packet[1..8].copy_from_slice(&[1, 0, 60, 0x21, 0x12, 0xa4, 0x42]);
            }
            for addr in &answer.addrs {
                let _ = socket.send_to(&packet, addr).await;
            }
        }
    }
}
