// SPDX-License-Identifier: AGPL-3.0-only

//! A gateway that gets the stream like any other and spoils some of what it sends to browsers.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use bytes::Bytes;
use clap::ValueEnum;
use galtcli::browsers::{self, Config};
use galtcli::cache::LiveCache;
use galtcli::line::Upload;
use galtcli::log::Log;
use galtcli::net::{home_relay, is_located};
use galtcli::node::{self, Observed};
use galtcli::relays::Relays;
use galtcore::browser::{Gateway, WebLink};
use galtcore::frame::Frame;
use galtcore::id::{ChannelKey, PeerId, Track};
use galtcore::link::Candidate;
use iroh::Endpoint;
use tokio::sync::mpsc;
use tokio::time::timeout;

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum Spoil {
    /// Change a byte of a message.
    Alter,
    /// Sign a frame with another key.
    Forge,
    /// Send only the start of some groups and nothing of others. Every frame that it does send is right.
    Withhold,
}

pub async fn run(
    endpoint: &Endpoint,
    spoil: Spoil,
    track: Track,
    root: Candidate,
    relays: Relays,
    log: &Path,
) -> anyhow::Result<()> {
    /// One frame in this many, so that the browser has something to play first.
    const FORGED: u32 = 45;
    /// Frames that a group begins with.
    const START: u32 = 12;

    let _ = timeout(Duration::from_secs(10), is_located(endpoint)).await;
    let own = Gateway {
        peer: PeerId(*endpoint.id().as_bytes()),
        relay: home_relay(endpoint),
    };
    let link = WebLink {
        channel: track.channel,
        broadcast: track.broadcast,
        gateways: vec![own],
    };
    println!("for browsers: {link}");
    let (connections, received) = mpsc::channel(16);
    let node = node::Config {
        relays: relays.clone(),
        browsers: Some(connections),
        ..node::Config::new(track, Some(root.clone()), 0)
    };
    let config = Config {
        track,
        upload: Arc::new(Upload::new(1, 8, true, Some((0, 8)))),
        bind: None,
        relays,
        root: Some(root),
        router: None,
        spoil: (spoil == Spoil::Alter).then_some(alter),
    };
    let spoiled = Arc::new(LiveCache::default());
    let mut log = Log::create(Some(log))?;
    let mut count = 0;
    let key = ChannelKey::from_bytes(&[42; 32]);
    let node = node::run(endpoint, node, Arc::default(), |observed| {
        if let Observed::Frame(frame) = observed {
            let position = frame.position();
            if spoil == Spoil::Withhold && (position.group % 4 == 0 || position.frame >= START) {
                return;
            }
            count += 1;
            let is_forged = spoil == Spoil::Forge && count % FORGED == 0;
            spoiled.push(if is_forged {
                Frame::sign(&key, &track, frame.position(), frame.payload().clone())
            } else {
                frame.clone()
            });
        }
        log.write(&observed);
    });
    let browsers = browsers::run(endpoint, config, spoiled.clone(), received);
    tokio::try_join!(node, browsers)?;
    Ok(())
}

/// Changes the last byte of one message in many.
fn alter(message: Bytes) -> Bytes {
    const ALTERED: u32 = 80;
    static COUNT: AtomicU32 = AtomicU32::new(1);

    if !COUNT
        .fetch_add(1, Ordering::Relaxed)
        .is_multiple_of(ALTERED)
    {
        return message;
    }
    let mut message = message.to_vec();
    if let Some(last) = message.last_mut() {
        *last ^= 1;
    }
    message.into()
}
