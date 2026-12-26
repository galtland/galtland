// SPDX-License-Identifier: AGPL-3.0-only

//! A gateway against browsers that behave and that do not. A simulated browser has only the relay for iroh, like a real
//! one, and speaks WebRTC over loopback or not at all.

use std::net::Ipv4Addr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use bytes::Bytes;
use galtcli::browsers::rtc::{End, Identity, Rtc};
use galtcli::browsers::{self, Config};
use galtcli::cache::LiveCache;
use galtcli::net::{NetConfig, bind, is_located, now_us, read_control, write_control};
use galtcli::node;
use galtcli::relays::Relays;
use galtcore::browser::{ALPN, Ask, CONFIRM_EVERY, Received, Receiver, Reply, Up, WINDOW};
use galtcore::frame::{Flags, Frame, Position};
use galtcore::id::{BroadcastId, ChannelKey, Track};
use iroh::endpoint::{Connection, RecvStream, SendStream, presets};
use iroh::{Endpoint, EndpointAddr, EndpointId, RelayMode, RelayUrl, SecretKey};
use iroh_relay::server::{RelayConfig, Server, ServerConfig};
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout, timeout_at};

fn key() -> ChannelKey {
    ChannelKey::from_bytes(&[1; 32])
}

fn track() -> Track {
    Track {
        channel: key().id(),
        broadcast: BroadcastId(7),
        track: 0,
    }
}

fn frame(group: u64, frame: u32, flags: Flags, len: usize) -> Frame {
    let position = Position {
        group,
        frame,
        timestamp_us: now_us(),
        flags,
    };
    Frame::sign(&key(), &track(), position, vec![7; len].into())
}

/// A publisher that serves browsers, and its relay.
struct Gateway {
    _relay: Server,
    url: RelayUrl,
    id: EndpointId,
    cache: Arc<LiveCache>,
    serving: JoinHandle<anyhow::Result<()>>,
}

/// The gateway has one task for all browsers, which stays on one thread.
fn spawn(
    run: impl Future<Output = anyhow::Result<()>> + 'static,
) -> JoinHandle<anyhow::Result<()>> {
    tokio::task::spawn_local(run)
}

async fn gateway(slots: u8) -> anyhow::Result<Gateway> {
    let mut config = ServerConfig::default();
    config.relay = Some(RelayConfig::new((Ipv4Addr::LOCALHOST, 0)));
    let relay = Server::spawn(config).await?;
    let addr = relay.http_addr().context("the relay does not listen")?;
    let url: RelayUrl = format!("http://{addr}").parse()?;
    let relays = Relays::new([url.clone()]);
    let endpoint = bind(NetConfig {
        relays: relays.clone(),
        browsers: true,
        ..NetConfig::default()
    })
    .await?;
    timeout(Duration::from_secs(10), is_located(&endpoint)).await?;
    let cache = Arc::new(LiveCache::default());
    let (connections, received) = mpsc::channel(16);
    let node = node::Config {
        relays: relays.clone(),
        browsers: Some(connections),
        ..node::Config::new(track(), None, 2)
    };
    let config = Config {
        track: track(),
        slots,
        bind: None,
        relays,
        root: None,
    };
    let (id, shared) = (endpoint.id(), cache.clone());
    let serving = spawn(async move {
        let browsers = browsers::run(&endpoint, config, shared.clone(), received);
        let (node, browsers) =
            tokio::join!(node::run(&endpoint, node, shared.clone(), |_| {}), browsers);
        node.and(browsers)
    });
    Ok(Gateway {
        _relay: relay,
        url,
        id,
        cache,
        serving,
    })
}

/// A conversation through the relay.
struct Talk {
    /// The connection ends with it.
    _endpoint: Endpoint,
    conn: Connection,
    asks: SendStream,
    answers: RecvStream,
}

impl Talk {
    async fn begin(gateway: &Gateway) -> anyhow::Result<Self> {
        let endpoint = Endpoint::builder(presets::Minimal)
            .clear_ip_transports()
            .relay_mode(RelayMode::custom([gateway.url.clone()]))
            .bind()
            .await?;
        let to = EndpointAddr::new(gateway.id).with_relay_url(gateway.url.clone());
        let conn = endpoint.connect(to, ALPN).await?;
        let (asks, answers) = conn.open_bi().await?;
        Ok(Self {
            _endpoint: endpoint,
            conn,
            asks,
            answers,
        })
    }

    async fn ask(&mut self, ask: Ask) -> anyhow::Result<Reply> {
        write_control(&mut self.asks, &ask.encode()).await?;
        let body = read_control(&mut self.answers).await?;
        Reply::decode(&body).context("no reply")
    }

    async fn has_slot(&mut self) -> anyhow::Result<bool> {
        match self.ask(Ask::Hello(track())).await? {
            Reply::Welcome { has_slot, .. } => Ok(has_slot),
            other => anyhow::bail!("{other:?}"),
        }
    }
}

struct Browser {
    rtc: Rtc,
    socket: UdpSocket,
    messages: std::vec::IntoIter<Bytes>,
}

impl Browser {
    async fn connect(gateway: &Gateway) -> anyhow::Result<Self> {
        let mut talk = Talk::begin(gateway).await?;
        anyhow::ensure!(talk.has_slot().await?, "no slot");
        let (identity, random) = (Identity::generate()?, SecretKey::generate().to_bytes());
        let answer = match talk.ask(Ask::Offer(identity.describe(&random))).await? {
            Reply::Answer(answer) => answer,
            other => anyhow::bail!("turned away: {other:?}"),
        };
        let addr = answer.addrs.first().context("the gateway has no address")?;
        let socket = UdpSocket::bind((addr.ip(), 0)).await?;
        let (local, now) = (socket.local_addr()?, Instant::now().into_std());
        let rtc = Rtc::new(End::Browser, &identity, answer, local, random, now)?;
        let mut browser = Self {
            rtc,
            socket,
            messages: Vec::new().into_iter(),
        };
        while !browser.rtc.is_open() {
            browser.work().await?;
        }
        Ok(browser)
    }

    fn say(&mut self, up: Up) -> anyhow::Result<()> {
        self.rtc.send(up.encode().into())
    }

    /// Sends what is due and waits for a packet, or until something is due again.
    async fn work(&mut self) -> anyhow::Result<()> {
        let progress = self.rtc.poll(Instant::now().into_std())?;
        for (to, packet) in &progress.packets {
            self.socket.send_to(packet, to).await?;
        }
        if !progress.messages.is_empty() {
            self.messages = progress.messages.into_iter();
            return Ok(());
        }
        if !progress.packets.is_empty() {
            return Ok(());
        }
        let mut buffer = [0; 2048];
        let due = Instant::from(self.rtc.due()).max(Instant::now() + Duration::from_millis(1));
        if let Ok(received) = timeout_at(due, self.socket.recv_from(&mut buffer)).await {
            let (len, source) = received?;
            let now = Instant::now().into_std();
            self.rtc.receive(&buffer[..len], source, now)?;
        }
        Ok(())
    }

    async fn message(&mut self) -> anyhow::Result<Bytes> {
        loop {
            if let Some(message) = self.messages.next() {
                return Ok(message);
            }
            anyhow::ensure!(!self.rtc.is_lost(), "the gateway is gone");
            self.work().await?;
        }
    }

    /// Bytes that come within `time`.
    async fn count(&mut self, time: Duration) -> anyhow::Result<u64> {
        let (until, mut bytes) = (Instant::now() + time, 0);
        while let Ok(message) = timeout_at(until, self.message()).await {
            bytes += message?.len() as u64;
        }
        Ok(bytes)
    }
}

async fn local(test: impl Future<Output = anyhow::Result<()>>) -> anyhow::Result<()> {
    let test = tokio::task::LocalSet::new().run_until(test).await;
    test.context("a gateway with browsers")
}

#[tokio::test]
async fn a_browser_gets_the_stream_to_its_end() -> anyhow::Result<()> {
    const FRAMES: u32 = 40;

    local(async {
        let gateway = gateway(1).await?;
        let mut browser = Browser::connect(&gateway).await?;
        browser.say(Up::Start(None))?;
        let (mut receiver, mut taken, mut confirmed) = (Receiver::new(track(), None), 0, 0);
        // More than may be under way at once, in all.
        let len = 2 * WINDOW as usize / FRAMES as usize;
        gateway.cache.push(frame(0, 0, Flags::NONE, len));
        for number in 0..FRAMES {
            let frame = loop {
                let message = timeout(Duration::from_secs(5), browser.message()).await??;
                taken += message.len() as u64;
                if taken - confirmed >= CONFIRM_EVERY {
                    confirmed = taken;
                    browser.say(Up::Confirm(taken))?;
                }
                if let Received::Frame(frame) = receiver.receive(&message, now_us())? {
                    break frame;
                }
            };
            assert_eq!(frame.position().frame, number);
            let flags = if number + 2 == FRAMES {
                Flags::END_OF_BROADCAST
            } else {
                Flags::NONE
            };
            if number + 1 < FRAMES {
                gateway.cache.push(self::frame(0, number + 1, flags, len));
            }
        }
        // It waits for this before it leaves.
        assert!(!gateway.serving.is_finished());
        browser.say(Up::Confirm(taken))?;
        let leaves =
            async { while browser.work().await.is_ok() && !gateway.serving.is_finished() {} };
        timeout(Duration::from_secs(5), leaves).await?;
        gateway.serving.await?
    })
    .await
}

/// All that a stranger gets who never comes to the direct path.
#[tokio::test]
async fn no_media_goes_through_the_relay() -> anyhow::Result<()> {
    local(async {
        let gateway = gateway(1).await?;
        gateway.cache.push(frame(0, 0, Flags::NONE, 1_000_000));
        let mut talk = Talk::begin(&gateway).await?;
        let offer = Identity::generate()?.describe(&[5; 32]);
        let answer = talk.ask(Ask::Offer(offer)).await?;
        assert!(matches!(answer, Reply::Answer(_)), "{answer:?}");
        let closed = timeout(Duration::from_secs(12), talk.conn.closed()).await;
        closed.context("the introduction has no end")?;
        let bytes = talk.conn.stats().udp_rx.bytes;
        assert!(bytes < 20_000, "{bytes} bytes came through the relay");
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_browser_that_confirms_nothing_gets_one_window_and_loses_its_slot() -> anyhow::Result<()>
{
    local(async {
        let gateway = gateway(1).await?;
        for group in 0..4 {
            let frame = frame(group, 0, Flags::END_OF_GROUP, WINDOW as usize / 2 - 1000);
            gateway.cache.push(frame);
        }
        let mut browser = Browser::connect(&gateway).await?;
        // It has no slot before it asks for the stream.
        assert!(Talk::begin(&gateway).await?.has_slot().await?);
        browser.say(Up::Start(Some((0, 0))))?;
        let bytes = browser.count(Duration::from_secs(4)).await?;
        assert!((WINDOW / 2..=WINDOW).contains(&bytes), "{bytes}");
        let mut talk = Talk::begin(&gateway).await?;
        assert!(!talk.has_slot().await?);
        let offer = Identity::generate()?.describe(&[5; 32]);
        let refused = talk.ask(Ask::Offer(offer)).await?;
        assert!(matches!(
            refused,
            Reply::Welcome {
                has_slot: false,
                ..
            }
        ));
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert!(Talk::begin(&gateway).await?.has_slot().await?);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn whatever_a_browser_must_not_say_ends_its_connection_and_no_other() -> anyhow::Result<()> {
    local(async {
        let gateway = gateway(8).await?;
        let mut honest = Browser::connect(&gateway).await?;
        honest.say(Up::Start(None))?;
        honest.message().await?;
        let start = || Up::Start(None).encode();
        let mut group = 0;
        for wrong in [
            vec![vec![9]],
            vec![start(), start()],
            vec![Up::Confirm(0).encode()],
            vec![start(), Up::Confirm(1_000_000).encode()],
        ] {
            let mut browser = Browser::connect(&gateway).await?;
            let what = format!("{:?}", wrong.first().map(|message| &message[..1]));
            for message in wrong {
                browser.rtc.send(message.into())?;
            }
            browser.count(Duration::from_millis(300)).await?;
            // Media would come now if it were still served.
            group += 1;
            gateway
                .cache
                .push(frame(group, 0, Flags::END_OF_GROUP, 1000));
            let bytes = browser.count(Duration::from_millis(300)).await?;
            assert_eq!(bytes, 0, "{what}");
        }
        assert!(honest.count(Duration::from_millis(300)).await? > 1000);
        Ok(())
    })
    .await
}
