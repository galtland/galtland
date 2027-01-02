// SPDX-License-Identifier: AGPL-3.0-only

//! A gateway against browsers that behave and that do not. A simulated browser has only the relay for iroh, like a real
//! one, and speaks WebRTC over loopback or not at all.

use std::cell::Cell;
use std::net::Ipv4Addr;
use std::path::Path;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use galtcli::browsers::client::{Browser, Talk};
use galtcli::browsers::rtc::Identity;
use galtcli::browsers::{self, Config};
use galtcli::cache::LiveCache;
use galtcli::line::Upload;
use galtcli::net::{NetConfig, bind, home_relay, is_located, now_us, read_control};
use galtcli::node;
use galtcli::relays::Relays;
use galtcore::browser::{self, Ask, CONFIRM_EVERY, Down, Received, Receiver, Reply, Up, WINDOW};
use galtcore::frame::{Flags, Frame, Position};
use galtcore::id::{BroadcastId, ChannelKey, PeerId, Track};
use iroh::RelayUrl;
use iroh_relay::defaults::DEFAULT_RELAY_QUIC_PORT;
use iroh_relay::server::{QuicConfig, RelayConfig, Server, ServerConfig};
use noq::rustls;
use noq::rustls::pki_types::PrivatePkcs8KeyDer;
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout};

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
    relays: Relays,
    name: browser::Gateway,
    cache: Arc<LiveCache>,
    upload: Arc<Upload>,
    serving: JoinHandle<anyhow::Result<()>>,
}

/// The gateway has one task for all browsers, which stays on one thread.
fn spawn(
    run: impl Future<Output = anyhow::Result<()>> + 'static,
) -> JoinHandle<anyhow::Result<()>> {
    tokio::task::spawn_local(run)
}

async fn gateway(slots: u8) -> anyhow::Result<Gateway> {
    let (relay, url) = relay(Ipv4Addr::LOCALHOST).await?;
    gateway_at(relay, Relays::new([url]), slots).await
}

async fn relay(ip: Ipv4Addr) -> anyhow::Result<(Server, RelayUrl)> {
    let mut config = ServerConfig::default();
    config.relay = Some(RelayConfig::new((ip, 0)));
    let relay = Server::spawn(config).await?;
    let addr = relay.http_addr().context("the relay does not listen")?;
    Ok((relay, format!("http://{addr}").parse()?))
}

async fn gateway_at(relay: Server, relays: Relays, slots: u8) -> anyhow::Result<Gateway> {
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
    let upload = Arc::new(Upload::new(4_000_000, slots, true, Some((0, slots))));
    let config = Config {
        track: track(),
        upload: upload.clone(),
        bind: None,
        relays: relays.clone(),
        root: None,
        router: None,
        spoil: None,
    };
    let name = browser::Gateway {
        peer: PeerId(*endpoint.id().as_bytes()),
        relay: home_relay(&endpoint),
    };
    let shared = cache.clone();
    let serving = spawn(async move {
        let browsers = browsers::run(&endpoint, config, shared.clone(), received);
        let (node, browsers) =
            tokio::join!(node::run(&endpoint, node, shared.clone(), |_| {}), browsers);
        node.and(browsers)
    });
    Ok(Gateway {
        _relay: relay,
        relays,
        name,
        cache,
        upload,
        serving,
    })
}

impl Gateway {
    async fn talk(&self) -> anyhow::Result<Talk> {
        Talk::begin(&self.relays, self.name).await
    }

    async fn has_slot(&self) -> anyhow::Result<bool> {
        self.talk().await?.has_slot(track()).await
    }

    async fn browser(&self) -> anyhow::Result<Browser> {
        Browser::connect(&self.relays, self.name, track()).await
    }

    /// The broadcast goes on until the test ends.
    fn go_on(&self) {
        let cache = self.cache.clone();
        tokio::task::spawn_local(async move {
            for group in 0.. {
                cache.push(frame(group, 0, Flags::END_OF_GROUP, 1000));
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        });
    }

    /// One that watches from this address. Returns it with its first message.
    async fn watcher(&self, from: [u8; 4]) -> anyhow::Result<Browser> {
        let socket = UdpSocket::bind((Ipv4Addr::from(from), 0)).await?;
        let connects = Browser::connect_by(&self.relays, self.name, track(), false, socket, None);
        let mut browser = timeout(Duration::from_secs(5), connects).await??;
        browser.say(Up::Start(None))?;
        timeout(Duration::from_secs(5), browser.message()).await??;
        Ok(browser)
    }
}

/// Goes on watching, and returns when something of the stream came last.
fn watches(mut browser: Browser) -> Rc<Cell<Instant>> {
    let heard = Rc::new(Cell::new(Instant::now()));
    let hears = heard.clone();
    tokio::task::spawn_local(async move {
        while let Ok(message) = browser.message().await {
            if matches!(Down::decode(&message), Some(Down::Frame { .. })) {
                hears.set(Instant::now());
            }
        }
    });
    heard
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
        let mut browser = gateway.browser().await?;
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

/// One of its relays is gone, and the other tells it late. A browser that got an answer without the address would only try
/// again after seconds.
#[tokio::test]
async fn the_first_browser_learns_the_address_of_a_new_gateway() -> anyhow::Result<()> {
    const HERE: Ipv4Addr = Ipv4Addr::new(127, 0, 0, 77);

    local(async {
        let made = rcgen::generate_simple_self_signed([HERE.to_string()])?;
        let ca = Path::new(env!("CARGO_TARGET_TMPDIR")).join("new-gateway.der");
        std::fs::write(&ca, made.cert.der())?;
        let key = PrivatePkcs8KeyDer::from(made.signing_key.serialize_der());
        let tls = rustls::ServerConfig::builder_with_provider(iroh_relay::tls::default_provider())
            .with_safe_default_protocol_versions()?
            .with_no_client_auth()
            .with_single_cert(vec![made.cert.der().clone()], key.into())?;

        let (relay, url) = relay(HERE).await?;
        let relays = Relays::new(["http://127.0.0.78:9".parse()?, url]).with_ca(&ca)?;
        let gateway = gateway_at(relay, relays, 1).await?;
        let mut talk = gateway.talk().await?;
        let telling = async {
            tokio::time::sleep(Duration::from_millis(200)).await;
            let mut quic = QuicConfig::new((HERE, DEFAULT_RELAY_QUIC_PORT));
            quic.server_config = Some(tls);
            let mut config = ServerConfig::default();
            config.quic = Some(quic);
            anyhow::Ok(Server::spawn(config).await?)
        };
        let offer = Identity::generate()?.describe(&[5; 32]);
        let begun = Instant::now();
        let asking = async {
            talk.tell(Ask::Offer(offer, false)).await?;
            Ok(read_control(&mut talk.answers).await?)
        };
        let (telling, answer) = tokio::try_join!(telling, asking)?;
        // Only a relay can have told this one. A browser would refuse it, so this looks at the bytes: 4, the address and
        // the port.
        let told = [4, 127, 0, 0, 1];
        let place = answer.windows(told.len()).position(|bytes| bytes == told);
        let after = begun.elapsed();
        let place = place.with_context(|| format!("it was not told after {after:?}"))?;
        let port = u16::from_be_bytes([answer[place + 5], answer[place + 6]]);

        // When this relay has restarted, the gateway asks it again.
        telling.shutdown().await?;
        let next = UdpSocket::bind((HERE, DEFAULT_RELAY_QUIC_PORT)).await?;
        let asks = async {
            let mut packet = [0; 2048];
            loop {
                let (_, from) = next.recv_from(&mut packet).await?;
                // The first packet of a QUIC connection.
                if from.port() == port && packet[0] & 0xf0 == 0xc0 {
                    return anyhow::Ok(());
                }
            }
        };
        let asked = timeout(Duration::from_secs(10), asks).await;
        asked.context("it does not ask again")??;
        Ok(())
    })
    .await
}

/// With a VPN, for one, there are two ways, and each side chooses its own.
#[tokio::test]
async fn a_browser_may_send_by_another_way_than_the_gateway() -> anyhow::Result<()> {
    local(async {
        let gateway = gateway(1).await?;
        let socket = UdpSocket::bind("0.0.0.0:0").await?;
        let detour = Some(UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await?);
        let connects =
            Browser::connect_by(&gateway.relays, gateway.name, track(), true, socket, detour);
        let mut browser = timeout(Duration::from_secs(5), connects)
            .await
            .context("no connection")??;
        gateway.cache.push(frame(0, 0, Flags::NONE, 1000));
        timeout(Duration::from_secs(5), browser.message()).await??;
        Ok(())
    })
    .await
}

/// All that a stranger gets who never comes to the direct path.
#[tokio::test]
async fn no_media_goes_through_the_relay() -> anyhow::Result<()> {
    local(async {
        let gateway = gateway(1).await?;
        gateway.cache.push(frame(0, 0, Flags::NONE, 1_000_000));
        let mut talk = gateway.talk().await?;
        let offer = Identity::generate()?.describe(&[5; 32]);
        let answer = talk.ask(Ask::Offer(offer, false)).await?;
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
        let mut browser = gateway.browser().await?;
        for group in 0..4 {
            let frame = frame(group, 0, Flags::END_OF_GROUP, WINDOW as usize / 2 - 1000);
            gateway.cache.push(frame);
        }
        // It has no slot before it asks for the stream.
        assert!(gateway.has_slot().await?);
        browser.say(Up::Start(Some((0, 0))))?;
        let bytes = browser.count(Duration::from_secs(4)).await?;
        assert!((WINDOW / 2..=WINDOW).contains(&bytes), "{bytes}");
        let mut talk = gateway.talk().await?;
        let push = |group| {
            gateway
                .cache
                .push(frame(group, 0, Flags::END_OF_GROUP, 1000))
        };
        push(4);
        assert!(!talk.has_slot(track()).await?);
        let offer = Identity::generate()?.describe(&[5; 32]);
        let refused = talk.ask(Ask::Offer(offer, false)).await?;
        assert!(matches!(
            refused,
            Reply::Welcome {
                has_slot: false,
                ..
            }
        ));
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert!(!gateway.has_slot().await?, "nothing comes any more");
        push(5);
        assert!(gateway.has_slot().await?);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_browser_cannot_keep_its_slot_by_confirming_hardly_anything() -> anyhow::Result<()> {
    local(async {
        let gateway = gateway(1).await?;
        let mut browser = gateway.browser().await?;
        gateway.go_on();
        browser.say(Up::Start(None))?;
        // It owes nothing yet.
        browser.count(Duration::from_secs(1)).await?;
        let frame = frame(
            1_000_000,
            0,
            Flags::END_OF_GROUP,
            WINDOW as usize / 2 - 1000,
        );
        gateway.cache.push(frame);
        // Each twice, so half of them say nothing new.
        for second in 0..12 {
            if browser.say(Up::Confirm(second / 2)).is_err()
                || browser.count(Duration::from_secs(1)).await.is_err()
            {
                break;
            }
        }
        assert!(gateway.has_slot().await?);
        Ok(())
    })
    .await
}

/// It would cost nothing to keep a slot that way. This one asks before there is a stream.
#[tokio::test]
async fn a_browser_cannot_keep_its_slot_by_waiting_for_what_never_comes() -> anyhow::Result<()> {
    local(async {
        let gateway = gateway(1).await?;
        let mut browser = gateway.browser().await?;
        browser.say(Up::Start(Some((1_000_000, 0))))?;
        browser.count(Duration::from_secs(1)).await?;
        assert!(!gateway.has_slot().await?);
        gateway.go_on();
        for _ in 0..10 {
            let _ = browser.say(Up::Confirm(0));
            let _ = browser.count(Duration::from_secs(1)).await;
        }
        assert!(gateway.has_slot().await?, "it still has the slot");
        Ok(())
    })
    .await
}

/// It answers every check of the path, and takes in nothing that comes by it.
#[tokio::test]
async fn a_browser_cannot_keep_its_slot_by_taking_nothing_in() -> anyhow::Result<()> {
    local(async {
        let gateway = gateway(1).await?;
        let socket = std::net::UdpSocket::bind("0.0.0.0:0")?;
        socket.set_nonblocking(true)?;
        let (own, socket) = (socket.try_clone()?, UdpSocket::from_std(socket)?);
        let connects =
            Browser::connect_by(&gateway.relays, gateway.name, track(), true, socket, None);
        let mut browser = timeout(Duration::from_secs(5), connects).await??;
        gateway.cache.push(frame(0, 0, Flags::END_OF_GROUP, 10_000));
        timeout(Duration::from_secs(5), browser.message()).await??;
        let is_check = |packet: &[u8]| packet.first().is_some_and(|first| *first < 4);
        let mut buffer = [0; 2048];
        for step in 1..=1200 {
            if step % 10 == 0 {
                let frame = frame(step / 10, 0, Flags::END_OF_GROUP, 10_000);
                gateway.cache.push(frame);
            }
            if step == 500 {
                assert!(!gateway.has_slot().await?);
            }
            let now = Instant::now().into_std();
            while let Ok((len, source)) = own.recv_from(&mut buffer) {
                if is_check(&buffer[..len]) {
                    browser.rtc.receive(&buffer[..len], source, now)?;
                }
            }
            for (to, packet) in &browser.rtc.poll(now)?.packets {
                if is_check(packet) {
                    own.send_to(packet, to)?;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(gateway.has_slot().await?, "it still has the slot");
        Ok(())
    })
    .await
}

/// After a change of gateway, the new one can be a little behind. Then the publisher's line can be dead for a while.
#[tokio::test]
async fn a_browser_that_is_ahead_gets_what_it_asked_for() -> anyhow::Result<()> {
    local(async {
        let gateway = gateway(1).await?;
        let push = |group| {
            let frame = frame(group, 0, Flags::END_OF_GROUP, 1000);
            gateway.cache.push(frame);
        };
        push(0);
        let mut browser = gateway.browser().await?;
        browser.say(Up::Start(Some((3, 0))))?;
        for (group, pause) in [(1, 500), (2, 9_000), (3, 500)] {
            // Only names of other gateways.
            let bytes = browser.count(Duration::from_millis(pause)).await?;
            assert!(bytes < 1000, "{bytes} before group {group}");
            push(group);
        }
        let message = timeout(Duration::from_secs(5), browser.message()).await??;
        let down = Down::decode(&message);
        assert!(matches!(down, Some(Down::Frame { group: 3, .. })));
        Ok(())
    })
    .await
}

#[tokio::test]
async fn an_offer_that_is_refused_leaves_the_old_connection() -> anyhow::Result<()> {
    local(async {
        let gateway = gateway(1).await?;
        gateway.go_on();
        let mut talk = gateway.talk().await?;
        let socket = UdpSocket::bind("127.0.0.1:0").await?;
        let connects = Browser::connect_through(&mut talk, track(), true, socket, None);
        let mut browser = timeout(Duration::from_secs(5), connects).await??;
        browser.message().await?;
        // It can be read, but ICE takes no such address.
        let mut offer = Identity::generate()?.describe(&[5; 32]);
        offer.addrs.push("169.254.0.1:9".parse()?);
        let refused = talk.ask(Ask::Offer(offer.clone(), false)).await?;
        assert!(matches!(refused, Reply::Welcome { .. }), "{refused:?}");
        browser.count(Duration::from_millis(500)).await?;
        assert!(browser.count(Duration::from_secs(1)).await? > 0);
        // It has the only slot, and may still come back.
        assert!(!gateway.has_slot().await?);
        assert!(talk.has_slot(track()).await?);
        offer.addrs.clear();
        let accepted = talk.ask(Ask::Offer(offer, false)).await?;
        assert!(matches!(accepted, Reply::Answer(_)), "{accepted:?}");
        Ok(())
    })
    .await
}

#[tokio::test]
async fn an_address_has_every_slot_only_until_another_one_comes() -> anyhow::Result<()> {
    local(async {
        let (many, other) = ([127, 0, 0, 1], [127, 0, 0, 2]);
        let gateway = gateway(3).await?;
        gateway.go_on();
        let first = watches(gateway.watcher(many).await?);
        let second = watches(gateway.watcher(many).await?);
        let third = watches(gateway.watcher(many).await?);
        assert!(!gateway.upload.has_turned_browser_away());
        assert!(gateway.watcher(many).await.is_err());
        assert!(gateway.upload.has_turned_browser_away());
        assert_eq!(gateway.upload.most_browsers(), Some(3));
        let fourth = watches(gateway.watcher(other).await?);
        // Now it is one against two, and nobody gains by a change.
        assert!(gateway.watcher(other).await.is_err());
        assert!(gateway.watcher(many).await.is_err());
        // The last to come had to leave.
        let begun = Instant::now();
        tokio::time::sleep(Duration::from_secs(1)).await;
        for heard in [first, second, fourth] {
            assert!(heard.get() > begun);
        }
        assert!(third.get() < begun);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn those_who_never_come_keep_nobody_out() -> anyhow::Result<()> {
    local(async {
        let gateway = gateway(1).await?;
        gateway.go_on();
        let mut absent = Vec::new();
        for _ in 0..200 {
            let mut talk = gateway.talk().await?;
            let offer = Identity::generate()?.describe(&[5; 32]);
            talk.ask(Ask::Offer(offer, false)).await?;
            absent.push(talk);
        }
        gateway.watcher([127, 0, 0, 1]).await?;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_browser_may_send_many_packets_at_once() -> anyhow::Result<()> {
    local(async {
        let gateway = gateway(1).await?;
        let mut browser = gateway.browser().await?;
        browser.say(Up::Start(None))?;
        // The gateway runs on this thread, so it finds them all together.
        for _ in 0..100 {
            browser.say(Up::Confirm(0))?;
            browser.work().await?;
        }
        // It has read them all before there is anything to send.
        browser.count(Duration::from_millis(500)).await?;
        gateway.cache.push(frame(0, 0, Flags::END_OF_GROUP, 1000));
        let bytes = browser.count(Duration::from_secs(1)).await?;
        assert!(bytes > 1000, "{bytes}");
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_browser_hears_only_of_gateways_that_have_a_slot() -> anyhow::Result<()> {
    local(async {
        let gateway = gateway(1).await?;
        // For tests of networks, so that this disturbs nobody.
        let addrs = [1, 2].map(|port| ([198, 18, 0, 1], port).into());
        let mut free = Vec::new();
        for (has_slot, helper) in [true, false].into_iter().zip(addrs) {
            let mut other = gateway.talk().await?;
            let announce = Ask::Announce {
                track: track(),
                has_slot,
                relay: None,
                helper: Some(helper),
            };
            other.ask(announce).await?;
            // The publisher notes it when it has seen where it comes from, or gives up on that.
            timeout(Duration::from_secs(5), other.conn.closed()).await?;
            free.extend(has_slot.then(|| PeerId(*other.endpoint.id().as_bytes())));
        }
        let mut talk = gateway.talk().await?;
        let Reply::Welcome {
            others, helpers, ..
        } = talk.ask(Ask::Hello(track())).await?
        else {
            anyhow::bail!("no welcome");
        };
        let others: Vec<PeerId> = others.iter().map(|gateway| gateway.peer).collect();
        assert_eq!(others, free);
        // Nobody answered at the addresses that they named, so browsers do not hear of them.
        assert_eq!(helpers, []);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn whatever_a_browser_must_not_say_ends_its_connection_and_no_other() -> anyhow::Result<()> {
    local(async {
        let gateway = gateway(8).await?;
        let mut honest = gateway.browser().await?;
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
            let push = |group| {
                gateway
                    .cache
                    .push(frame(group, 0, Flags::END_OF_GROUP, 1000))
            };
            push(group);
            let mut browser = gateway.browser().await?;
            let what = format!("{:?}", wrong.first().map(|message| &message[..1]));
            for message in wrong {
                browser.rtc.send(message.into())?;
            }
            browser.count(Duration::from_millis(300)).await?;
            // Media would come now if it were still served.
            push(group + 1);
            group += 2;
            let bytes = browser.count(Duration::from_millis(300)).await?;
            assert_eq!(bytes, 0, "{what}");
        }
        assert!(honest.count(Duration::from_millis(300)).await? > 1000);
        Ok(())
    })
    .await
}
