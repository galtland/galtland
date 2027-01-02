// SPDX-License-Identifier: AGPL-3.0-only

//! What nodes do and do not do through a relay server. The other side has no sockets of its own here, so that the path
//! to it can never become direct.

use std::net::Ipv4Addr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use galtcli::cache::LiveCache;
use galtcli::net::{
    CLOSE_DONE, CLOSE_VIOLATION, NetConfig, becomes_direct, bind, home_relay, is_located, now_us,
    read_control, write_control,
};
use galtcli::node::{self, Config, Observed};
use galtcli::relays::Relays;
use galtcore::frame::{Flags, Frame, Position};
use galtcore::id::{BroadcastId, ChannelKey, PeerId, RelayId, Track};
use galtcore::link::Candidate;
use galtcore::wire::{ALPN, Ask, Notice, NoticeKind, Reach, Request, Want, encode_group_header};
use iroh::endpoint::{Connection, ConnectionError, IncomingAddr, presets};
use iroh::{Endpoint, EndpointAddr, RelayMode, RelayUrl};
use iroh_relay::server::{RelayConfig, Server, ServerConfig};
use tokio::sync::mpsc;
use tokio::time::{sleep, timeout};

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

fn frame() -> Frame {
    frame_at(0, 0, Flags::END_OF_GROUP)
}

fn frame_at(group: u64, frame: u32, flags: Flags) -> Frame {
    let position = Position {
        group,
        frame,
        timestamp_us: now_us(),
        flags,
    };
    Frame::sign(&key(), &track(), position, "video".into())
}

async fn relay() -> anyhow::Result<(Server, RelayUrl)> {
    let mut config = ServerConfig::default();
    config.relay = Some(RelayConfig::new((Ipv4Addr::LOCALHOST, 0)));
    let server = Server::spawn(config).await?;
    let addr = server.http_addr().context("the relay does not listen")?;
    Ok((server, format!("http://{addr}").parse()?))
}

/// An endpoint that has nothing but the relay.
async fn relay_only(url: &RelayUrl) -> anyhow::Result<Endpoint> {
    let endpoint = Endpoint::builder(presets::Minimal)
        .clear_ip_transports()
        .relay_mode(RelayMode::custom([url.clone()]))
        .alpns(vec![ALPN.to_vec()])
        .bind()
        .await?;
    endpoint.online().await;
    Ok(endpoint)
}

async fn node(url: &RelayUrl) -> anyhow::Result<Endpoint> {
    let endpoint = bind(NetConfig {
        bind: Some((Ipv4Addr::LOCALHOST, 0).into()),
        relays: Relays::new([url.clone()]),
        ..NetConfig::default()
    });
    let endpoint = endpoint.await?;
    timeout(Duration::from_secs(10), is_located(&endpoint)).await?;
    Ok(endpoint)
}

fn config(url: &RelayUrl, root: Option<&Endpoint>) -> Config {
    let root = root.map(|root| Candidate {
        peer: PeerId(*root.id().as_bytes()),
        relay: home_relay(root),
        addrs: Vec::new(),
    });
    Config {
        relays: Relays::new([url.clone()]),
        ..Config::new(track(), root, 2)
    }
}

/// Everything there is to stop a stranger that claims to be ready for media.
#[tokio::test]
async fn a_parent_sends_no_media_through_a_relay() -> anyhow::Result<()> {
    let (_server, url) = relay().await?;
    let publisher = node(&url).await?;
    let cache = Arc::new(LiveCache::default());
    cache.push(frame());
    let greedy = relay_only(&url).await?;
    let asks = async {
        let to = EndpointAddr::new(publisher.id()).with_relay_url(url.clone());
        let conn = greedy.connect(to, ALPN).await?;
        let (mut requests, mut answers) = conn.open_bi().await?;
        let ask = Ask {
            want: Want::Stream,
            slots: 0,
            reach: Reach::Usual,
            relay: None,
            accused: Vec::new(),
        };
        let request = Request {
            track: track(),
            ask,
            resume: None,
        };
        write_control(&mut requests, &request.encode()).await?;
        let answer = Notice::decode(&read_control(&mut answers).await?).context("no answer")?;
        assert_eq!(answer.kind, NoticeKind::Accepted);
        // Longer than a parent waits for a direct path.
        let media = timeout(Duration::from_secs(7), conn.accept_uni()).await;
        assert!(!matches!(media, Ok(Ok(_))), "media came through the relay");
        anyhow::Ok(())
    };
    tokio::select! {
        ended = node::run(&publisher, config(&url, None), cache.clone(), |_| {}) => ended?,
        asked = asks => return asked,
    }
    anyhow::bail!("the publisher stopped")
}

#[tokio::test]
async fn a_viewer_takes_no_media_through_a_relay() -> anyhow::Result<()> {
    let (_server, url) = relay().await?;
    let (parent, viewer) = (relay_only(&url).await?, node(&url).await?);
    let offers = async {
        let conn = parent.accept().await.context("closed")?.await?;
        let (mut answers, mut requests) = conn.accept_bi().await?;
        let request = Request::decode(&read_control(&mut requests).await?).context("no request")?;
        assert_eq!(request.ask.want, Want::Slot);
        let free = Notice {
            kind: NoticeKind::Free,
            path: vec![PeerId(*parent.id().as_bytes())],
            candidates: Vec::new(),
            complete_us: 0,
            clock_us: now_us(),
        };
        write_control(&mut answers, &free.encode()).await?;
        let frame = frame();
        let mut stream = conn.open_uni().await?;
        stream.write_all(&encode_group_header(0, 0, 0)).await?;
        stream
            .write_all(&[frame.header().as_ref(), frame.payload()].concat())
            .await?;
        stream.finish()?;
        anyhow::Ok(conn.closed().await)
    };
    let mut played = 0;
    let watches = node::run(
        &viewer,
        config(&url, Some(&parent)),
        Arc::default(),
        |seen| {
            played += u32::from(matches!(seen, Observed::Frame(_)));
        },
    );
    let both = async { tokio::join!(watches, offers) };
    let (watched, closed) = timeout(Duration::from_secs(10), both).await?;
    assert!(watched.is_err(), "the viewer reported success");
    let closed = closed?;
    assert_eq!(played, 0);
    assert!(
        matches!(&closed, ConnectionError::ApplicationClosed(why) if why.error_code == CLOSE_VIOLATION),
        "{closed}"
    );
    Ok(())
}

/// The next connection to the same node can then use that path.
#[tokio::test]
async fn a_refused_viewer_stays_until_there_is_a_path() -> anyhow::Result<()> {
    let (_server, url) = relay().await?;
    let (parent, viewer) = (relay_only(&url).await?, node(&url).await?);
    let refuses = async {
        let conn = parent.accept().await.context("closed")?.await?;
        let (mut answers, mut requests) = conn.accept_bi().await?;
        read_control(&mut requests).await?;
        let refused = Notice {
            kind: NoticeKind::Refused,
            path: vec![PeerId(*parent.id().as_bytes())],
            candidates: Vec::new(),
            complete_us: 0,
            clock_us: now_us(),
        };
        write_control(&mut answers, &refused.encode()).await?;
        // Its streams stay open too: a real parent leaves when they end.
        let stays = timeout(Duration::from_secs(1), read_control(&mut requests)).await;
        assert!(stays.is_err(), "it left at once: {stays:?}");
        timeout(Duration::from_secs(5), conn.closed()).await?;
        anyhow::Ok(())
    };
    tokio::select! {
        ended = node::run(&viewer, config(&url, Some(&parent)), Arc::default(), |_| {}) => ended,
        refused = refuses => refused,
    }
}

/// Takes connections only through the relay, and says when each is gone. The viewer also tries the way that it found
/// before, and at a real line the relay can be faster.
async fn accept_relayed(parent: &Endpoint, gone: mpsc::UnboundedSender<()>) -> anyhow::Result<()> {
    while let Some(incoming) = parent.accept().await {
        if matches!(incoming.remote_addr(), IncomingAddr::Ip(_)) {
            incoming.ignore();
            continue;
        }
        let gone = gone.clone();
        tokio::spawn(async move {
            if let Ok(conn) = incoming.await {
                conn.closed().await;
                let _ = gone.send(());
            }
        });
    }
    anyhow::bail!("the parent takes no more connections")
}

/// Ends the connection, and waits until both sides know.
async fn end(conn: &Connection, gone: &mut mpsc::UnboundedReceiver<()>) -> anyhow::Result<()> {
    conn.close(CLOSE_DONE, b"");
    let both = async { tokio::join!(conn.closed(), gone.recv()) };
    let (_, heard) = timeout(Duration::from_secs(5), both).await?;
    heard.context("the parent is gone")?;
    // iroh hears of it a little later.
    sleep(Duration::from_millis(200)).await;
    Ok(())
}

/// A node whose line was dead for a moment gives up on the first connection, and needs the next one at once.
#[tokio::test]
async fn the_next_connection_finds_a_direct_path_as_soon() -> anyhow::Result<()> {
    let (_server, url) = relay().await?;
    let (parent, viewer) = (node(&url).await?, node(&url).await?);
    let (sender, mut gone) = mpsc::unbounded_channel();
    let connects = async {
        let addr = EndpointAddr::new(parent.id()).with_relay_url(url.clone());
        for attempt in 0..3 {
            let conn = viewer.connect(addr.clone(), ALPN).await?;
            let direct = timeout(Duration::from_secs(2), becomes_direct(&conn)).await;
            direct.with_context(|| format!("attempt {attempt} has no direct path"))?;
            end(&conn, &mut gone).await?;
        }
        anyhow::Ok(())
    };
    tokio::select! {
        ended = accept_relayed(&parent, sender) => ended,
        done = connects => done,
    }
}

/// The next ones can be there before the first one is given up, and then they must not depend on what that one began. The
/// other side has no address here, so each attempt is in vain, and only their number says who made one.
#[tokio::test]
async fn a_connection_that_is_left_looks_for_a_direct_path_at_once() -> anyhow::Result<()> {
    let (_server, url) = relay().await?;
    let (parent, viewer) = (relay_only(&url).await?, node(&url).await?);
    let (sender, mut gone) = mpsc::unbounded_channel();
    let attempts = || viewer.metrics().socket.holepunch_attempts.get();
    let connects = async {
        let addr = EndpointAddr::new(parent.id()).with_relay_url(url.clone());
        let connect = || viewer.connect(addr.clone(), ALPN);
        for round in 0..5 {
            let first = connect().await?;
            sleep(Duration::from_millis(300)).await;
            let before = attempts();
            let (second, third) = (connect().await?, connect().await?);
            sleep(Duration::from_millis(300)).await;
            assert_eq!(attempts(), before, "round {round}: one is enough");
            first.close(CLOSE_DONE, b"");
            second.close(CLOSE_DONE, b"");
            // Well before the pause after the first attempt is over.
            sleep(Duration::from_secs(1)).await;
            assert_eq!(attempts(), before + 1, "round {round}: after the first one");
            // Only if the one that is left made it, and not a closed one in vain, is it enough for the next as well.
            let fourth = connect().await?;
            sleep(Duration::from_millis(300)).await;
            assert_eq!(attempts(), before + 1, "round {round}: for the next");
            for _ in 0..2 {
                let heard = timeout(Duration::from_secs(5), gone.recv()).await?;
                heard.context("the parent is gone")?;
            }
            end(&third, &mut gone).await?;
            end(&fourth, &mut gone).await?;
        }
        anyhow::Ok(())
    };
    tokio::select! {
        ended = accept_relayed(&parent, sender) => ended,
        done = connects => done,
    }
}

/// The relay brings two nodes together, and one that cannot do without it is told.
#[tokio::test]
async fn the_stream_needs_a_direct_path_that_a_relay_helps_to_find() -> anyhow::Result<()> {
    let (_server, url) = relay().await?;
    let (publisher, viewer) = (node(&url).await?, node(&url).await?);
    let blocked = relay_only(&url).await?;
    let cache = Arc::new(LiveCache::default());
    cache.push(frame());
    let (first, played) = tokio::sync::oneshot::channel();
    let mut first = Some(first);
    let watches = node::run(
        &viewer,
        config(&url, Some(&publisher)),
        Arc::default(),
        |seen| {
            if matches!(seen, Observed::Frame(_)) {
                first.take().map(|first| first.send(()));
            }
        },
    );
    let fails = node::run(
        &blocked,
        config(&url, Some(&publisher)),
        Arc::default(),
        |seen| {
            assert!(!matches!(seen, Observed::Frame(_)));
        },
    );
    let both = async {
        let fails = timeout(Duration::from_secs(40), fails);
        let (played, failed) = tokio::join!(timeout(Duration::from_secs(10), played), fails);
        played.context("the viewer got nothing")??;
        let failed = failed.context("the blocked viewer keeps trying")?;
        let why = failed
            .err()
            .context("the blocked viewer reported success")?;
        assert!(why.to_string().starts_with("no direct connection"), "{why}");
        anyhow::Ok(())
    };
    tokio::select! {
        ended = node::run(&publisher, config(&url, None), cache, |_| {}) => ended?,
        ended = watches => ended?,
        done = both => return done,
    }
    anyhow::bail!("a node stopped too early")
}

/// The publisher leaves once all of the stream has arrived, which is before a busy viewer has looked at it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_busy_viewer_gets_the_last_frames() -> anyhow::Result<()> {
    const FRAMES: u32 = 500;

    // The end is in the second group, or in the only one.
    for last in [1, 0] {
        let (_server, url) = relay().await?;
        let (publisher, viewer) = (node(&url).await?, node(&url).await?);
        let cache = Arc::new(LiveCache::default());
        if last == 1 {
            cache.push(frame());
        }
        let mut seen = 0;
        let watches = node::run(
            &viewer,
            config(&url, Some(&publisher)),
            Arc::default(),
            |observed| {
                let is_time = match observed {
                    Observed::Parent(_) => last == 0,
                    Observed::Frame(frame) if frame.position().group == last => {
                        seen += 1;
                        std::thread::sleep(Duration::from_millis(1));
                        false
                    }
                    Observed::Frame(_) => true,
                    _ => false,
                };
                if !is_time {
                    return;
                }
                for number in 0..FRAMES {
                    let is_last = number + 1 == FRAMES;
                    let flags = if is_last {
                        Flags::END_OF_BROADCAST
                    } else {
                        Flags::NONE
                    };
                    cache.push(frame_at(last, number, flags));
                }
            },
        );
        let publishes = node::run(&publisher, config(&url, None), cache.clone(), |_| {});
        let both = async { tokio::join!(publishes, watches) };
        let ended = timeout(Duration::from_secs(20), both).await;
        let (published, watched) = ended.with_context(|| format!("no end of group {last}"))?;
        published?;
        watched?;
        assert_eq!(seen, FRAMES, "group {last}");
    }
    Ok(())
}

/// The answer, the only group and the end of the connection are there before the viewer looks at any of them.
#[tokio::test]
async fn a_stream_that_comes_all_at_once_is_seen_to_its_end() -> anyhow::Result<()> {
    let (_server, url) = relay().await?;
    let viewer = node(&url).await?;
    let (found, parent) = tokio::sync::oneshot::channel();
    let (blocks, is_blocked) = std::sync::mpsc::channel::<()>();
    let (block, mut may_block) = tokio::sync::mpsc::channel::<()>(1);
    let sends = async move {
        let parent = node(&url).await?;
        let me = PeerId(*parent.id().as_bytes());
        let _ = found.send(config(&url, Some(&parent)));
        let conn = parent.accept().await.context("closed")?.await?;
        let (mut answers, mut requests) = conn.accept_bi().await?;
        let notice = |kind| Notice {
            kind,
            path: vec![me],
            candidates: Vec::new(),
            complete_us: 0,
            clock_us: now_us(),
        };
        loop {
            let request = Request::decode(&read_control(&mut requests).await?);
            if request.context("no request")?.ask.want == Want::Stream {
                break;
            }
            write_control(&mut answers, &notice(NoticeKind::Free).encode()).await?;
        }
        block.send(()).await?;
        tokio::task::spawn_blocking(move || is_blocked.recv()).await??;
        write_control(&mut answers, &notice(NoticeKind::Accepted).encode()).await?;
        let mut group = conn.open_uni().await?;
        let frame = frame_at(0, 0, Flags::END_OF_BROADCAST);
        group.write_all(&encode_group_header(0, 0, 0)).await?;
        group.write_all(frame.header()).await?;
        group.write_all(frame.payload()).await?;
        group.finish()?;
        answers.finish()?;
        // Long enough to send all that, and shorter than the viewer sleeps.
        tokio::time::sleep(Duration::from_millis(100)).await;
        conn.close(CLOSE_DONE, b"");
        parent.close().await;
        anyhow::Ok(())
    };
    // Whatever the parent does goes on while this thread, which has all of the viewer, stands still.
    let sends = std::thread::spawn(move || {
        let runtime = tokio::runtime::Runtime::new()?;
        runtime.block_on(sends)
    });
    let mut seen = 0;
    let watches = node::run(&viewer, parent.await?, Arc::default(), |observed| {
        seen += u32::from(matches!(observed, Observed::Frame(_)));
    });
    let stands_still = async {
        may_block.recv().await.context("nobody asked")?;
        blocks.send(())?;
        std::thread::sleep(Duration::from_millis(500));
        std::future::pending::<anyhow::Result<()>>().await
    };
    let ended = timeout(Duration::from_secs(10), async {
        tokio::select! {
            ended = watches => ended,
            ended = stands_still => ended,
        }
    });
    ended.await.context("it does not see the end")??;
    assert_eq!(seen, 1);
    let sent = tokio::task::spawn_blocking(move || sends.join()).await?;
    sent.map_err(|_| anyhow::anyhow!("the parent crashed"))?
}

/// Somebody at the viewer's own address has taken all places for direct connections, so it cannot have one. It gets in
/// through the relay, without being refused because of the other way.
#[tokio::test]
async fn a_flood_does_not_stop_who_comes_directly_and_through_a_relay() -> anyhow::Result<()> {
    let (_server, url) = relay().await?;
    let (publisher, viewer) = (node(&url).await?, node(&url).await?);
    let cache = Arc::new(LiveCache::default());
    let addrs = publisher.bound_sockets();
    let floods = async {
        let mut flood = tokio::task::JoinSet::new();
        let flooder = bind(NetConfig {
            bind: Some((Ipv4Addr::LOCALHOST, 0).into()),
            ..NetConfig::default()
        });
        let flooder = flooder.await?;
        for _ in 0..80 {
            let to = addrs.iter().copied();
            let to = to.fold(
                EndpointAddr::new(publisher.id()),
                EndpointAddr::with_ip_addr,
            );
            let flooder = flooder.clone();
            flood.spawn(async move { flooder.connect(to, ALPN).await });
        }
        let mut held = Vec::new();
        // Those that find no place keep trying.
        let filling = async {
            while let Some(conn) = flood.join_next().await {
                held.extend(conn.into_iter().flatten());
            }
        };
        let _ = timeout(Duration::from_secs(1), filling).await;
        let holding = held.iter().filter(|conn| conn.close_reason().is_none());
        assert_eq!(holding.count(), 64);
        anyhow::Ok((flooder, held, flood))
    };
    let test = async {
        let _flood = floods.await?;
        cache.push(frame());
        let mut config = config(&url, Some(&publisher));
        if let Some(root) = &mut config.root {
            root.addrs = addrs.clone();
        }
        let (first, mut played) = tokio::sync::mpsc::unbounded_channel();
        let watches = node::run(&viewer, config, Arc::default(), |seen| {
            if matches!(seen, Observed::Frame(_)) {
                let _ = first.send(());
            }
        });
        tokio::select! {
            ended = watches => anyhow::bail!("stopped too early: {ended:?}"),
            played = timeout(Duration::from_secs(4), played.recv()) => played.context("kept out")?,
        };
        anyhow::Ok(())
    };
    tokio::select! {
        ended = node::run(&publisher, config(&url, None), cache.clone(), |_| {}) => anyhow::bail!("stopped too early: {ended:?}"),
        done = test => done,
    }
}

#[test]
fn a_relay_outside_the_list_has_no_address() -> anyhow::Result<()> {
    let known: RelayUrl = "https://relay.example/".parse()?;
    let relays = Relays::new([known.clone()]);
    assert_eq!(relays.url(RelayId::of(known.as_str())), Some(&known));
    assert_eq!(relays.url(RelayId::of("https://other.example/")), None);
    Ok(())
}
