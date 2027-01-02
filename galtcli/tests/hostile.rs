// SPDX-License-Identifier: AGPL-3.0-only

//! Real nodes over loopback against peers that misbehave at one hop.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::Context;
use bytes::Bytes;
use galtcli::cache::LiveCache;
use galtcli::child::{GroupJob, send_group};
use galtcli::net::{
    CLOSE_DONE, CLOSE_VIOLATION, MAX_STREAMS, MAX_UNREAD, NetConfig, bind, now_us, read_control,
    write_control,
};
use galtcli::node::{self, Config, Observed};
use galtcore::frame::{FRAME_HEADER_LEN, Flags, Frame, MAX_PAYLOAD, PART_FRAMES, Position};
use galtcore::id::{BroadcastId, ChannelKey, PeerId, Track};
use galtcore::link::Candidate;
use galtcore::receive::{CLOCK_SKEW_US, FORWARD_AGE_US, MAX_AGE_US, Violation};
use galtcore::wire::{ALPN, Ask, Notice, NoticeKind, Reach, Request, Want, encode_group_header};
use iroh::endpoint::{
    Connection, ConnectionError, QuicTransportConfig, ReadError, ReadToEndError, RecvStream,
    SendStream, presets,
};
use iroh::{Endpoint, EndpointAddr, RelayMode};
use tokio::time::{Instant, timeout};

const LIMIT: Duration = Duration::from_secs(20);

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

async fn endpoint() -> anyhow::Result<Endpoint> {
    endpoint_at([127, 0, 0, 1]).await
}

async fn endpoint_at(ip: [u8; 4]) -> anyhow::Result<Endpoint> {
    bind(NetConfig {
        bind: Some((ip, 0).into()),
        ..NetConfig::default()
    })
    .await
}

/// Its peers may open this many control streams, and never send a byte on them.
async fn deaf_endpoint(streams: u8) -> anyhow::Result<Endpoint> {
    let transport = QuicTransportConfig::builder()
        .stream_receive_window(0u8.into())
        .max_concurrent_bidi_streams(streams.into())
        .keep_alive_interval(Duration::from_secs(1))
        .build();
    let builder = Endpoint::builder(presets::Minimal)
        .alpns(vec![ALPN.to_vec()])
        .transport_config(transport)
        .relay_mode(RelayMode::Disabled)
        .clear_ip_transports()
        .bind_addr("127.0.0.1:0")?;
    Ok(builder.bind().await?)
}

fn candidate(endpoint: &Endpoint) -> Candidate {
    Candidate {
        peer: PeerId(*endpoint.id().as_bytes()),
        relay: None,
        addrs: endpoint.bound_sockets(),
    }
}

/// Watches a broadcast from `root`, serving up to `slots` others.
async fn watch(
    endpoint: &Endpoint,
    root: Candidate,
    slots: u8,
    mut play: impl FnMut(&Frame),
) -> anyhow::Result<()> {
    let config = Config::new(track(), Some(root), slots);
    node::run(endpoint, config, Arc::default(), |observed| {
        if let Observed::Frame(frame) = observed {
            play(frame);
        }
    })
    .await
}

/// Publishes what is pushed to `cache`.
async fn publish(endpoint: &Endpoint, cache: &Arc<LiveCache>, slots: u8) -> anyhow::Result<()> {
    let config = Config::new(track(), None, slots);
    node::run(endpoint, config, cache.clone(), |_| {}).await
}

fn notice(kind: NoticeKind) -> Vec<u8> {
    Notice {
        kind,
        path: vec![PeerId([9; 32])],
        candidates: Vec::new(),
        complete_us: 0,
        clock_us: now_us(),
    }
    .encode()
}

fn subscribe() -> Vec<u8> {
    request(0, Vec::new())
}

fn request(slots: u8, accused: Vec<PeerId>) -> Vec<u8> {
    request_for(track(), Want::Stream, slots, accused)
}

fn request_for(track: Track, want: Want, slots: u8, accused: Vec<PeerId>) -> Vec<u8> {
    let ask = Ask {
        want,
        slots,
        reach: Reach::Usual,
        relay: None,
        accused,
    };
    Request {
        track,
        ask,
        resume: None,
    }
    .encode()
}

fn wrong_track() -> Track {
    Track {
        broadcast: BroadcastId(8),
        ..track()
    }
}

fn frame(group: u64, frame: u32, flags: Flags) -> Frame {
    frame_at(now_us(), group, frame, flags)
}

fn frame_at(timestamp_us: u64, group: u64, frame: u32, flags: Flags) -> Frame {
    Frame::sign(
        &key(),
        &track(),
        Position {
            group,
            frame,
            timestamp_us,
            flags,
        },
        payload(group, frame),
    )
}

fn payload(group: u64, frame: u32) -> Bytes {
    format!("{group}/{frame}").into()
}

fn encode(frame: &Frame) -> Vec<u8> {
    [frame.header().as_ref(), frame.payload()].concat()
}

/// A group stream: its header, then raw bytes.
fn stream(track: u8, group: u64, frames: &[Vec<u8>]) -> Vec<u8> {
    resumed_stream(track, group, 0, frames)
}

fn resumed_stream(track: u8, group: u64, first: u32, frames: &[Vec<u8>]) -> Vec<u8> {
    [
        encode_group_header(track, group, first).to_vec(),
        frames.concat(),
    ]
    .concat()
}

/// Accepts one viewer that wants the stream from `resume` on, turning away requests to stand by. Drop the stream only
/// to leave.
async fn accept(
    endpoint: &Endpoint,
    resume: Option<(u64, u32)>,
) -> anyhow::Result<(Connection, SendStream)> {
    loop {
        let incoming = endpoint.accept().await.context("endpoint closed")?;
        // The viewer may have given up on this connection already.
        let Ok(conn) = incoming.accept()?.await else {
            continue;
        };
        let Ok((mut reply, mut requests)) = conn.accept_bi().await else {
            continue;
        };
        let Ok(request) = read_control(&mut requests).await else {
            continue;
        };
        let request = Request::decode(&request).context("no request")?;
        if request.ask.want != Want::Stream {
            let _ = write_control(&mut reply, &notice(NoticeKind::Refused)).await;
            conn.closed().await;
            continue;
        }
        assert_eq!((request.track, request.resume), (track(), resume));
        write_control(&mut reply, &notice(NoticeKind::Accepted)).await?;
        return Ok((conn, reply));
    }
}

/// Accepts one viewer, sends each of `streams` in order and reports how the viewer closed.
async fn serve_raw(endpoint: &Endpoint, streams: Vec<Vec<u8>>) -> anyhow::Result<ConnectionError> {
    let (conn, _reply) = accept(endpoint, None).await?;
    for bytes in streams {
        // The viewer may close the connection at any point from here on.
        let Ok(mut stream) = conn.open_uni().await else {
            break;
        };
        if stream.write_all(&bytes).await.is_ok() && stream.finish().is_ok() {
            let _ = stream.stopped().await;
        }
    }
    Ok(conn.closed().await)
}

/// Dropping either half tells the parent to stop.
type Control = (SendStream, RecvStream);

/// Asks `to` for the stream and waits until it is accepted.
async fn subscribe_to(from: &Endpoint, to: &Endpoint) -> anyhow::Result<(Connection, Control)> {
    let (conn, control, answer) = ask(from, to, subscribe()).await?;
    assert_eq!(answer, NoticeKind::Accepted);
    Ok((conn, control))
}

async fn ask(
    from: &Endpoint,
    to: &Endpoint,
    request: Vec<u8>,
) -> anyhow::Result<(Connection, Control, NoticeKind)> {
    let conn = dial(from, to).await?;
    let (mut requests, mut reply) = conn.open_bi().await?;
    write_control(&mut requests, &request).await?;
    let answer = Notice::decode(&read_control(&mut reply).await?).context("no answer")?;
    Ok((conn, (requests, reply), answer.kind))
}

/// Sends a good group 0, then `bad`. The viewer must play group 0 and nothing else, drop the peer and stay away.
async fn assert_viewer_rejects(
    name: &str,
    why: Violation,
    bad: Vec<Vec<u8>>,
) -> anyhow::Result<()> {
    let (hostile, viewer) = (endpoint().await?, endpoint().await?);
    let good = stream(
        0,
        0,
        &[
            encode(&frame(0, 0, Flags::NONE)),
            encode(&frame(0, 1, Flags::END_OF_GROUP)),
        ],
    );
    let root = candidate(&hostile);
    let mut played = Vec::new();
    let streams = [vec![good], bad].concat();
    let (watched, closed) = timeout(LIMIT, async {
        tokio::join!(
            watch(&viewer, root, 0, |frame| played
                .push(frame.payload().clone())),
            async {
                let closed = serve_raw(&hostile, streams).await;
                // A viewer that only lost the connection would be back within this time.
                let again = timeout(Duration::from_millis(1500), accept(&hostile, None)).await;
                assert!(
                    again.is_err(),
                    "{name}: the viewer came back to a barred peer"
                );
                closed
            }
        )
    })
    .await
    .with_context(|| format!("{name}: the viewer kept the peer"))?;
    assert!(watched.is_err(), "{name}: the viewer reported success");
    assert_eq!(played, [payload(0, 0), payload(0, 1)], "{name}");
    let ConnectionError::ApplicationClosed(closed) = closed? else {
        panic!("{name}: not closed on purpose")
    };
    assert_eq!(closed.error_code, CLOSE_VIOLATION, "{name}");
    assert_eq!(closed.reason, why.to_string(), "{name}");
    Ok(())
}

/// The publisher is honest and only seems to send frames from the future.
#[tokio::test]
async fn a_wrong_clock_is_told_and_blamed_on_nobody() -> anyhow::Result<()> {
    let (publisher, viewer) = (endpoint().await?, endpoint().await?);
    let ahead_us = CLOCK_SKEW_US + 500_000;
    let config = Config::new(track(), Some(candidate(&publisher)), 0);
    let mut barred = 0;
    let watches = node::run(&viewer, config, Arc::default(), |seen| {
        barred += u32::from(matches!(seen, Observed::Barred(..)));
    });
    let serves = async {
        let conn = publisher.accept().await.context("closed")?.await?;
        let (mut answers, _requests) = conn.accept_bi().await?;
        let accepted = Notice {
            clock_us: now_us() + ahead_us,
            ..Notice::decode(&notice(NoticeKind::Accepted)).context("no notice")?
        };
        write_control(&mut answers, &accepted.encode()).await?;
        let frame = frame_at(now_us() + ahead_us, 0, 0, Flags::END_OF_GROUP);
        let mut media = conn.open_uni().await?;
        media.write_all(&stream(0, 0, &[encode(&frame)])).await?;
        anyhow::Ok(conn.closed().await)
    };
    let (told, _) = timeout(Duration::from_secs(10), async {
        tokio::join!(watches, serves)
    })
    .await?;
    let told = told
        .err()
        .context("the viewer reported success")?
        .to_string();
    assert!(
        told.contains("clock is 2.") && told.contains("behind"),
        "{told}"
    );
    assert_eq!(barred, 0);
    Ok(())
}

#[tokio::test]
async fn viewers_reject_bad_media() -> anyhow::Result<()> {
    let ok = |number, flags| encode(&frame(1, number, flags));
    let signed_by = |key: &ChannelKey, track: Track| {
        let position = Position {
            group: 1,
            frame: 0,
            timestamp_us: now_us(),
            flags: Flags::END_OF_GROUP,
        };
        encode(&Frame::sign(key, &track, position, payload(1, 0)))
    };
    let mut altered = ok(0, Flags::END_OF_GROUP);
    *altered.last_mut().context("frames are not empty")? ^= 1;
    let forged = signed_by(&ChannelKey::from_bytes(&[2; 32]), track());
    let other_broadcast = signed_by(
        &key(),
        Track {
            broadcast: BroadcastId(6),
            ..track()
        },
    );
    let other_track = signed_by(
        &key(),
        Track {
            track: 1,
            ..track()
        },
    );
    // Old enough to stay stale, new enough to stay in the future, for as long as the test runs.
    let stale = encode(&frame_at(
        now_us() - MAX_AGE_US - CLOCK_SKEW_US - 1,
        1,
        0,
        Flags::END_OF_GROUP,
    ));
    let huge = Bytes::from(vec![0; MAX_PAYLOAD as usize + 1]);
    let position = Position {
        group: 1,
        frame: 0,
        timestamp_us: now_us(),
        flags: Flags::END_OF_GROUP,
    };
    let oversized = encode(&Frame::sign(&key(), &track(), position, huge));
    let replayed = stream(
        0,
        0,
        &[
            encode(&frame(0, 0, Flags::NONE)),
            encode(&frame(0, 1, Flags::END_OF_GROUP)),
        ],
    );

    let cases = [
        (
            "altered payload",
            Violation::Payload,
            vec![stream(0, 1, &[altered])],
        ),
        (
            "forged signature",
            Violation::Signature,
            vec![stream(0, 1, &[forged])],
        ),
        (
            "another broadcast",
            Violation::Signature,
            vec![stream(0, 1, &[other_broadcast])],
        ),
        (
            "another track",
            Violation::Signature,
            vec![stream(0, 1, &[other_track])],
        ),
        (
            "stale frame",
            Violation::Stale,
            vec![stream(0, 1, &[stale])],
        ),
        (
            "oversized frame",
            Violation::Oversized,
            vec![stream(0, 1, &[oversized])],
        ),
        (
            "group moved",
            Violation::Signature,
            vec![stream(0, 2, &[ok(0, Flags::END_OF_GROUP)])],
        ),
        (
            "reordered frames",
            Violation::Position,
            vec![stream(0, 1, &[ok(1, Flags::NONE), ok(0, Flags::NONE)])],
        ),
        ("group sent twice", Violation::Repeated, vec![replayed]),
        (
            "group started in the middle",
            Violation::Position,
            vec![resumed_stream(0, 1, 1, &[ok(1, Flags::END_OF_GROUP)])],
        ),
        (
            "group cut short",
            Violation::Truncated,
            vec![stream(0, 1, &[])],
        ),
        (
            "undeclared track",
            Violation::Malformed,
            vec![stream(9, 1, &[])],
        ),
        ("garbage", Violation::Malformed, vec![vec![0xff; 4096]]),
    ];
    let mut tests = tokio::task::JoinSet::new();
    for (name, why, bad) in cases {
        tests.spawn(assert_viewer_rejects(name, why, bad));
    }
    while let Some(test) = tests.join_next().await {
        test??;
    }
    Ok(())
}

/// Frames before the bad one were verified and may be played; nothing after it may.
#[tokio::test]
async fn nothing_after_a_bad_frame_is_played() -> anyhow::Result<()> {
    let (hostile, viewer) = (endpoint().await?, endpoint().await?);
    let mut bad = encode(&frame(0, 1, Flags::NONE));
    *bad.last_mut().context("frames are not empty")? ^= 1;
    let frames = [
        encode(&frame(0, 0, Flags::NONE)),
        bad,
        encode(&frame(0, 2, Flags::END_OF_GROUP)),
    ];
    let root = candidate(&hostile);
    let mut played = Vec::new();
    let (watched, _) = timeout(LIMIT, async {
        tokio::join!(
            watch(&viewer, root, 0, |frame| played
                .push(frame.payload().clone())),
            serve_raw(&hostile, vec![stream(0, 0, &frames)])
        )
    })
    .await?;
    assert!(watched.is_err());
    assert_eq!(played, [payload(0, 0)]);
    Ok(())
}

async fn dial(from: &Endpoint, to: &Endpoint) -> anyhow::Result<Connection> {
    let addr = to
        .bound_sockets()
        .into_iter()
        .fold(EndpointAddr::new(to.id()), EndpointAddr::with_ip_addr);
    Ok(from.connect(addr, ALPN).await?)
}

/// Runs `misbehave` as a child of a publisher. It must be dropped and barred while an honest viewer gets everything.
async fn assert_publisher_rejects<F>(misbehave: impl Fn(Connection) -> F) -> anyhow::Result<()>
where
    F: Future<Output = anyhow::Result<Connection>>,
{
    let (publisher, hostile, viewer) = (endpoint().await?, endpoint().await?, endpoint().await?);
    let cache = Arc::new(LiveCache::default());
    let root = candidate(&publisher);
    cache.push(frame(0, 0, Flags::NONE));
    let mut played = Vec::new();
    timeout(LIMIT, async {
        tokio::try_join!(
            publish(&publisher, &cache, 2),
            watch(&viewer, root, 0, |frame| played
                .push(frame.payload().clone())),
            async {
                let conn = misbehave(dial(&hostile, &publisher).await?).await?;
                assert_violation(conn.closed().await);
                assert_violation(dial(&hostile, &publisher).await?.closed().await);
                cache.push(frame(0, 1, Flags::END_OF_BROADCAST));
                Ok(())
            }
        )
    })
    .await??;
    assert_eq!(played, [payload(0, 0), payload(0, 1)]);
    Ok(())
}

fn assert_violation(closed: ConnectionError) {
    let ConnectionError::ApplicationClosed(closed) = closed else {
        panic!("not closed on purpose: {closed}")
    };
    assert_eq!(closed.error_code, CLOSE_VIOLATION);
}

#[tokio::test]
async fn publishers_reject_bad_children() -> anyhow::Result<()> {
    let malformed = assert_publisher_rejects(async |conn| {
        let (mut request, _reply) = conn.open_bi().await?;
        write_control(&mut request, b"nonsense").await?;
        let _ = request.stopped().await;
        Ok(conn)
    });
    let oversized = assert_publisher_rejects(async |conn| {
        let (mut request, _reply) = conn.open_bi().await?;
        request.write_all(&u16::MAX.to_be_bytes()).await?;
        let _ = request.stopped().await;
        Ok(conn)
    });
    let pushing_media = assert_publisher_rejects(async |conn| {
        let (mut request, mut reply) = conn.open_bi().await?;
        write_control(&mut request, &subscribe()).await?;
        let answer = Notice::decode(&read_control(&mut reply).await?);
        assert_eq!(answer.map(|answer| answer.kind), Some(NoticeKind::Accepted));
        conn.open_uni().await?.write_all(b"media").await?;
        // Dropping the control stream early is no violation, so keep it until the publisher reacts.
        conn.closed().await;
        Ok(conn)
    });
    let media_before_all = assert_publisher_rejects(async |conn| {
        conn.open_uni().await?.write_all(b"media").await?;
        let closed = conn.closed().await.to_string();
        let why = Violation::UnexpectedStream.to_string();
        anyhow::ensure!(closed.contains(&why), "{closed}");
        Ok(conn)
    });
    tokio::try_join!(malformed, oversized, pushing_media, media_before_all)?;
    Ok(())
}

/// A child that asks for this group first. Returns what must stay open.
async fn resume_at(
    publisher: &Endpoint,
    group: u64,
) -> anyhow::Result<(Endpoint, Connection, Control)> {
    let child = endpoint().await?;
    let conn = dial(&child, publisher).await?;
    let (mut request, mut reply) = conn.open_bi().await?;
    let body = Request::decode(&subscribe()).context("malformed")?;
    let resume = Some((group, 0));
    write_control(&mut request, &Request { resume, ..body }.encode()).await?;
    let answer = Notice::decode(&read_control(&mut reply).await?);
    let kind = answer.map(|answer| answer.kind);
    anyhow::ensure!(kind == Some(NoticeKind::Accepted), "{kind:?}");
    Ok((child, conn, (request, reply)))
}

/// It would cost nothing to keep a slot that way. This one asks before there is a stream.
#[tokio::test]
async fn a_child_cannot_keep_its_slot_by_waiting_for_what_never_comes() -> anyhow::Result<()> {
    with_child(async |cache, publisher| {
        let (_child, conn, _control) = resume_at(&publisher, 1_000_000).await?;
        let goes_on = async {
            for group in 0.. {
                cache.push(frame(group, 0, Flags::END_OF_GROUP));
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        };
        let begun = Instant::now();
        let closed = tokio::select! {
            closed = timeout(Duration::from_secs(12), conn.closed()) => closed?,
            () = goes_on => anyhow::bail!("the stream ended"),
        };
        assert!(
            matches!(&closed, ConnectionError::ApplicationClosed(why) if why.error_code == CLOSE_DONE),
            "{closed}"
        );
        assert!(begun.elapsed() > Duration::from_secs(7));
        tokio::time::sleep(Duration::from_millis(500)).await;
        // The publisher has only one slot.
        resume_at(&publisher, 0).await?;
        Ok(())
    })
    .await
}

/// After a change of parent, the new one can be a little behind. Then the line to both can be dead for a while.
#[tokio::test]
async fn a_child_that_is_ahead_gets_what_it_asked_for() -> anyhow::Result<()> {
    with_child(async |cache, publisher| {
        cache.push(frame(0, 0, Flags::END_OF_GROUP));
        let (_child, conn, _control) = resume_at(&publisher, 3).await?;
        for (group, pause) in [(1, 500), (2, 9_000), (3, 500)] {
            let early = timeout(Duration::from_millis(pause), conn.accept_uni()).await;
            assert!(early.is_err(), "something came before group {group}");
            cache.push(frame(group, 0, Flags::END_OF_GROUP));
        }
        let mut header = [0; 13];
        conn.accept_uni().await?.read_exact(&mut header).await?;
        assert_eq!(header, encode_group_header(0, 3, 0));
        Ok(())
    })
    .await
}

/// One child subscribes and then never reads. The other still gets every group at once, and the parent gives up on
/// groups the first one is too late for.
#[tokio::test]
async fn a_stalled_child_delays_nobody() -> anyhow::Result<()> {
    const GROUPS: u64 = 8;

    let (publisher, stalled, viewer) = (endpoint().await?, endpoint().await?, endpoint().await?);
    let cache = Arc::new(LiveCache::default());
    let root = candidate(&publisher);
    let (played, mut plays) = tokio::sync::mpsc::unbounded_channel();
    // Two of these exceed what a stream may carry unread.
    let payload = Bytes::from(vec![7; MAX_PAYLOAD as usize]);
    let push = |group, frame, flags| {
        let position = Position {
            group,
            frame,
            timestamp_us: now_us(),
            flags,
        };
        cache.push(Frame::sign(&key(), &track(), position, payload.clone()));
    };
    let test = async {
        let (conn, _control) = subscribe_to(&stalled, &publisher).await?;
        for group in 0..GROUPS {
            push(group, 0, Flags::NONE);
            push(group, 1, Flags::END_OF_GROUP);
            for frame in 0..2 {
                assert_eq!(plays.recv().await, Some((group, frame)));
            }
        }
        tokio::time::sleep(Duration::from_micros(FORWARD_AGE_US)).await;
        // Without reading it, which would let the parent go on.
        let mut oldest = conn.accept_uni().await?;
        let reset = timeout(Duration::from_secs(1), oldest.received_reset()).await;
        assert_eq!(reset.context("the parent holds on")??, Some(CLOSE_DONE));
        push(GROUPS, 0, Flags::END_OF_BROADCAST);
        conn.close(CLOSE_DONE, b"");
        anyhow::Ok(())
    };
    timeout(LIMIT, async {
        tokio::try_join!(
            publish(&publisher, &cache, 2),
            watch(&viewer, root, 0, |frame| {
                let _ = played.send((frame.position().group, frame.position().frame));
            }),
            test
        )
    })
    .await??;
    Ok(())
}

/// The numbers of the frames in a group stream. Fails unless the sender finished it.
async fn read_frames(mut stream: RecvStream) -> Result<Vec<u32>, ReadToEndError> {
    let raw = stream.read_to_end(1 << 20).await?;
    let mut rest = &raw[encode_group_header(0, 0, 0).len()..];
    let mut frames = Vec::new();
    while !rest.is_empty() {
        let field = |at: usize| u32::from_be_bytes(rest[at..at + 4].try_into().expect("4 bytes"));
        frames.push(field(0));
        rest = &rest[FRAME_HEADER_LEN + field(13) as usize..];
    }
    Ok(frames)
}

/// Runs an honest node between `parent` and a raw child of its own.
async fn in_between(
    parent: impl AsyncFnOnce(Endpoint) -> anyhow::Result<()>,
    child: impl AsyncFnOnce(Connection) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let (above, honest, below) = (endpoint().await?, endpoint().await?, endpoint().await?);
    let (played, mut plays) = tokio::sync::mpsc::unbounded_channel();
    let node = watch(&honest, candidate(&above), 1, |frame| {
        let _ = played.send(frame.position());
    });
    let test = async {
        // Once it plays, it has a parent and takes children.
        plays.recv().await.context("nothing was played")?;
        let (conn, _control) = subscribe_to(&below, &honest).await?;
        child(conn).await
    };
    timeout(LIMIT, async {
        tokio::select! {
            result = node => result.context("the honest node gave up"),
            result = parent(above.clone()) => result.context("the parent ended first"),
            result = test => result,
        }
    })
    .await?
}

/// A whole part of a group, from frame `first` on.
fn part(group: u64, first: u32, end: Flags) -> Vec<u8> {
    let last = first + PART_FRAMES - 1;
    let flags = |number| if number == last { end } else { Flags::NONE };
    let frames: Vec<_> = (first..=last)
        .map(|number| encode(&frame(group, number, flags(number))))
        .collect();
    resumed_stream(0, group, first, &frames)
}

/// Parts that overtake each other are played in order. What follows a hole is not played, also when the hole is where a
/// group should start, and the peer is not to blame for it.
#[tokio::test]
async fn frames_are_played_in_order_and_not_after_a_hole() -> anyhow::Result<()> {
    let (parent, viewer) = (endpoint().await?, endpoint().await?);
    let send_all = async {
        let (conn, _reply) = accept(&parent, None).await?;
        let mut early = send(&conn, &part(0, PART_FRAMES, Flags::END_OF_GROUP)).await?;
        early.finish()?;
        tokio::time::sleep(Duration::from_millis(200)).await;
        send(&conn, &part(0, 0, Flags::NONE)).await?.finish()?;
        let mut cut = send(&conn, &stream(0, 1, &[encode(&frame(1, 0, Flags::NONE))])).await?;
        let useless = send(&conn, &part(1, PART_FRAMES, Flags::END_OF_GROUP)).await?;
        let _headless = send(&conn, &part(2, PART_FRAMES, Flags::END_OF_GROUP)).await?;
        tokio::time::sleep(Duration::from_millis(200)).await;
        cut.reset(CLOSE_DONE)?;
        // The viewer says at once that it does not want the rest.
        let stopped = timeout(Duration::from_millis(300), useless.stopped()).await;
        assert_eq!(
            stopped.context("the viewer waits in vain")??,
            Some(CLOSE_DONE)
        );
        let last = encode(&frame(3, 0, Flags::END_OF_BROADCAST));
        send(&conn, &stream(0, 3, &[last])).await?.finish()?;
        anyhow::Ok(conn.closed().await)
    };
    let mut played = Vec::new();
    let (_, closed) = timeout(LIMIT, async {
        tokio::join!(
            watch(&viewer, candidate(&parent), 0, |frame| played
                .push((frame.position().group, frame.position().frame))),
            send_all
        )
    })
    .await?;
    // Groups do not wait for each other. This keeps the order within each.
    played.sort_by_key(|(group, _)| *group);
    let mut expected: Vec<_> = (0..2 * PART_FRAMES).map(|number| (0, number)).collect();
    expected.extend([(1, 0), (3, 0)]);
    assert_eq!(played, expected);
    assert!(
        matches!(closed?, ConnectionError::ApplicationClosed(closed) if closed.error_code == CLOSE_DONE)
    );
    Ok(())
}

/// Runs a publisher with one raw child, which gets what `test` pushes to the cache.
async fn with_child(
    test: impl AsyncFnOnce(Arc<LiveCache>, Endpoint) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let publisher = endpoint().await?;
    let cache = Arc::new(LiveCache::default());
    timeout(LIMIT, async {
        tokio::select! {
            result = publish(&publisher, &cache, 1) => anyhow::bail!("stopped too soon: {result:?}"),
            result = test(cache.clone(), publisher.clone()) => result,
        }
    })
    .await?
}

/// The end of a group does not expire with its beginning. A child that stops one stream keeps the others.
#[tokio::test]
async fn every_part_has_its_own_deadline() -> anyhow::Result<()> {
    with_child(async |cache, publisher| {
        let child = endpoint().await?;
        let old = now_us() - FORWARD_AGE_US + 1_000_000;
        for number in 0..PART_FRAMES {
            cache.push(frame_at(old, 0, number, Flags::NONE));
        }
        let (conn, _control) = subscribe_to(&child, &publisher).await?;
        assert_eq!(
            read_frames(conn.accept_uni().await?).await?,
            [0, 1, 2, 3, 4]
        );
        cache.push(frame(0, PART_FRAMES, Flags::NONE));
        tokio::time::sleep(Duration::from_millis(1200)).await;
        cache.push(frame(0, PART_FRAMES + 1, Flags::END_OF_GROUP));
        assert_eq!(read_frames(conn.accept_uni().await?).await?, [5, 6]);

        cache.push(frame(1, 0, Flags::NONE));
        drop(conn.accept_uni().await?);
        tokio::time::sleep(Duration::from_millis(200)).await;
        cache.push(frame(1, 1, Flags::END_OF_GROUP));
        cache.push(frame(2, 0, Flags::END_OF_GROUP));
        assert_eq!(read_frames(conn.accept_uni().await?).await?, [0]);
        Ok(())
    })
    .await
}

/// A child asks for a group whose first frame is too old by now, and whose last is not. The old one may get the node
/// barred, and the others are of no use without it.
#[tokio::test]
async fn a_child_is_sent_nothing_that_is_too_old() -> anyhow::Result<()> {
    with_child(async |cache, publisher| {
        let child = endpoint().await?;
        cache.push(frame_at(
            now_us() - FORWARD_AGE_US + 200_000,
            0,
            0,
            Flags::NONE,
        ));
        tokio::time::sleep(Duration::from_millis(300)).await;
        cache.push(frame(0, 1, Flags::END_OF_GROUP));
        cache.push(frame(1, 0, Flags::END_OF_GROUP));
        let mut request = Request::decode(&subscribe()).context("no request")?;
        request.resume = Some((0, 0));
        let (conn, _control, _) = ask(&child, &publisher, request.encode()).await?;
        let mut header = [0; 13];
        conn.accept_uni().await?.read_exact(&mut header).await?;
        assert_eq!(header, encode_group_header(0, 1, 0));
        Ok(())
    })
    .await
}

/// A child that joins in the middle of a group starts with the next one.
#[tokio::test]
async fn a_new_child_starts_at_the_beginning_of_a_group() -> anyhow::Result<()> {
    with_child(async |cache, publisher| {
        let child = endpoint().await?;
        for number in 0..PART_FRAMES + 1 {
            cache.push(frame(0, number, Flags::NONE));
        }
        tokio::time::sleep(Duration::from_millis(400)).await;
        let (conn, _control) = subscribe_to(&child, &publisher).await?;
        cache.push(frame(0, PART_FRAMES + 1, Flags::END_OF_GROUP));
        cache.push(frame(1, 0, Flags::END_OF_GROUP));
        let mut header = [0; 13];
        conn.accept_uni().await?.read_exact(&mut header).await?;
        assert_eq!(header, encode_group_header(0, 1, 0));
        Ok(())
    })
    .await
}

/// The way to a child is blocked while the last frame of a part waits to be sent. When it opens again the frame is too
/// old, and a child whose clock is ahead would bar the node for it.
#[tokio::test]
async fn frames_that_expire_on_the_way_are_reset() -> anyhow::Result<()> {
    with_child(async |cache, publisher| {
        let (ready, is_ready) = tokio::sync::oneshot::channel();
        // In a thread of its own, so that it can stop answering.
        let child = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;
            runtime.block_on(async {
                let child = endpoint().await?;
                let (conn, _control) = subscribe_to(&child, &publisher).await?;
                let _ = ready.send(());
                std::thread::sleep(Duration::from_millis(2000));
                anyhow::Ok(conn.accept_uni().await?.read_to_end(usize::MAX).await)
            })
        });
        is_ready.await?;
        let position = Position {
            group: 0,
            frame: 0,
            timestamp_us: now_us() - FORWARD_AGE_US + 1_000_000,
            flags: Flags::END_OF_GROUP,
        };
        // Far more than may be under way without an answer.
        let payload = Bytes::from(vec![7; MAX_PAYLOAD as usize]);
        cache.push(Frame::sign(&key(), &track(), position, payload));
        let read = tokio::task::spawn_blocking(|| child.join()).await?;
        let read = read.expect("the child does not panic")?;
        assert!(
            matches!(read, Err(ReadToEndError::Read(ReadError::Reset(_)))),
            "got {:?} bytes",
            read.map(|all| all.len())
        );
        Ok(())
    })
    .await
}

/// A peer opens streams and fills them, and nobody reads.
#[tokio::test]
async fn what_a_peer_can_leave_unread_is_bounded() -> anyhow::Result<()> {
    let (flooder, idle) = (endpoint().await?, endpoint().await?);
    let accepted = async { anyhow::Ok(idle.accept().await.context("closed")?.accept()?.await?) };
    let (conn, _unread) = tokio::try_join!(dial(&flooder, &idle), accepted)?;
    let mut streams = Vec::new();
    while let Ok(stream) = timeout(Duration::from_millis(500), conn.open_uni()).await {
        streams.push(stream?);
    }
    assert_eq!(streams.len(), MAX_STREAMS as usize);
    let written = Arc::new(AtomicUsize::new(0));
    let mut writing = tokio::task::JoinSet::new();
    for mut stream in streams {
        let written = written.clone();
        writing.spawn(async move {
            while let Ok(more) = stream.write(&[0; 10_000]).await {
                written.fetch_add(more, Ordering::Relaxed);
            }
        });
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    let written = written.load(Ordering::Relaxed);
    assert!(
        (MAX_UNREAD as usize / 2..=MAX_UNREAD as usize).contains(&written),
        "{written}"
    );
    Ok(())
}

async fn send(conn: &Connection, bytes: &[u8]) -> anyhow::Result<SendStream> {
    let mut stream = conn.open_uni().await?;
    stream.write_all(bytes).await?;
    Ok(stream)
}

/// A parent holds frames until they are just about to expire. Passed on, they would reach the child too late, and it
/// would bar an honest node for them. So nothing that old may leave the node.
#[tokio::test]
async fn frames_held_back_by_a_parent_are_not_passed_on() -> anyhow::Result<()> {
    let hold = async |above: Endpoint| {
        let (conn, _reply) = accept(&above, None).await?;
        let held = now_us() - MAX_AGE_US - CLOCK_SKEW_US + 2_000_000;
        let old = encode(&frame_at(held, 0, 0, Flags::END_OF_GROUP));
        let _old = send(&conn, &stream(0, 0, &[old])).await?;
        tokio::time::sleep(Duration::from_millis(300)).await;
        let fresh = encode(&frame(1, 0, Flags::END_OF_GROUP));
        let _fresh = send(&conn, &stream(0, 1, &[fresh])).await?;
        conn.closed().await;
        // The node left, since frames that old are of no use to it. Stay away until the test is over.
        std::future::pending().await
    };
    in_between(hold, async |conn| {
        let mut group = conn.accept_uni().await?;
        let mut header = [0; 13 + FRAME_HEADER_LEN];
        group.read_exact(&mut header).await?;
        let published = u64::from_be_bytes(header[17..25].try_into()?);
        let age = now_us() - published;
        // The child's clock may be ahead of the publisher's, and this node's behind it.
        let seen_by_child = age + 2 * CLOCK_SKEW_US;
        assert!(
            seen_by_child < MAX_AGE_US + CLOCK_SKEW_US,
            "the child may bar the node for a frame {age} us old"
        );
        Ok(())
    })
    .await
}

/// The parent goes away in the middle of a group, and nobody has the rest. The child must not be told that the group
/// is complete.
#[tokio::test]
async fn a_group_nobody_can_finish_is_reset() -> anyhow::Result<()> {
    let vanish = async |above: Endpoint| {
        let (conn, _reply) = accept(&above, None).await?;
        let _group = send(&conn, &stream(0, 0, &[encode(&frame(0, 0, Flags::NONE))])).await?;
        tokio::time::sleep(Duration::from_millis(500)).await;
        conn.close(CLOSE_DONE, b"");
        std::future::pending().await
    };
    in_between(vanish, async |conn| {
        let ended = read_frames(conn.accept_uni().await?).await;
        let reset = matches!(ended, Err(ReadToEndError::Read(ReadError::Reset(_))));
        assert!(reset, "{ended:?}");
        Ok(())
    })
    .await
}

/// A node that stops in the middle of a group does not claim that it is complete either.
#[tokio::test]
async fn a_node_that_stops_resets_its_groups() -> anyhow::Result<()> {
    let (publisher, below) = (endpoint().await?, endpoint().await?);
    let cache = Arc::new(LiveCache::default());
    cache.push(frame(0, 0, Flags::NONE));
    let group = tokio::select! {
        result = publish(&publisher, &cache, 1) => anyhow::bail!("stopped too soon: {result:?}"),
        group = async {
            let (conn, control) = subscribe_to(&below, &publisher).await?;
            let mut group = conn.accept_uni().await?;
            group.read_exact(&mut [0; 13 + FRAME_HEADER_LEN]).await?;
            anyhow::Ok((conn, control, group))
        } => group,
    };
    let (_conn, _control, mut group) = group?;
    let ended = timeout(LIMIT, group.read_to_end(1 << 20)).await?;
    assert!(matches!(ended, Err(ReadToEndError::Read(_))), "{ended:?}");
    Ok(())
}

/// Two peers accuse a child. It gets no more of the group under way, is told where to go, and has to leave.
#[tokio::test]
async fn an_accused_child_is_cut_off() -> anyhow::Result<()> {
    let publisher = endpoint().await?;
    let peers = [endpoint().await?, endpoint().await?, endpoint().await?];
    let [accused, first, second] = &peers;
    let cache = Arc::new(LiveCache::default());
    cache.push(frame(0, 0, Flags::NONE));
    let test = async {
        let (conn, mut control, answer) = ask(accused, &publisher, request(2, Vec::new())).await?;
        assert_eq!(answer, NoticeKind::Accepted);
        let mut group = conn.accept_uni().await?;
        group.read_exact(&mut [0; 13 + FRAME_HEADER_LEN]).await?;
        let accusation = || request(2, vec![candidate(accused).peer]);
        let one = ask(first, &publisher, accusation()).await?;
        assert_eq!(one.2, NoticeKind::Refused);
        let two = ask(second, &publisher, accusation()).await?;
        // Later only in name: that notice says for whom to hold a slot.
        assert_eq!(two.2, NoticeKind::AcceptedLater);
        cache.push(frame(0, 1, Flags::END_OF_GROUP));

        let ended = group.read_to_end(1 << 20).await;
        assert!(matches!(ended, Err(ReadToEndError::Read(_))), "{ended:?}");
        let told = loop {
            let notice = Notice::decode(&read_control(&mut control.1).await?);
            let notice = notice.context("not a notice")?;
            if notice.kind != NoticeKind::Alive {
                break notice;
            }
        };
        assert_eq!(told.kind, NoticeKind::Move);
        assert_eq!(told.candidates[0].peer, candidate(second).peer);
        conn.closed().await;
        anyhow::Ok(())
    };
    timeout(LIMIT, async {
        tokio::select! {
            result = publish(&publisher, &cache, 1) => anyhow::bail!("stopped too soon: {result:?}"),
            result = test => result,
        }
    })
    .await?
}

/// The parent goes away in the middle of a group and the next one has the rest. The child gets the group once, whole.
#[tokio::test]
async fn a_group_continues_after_a_switch() -> anyhow::Result<()> {
    let switch = async |above: Endpoint| {
        let (conn, _reply) = accept(&above, None).await?;
        let first = [
            encode(&frame(0, 0, Flags::NONE)),
            encode(&frame(0, 1, Flags::NONE)),
        ];
        let _group = send(&conn, &stream(0, 0, &first)).await?;
        tokio::time::sleep(Duration::from_millis(500)).await;
        conn.close(CLOSE_DONE, b"");
        let (conn, _reply) = accept(&above, Some((0, 2))).await?;
        let rest = [encode(&frame(0, 2, Flags::END_OF_GROUP))];
        send(&conn, &resumed_stream(0, 0, 2, &rest))
            .await?
            .finish()?;
        let next = [encode(&frame(1, 0, Flags::END_OF_GROUP))];
        send(&conn, &stream(0, 1, &next)).await?.finish()?;
        std::future::pending().await
    };
    in_between(switch, async |conn| {
        assert_eq!(read_frames(conn.accept_uni().await?).await?, [0, 1, 2]);
        assert_eq!(read_frames(conn.accept_uni().await?).await?, [0]);
        Ok(())
    })
    .await
}

/// Only the publisher signs timestamps, so a parent is not to blame for one in the future. It is not played either.
#[tokio::test]
async fn a_frame_from_the_future_bars_nobody() -> anyhow::Result<()> {
    let (parent, viewer) = (endpoint().await?, endpoint().await?);
    let future = frame_at(now_us() + 60_000_000, 0, 0, Flags::END_OF_GROUP);
    let streams = vec![
        stream(0, 0, &[encode(&future)]),
        stream(0, 1, &[encode(&frame(1, 0, Flags::END_OF_BROADCAST))]),
    ];
    let mut played = Vec::new();
    let (watched, closed) = timeout(LIMIT, async {
        tokio::join!(
            watch(&viewer, candidate(&parent), 0, |frame| played
                .push(frame.position().group)),
            serve_raw(&parent, streams)
        )
    })
    .await?;
    watched?;
    assert_eq!(played, [1]);
    let ConnectionError::ApplicationClosed(closed) = closed? else {
        panic!("not closed on purpose")
    };
    assert_eq!(closed.error_code, CLOSE_DONE);
    Ok(())
}

/// Sends each group except its last frame.
async fn withhold_the_end(job: GroupJob) -> anyhow::Result<()> {
    let GroupJob {
        conn, mut frames, ..
    } = job;
    let mut stream = send(&conn, &encode_group_header(0, job.group, job.first)).await?;
    for next in job.first as usize.. {
        let frame = frames.wait_for(|frames| frames.len() > next).await?[next].clone();
        if frame.position().flags.ends_group() {
            break;
        }
        stream.write_all(&encode(&frame)).await?;
    }
    conn.closed().await;
    Ok(())
}

/// A parent that keeps back a little of everything never falls silent. A standby that has it all is still better.
#[tokio::test]
async fn a_parent_that_withholds_a_part_is_left() -> anyhow::Result<()> {
    let (above, beside, below) = (endpoint().await?, endpoint().await?, endpoint().await?);
    let cache = Arc::new(LiveCache::default());
    let mut config = Config::new(track(), None, 2);
    let victim = below.id();
    config.send_group = Arc::new(move |job| match job.conn.remote_id() == victim {
        true => Box::pin(withhold_the_end(job)),
        false => Box::pin(send_group(job)),
    });
    let publish = async {
        for group in 0.. {
            for (number, flags) in [(0, Flags::NONE), (1, Flags::END_OF_GROUP)] {
                cache.push(frame(group, number, flags));
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    };
    let (played, mut plays) = tokio::sync::mpsc::unbounded_channel();
    let join = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        watch(&below, candidate(&above), 0, |frame| {
            let _ = played.send((frame.position().group, frame.position().frame));
        })
        .await
    };
    let test = async {
        let (first, _) = plays.recv().await.context("nothing was played")?;
        let mut missing: BTreeSet<(u64, u32)> = (first..first + 10)
            .flat_map(|group| [(group, 0), (group, 1)])
            .collect();
        missing.remove(&(first, 0));
        while !missing.is_empty() {
            missing.remove(&plays.recv().await.context("the viewer stopped")?);
        }
        anyhow::Ok(())
    };
    timeout(LIMIT, async {
        tokio::select! {
            result = node::run(&above, config, cache.clone(), |_| {}) => result,
            result = watch(&beside, candidate(&above), 1, |_| {}) => result,
            result = join => result,
            () = publish => Ok(()),
            result = test => return result,
        }?;
        anyhow::bail!("a node stopped")
    })
    .await?
}

/// How long somebody who does not do their part may stay.
const PATIENCE: Duration = Duration::from_secs(10);

/// A child that never reads would otherwise hold its place, and whatever it sends, for as long as it likes.
#[tokio::test]
async fn a_child_that_never_reads_an_answer_has_to_leave() -> anyhow::Result<()> {
    let publisher = endpoint().await?;
    let cache = Arc::new(LiveCache::default());
    cache.push(frame(0, 0, Flags::NONE));
    let stays = async |track, want| {
        let deaf = deaf_endpoint(1).await?;
        let conn = dial(&deaf, &publisher).await?;
        let (mut requests, _answers) = conn.open_bi().await?;
        write_control(&mut requests, &request_for(track, want, 0, Vec::new())).await?;
        let closed = timeout(PATIENCE, conn.closed()).await;
        closed.with_context(|| format!("{want:?} of {track:?} may stay"))?;
        anyhow::Ok(())
    };
    let test = async {
        tokio::try_join!(
            stays(track(), Want::Stream),
            stays(track(), Want::Slot),
            stays(wrong_track(), Want::Stream),
        )
    };
    tokio::select! {
        result = publish(&publisher, &cache, 2) => anyhow::bail!("stopped too soon: {result:?}"),
        result = test => result.map(|_| ()),
    }
}

#[tokio::test]
async fn a_parent_that_never_reads_a_request_is_left() -> anyhow::Result<()> {
    let is_left = async |streams| {
        let (deaf, viewer) = (deaf_endpoint(streams).await?, endpoint().await?);
        let test = async {
            let conn = deaf.accept().await.context("closed")?.accept()?.await?;
            let closed = timeout(PATIENCE, conn.closed()).await;
            closed.with_context(|| format!("the viewer stays with {streams} streams"))?;
            anyhow::Ok(())
        };
        tokio::select! {
            result = watch(&viewer, candidate(&deaf), 0, |_| {}) => anyhow::bail!("gave up: {result:?}"),
            result = test => result,
        }
    };
    tokio::try_join!(is_left(1), is_left(0))?;
    Ok(())
}

/// Asking again must not buy a stranger more time, nor take more of the node's than a few answers.
#[tokio::test]
async fn a_refused_stranger_that_keeps_asking_has_to_leave() -> anyhow::Result<()> {
    let (publisher, stranger) = (endpoint().await?, endpoint().await?);
    let request = request_for(wrong_track(), Want::Stream, 0, Vec::new());
    let cache = Arc::default();
    let mut answers = 0;
    let test = async {
        let conn = dial(&stranger, &publisher).await?;
        let (mut requests, mut reply) = conn.open_bi().await?;
        let asking = async { while write_control(&mut requests, &request).await.is_ok() {} };
        let reading = async {
            while read_control(&mut reply).await.is_ok() {
                answers += 1;
            }
        };
        let left = timeout(PATIENCE, async { tokio::join!(asking, reading) }).await;
        left.context("the stranger may stay")?;
        anyhow::Ok(())
    };
    tokio::select! {
        result = publish(&publisher, &cache, 2) => anyhow::bail!("stopped too soon: {result:?}"),
        result = test => result?,
    }
    assert!((1..100).contains(&answers), "{answers} answers");
    Ok(())
}

/// A standby that is refused, or asks for a slot, is none any more. It must not stay as something that nobody counts.
#[tokio::test]
async fn a_former_standby_has_to_leave() -> anyhow::Result<()> {
    let (publisher, former) = (endpoint().await?, endpoint().await?);
    let cache = Arc::new(LiveCache::default());
    cache.push(frame(0, 0, Flags::NONE));
    let test = async {
        let standby = request_for(track(), Want::Standby, 0, Vec::new());
        let (conn, (mut requests, _reply), answer) = ask(&former, &publisher, standby).await?;
        assert_eq!(answer, NoticeKind::Ready);
        let slot = request_for(track(), Want::Slot, 0, Vec::new());
        let asking = async {
            while write_control(&mut requests, &slot).await.is_ok() {
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        };
        let left = timeout(PATIENCE, async { tokio::join!(asking, conn.closed()) }).await;
        left.context("the former standby may stay")?;
        anyhow::Ok(())
    };
    tokio::select! {
        result = publish(&publisher, &cache, 2) => anyhow::bail!("stopped too soon: {result:?}"),
        result = test => result,
    }
}

/// Six addresses open as many connections as they can and say nothing. Someone from another address still gets in while
/// those are held.
#[tokio::test]
async fn a_few_addresses_keep_nobody_out() -> anyhow::Result<()> {
    const EACH: usize = 12;
    const AT_ONCE: Duration = Duration::from_secs(3);

    let (publisher, viewer) = (endpoint().await?, endpoint().await?);
    let cache = Arc::new(LiveCache::default());
    let test = async {
        let mut flood = tokio::task::JoinSet::new();
        let mut flooders = Vec::new();
        for host in 2..8 {
            let flooder = endpoint_at([127, 0, 0, host]).await?;
            for _ in 0..EACH {
                let (flooder, publisher) = (flooder.clone(), publisher.clone());
                flood.spawn(async move { dial(&flooder, &publisher).await });
            }
            // Its connections would end with it.
            flooders.push(flooder);
        }
        let mut held = Vec::new();
        // Those that find no place keep trying.
        let filling = async {
            while let Some(conn) = flood.join_next().await {
                held.extend(conn.into_iter().flatten());
            }
        };
        let _ = timeout(Duration::from_secs(1), filling).await;
        cache.push(frame(0, 0, Flags::NONE));
        let (played, mut plays) = tokio::sync::mpsc::unbounded_channel();
        let play = |_: &Frame| {
            let _ = played.send(());
        };
        tokio::select! {
            result = watch(&viewer, candidate(&publisher), 0, play) => anyhow::bail!("gave up: {result:?}"),
            first = timeout(AT_ONCE, plays.recv()) => first.context("the viewer is kept out")?,
        };
        let holding = held.iter().filter(|conn| conn.close_reason().is_none());
        let holding = holding.count();
        // Of 64 places.
        assert!((60..=64).contains(&holding), "{holding} were held");
        anyhow::Ok(())
    };
    tokio::select! {
        result = publish(&publisher, &cache, 2) => anyhow::bail!("stopped too soon: {result:?}"),
        result = test => result,
    }
}
