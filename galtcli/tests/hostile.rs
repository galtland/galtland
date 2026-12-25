// SPDX-License-Identifier: AGPL-3.0-only

//! Real nodes over loopback against peers that misbehave at one hop.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use bytes::Bytes;
use galtcli::cache::LiveCache;
use galtcli::net::{
    CLOSE_DONE, CLOSE_VIOLATION, NetConfig, bind, now_us, read_control, write_control,
};
use galtcli::serve::Server;
use galtcli::watch::watch;
use galtcore::frame::{Flags, Frame, MAX_PAYLOAD, Position};
use galtcore::id::{BroadcastId, ChannelKey, PeerId, Track};
use galtcore::link::Link;
use galtcore::receive::{CLOCK_SKEW_US, MAX_AGE_US, Violation};
use galtcore::wire::{ALPN, Request, Response, encode_group_header};
use iroh::endpoint::{Connection, ConnectionError, ReadError, ReadToEndError};
use iroh::{Endpoint, EndpointAddr};
use tokio::time::timeout;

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
    bind(NetConfig {
        bind: Some(([127, 0, 0, 1], 0).into()),
        no_offload: false,
    })
    .await
}

fn link(endpoint: &Endpoint) -> Link {
    let Track {
        channel, broadcast, ..
    } = track();
    Link {
        channel,
        broadcast,
        peer: PeerId(*endpoint.id().as_bytes()),
        addrs: endpoint.bound_sockets(),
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
    [encode_group_header(track, group).to_vec(), frames.concat()].concat()
}

/// Accepts one viewer, sends each of `streams` in order and reports how the viewer closed.
async fn serve_raw(endpoint: &Endpoint, streams: Vec<Vec<u8>>) -> anyhow::Result<ConnectionError> {
    let conn = endpoint
        .accept()
        .await
        .context("endpoint closed")?
        .accept()?
        .await?;
    let (mut reply, mut request) = conn.accept_bi().await?;
    let body = read_control(&mut request).await?;
    assert_eq!(
        Request::decode(&body),
        Some(Request::Subscribe {
            track: track(),
            from: None
        })
    );
    write_control(&mut reply, &Response::Accepted.encode()).await?;
    for bytes in streams {
        let mut stream = conn.open_uni().await?;
        // The viewer may close the connection at any point from here on.
        if stream.write_all(&bytes).await.is_ok() && stream.finish().is_ok() {
            let _ = stream.stopped().await;
        }
    }
    Ok(conn.closed().await)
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
    let link = link(&hostile);
    let mut played = Vec::new();
    let streams = [vec![good], bad].concat();
    let (watched, closed) = timeout(LIMIT, async {
        tokio::join!(
            watch(&viewer, &link, |frame| played.push(frame.payload().clone())),
            async {
                let closed = serve_raw(&hostile, streams).await;
                // A viewer that only lost the connection would be back within this time.
                let again = timeout(Duration::from_millis(1500), hostile.accept()).await;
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
    let future = encode(&frame_at(now_us() + 60_000_000, 1, 0, Flags::END_OF_GROUP));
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
            "future frame",
            Violation::Future,
            vec![stream(0, 1, &[future])],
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
    let link = link(&hostile);
    let mut played = Vec::new();
    let (watched, _) = timeout(LIMIT, async {
        tokio::join!(
            watch(&viewer, &link, |frame| played.push(frame.payload().clone())),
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
    let server = Server::new(track(), cache.clone(), 2);
    let link = link(&publisher);
    cache.push(frame(0, 0, Flags::NONE));
    let mut played = Vec::new();
    timeout(LIMIT, async {
        tokio::try_join!(
            async {
                server.run(&publisher, Duration::from_secs(5)).await;
                anyhow::Ok(())
            },
            watch(&viewer, &link, |frame| played.push(frame.payload().clone())),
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
        write_control(
            &mut request,
            &Request::Subscribe {
                track: track(),
                from: None,
            }
            .encode(),
        )
        .await?;
        assert_eq!(
            Response::decode(&read_control(&mut reply).await?),
            Some(Response::Accepted)
        );
        conn.open_uni().await?.write_all(b"media").await?;
        // Dropping the control stream early is no violation, so keep it until the publisher reacts.
        conn.closed().await;
        Ok(conn)
    });
    tokio::try_join!(malformed, oversized, pushing_media)?;
    Ok(())
}

/// One child subscribes and then never reads. The other still gets every group at once, and the parent gives up on
/// groups the first one is too late for.
#[tokio::test]
async fn a_stalled_child_delays_nobody() -> anyhow::Result<()> {
    const GROUPS: u64 = 8;

    let (publisher, stalled, viewer) = (endpoint().await?, endpoint().await?, endpoint().await?);
    let cache = Arc::new(LiveCache::default());
    let server = Server::new(track(), cache.clone(), 2);
    let link = link(&publisher);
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
        let conn = dial(&stalled, &publisher).await?;
        let (mut request, mut reply) = conn.open_bi().await?;
        write_control(
            &mut request,
            &Request::Subscribe {
                track: track(),
                from: None,
            }
            .encode(),
        )
        .await?;
        assert_eq!(
            Response::decode(&read_control(&mut reply).await?),
            Some(Response::Accepted)
        );
        for group in 0..GROUPS {
            push(group, 0, Flags::NONE);
            let last = if group + 1 == GROUPS {
                Flags::END_OF_BROADCAST
            } else {
                Flags::END_OF_GROUP
            };
            push(group, 1, last);
            for frame in 0..2 {
                assert_eq!(plays.recv().await, Some((group, frame)));
            }
        }
        let oldest = conn
            .accept_uni()
            .await?
            .read_to_end(4 * MAX_PAYLOAD as usize)
            .await;
        assert!(
            matches!(oldest, Err(ReadToEndError::Read(ReadError::Reset(_)))),
            "{oldest:?}"
        );
        conn.close(CLOSE_DONE, b"");
        anyhow::Ok(())
    };
    timeout(LIMIT, async {
        tokio::try_join!(
            async {
                server.run(&publisher, Duration::from_secs(5)).await;
                anyhow::Ok(())
            },
            watch(&viewer, &link, |frame| {
                let _ = played.send((frame.position().group, frame.position().frame));
            }),
            test
        )
    })
    .await??;
    Ok(())
}
