// SPDX-License-Identifier: AGPL-3.0-only

//! What `ffmpeg` sends over RTMP, and what is published of it.

use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Context;
use galtcli::ingest;
use galtcli::publish::{Publisher, forward};
use galtcore::frame::{Frame, Position};
use galtcore::id::{BroadcastId, ChannelKey, Track};
use galtcore::media::Media;
use tokio::net::TcpListener;
use tokio::process::Command;
use tokio::sync::{mpsc, watch};
use tokio::time::sleep;

/// Sends generated media in real time. Returns whether everything was taken.
async fn send(url: &str, seconds: &str, options: &[&str]) -> anyhow::Result<bool> {
    let video = "testsrc2=size=320x180:rate=30";
    let mut ffmpeg = Command::new("ffmpeg");
    ffmpeg
        .args(["-v", "error", "-re", "-f", "lavfi", "-i", video])
        .args(["-re", "-f", "lavfi", "-i", "sine", "-t", seconds])
        .args(["-c:v", "libx264", "-preset", "ultrafast", "-bf", "2"])
        .args(["-pix_fmt", "yuv420p", "-sc_threshold", "0", "-g", "30"])
        .args(["-c:a", "aac"])
        .args(options)
        .args(["-f", "flv", url])
        .stderr(Stdio::null())
        .kill_on_drop(true);
    let status = ffmpeg.status().await;
    Ok(status.context("ffmpeg is in the dev shell")?.success())
}

#[tokio::test]
async fn a_source_can_come_back_and_others_are_turned_away() -> anyhow::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let server = format!("rtmp://{}/live", listener.local_addr()?);
    let key = ChannelKey::from_bytes(&[1; 32]);
    let track = Track {
        channel: key.id(),
        broadcast: BroadcastId(7),
        track: 0,
    };
    let published: Arc<Mutex<Vec<(Position, Media)>>> = Arc::default();
    let seen = published.clone();
    let publisher = Publisher::new(key, track, Arc::default(), move |frame: &Frame| {
        let media = Media::decode(frame.payload()).expect("only good media is published");
        seen.lock()
            .expect("nothing panics")
            .push((frame.position(), media));
    });
    let (stop, stopped) = watch::channel(false);
    let (inputs, received) = mpsc::channel(16);
    let listening = tokio::spawn(ingest::listen(listener, "secret".into(), inputs));
    let forwarding = tokio::spawn(forward(publisher, 4_000_000, received, stopped));

    let (good, wrong) = (format!("{server}/secret"), format!("{server}/guess"));
    let late = async {
        sleep(Duration::from_secs(1)).await;
        send(&good, "1", &[]).await
    };
    let (first, late, stranger) = tokio::join!(send(&good, "3", &[]), late, send(&wrong, "1", &[]));
    assert!(first?, "the first source is taken");
    assert!(!late?, "a second one at the same time is not");
    assert!(!stranger?, "and nobody without the key");
    let is_key = |(_, media): &&(Position, Media)| matches!(media, Media::Key(..));
    let keys = || {
        published
            .lock()
            .map_or(0, |all| all.iter().filter(is_key).count())
    };
    assert_eq!(keys(), 3);
    assert!(send(&good, "1", &["-an"]).await?, "a source can come back");
    assert_eq!(keys(), 4);
    let (no_key, mp3) = tokio::join!(send(&good, "5", &["-g", "250"]), async {
        sleep(Duration::from_secs(4)).await;
        send(&good, "1", &["-c:a", "libmp3lame", "-ar", "44100"]).await
    });
    assert!(!no_key?, "one key frame in 8 seconds is not enough");
    assert!(!mp3?, "only AAC is taken");
    stop.send(true)?;
    forwarding.await?;
    listening.abort();

    let published = published.lock().expect("nothing panics");
    let (mut newest_ms, mut before, mut begun_us) = (None, None, 0);
    for (position, media) in &*published {
        if let Some(before) = before.replace(*position) {
            let expected = if before.flags.ends_group() {
                (before.group + 1, 0)
            } else {
                (before.group, before.frame + 1)
            };
            assert_eq!((position.group, position.frame), expected);
            let pause_us = position.timestamp_us - before.timestamp_us;
            assert!(pause_us < 500_000, "viewers would leave after {pause_us}");
        }
        if position.frame == 0 {
            begun_us = position.timestamp_us;
        }
        if let Media::Key(config, video) = media {
            // Unless the last one began just before, as when a busy computer held the source up and all comes at once.
            let since_us = position.timestamp_us - begun_us;
            assert!(since_us < 700_000, "a key frame begins a group");
            assert!(newest_ms < Some(video.time_ms), "time goes on");
            newest_ms = Some(video.time_ms);
            assert!(!config.video.as_bytes().is_empty());
        }
    }
    let delays = published.iter().filter_map(|(_, media)| match media {
        Media::Key(_, video) | Media::Video(video) => Some(video.delay_ms),
        _ => None,
    });
    assert!(delays.max() > Some(0), "there were B-frames");
    assert!(before.is_some_and(|last| last.flags.ends_broadcast()));
    Ok(())
}
