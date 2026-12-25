// SPDX-License-Identifier: AGPL-3.0-only

use std::pin::pin;
use std::time::Duration;

use galtcore::bars::BarList;
use galtcore::frame::Frame;
use galtcore::link::Link;
use galtcore::receive::Timeline;
use iroh::Endpoint;
use tokio::sync::mpsc;
use tokio::time::{Instant, sleep, sleep_until};
use tracing::{info, warn};

use crate::net::SessionError;
use crate::receive::receive;

/// Plays a broadcast to its signed end, handing each verified frame to `play` once.
///
/// Reconnects when the connection is lost. Fails when no usable parent is left.
pub async fn watch(
    endpoint: &Endpoint,
    link: &Link,
    mut play: impl FnMut(&Frame),
) -> anyhow::Result<()> {
    const RETRY_DELAY: Duration = Duration::from_secs(1);
    /// How long to wait for groups still in flight once the last frame is here.
    const LAST_GROUPS: Duration = Duration::from_secs(5);

    let mut bars = BarList::default();
    let mut timeline = Timeline::default();
    let mut end: Option<(u64, Instant)> = None;
    while !bars.contains(&link.peer) {
        let (verified, mut frames) = mpsc::channel(64);
        let mut session = pin!(receive(
            endpoint,
            link,
            timeline.first_incomplete(),
            verified
        ));
        let mut ended = None;
        loop {
            let deadline = end.map(|(_, deadline)| deadline);
            tokio::select! {
                biased;
                frame = frames.recv() => {
                    let Some(frame) = frame else { break };
                    let position = frame.position();
                    if timeline.insert(position) {
                        play(&frame);
                    }
                    if position.flags.ends_broadcast() {
                        end.get_or_insert((position.group, Instant::now() + LAST_GROUPS));
                    }
                    if end.is_some_and(|(last, _)| timeline.first_incomplete() > Some(last)) {
                        info!("the broadcast ended");
                        return Ok(());
                    }
                }
                () = async { sleep_until(deadline.unwrap_or_else(Instant::now)).await }, if deadline.is_some() => {
                    warn!("the broadcast ended with groups missing");
                    return Ok(());
                }
                // Frames verified before the session ended are still in the channel.
                result = &mut session, if ended.is_none() => ended = Some(result),
            }
        }
        match ended {
            Some(Err(SessionError::Violation(violation))) => {
                warn!("dropped and barred {:?}: {violation}", link.peer);
                bars.bar(link.peer);
            }
            Some(Err(error @ SessionError::Refused(_))) => return Err(error.into()),
            Some(Err(error)) => {
                warn!("{error}; retrying");
                sleep(RETRY_DELAY).await;
            }
            Some(Ok(())) | None => {}
        }
    }
    anyhow::bail!("no usable parent left: {:?} broke the protocol", link.peer)
}
