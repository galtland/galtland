// SPDX-License-Identifier: AGPL-3.0-only

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use anyhow::Context;
use galtcore::id::PeerId;
use galtcore::receive::Violation;
use galtcore::wire::{ALPN, MAX_CONTROL_LEN};
use iroh::Endpoint;
use iroh::endpoint::{
    Connection, QuicTransportConfig, ReadExactError, RecvStream, SendStream, VarInt, presets,
};
use thiserror::Error;

use crate::congestion::LossTolerantConfig;
use crate::relays::Relays;

/// Close code for an orderly end.
pub const CLOSE_DONE: VarInt = VarInt::from_u32(0);
/// Close code for a peer that broke the protocol.
pub const CLOSE_VIOLATION: VarInt = VarInt::from_u32(1);
/// How long a peer may take over each step of setting up a session.
pub const SETUP_TIMEOUT: Duration = Duration::from_secs(5);

/// Why a session with a peer ended.
#[derive(Debug, Error)]
pub enum SessionError {
    #[error("peer broke the protocol: {0}")]
    Violation(#[from] Violation),
    #[error("connection lost: {0:#}")]
    Lost(#[from] anyhow::Error),
}

#[derive(Clone, Debug, Default)]
pub struct NetConfig {
    /// Listen only here instead of on every interface.
    pub bind: Option<SocketAddr>,
    /// Hand packets to the kernel one by one instead of in batches.
    pub no_offload: bool,
    pub relays: Relays,
}

/// Streams with media a peer may have open at once. Five seconds of 60 frames per second need 60.
pub const MAX_STREAMS: u32 = 64;
/// Bytes a peer may send on one connection before they are read. Five seconds of 32 Mbit/s.
pub const MAX_UNREAD: u32 = 20_000_000;

/// Binds an endpoint that talks only to the relays in its list and to addresses it is given. No address lookup.
pub async fn bind(config: NetConfig) -> anyhow::Result<Endpoint> {
    let NetConfig {
        bind,
        no_offload,
        relays,
    } = config;
    /// Every connection carries something several times a second, so a vanished peer frees its slot this soon.
    const IDLE: Duration = Duration::from_secs(3);
    const KEEP_ALIVE: Duration = Duration::from_secs(1);

    let transport = QuicTransportConfig::builder()
        .max_idle_timeout(Some(IDLE.try_into()?))
        .default_path_max_idle_timeout(IDLE)
        .keep_alive_interval(KEEP_ALIVE)
        .default_path_keep_alive_interval(KEEP_ALIVE)
        .max_concurrent_bidi_streams(1u8.into())
        .max_concurrent_uni_streams(MAX_STREAMS.into())
        .receive_window(MAX_UNREAD.into())
        .congestion_controller_factory(Arc::new(LossTolerantConfig::default()))
        .enable_segmentation_offload(!no_offload)
        .build();
    let mut builder = Endpoint::builder(presets::Minimal)
        .alpns(vec![ALPN.to_vec()])
        .transport_config(transport)
        .relay_mode(relays.mode())
        .ca_tls_config(relays.tls());
    if let Some(addr) = bind {
        builder = builder.clear_ip_transports().bind_addr(addr)?;
    }
    builder.bind().await.context("could not open a socket")
}

pub fn peer_id(conn: &Connection) -> PeerId {
    PeerId(*conn.remote_id().as_bytes())
}

/// Microseconds since the Unix epoch.
pub fn now_us() -> u64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_micros() as u64)
}

pub async fn write_control(stream: &mut SendStream, body: &[u8]) -> anyhow::Result<()> {
    let len = u16::try_from(body.len()).context("control messages are far shorter than 64 KiB")?;
    stream.write_all(&len.to_be_bytes()).await?;
    stream.write_all(body).await?;
    Ok(())
}

pub async fn read_control(stream: &mut RecvStream) -> Result<Vec<u8>, SessionError> {
    let mut len = [0; 2];
    // Leaving between two messages, or in the middle of one, is no violation.
    let ended = |error: ReadExactError| SessionError::Lost(error.into());
    stream.read_exact(&mut len).await.map_err(ended)?;
    let len = usize::from(u16::from_be_bytes(len));
    if len > MAX_CONTROL_LEN {
        return Err(Violation::Oversized.into());
    }
    let mut body = vec![0; len];
    stream.read_exact(&mut body).await.map_err(ended)?;
    Ok(body)
}

/// Fills `buf`. A stream that finishes early is a violation: honest peers reset what they do not complete.
pub async fn read_exact(stream: &mut RecvStream, buf: &mut [u8]) -> Result<(), SessionError> {
    match stream.read_exact(buf).await {
        Ok(()) => Ok(()),
        Err(ReadExactError::FinishedEarly(_)) => Err(Violation::Truncated.into()),
        Err(ReadExactError::ReadError(error)) => Err(SessionError::Lost(error.into())),
    }
}

/// Runs until the peer opens a stream it has no business opening, or the connection ends.
pub async fn unexpected_bi(conn: &Connection) -> SessionError {
    match conn.accept_bi().await {
        Ok(_) => Violation::UnexpectedStream.into(),
        Err(error) => SessionError::Lost(error.into()),
    }
}

/// The unidirectional counterpart of [`unexpected_bi`].
pub async fn unexpected_uni(conn: &Connection) -> SessionError {
    match conn.accept_uni().await {
        Ok(_) => Violation::UnexpectedStream.into(),
        Err(error) => SessionError::Lost(error.into()),
    }
}
