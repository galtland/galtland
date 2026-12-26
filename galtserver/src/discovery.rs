// SPDX-License-Identifier: AGPL-3.0-only

//! Tells nodes the address that they come from, over QUIC. It speaks as iroh's relay does, and adds limits.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use iroh_relay::quic::ALPN_QUIC_ADDR_DISC;
use noq::crypto::rustls::QuicServerConfig;
use noq::{Endpoint, ServerConfig};
use tokio::time::timeout;

use crate::limits::{Limit, Seats};
use crate::log::AddressLog;

pub struct Discovery {
    seats: Arc<Seats>,
    new: Limit,
}

impl Discovery {
    pub fn new(seats: Arc<Seats>, new: Limit) -> Self {
        Self { seats, new }
    }

    pub fn open(&self) -> u32 {
        self.seats.taken()
    }

    pub fn refused(&self) -> u64 {
        self.seats.refused() + self.new.refused()
    }

    pub fn listen(addr: SocketAddr, tls: &rustls::ServerConfig) -> anyhow::Result<Endpoint> {
        /// Clients say something every 25 seconds.
        const QUIET: Duration = Duration::from_secs(40);
        /// Handshakes that nobody has looked at yet, and what each may send meanwhile. A client sends one packet.
        const UNSEEN: usize = 1_024;
        const UNSEEN_BYTES: u64 = 4_096;

        let mut tls = tls.clone();
        tls.alpn_protocols = vec![ALPN_QUIC_ADDR_DISC.to_vec()];
        let mut config = ServerConfig::with_crypto(Arc::new(QuicServerConfig::try_from(tls)?));
        config
            .max_incoming(UNSEEN)
            .incoming_buffer_size(UNSEEN_BYTES)
            .incoming_buffer_size_total(UNSEEN as u64 * UNSEEN_BYTES);
        let transport = Arc::get_mut(&mut config.transport).context("nobody else has it")?;
        transport
            .max_concurrent_uni_streams(0u8.into())
            .max_concurrent_bidi_streams(0u8.into())
            .datagram_receive_buffer_size(None)
            .max_idle_timeout(Some(QUIET.try_into()?))
            .send_observed_address_reports(true);
        Ok(Endpoint::server(config, addr)?)
    }

    pub async fn run(self: Arc<Self>, endpoint: Endpoint, log: AddressLog) {
        const HANDSHAKE: Duration = Duration::from_secs(10);

        while let Some(incoming) = endpoint.accept().await {
            // Whoever forges an address must not use up what is there for it, or for all.
            if !incoming.remote_address_validated() {
                let _ = incoming.retry();
                continue;
            }
            let ip = incoming.remote_address().ip().to_canonical();
            let seat = self.seats.take(ip);
            let Some(seat) = seat.filter(|_| self.new.take(ip, 1).is_ok()) else {
                log.note("address discovery refused", ip);
                // An answer would go to whoever has this address, which may be somebody else.
                incoming.ignore();
                continue;
            };
            log.note("address discovery", ip);
            tokio::spawn(async move {
                let _seat = seat;
                if let Ok(Ok(connection)) = timeout(HANDSHAKE, incoming).await {
                    connection.closed().await;
                }
            });
        }
    }
}
