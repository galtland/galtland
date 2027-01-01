// SPDX-License-Identifier: AGPL-3.0-only

//! The other side of a gateway, without a browser. Only for tests and simulations: `galt` does not use it.

use std::time::Duration;

use anyhow::Context;
use bytes::Bytes;
use galtcore::browser::{ALPN, Ask, Gateway, Reply, Up};
use galtcore::id::Track;
use galtcore::link::Candidate;
use iroh::endpoint::{Connection, RecvStream, SendStream, presets};
use iroh::{Endpoint, SecretKey};
use tokio::net::UdpSocket;
use tokio::time::{Instant, timeout_at};

use super::rtc::{End, Identity, Rtc};
use crate::net::{read_control, write_control};
use crate::relays::Relays;

/// A conversation through the relay, which is all that iroh can use in a browser.
pub struct Talk {
    pub conn: Connection,
    /// The connection ends with it.
    pub endpoint: Endpoint,
    asks: SendStream,
    pub answers: RecvStream,
}

impl Talk {
    pub async fn begin(relays: &Relays, gateway: Gateway) -> anyhow::Result<Self> {
        let endpoint = Endpoint::builder(presets::Minimal)
            .clear_ip_transports()
            .relay_mode(relays.mode())
            .ca_tls_config(relays.tls())
            .bind()
            .await?;
        let to = relays.locate(&Candidate {
            peer: gateway.peer,
            relay: gateway.relay,
            addrs: Vec::new(),
        })?;
        let conn = endpoint.connect(to, ALPN).await?;
        let (asks, answers) = conn.open_bi().await?;
        Ok(Self {
            conn,
            endpoint,
            asks,
            answers,
        })
    }

    pub async fn tell(&mut self, ask: Ask) -> anyhow::Result<()> {
        write_control(&mut self.asks, &ask.encode()).await
    }

    pub async fn ask(&mut self, ask: Ask) -> anyhow::Result<Reply> {
        self.tell(ask).await?;
        let body = read_control(&mut self.answers).await?;
        Reply::decode(&body).context("no reply")
    }

    pub async fn has_slot(&mut self, track: Track) -> anyhow::Result<bool> {
        match self.ask(Ask::Hello(track)).await? {
            Reply::Welcome { has_slot, .. } => Ok(has_slot),
            other => anyhow::bail!("{other:?}"),
        }
    }
}

pub struct Browser {
    pub rtc: Rtc,
    socket: UdpSocket,
    /// Another way to the gateway, as a VPN next to the network is. A browser tries both, and may send all else by the
    /// one while the gateway prefers the other.
    detour: Option<UdpSocket>,
    messages: std::vec::IntoIter<Bytes>,
}

impl Browser {
    pub async fn connect(relays: &Relays, gateway: Gateway, track: Track) -> anyhow::Result<Self> {
        let anywhere = UdpSocket::bind("0.0.0.0:0").await?;
        Self::connect_by(relays, gateway, track, false, anywhere, None).await
    }

    pub async fn connect_by(
        relays: &Relays,
        gateway: Gateway,
        track: Track,
        begins: bool,
        socket: UdpSocket,
        detour: Option<UdpSocket>,
    ) -> anyhow::Result<Self> {
        let mut talk = Talk::begin(relays, gateway).await?;
        Self::connect_through(&mut talk, track, begins, socket, detour).await
    }

    /// By a conversation that can go on after that.
    pub async fn connect_through(
        talk: &mut Talk,
        track: Track,
        begins: bool,
        socket: UdpSocket,
        detour: Option<UdpSocket>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(talk.has_slot(track).await?, "no slot");
        let (identity, random) = (Identity::generate()?, SecretKey::generate().to_bytes());
        let answer = match talk
            .ask(Ask::Offer(identity.describe(&random), begins))
            .await?
        {
            Reply::Answer(answer) => answer,
            other => anyhow::bail!("turned away: {other:?}"),
        };
        let addr = answer.addrs.first().context("the gateway has no address")?;
        // Asks the kernel which address it would use, and sends nothing.
        let route = std::net::UdpSocket::bind("0.0.0.0:0")?;
        route.connect(addr)?;
        let local = (route.local_addr()?.ip(), socket.local_addr()?.port()).into();
        let now = Instant::now().into_std();
        let rtc = Rtc::new(End::Browser, &identity, answer, local, random, 0, now)?;
        let mut browser = Self {
            rtc,
            socket,
            detour,
            messages: Vec::new().into_iter(),
        };
        while !browser.rtc.is_open() {
            anyhow::ensure!(!browser.rtc.is_lost(), "no path");
            browser.work().await?;
        }
        Ok(browser)
    }

    pub fn say(&mut self, up: Up) -> anyhow::Result<()> {
        self.rtc.send(up.encode().into())
    }

    /// Sends what is due and waits for a packet, or until something is due again.
    pub async fn work(&mut self) -> anyhow::Result<()> {
        let progress = self.rtc.poll(Instant::now().into_std())?;
        for (to, packet) in &progress.packets {
            let is_check = packet.first().is_some_and(|first| *first < 4);
            if let Some(detour) = self.detour.as_ref().filter(|_| is_check) {
                detour.send_to(packet, to).await?;
            }
            self.socket.send_to(packet, to).await?;
        }
        if !progress.messages.is_empty() {
            self.messages = progress.messages.into_iter();
            return Ok(());
        }
        if !progress.packets.is_empty() {
            return Ok(());
        }
        let (mut buffer, mut other) = ([0; 2048], [0; 2048]);
        let due = Instant::from(self.rtc.due()).max(Instant::now() + Duration::from_millis(1));
        let by_detour = async {
            match &self.detour {
                Some(detour) => detour.recv_from(&mut other).await,
                None => std::future::pending().await,
            }
        };
        let received = async {
            tokio::select! {
                received = self.socket.recv_from(&mut buffer) => received.map(|from| (from, false)),
                received = by_detour => received.map(|from| (from, true)),
            }
        };
        if let Ok(received) = timeout_at(due, received).await {
            let ((len, source), is_other) = received?;
            let packet = if is_other {
                &other[..len]
            } else {
                &buffer[..len]
            };
            self.rtc
                .receive(packet, source, Instant::now().into_std())?;
        }
        Ok(())
    }

    pub async fn message(&mut self) -> anyhow::Result<Bytes> {
        loop {
            if let Some(message) = self.messages.next() {
                return Ok(message);
            }
            anyhow::ensure!(!self.rtc.is_lost(), "the gateway is gone");
            self.work().await?;
        }
    }

    /// Bytes that come within `time`.
    pub async fn count(&mut self, time: Duration) -> anyhow::Result<u64> {
        let (until, mut bytes) = (Instant::now() + time, 0);
        while let Ok(message) = timeout_at(until, self.message()).await {
            bytes += message?.len() as u64;
        }
        Ok(bytes)
    }
}
