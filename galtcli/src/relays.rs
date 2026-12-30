// SPDX-License-Identifier: AGPL-3.0-only

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use galtcore::id::RelayId;
use galtcore::link::Candidate;
use iroh::endpoint::RelayStatus;
use iroh::tls::CaTlsConfig;
use iroh::{Endpoint, EndpointAddr, EndpointId, RelayMode, RelayUrl, TransportAddr, Watcher};
use tokio::time::sleep;
use tracing::debug;

/// The only relay servers a node contacts: those of its own command line, or else of the link it was given, or else the
/// public ones. Peers name relays by [`RelayId`], which means something only to a node that has the same relay in its
/// list. So no peer can send a node to a server of its choice.
#[derive(Clone, Debug, Default)]
pub struct Relays {
    known: Vec<(RelayId, RelayUrl)>,
    /// Trusted instead of the public certificate authorities.
    ca: Vec<Vec<u8>>,
    /// Whether these are the relays of everybody, and not a few that were chosen for this broadcast.
    is_public: bool,
}

impl Relays {
    pub fn new(urls: impl IntoIterator<Item = RelayUrl>) -> Self {
        let known = urls.into_iter().map(|url| (RelayId::of(url.as_str()), url));
        Self {
            known: known.collect(),
            ..Self::default()
        }
    }

    /// The shared relays that iroh's makers run for development.
    pub fn public() -> Self {
        Self {
            is_public: true,
            ..Self::new(RelayMode::Default.relay_map().urls::<Vec<_>>())
        }
    }

    /// Trusts the certificate in this DER file, and no public authority any more.
    pub fn with_ca(mut self, file: &Path) -> anyhow::Result<Self> {
        let der = std::fs::read(file).context("could not read the relay certificate")?;
        self.ca.push(der);
        Ok(self)
    }

    pub fn is_empty(&self) -> bool {
        self.known.is_empty()
    }

    pub fn url(&self, id: RelayId) -> Option<&RelayUrl> {
        let mut known = self.known.iter();
        known.find(|(known, _)| *known == id).map(|(_, url)| url)
    }

    /// How to dial a node.
    pub(crate) fn locate(&self, node: &Candidate) -> anyhow::Result<EndpointAddr> {
        let id = EndpointId::from_bytes(&node.peer.0).context("no such node can exist")?;
        let addrs = node.addrs.iter().copied().map(TransportAddr::Ip);
        // A relay that is not in this list is not contacted, and could not be: only its hash is known.
        let relay = node.relay.and_then(|relay| self.url(relay));
        let relays = relay.into_iter().flat_map(|relay| self.places(relay));
        let relays = relays.cloned().map(TransportAddr::Relay);
        Ok(EndpointAddr::from_parts(id, addrs.chain(relays)))
    }

    /// Where to ask for a node that was last heard of at this relay. If that one is gone, the node is at another of the
    /// few that were chosen for this broadcast.
    fn places<'a>(&'a self, last: &'a RelayUrl) -> impl Iterator<Item = &'a RelayUrl> {
        let known = self.known.iter().map(|(_, url)| url);
        known.filter(move |url| *url == last || !self.is_public)
    }

    /// Notices when the relay where others ask for this node is gone, and has another one chosen, or the same once it is
    /// back. iroh does so by itself, but only every half minute. Never ends.
    pub(crate) async fn keep_home(&self, endpoint: &Endpoint) {
        /// The same relay may be back at once.
        const PATIENCE: Duration = Duration::from_secs(1);
        /// Between two attempts to find another.
        const PAUSE: Duration = Duration::from_secs(5);

        let mut status = endpoint.home_relay_status();
        let mut was_there = false;
        while let Some((_, url)) = self.known.first() {
            let is_there = |status: Vec<RelayStatus>| status.iter().any(RelayStatus::is_connected);
            // Read once, since a change between two readings would go unnoticed.
            let is_there_now = is_there(status.get());
            was_there |= is_there_now;
            if is_there_now || !was_there {
                if status.updated().await.is_err() {
                    break;
                }
                continue;
            }
            sleep(PATIENCE).await;
            if !is_there(status.get()) {
                debug!("the relay is gone, measuring all again");
                // Nothing is new about it, but after this iroh measures all of them again.
                let same = Arc::new(url.clone().into());
                endpoint.insert_relay(url.clone(), same).await;
                sleep(PAUSE).await;
            }
        }
        std::future::pending().await
    }

    /// Names or addresses of their computers.
    pub(crate) fn hosts(&self) -> impl Iterator<Item = String> {
        let hosts = self.known.iter().filter_map(|(_, url)| url.host_str());
        hosts.map(|host| host.trim_end_matches('.').to_owned())
    }

    pub(crate) fn tls_client(&self) -> anyhow::Result<noq::rustls::ClientConfig> {
        Ok(self
            .tls()
            .client_config(iroh_relay::tls::default_provider())?)
    }

    pub(crate) fn mode(&self) -> RelayMode {
        if self.is_empty() {
            RelayMode::Disabled
        } else {
            RelayMode::custom(self.known.iter().map(|(_, url)| url.clone()))
        }
    }

    pub fn tls(&self) -> CaTlsConfig {
        if self.ca.is_empty() {
            CaTlsConfig::default()
        } else {
            CaTlsConfig::custom_roots(self.ca.iter().map(|der| der.clone().into()))
        }
    }
}
