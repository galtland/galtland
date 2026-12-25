// SPDX-License-Identifier: AGPL-3.0-only

use std::path::Path;

use anyhow::Context;
use galtcore::id::RelayId;
use iroh::tls::CaTlsConfig;
use iroh::{RelayMode, RelayUrl};

/// The only relay servers a node contacts. Links and peers name relays by [`RelayId`], which means something only to
/// a node that has the same relay in its list. So nobody can send a node to a server of their choice.
#[derive(Clone, Debug, Default)]
pub struct Relays {
    known: Vec<(RelayId, RelayUrl)>,
    /// Trusted instead of the public certificate authorities.
    ca: Vec<Vec<u8>>,
}

impl Relays {
    pub fn new(urls: impl IntoIterator<Item = RelayUrl>) -> Self {
        let known = urls.into_iter().map(|url| (RelayId::of(url.as_str()), url));
        Self {
            known: known.collect(),
            ca: Vec::new(),
        }
    }

    /// The shared relays that iroh's makers run for development.
    pub fn public() -> Self {
        Self::new(RelayMode::Default.relay_map().urls::<Vec<_>>())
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

    pub(crate) fn mode(&self) -> RelayMode {
        if self.is_empty() {
            RelayMode::Disabled
        } else {
            RelayMode::custom(self.known.iter().map(|(_, url)| url.clone()))
        }
    }

    pub(crate) fn tls(&self) -> CaTlsConfig {
        if self.ca.is_empty() {
            CaTlsConfig::default()
        } else {
            CaTlsConfig::custom_roots(self.ca.iter().map(|der| der.clone().into()))
        }
    }
}
