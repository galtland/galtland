// SPDX-License-Identifier: AGPL-3.0-only

//! The one configuration file. Every value has a default but the name of the server.

use std::net::{IpAddr, Ipv6Addr};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use anyhow::Context;
use galtcore::link::is_server;
use iroh::RelayUrl;
use iroh_relay::defaults::DEFAULT_HTTPS_PORT as HTTPS;
use serde::Deserialize;
use tracing::warn;

use crate::limits::Rate;

#[derive(Debug, Deserialize)]
pub struct Config {
    /// The domain name that leads here.
    pub host: String,
    /// Where the certificate authority may write to, such as `mailto:me@example.org`.
    pub contact: Option<String>,
    /// Other servers like this one, for the page to use too.
    #[serde(default)]
    pub other_servers: Vec<String>,
    /// Relays without the rest, such as those of the iroh project, for the page to use too.
    #[serde(default)]
    pub other_relays: Vec<RelayUrl>,
    /// Until then the log names the address of every connection.
    log_addresses_until: Option<toml::value::Datetime>,
    #[serde(default)]
    pub certificate: Certificate,
    #[serde(default)]
    pub listen: Listen,
    #[serde(default)]
    pub limits: Limits,
    /// The folder with the web page.
    pub page: Option<PathBuf>,
}

#[derive(Debug, Default, Deserialize)]
pub struct Certificate {
    /// A chain and its key, as PEM, that somebody else renews. They are read again every hour at least.
    pub chain: Option<PathBuf>,
    pub key: Option<PathBuf>,
    /// An authority that speaks ACME, in place of Let's Encrypt.
    pub directory: Option<String>,
    /// A certificate, as PEM, by which to know that authority itself.
    pub authority: Option<PathBuf>,
}

/// Browsers, nodes and authorities expect the ports that are the default.
#[derive(Debug, Deserialize)]
#[serde(default)]
pub struct Listen {
    pub address: IpAddr,
    pub https: u16,
    pub http: u16,
    pub discovery: u16,
    pub stun: u16,
}

impl Default for Listen {
    fn default() -> Self {
        Self {
            address: Ipv6Addr::UNSPECIFIED.into(),
            https: HTTPS,
            http: iroh_relay::defaults::DEFAULT_HTTP_PORT,
            discovery: iroh_relay::defaults::DEFAULT_RELAY_QUIC_PORT,
            stun: STUN_PORT,
        }
    }
}

pub const STUN_PORT: u16 = 3478;

/// Each rate is what can be had at once, and then per second. "Each" is for one address, "all" for all together.
#[derive(Debug, Deserialize)]
#[serde(default)]
pub struct Limits {
    /// TCP connections that are open, and new ones.
    pub open_each: u32,
    pub open_all: u32,
    pub new_each: Rate,
    pub new_all: Rate,
    /// Bytes that nodes and browsers send to each other through the relay.
    pub relayed_each: Rate,
    pub relayed_all: Rate,
    /// The same bytes from one address to one receiver. What is more gets lost.
    pub relayed_to_one: Rate,
    /// Bytes of the page.
    pub page_each: Rate,
    pub page_all: Rate,
    /// Connections that ask for their address over QUIC: open ones, and new ones.
    pub discovery_open_each: u32,
    pub discovery_open_all: u32,
    pub discovery_new_each: Rate,
    pub discovery_new_all: Rate,
    /// Answers to STUN.
    pub stun_each: Rate,
    pub stun_all: Rate,
}

impl Default for Limits {
    fn default() -> Self {
        const KB: f64 = 1e3;
        const MB: f64 = 1e6;
        let rate = |burst, per_second| Rate { burst, per_second };
        Self {
            open_each: 512,
            open_all: 10_000,
            new_each: rate(400.0, 10.0),
            new_all: rate(4_000.0, 400.0),
            relayed_each: rate(6.0 * MB, 20.0 * KB),
            relayed_all: rate(64.0 * MB, 4.0 * MB),
            relayed_to_one: rate(600.0 * KB, 4.0 * KB),
            page_each: rate(100.0 * MB, MB),
            page_all: rate(1_000.0 * MB, 10.0 * MB),
            discovery_open_each: 512,
            discovery_open_all: 10_000,
            discovery_new_each: rate(400.0, 10.0),
            discovery_new_all: rate(4_000.0, 400.0),
            stun_each: rate(200.0, 10.0),
            stun_all: rate(10_000.0, 2_000.0),
        }
    }
}

impl Config {
    pub fn read(file: &Path) -> anyhow::Result<Self> {
        let text = std::fs::read_to_string(file)
            .with_context(|| format!("could not read {}", file.display()))?;
        Self::parse(&text).with_context(|| format!("{} is not right", file.display()))
    }

    fn parse(text: &str) -> anyhow::Result<Self> {
        // Whoever goes back to the version before may have settings that only the newer one knows.
        let unknown = |setting: serde_ignored::Path<'_>| {
            warn!("this version does not know the setting {setting}, and ignores it");
        };
        let config: Self = serde_ignored::deserialize(toml::Deserializer::parse(text)?, unknown)?;
        let Certificate { chain, key, .. } = &config.certificate;
        anyhow::ensure!(
            chain.is_some() == key.is_some(),
            "a certificate needs both `chain` and `key`"
        );
        for host in [&config.host].into_iter().chain(&config.other_servers) {
            anyhow::ensure!(is_server(host), "{host:?} is not the name of a server");
        }
        config.log_addresses_until()?;
        Ok(config)
    }

    /// When the log stops naming addresses.
    pub fn log_addresses_until(&self) -> anyhow::Result<Option<SystemTime>> {
        /// Nobody should forget it.
        const LONGEST: Duration = Duration::from_secs(7 * 24 * 3600);

        let Some(until) = self.log_addresses_until else {
            return Ok(None);
        };
        let until = until.to_string();
        let until = humantime::parse_rfc3339(&until).with_context(|| {
            format!("log_addresses_until = {until} needs a date, a time and Z, such as 2027-01-31T12:00:00Z")
        })?;
        anyhow::ensure!(
            until <= SystemTime::now() + LONGEST,
            "log_addresses_until is more than a week away"
        );
        Ok(Some(until))
    }

    /// How nodes and browsers name this relay.
    pub fn relay(&self) -> anyhow::Result<RelayUrl> {
        match self.listen.https {
            HTTPS => relay_of(&self.host),
            port => relay_of(&format!("{}:{port}", self.host)),
        }
    }

    /// What the page reads before anything else.
    pub fn settings(&self) -> anyhow::Result<serde_json::Value> {
        let mut relays = vec![self.relay()?];
        let mut stun = vec![format!("{}:{}", self.host, self.listen.stun)];
        for host in &self.other_servers {
            relays.push(relay_of(host)?);
            stun.push(format!("{host}:{STUN_PORT}"));
        }
        relays.extend(self.other_relays.iter().cloned());
        Ok(serde_json::json!({ "relays": relays, "stun": stun }))
    }
}

fn relay_of(host: &str) -> anyhow::Result<RelayUrl> {
    Ok(format!("https://{host}/").parse()?)
}
