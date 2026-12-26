// SPDX-License-Identifier: AGPL-3.0-only

use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};

use anyhow::Context;
use iroh_relay::server::{CertConfig, QuicConfig, RelayConfig, Server, ServerConfig, TlsConfig};
use rustls::pki_types::PrivatePkcs8KeyDer;
use sha2::{Digest, Sha256};

use crate::network::{Link, Network};

/// An iroh relay server on a public address of the simulated network.
pub struct Relay {
    /// Stops when dropped.
    server: Server,
    pub url: String,
    /// Certificate that nodes have to trust.
    pub ca: PathBuf,
    pub ip: Ipv4Addr,
}

impl Relay {
    /// Writes its certificate to `dir`.
    pub async fn start(
        network: &Network,
        name: &str,
        delay_ms: u32,
        dir: &Path,
    ) -> anyhow::Result<Self> {
        let link = Link {
            up_kbit: 1_000_000,
            down_kbit: 1_000_000,
            delay_ms,
            loss_pct: 0.0,
        };
        let device = network.add(name, link).await?;
        let ip = device.ip().context("the relay has no address")?;
        let cert = rcgen::generate_simple_self_signed([ip.to_string()])?;
        let ca = dir.join(name).with_extension("der");
        std::fs::write(&ca, cert.cert.der())?;
        let key = PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der());
        let server_config =
            rustls::ServerConfig::builder_with_provider(iroh_relay::tls::default_provider())
                .with_safe_default_protocol_versions()?
                .with_no_client_auth()
                .with_single_cert(vec![cert.cert.der().clone()], key.into())?;

        let any = Ipv4Addr::UNSPECIFIED;
        let mut relay = RelayConfig::new((any, 80));
        relay.tls = Some(TlsConfig::new(
            (any, 443),
            CertConfig::Manual { server_config },
        ));
        let mut config = ServerConfig::default();
        config.relay = Some(relay);
        config.quic = Some(QuicConfig::new((
            any,
            iroh_relay::defaults::DEFAULT_RELAY_QUIC_PORT,
        )));
        let server = device.spawn(async move |_| Server::spawn(config).await)?;
        Ok(Self {
            server: server.await??,
            url: format!("https://{ip}/"),
            ca,
            ip,
        })
    }

    /// What to tell `galt` about it.
    pub fn args(&self) -> anyhow::Result<[String; 4]> {
        let ca = self.ca.to_str().context("paths are plain text")?;
        Ok(["--relay", &self.url, "--relay-ca", ca].map(str::to_owned))
    }

    /// The line that makes Firefox trust its certificate.
    pub fn override_line(&self) -> anyhow::Result<String> {
        const SHA256: &str = "OID.2.16.840.1.101.3.4.2.1";

        let digest = Sha256::digest(std::fs::read(&self.ca)?);
        let digest: Vec<String> = digest.iter().map(|byte| format!("{byte:02X}")).collect();
        let (ip, digest) = (self.ip, digest.join(":"));
        Ok(format!("{ip}:443:\t{SHA256}\t{digest}\t\n"))
    }

    /// Bytes that nodes sent to each other through this relay so far, by its own count.
    pub fn relayed_bytes(&self) -> u64 {
        self.server.metrics().server.bytes_recv.get()
    }
}
