// SPDX-License-Identifier: AGPL-3.0-only

//! The server's certificate, from an authority that speaks ACME or from files.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};

use anyhow::Context;
use iroh_relay::server::{DEFAULT_CERT_RELOAD_INTERVAL, reloading_resolver};
use iroh_relay::tls::{CaTlsConfig, default_provider};
use n0_future::StreamExt;
use rustls::ServerConfig;
use rustls::pki_types::CertificateDer;
use rustls::pki_types::pem::PemObject;
use rustls::server::ResolvesServerCert;
use tokio::net::TcpStream;
use tokio_rustls::server::TlsStream;
use tokio_rustls_acme::acme::LETS_ENCRYPT_PRODUCTION_DIRECTORY;
use tokio_rustls_acme::caches::DirCache;
use tokio_rustls_acme::{AcmeAcceptor, AcmeConfig, AcmeState, EventOk};
use tracing::{error, info};

use crate::config::Config;

pub struct Tls {
    pub config: Arc<ServerConfig>,
    acme: Option<AcmeAcceptor>,
    pub certificate: Arc<Certificate>,
}

/// How it stands with the certificate. Zero until there is one.
#[derive(Default)]
pub struct Certificate(AtomicU8);

impl Certificate {
    const GOOD: u8 = 1;
    /// The one before is still in use.
    const NOT_RENEWED: u8 = 2;

    pub fn trouble(&self) -> Option<&'static str> {
        match self.0.load(Ordering::Relaxed) {
            Self::GOOD => None,
            Self::NOT_RENEWED => Some("the certificate could not be renewed, see the log"),
            _ => Some("there is no certificate yet, see the log"),
        }
    }

    fn set(&self, state: u8) {
        self.0.store(state, Ordering::Relaxed);
    }

    fn failed(&self) {
        let _ = self.0.compare_exchange(
            Self::GOOD,
            Self::NOT_RENEWED,
            Ordering::Relaxed,
            Ordering::Relaxed,
        );
    }
}

/// Trusts only the authorities in this PEM file, or else the public ones.
pub fn trust(authority: Option<&Path>) -> anyhow::Result<CaTlsConfig> {
    let Some(file) = authority else {
        return Ok(CaTlsConfig::embedded());
    };
    let certificates = CertificateDer::pem_file_iter(file)?.collect::<Result<Vec<_>, _>>();
    let certificates = certificates.with_context(|| format!("{} is no PEM", file.display()))?;
    Ok(CaTlsConfig::custom_roots(certificates))
}

/// Where the account at the authority and the certificate stay. All that this server ever stores.
fn store() -> PathBuf {
    // systemd names the folder of the service, if it made one.
    std::env::var_os("STATE_DIRECTORY").map_or("/var/lib/galt-server".into(), PathBuf::from)
}

impl Tls {
    pub async fn new(config: &Config) -> anyhow::Result<Self> {
        let certificate = Arc::new(Certificate::default());
        let wanted = &config.certificate;
        if let (Some(chain), Some(key)) = (&wanted.chain, &wanted.key) {
            let provider = default_provider();
            let resolver = reloading_resolver(
                &provider,
                chain.clone(),
                key.clone(),
                DEFAULT_CERT_RELOAD_INTERVAL,
            );
            let resolver = resolver.await.map_err(anyhow::Error::from)?;
            certificate.set(Certificate::GOOD);
            return Ok(Self {
                config: serve_with(resolver)?,
                acme: None,
                certificate,
            });
        }
        let client = trust(wanted.authority.as_deref())?.client_config(default_provider())?;
        let directory = wanted.directory.as_deref();
        let state = AcmeConfig::new_with_client_tls_config([&config.host], Arc::new(client))
            .contact(&config.contact)
            .directory(directory.unwrap_or(LETS_ENCRYPT_PRODUCTION_DIRECTORY))
            .cache(DirCache::new(store()))
            .state();
        let tls = Self {
            config: serve_with(state.resolver())?,
            acme: Some(state.acceptor()),
            certificate: certificate.clone(),
        };
        tokio::spawn(keep(state, certificate));
        Ok(tls)
    }

    /// `None` if it was only the authority, which looks whether this is the right server.
    pub async fn accept(&self, stream: TcpStream) -> std::io::Result<Option<TlsStream<TcpStream>>> {
        let Some(acme) = &self.acme else {
            let acceptor = tokio_rustls::TlsAcceptor::from(self.config.clone());
            return acceptor.accept(stream).await.map(Some);
        };
        match acme.accept(stream).await? {
            Some(begun) => begun.into_stream(self.config.clone()).await.map(Some),
            None => Ok(None),
        }
    }
}

fn serve_with(resolver: Arc<dyn ResolvesServerCert>) -> anyhow::Result<Arc<ServerConfig>> {
    let config = ServerConfig::builder_with_provider(default_provider())
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_cert_resolver(resolver);
    Ok(Arc::new(config))
}

/// Gets a certificate, and a new one before each ends.
async fn keep(mut state: AcmeState<std::io::Error>, certificate: Arc<Certificate>) {
    while let Some(event) = state.next().await {
        match event {
            Ok(EventOk::DeployedCachedCert) => {
                certificate.set(Certificate::GOOD);
                info!("the certificate from before is in use");
            }
            Ok(EventOk::DeployedNewCert) => {
                certificate.set(Certificate::GOOD);
                info!("a new certificate is in use");
            }
            Ok(_) => {}
            Err(error) => {
                certificate.failed();
                error!("no new certificate: {error}");
            }
        }
    }
}
