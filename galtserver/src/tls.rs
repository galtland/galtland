// SPDX-License-Identifier: AGPL-3.0-only

//! The server's certificate, from an authority that speaks ACME or from files.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, AtomicU8, Ordering};
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

use anyhow::Context;
use iroh_relay::tls::{CaTlsConfig, default_provider};
use n0_future::StreamExt;
use rustls::ServerConfig;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::{ClientHello, ResolvesServerCert};
use rustls::sign::CertifiedKey;
use tokio::net::TcpStream;
use tokio::time::sleep;
use tokio_rustls::server::TlsStream;
use tokio_rustls_acme::acme::LETS_ENCRYPT_PRODUCTION_DIRECTORY;
use tokio_rustls_acme::caches::DirCache;
use tokio_rustls_acme::{AcmeAcceptor, AcmeConfig, AcmeState, EventOk};
use tracing::{error, info};
use x509_parser::parse_x509_certificate;
use x509_parser::time::ASN1Time;

use crate::config::Config;

pub struct Tls {
    pub config: Arc<ServerConfig>,
    acme: Option<AcmeAcceptor>,
    pub certificate: Arc<Certificate>,
}

/// How it stands with the certificate. Zero until there is one.
#[derive(Default)]
pub struct Certificate {
    state: AtomicU8,
    /// When it is trouble that it was not renewed, in seconds since 1970. Zero if somebody tells.
    late_at: AtomicI64,
}

impl Certificate {
    const GOOD: u8 = 1;
    /// The one before is still in use.
    const NOT_RENEWED: u8 = 2;

    pub fn trouble(&self) -> Option<&'static str> {
        let late_at = self.late_at.load(Ordering::Relaxed);
        let is_late = late_at != 0 && late_at <= ASN1Time::now().timestamp();
        match self.state.load(Ordering::Relaxed) {
            Self::GOOD if !is_late => None,
            Self::GOOD | Self::NOT_RENEWED => {
                Some("the certificate could not be renewed, see the log")
            }
            _ => Some("there is no certificate yet, see the log"),
        }
    }

    fn set(&self, state: u8) {
        self.state.store(state, Ordering::Relaxed);
    }

    /// Returns whether all was well before.
    fn failed(&self) -> bool {
        let changed = self.state.compare_exchange(
            Self::GOOD,
            Self::NOT_RENEWED,
            Ordering::Relaxed,
            Ordering::Relaxed,
        );
        changed.is_ok()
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
            let files = Files::open(chain.clone(), key.clone())
                .with_context(|| format!("the certificate in {}", chain.display()))?;
            let files = Arc::new(files);
            certificate.set(Certificate::GOOD);
            let next = files.look_again(&certificate);
            tokio::spawn(watch(files.clone(), next, certificate.clone()));
            return Ok(Self {
                config: serve_with(files)?,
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

/// A certificate that somebody else renews in its files.
#[derive(Debug)]
struct Files {
    chain: PathBuf,
    key: PathBuf,
    in_use: RwLock<Arc<CertifiedKey>>,
}

/// From when until when a certificate counts, in seconds since 1970.
#[derive(Clone, Copy)]
struct Validity {
    begin: i64,
    end: i64,
}

impl Validity {
    /// When it should have been renewed. Whoever does that usually does it when a third of its time is left.
    fn late_at(self) -> i64 {
        self.end - (self.end - self.begin) / 6
    }
}

impl Files {
    /// Fails if the files cannot be read or do not fit each other. Whether it is the right time for them does not matter yet.
    fn open(chain: PathBuf, key: PathBuf) -> anyhow::Result<Self> {
        let (certificate, _) = read(&chain, &key)?;
        let in_use = RwLock::new(Arc::new(certificate));
        Ok(Self { chain, key, in_use })
    }

    /// Takes what is in the files into use if it counts now. Fails if somebody has to do something.
    fn renew(&self) -> anyhow::Result<Validity> {
        let (certificate, validity) = read(&self.chain, &self.key)?;
        let now = ASN1Time::now().timestamp();
        anyhow::ensure!(validity.begin <= now, "it does not count yet");
        anyhow::ensure!(now < validity.end, "it has ended");
        *self.in_use.write().unwrap_or_else(PoisonError::into_inner) = Arc::new(certificate);
        anyhow::ensure!(
            now < validity.late_at(),
            "nobody renewed it, and it ends soon"
        );
        Ok(validity)
    }

    /// Renews it, and says how it stands and when to look again.
    fn look_again(&self, certificate: &Certificate) -> Duration {
        const HOUR: u64 = 3600;
        const MINUTE: u64 = 60;

        match self.renew() {
            Ok(validity) => {
                let late_at = validity.late_at();
                certificate.late_at.store(late_at, Ordering::Relaxed);
                certificate.set(Certificate::GOOD);
                let left = late_at - ASN1Time::now().timestamp();
                // Soon enough to find a new one before this one is late.
                Duration::from_secs((left.max(0).unsigned_abs() / 10).clamp(MINUTE, HOUR))
            }
            Err(error) => {
                if certificate.failed() {
                    error!("the certificate in {}: {error:#}", self.chain.display());
                }
                // Perhaps somebody is just writing them.
                Duration::from_secs(MINUTE)
            }
        }
    }
}

impl ResolvesServerCert for Files {
    fn resolve(&self, _: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        let in_use = self.in_use.read().unwrap_or_else(PoisonError::into_inner);
        Some(in_use.clone())
    }
}

/// Fails unless the key is the one of the certificate, and the rest of the chain are certificates too. Whether browsers trust
/// them is not looked at.
fn read(chain: &Path, key: &Path) -> anyhow::Result<(CertifiedKey, Validity)> {
    let chain: Vec<_> = CertificateDer::pem_file_iter(chain)?.collect::<Result<_, _>>()?;
    let mut validities = Vec::new();
    for der in &chain {
        let (_, certificate) = parse_x509_certificate(der).ok().context("one is none")?;
        let validity = certificate.validity();
        validities.push(Validity {
            begin: validity.not_before.timestamp(),
            end: validity.not_after.timestamp(),
        });
    }
    let validity = *validities.first().context("there is none")?;
    let key = PrivateKeyDer::from_pem_file(key).context("could not read its key")?;
    let certificate = CertifiedKey::from_der(chain, key, &default_provider())?;
    Ok((certificate, validity))
}

/// Takes the certificate from its files again and again.
async fn watch(files: Arc<Files>, mut next: Duration, certificate: Arc<Certificate>) {
    loop {
        sleep(next).await;
        next = files.look_again(&certificate);
    }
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

#[cfg(test)]
mod tests {
    use rcgen::{CertificateParams, KeyPair, date_time_ymd};

    use super::*;

    #[test]
    fn a_certificate_from_files_is_in_use_while_it_counts_and_trouble_before_it_ends()
    -> anyhow::Result<()> {
        let folder = std::env::temp_dir().join(format!("galt-certificate-{}", std::process::id()));
        std::fs::create_dir_all(&folder)?;
        let [chain, key] = ["chain.pem", "key.pem"].map(|name| folder.join(name));
        let (own, other) = (KeyPair::generate()?, KeyPair::generate()?);
        let write = |begin, end, written: &KeyPair| {
            let mut params = CertificateParams::new(["here.example".to_owned()])?;
            params.not_before = date_time_ymd(begin, 1, 1);
            params.not_after = date_time_ymd(end, 1, 1);
            let made = params.self_signed(&own)?;
            std::fs::write(&chain, made.pem())?;
            std::fs::write(&key, written.serialize_pem())?;
            anyhow::Ok(made.der().clone())
        };
        write(2000, 3000, &other)?;
        assert!(Files::open(chain.clone(), key.clone()).is_err());
        let mut expected = write(2000, 3000, &own)?;
        let files = Files::open(chain.clone(), key.clone())?;
        // The years when it counts, whether the key is the right one, and whether it is taken into use and is no trouble.
        for (begin, end, written, is_used, is_good) in [
            (2001, 3000, &own, true, true),
            (2002, 3000, &other, false, false),
            (2900, 3000, &own, false, false),
            (2000, 2001, &own, false, false),
            // Less than a sixth of eleven centuries is left.
            (1000, 2100, &own, true, false),
            (2003, 3000, &own, true, true),
        ] {
            let certificate = Certificate::default();
            certificate.set(Certificate::GOOD);
            let made = write(begin, end, written)?;
            if is_used {
                expected = made;
            }
            files.look_again(&certificate);
            assert_eq!(certificate.trouble().is_none(), is_good, "{begin} to {end}");
            let in_use = files.in_use.read().expect("nobody panicked").clone();
            assert_eq!(in_use.cert[0], expected, "{begin} to {end}");
        }
        // It becomes trouble by itself, whenever somebody asks.
        let certificate = Certificate::default();
        files.look_again(&certificate);
        let now = ASN1Time::now().timestamp();
        for (late_at, is_good) in [(now + 100, true), (now, false)] {
            certificate.late_at.store(late_at, Ordering::Relaxed);
            assert_eq!(certificate.trouble().is_none(), is_good);
        }
        let broken = "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n";
        let whole = std::fs::read_to_string(&chain)?;
        std::fs::write(&chain, whole + broken)?;
        assert!(files.renew().is_err());
        std::fs::remove_file(&chain)?;
        assert!(files.renew().is_err());
        std::fs::remove_dir_all(&folder)?;
        Ok(())
    }
}
