// SPDX-License-Identifier: AGPL-3.0-only

//! Tries each part of a server from outside, as nodes and browsers use it.

use std::net::{Ipv4Addr, SocketAddr};
use std::path::Path;
use std::time::Duration;

use anyhow::{Context, ensure};
use iroh::{RelayUrl, SecretKey};
use iroh_relay::client::{Client, ClientBuilder};
use iroh_relay::http::ProtocolVersion;
use iroh_relay::protos::relay::{ClientToRelayMsg, Datagrams, RelayToClientMsg};
use iroh_relay::quic::QuicClient;
use iroh_relay::tls::default_provider;
use n0_future::{SinkExt, StreamExt};
use rustls::ClientConfig;
use tokio::net::{UdpSocket, lookup_host};
use tokio::time::timeout;

use crate::config::{Listen, STUN_PORT};
use crate::tls::trust;

/// Prints how each part does. Returns whether all of them work.
pub async fn run(host: &str, authority: Option<&Path>) -> anyhow::Result<bool> {
    const PATIENCE: Duration = Duration::from_secs(10);

    let tls = trust(authority)?.client_config(default_provider())?;
    let mut works = true;
    let mut tell = |part: &str, result: Result<anyhow::Result<String>, _>| {
        let result = result.unwrap_or_else(|_| Err(anyhow::anyhow!("no answer")));
        works &= result.is_ok();
        match result {
            Ok(told) => println!("ok      {part}: {told}"),
            Err(error) => println!("BROKEN  {part}: {error:#}"),
        }
    };
    tell("page, TCP 443", timeout(PATIENCE, page(host, &tls)).await);
    tell("relay, TCP 443", timeout(PATIENCE, relay(host, &tls)).await);
    tell(
        "way to the page, TCP 80",
        timeout(PATIENCE, plain(host, &tls)).await,
    );
    let discovery = Listen::default().discovery;
    tell(
        &format!("address discovery, UDP {discovery}"),
        timeout(PATIENCE, discover(host, discovery, tls)).await,
    );
    tell(
        &format!("STUN, UDP {STUN_PORT}"),
        timeout(PATIENCE, stun(host)).await,
    );
    Ok(works)
}

/// Prints what the server on this computer says about itself. Returns whether all is well.
pub async fn health(port: u16) -> anyhow::Result<bool> {
    const PATIENCE: Duration = Duration::from_secs(10);

    let tls = trust(None)?.client_config(default_provider())?;
    let asked = browser(&tls)?.get(format!("http://127.0.0.1:{port}/healthz"));
    let answer = asked.timeout(PATIENCE).send().await?;
    let is_well = answer.status().is_success();
    println!("{}", answer.text().await?);
    Ok(is_well)
}

fn browser(tls: &ClientConfig) -> anyhow::Result<reqwest::Client> {
    let client = reqwest::Client::builder().tls_backend_preconfigured(tls.clone());
    Ok(client.redirect(reqwest::redirect::Policy::none()).build()?)
}

async fn page(host: &str, tls: &ClientConfig) -> anyhow::Result<String> {
    let client = browser(tls)?;
    let get = async |path| {
        let answer = client.get(format!("https://{host}{path}")).send().await?;
        anyhow::Ok(answer.error_for_status()?.text().await?)
    };
    ensure!(get("/").await?.contains("galtland"), "it is another page");
    let settings: serde_json::Value = serde_json::from_str(&get("/settings.json").await?)?;
    let relays = settings["relays"].as_array().context("no settings")?;
    Ok(format!("names {} relays", relays.len()))
}

async fn plain(host: &str, tls: &ClientConfig) -> anyhow::Result<String> {
    let answer = browser(tls)?.get(format!("http://{host}/")).send().await?;
    ensure!(answer.status().is_redirection(), "no redirect");
    Ok("leads to HTTPS".into())
}

/// Sends something from one client to another.
async fn relay(host: &str, tls: &ClientConfig) -> anyhow::Result<String> {
    const WORDS: &[u8] = b"is this a relay?";

    let (from, to) = (SecretKey::generate(), SecretKey::generate());
    let mut sender = connect(host, tls, from).await?;
    let mut receiver = connect(host, tls, to.clone()).await?;
    let message = ClientToRelayMsg::Datagrams {
        dst_endpoint_id: to.public(),
        datagrams: Datagrams::from(WORDS),
    };
    sender.send(message).await?;
    while let Some(message) = receiver.next().await {
        if let RelayToClientMsg::Datagrams { datagrams, .. } = message? {
            ensure!(datagrams.contents == WORDS, "it changed a message");
            return Ok("passes messages on".into());
        }
    }
    anyhow::bail!("it closed the connection")
}

pub async fn connect(host: &str, tls: &ClientConfig, key: SecretKey) -> anyhow::Result<Client> {
    let url: RelayUrl = format!("https://{host}/").parse()?;
    let client = ClientBuilder::new(url, key, iroh::dns::DnsResolver::new())
        .tls_client_config(tls.clone())
        .min_protocol_version(ProtocolVersion::V3);
    Ok(client.connect().await?)
}

async fn discover(host: &str, port: u16, tls: ClientConfig) -> anyhow::Result<String> {
    let addr = resolve(host, port).await?;
    let endpoint = noq::Endpoint::client((Ipv4Addr::UNSPECIFIED, 0).into())?;
    let client = QuicClient::new(endpoint, tls);
    let connection = client.create_conn(addr, host).await?;
    let mut observed = connection.observed_external_addr();
    let seen = observed.next().await.context("it tells no address")?;
    Ok(format!(
        "sees this computer at {}",
        seen.ip().to_canonical()
    ))
}

async fn stun(host: &str) -> anyhow::Result<String> {
    // A request without attributes, with any number that is not the same twice in a row.
    let mut request = vec![0, 1, 0, 0, 0x21, 0x12, 0xa4, 0x42];
    request.extend_from_slice(&SecretKey::generate().to_bytes()[..12]);
    let socket = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).await?;
    socket.connect(resolve(host, STUN_PORT).await?).await?;
    let mut answer = [0; 64];
    let len = loop {
        socket.send(&request).await?;
        if let Ok(len) = timeout(Duration::from_secs(1), socket.recv(&mut answer)).await {
            break len?;
        }
    };
    ensure!(
        len == 32 && answer[4..20] == request[4..20],
        "a strange answer"
    );
    let ip = [
        answer[28] ^ 0x21,
        answer[29] ^ 0x12,
        answer[30] ^ 0xa4,
        answer[31] ^ 0x42,
    ];
    Ok(format!("sees this computer at {}", Ipv4Addr::from(ip)))
}

async fn resolve(host: &str, port: u16) -> anyhow::Result<SocketAddr> {
    let mut addrs = lookup_host((host, port)).await?;
    addrs
        .find(SocketAddr::is_ipv4)
        .context("the name has no IPv4 address")
}
