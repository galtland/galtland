// SPDX-License-Identifier: AGPL-3.0-only

//! The program as it is, on this computer, as nodes and browsers use it.

use std::fs;
use std::io::Read;
use std::net::{Ipv4Addr, SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use anyhow::Context;
use galtcore::stun;
use http::Method;
use iroh::SecretKey;
use iroh_relay::MAX_PACKET_SIZE;
use iroh_relay::client::{Client, ClientBuilder};
use iroh_relay::http::ProtocolVersion;
use iroh_relay::protos::relay::{ClientToRelayMsg, Datagrams, RelayToClientMsg};
use iroh_relay::quic::QuicClient;
use iroh_relay::tls::{CaTlsConfig, default_provider};
use n0_future::{SinkExt, StreamExt};
use rustls::ClientConfig;
use rustls::pki_types::ServerName;
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpStream, UdpSocket};
use tokio::time::{sleep, timeout};
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;

const HERE: &str = "127.0.0.1";
/// Fits in a packet, as whatever nodes send each other.
const MESSAGE: usize = 1_000;
/// In the folder of the page, but no part of it.
const NOT_SERVED: [&str; 3] = ["key.txt", "old.html", "notes.js"];

struct Server {
    process: Child,
    folder: PathBuf,
    ports: [u16; 4],
    tls: ClientConfig,
}

impl Server {
    async fn start(name: &str, more: &str) -> anyhow::Result<Self> {
        match Self::try_start(name, more).await {
            Err(error) if error.to_string().contains("could not listen") => {
                Self::try_start(name, more).await
            }
            started => started,
        }
    }

    async fn try_start(name: &str, more: &str) -> anyhow::Result<Self> {
        let folder = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(name);
        fs::create_dir_all(folder.join("page"))?;
        let made = rcgen::generate_simple_self_signed([HERE.to_owned()])?;
        fs::write(folder.join("chain.pem"), made.cert.pem())?;
        fs::write(folder.join("key.pem"), made.signing_key.serialize_pem())?;
        for name in names_of_page()? {
            fs::write(folder.join("page").join(name), "a part")?;
        }
        fs::write(folder.join("page/index.html"), "a page".repeat(100))?;
        fs::write(folder.join("page/licenses.txt"), "licenses")?;
        for name in NOT_SERVED {
            fs::write(folder.join("page").join(name), "a secret")?;
        }
        let mut ports = [0; 4];
        // Held until all are chosen, so that no two are the same.
        let mut held = Vec::new();
        for port in &mut ports {
            let listener = TcpListener::bind((HERE, 0))?;
            *port = listener.local_addr()?.port();
            held.push(listener);
        }
        drop(held);
        let [https, http, discovery, stun] = ports;
        let at = folder.display();
        let config = format!(
            "host = '{HERE}'\npage = '{at}/page'\nother_servers = ['other.example']\n{more}\n\
             [certificate]\nchain = '{at}/chain.pem'\nkey = '{at}/key.pem'\n\
             [listen]\naddress = '{HERE}'\nhttps = {https}\nhttp = {http}\ndiscovery = {discovery}\nstun = {stun}\n"
        );
        fs::write(folder.join("server.toml"), config)?;
        let process = Command::new(env!("CARGO_BIN_EXE_galt-server"))
            .arg("run")
            .arg(folder.join("server.toml"))
            .env_remove("RUST_LOG")
            .stderr(Stdio::piped())
            .spawn()?;
        let tls = CaTlsConfig::custom_roots([made.cert.der().clone()]);
        let mut server = Self {
            process,
            folder,
            ports,
            tls: tls.client_config(default_provider())?,
        };
        let begun = Instant::now();
        loop {
            let is_well = server.health().await.is_ok();
            if let Some(status) = server.process.try_wait()? {
                let mut log = String::new();
                let mut stderr = server.process.stderr.take().context("it is piped")?;
                stderr.read_to_string(&mut log)?;
                anyhow::bail!("it ended with {status}: {log}");
            }
            if is_well {
                break;
            }
            anyhow::ensure!(
                begun.elapsed() < Duration::from_secs(10),
                "it does not start"
            );
            sleep(Duration::from_millis(20)).await;
        }
        Ok(server)
    }

    async fn get(&self, path: &str) -> anyhow::Result<reqwest::Response> {
        let url = format!("https://{HERE}:{}{path}", self.ports[0]);
        self.request(Method::GET, url).await
    }

    async fn health(&self) -> anyhow::Result<Value> {
        // Not over HTTP: another test can have taken the ports, but its server has another certificate.
        let answer = self.get("/healthz").await?.error_for_status()?;
        Ok(serde_json::from_str(&answer.text().await?)?)
    }

    async fn request(&self, method: Method, url: String) -> anyhow::Result<reqwest::Response> {
        let client = reqwest::Client::builder().tls_backend_preconfigured(self.tls.clone());
        Ok(client.build()?.request(method, url).send().await?)
    }

    async fn connect(&self, key: &SecretKey) -> anyhow::Result<Client> {
        let url = format!("https://{HERE}:{}/", self.ports[0]).parse::<iroh::RelayUrl>()?;
        let client = ClientBuilder::new(url, key.clone(), iroh::dns::DnsResolver::new())
            .tls_client_config(self.tls.clone())
            .min_protocol_version(ProtocolVersion::V3);
        Ok(client.connect().await?)
    }

    /// Ends it, and returns all that it wrote.
    fn end(mut self) -> anyhow::Result<String> {
        let id = self.process.id().to_string();
        Command::new("kill").args(["-TERM", &id]).status()?;
        let mut log = String::new();
        let mut stderr = self.process.stderr.take().context("it is piped")?;
        stderr.read_to_string(&mut log)?;
        anyhow::ensure!(self.process.wait()?.success(), "it failed: {log}");
        Ok(log)
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
        let _ = fs::remove_dir_all(&self.folder);
    }
}

/// Sends so many messages from one client to another as fast as it goes. Returns how many arrived within `during`.
async fn send(server: &Server, count: usize, during: Duration) -> anyhow::Result<usize> {
    let (from, to) = (SecretKey::generate(), SecretKey::generate());
    let (mut sender, mut receiver) = (server.connect(&from).await?, server.connect(&to).await?);
    let sending = async {
        for _ in 0..count {
            let message = ClientToRelayMsg::Datagrams {
                dst_endpoint_id: to.public(),
                datagrams: Datagrams::from([7; MESSAGE]),
            };
            sender.send(message).await?;
        }
        std::future::pending::<anyhow::Result<()>>().await
    };
    let mut arrived = 0;
    let receiving = async {
        while arrived < count {
            match receiver.next().await.context("closed")?? {
                RelayToClientMsg::Datagrams {
                    remote_endpoint_id,
                    datagrams,
                } => {
                    anyhow::ensure!(remote_endpoint_id == from.public());
                    anyhow::ensure!(datagrams.contents[..] == [7; MESSAGE]);
                    arrived += 1;
                }
                _ => continue,
            }
        }
        anyhow::Ok(())
    };
    let both = async {
        tokio::select! {
            result = sending => result,
            result = receiving => result,
        }
    };
    if let Ok(result) = timeout(during, both).await {
        result?;
    }
    Ok(arrived)
}

const UPGRADE: &str = "GET /relay HTTP/1.1\r\nhost: here\r\nconnection: upgrade\r\nupgrade: websocket\r\n\
                       sec-websocket-version: 13\r\nsec-websocket-key: AAAAAAAAAAAAAAAAAAAAAA==\r\n\
                       sec-websocket-protocol: iroh-relay-v3\r\n\r\n";

/// Whether the server ends a connection to the relay as soon as it hears how long the next message is.
async fn refuses_message(server: &Server, len: usize) -> anyhow::Result<bool> {
    let mut stream = connect_tls(server).await?;
    stream.write_all(UPGRADE.as_bytes()).await?;
    let mut answer = [0; 1_000];
    let read = stream.read(&mut answer).await?;
    anyhow::ensure!(answer[..read].starts_with(b"HTTP/1.1 101"));
    // One binary message, of which only the beginning comes.
    let mut begin = vec![0x82, 0xff];
    begin.extend_from_slice(&(len as u64).to_be_bytes());
    begin.extend_from_slice(&[0; 100]);
    stream.write_all(&begin).await?;
    let end = async { while stream.read(&mut answer).await.is_ok_and(|read| read > 0) {} };
    Ok(timeout(Duration::from_secs(2), end).await.is_ok())
}

/// The heads of the answers to 199 requests and then this one, on one connection, and how many bytes come then. None if it
/// ends.
async fn last_of_200(server: &Server, last: &str) -> anyhow::Result<(Vec<String>, usize)> {
    const PATIENCE: Duration = Duration::from_secs(5);

    let mut stream = connect_tls(server).await?;
    let mut heads = Vec::new();
    for number in 1..=200 {
        let ping = "GET /ping HTTP/1.1\r\nhost: here\r\n\r\n";
        let request = if number == 200 { last } else { ping };
        stream.write_all(request.as_bytes()).await?;
        let mut head = Vec::new();
        // None of these answers has a body.
        while !head.ends_with(b"\r\n\r\n") {
            head.push(timeout(PATIENCE, stream.read_u8()).await??);
        }
        heads.push(String::from_utf8(head)?.to_lowercase());
    }
    let more = timeout(PATIENCE, stream.read(&mut [0; 100])).await??;
    Ok((heads, more))
}

async fn connect_tls(server: &Server) -> anyhow::Result<TlsStream<TcpStream>> {
    let tls = TlsConnector::from(Arc::new(server.tls.clone()));
    let stream = TcpStream::connect((HERE, server.ports[0])).await?;
    Ok(tls.connect(ServerName::try_from(HERE)?, stream).await?)
}

/// The files that the page has in its sources, and those that are made. So a new one cannot be forgotten in the list of
/// what is served.
fn names_of_page() -> anyhow::Result<Vec<String>> {
    let folder = Path::new(env!("CARGO_MANIFEST_DIR")).join("../galtweb/www");
    let mut names = vec!["galtweb.js".to_owned(), "galtweb_bg.wasm".to_owned()];
    for file in fs::read_dir(folder)? {
        names.extend(file?.file_name().into_string());
    }
    anyhow::ensure!(names.len() > 3, "the page has no files");
    Ok(names)
}

/// Uses every part once.
async fn visit(server: &Server) -> anyhow::Result<()> {
    let page = server.get("/").await?;
    assert_eq!(page.headers()["content-type"], "text/html; charset=utf-8");
    let policy = page.headers()["content-security-policy"].to_str()?;
    assert!(policy.contains("wss://other.example"), "{policy}");
    assert_eq!(page.text().await?, "a page".repeat(100));
    assert_eq!(server.get("/licenses.txt").await?.status(), 200);
    for name in names_of_page()? {
        assert_eq!(
            server.get(&format!("/{name}")).await?.status(),
            200,
            "{name}"
        );
    }
    for name in NOT_SERVED {
        assert_eq!(server.get(&format!("/{name}")).await?.status(), 404);
    }
    let settings: Value = serde_json::from_str(&server.get("/settings.json").await?.text().await?)?;
    let [https, http, discovery, stun] = server.ports;
    let own = format!("https://{HERE}:{https}/");
    assert_eq!(
        settings["relays"],
        serde_json::json!([own, "https://other.example/"])
    );
    assert_eq!(settings["stun"][0], format!("{HERE}:{stun}"));
    assert_eq!(server.get("/../server.toml").await?.status(), 404);
    let head = server.request(Method::HEAD, own).await?;
    assert_eq!(head.status(), 405);
    let health = format!("https://{HERE}:{https}/healthz");
    assert_eq!(server.request(Method::HEAD, health).await?.status(), 200);
    let health = format!("http://{HERE}:{http}/healthz");
    assert_eq!(server.request(Method::GET, health).await?.status(), 200);

    assert_eq!(send(server, 3, Duration::from_secs(5)).await?, 3);

    let endpoint = noq::Endpoint::client((Ipv4Addr::LOCALHOST, 0).into())?;
    let own = endpoint.local_addr()?;
    let client = QuicClient::new(endpoint, server.tls.clone());
    let at = SocketAddr::from((Ipv4Addr::LOCALHOST, discovery));
    let connection = client.create_conn(at, HERE).await?;
    let mut observed = connection.observed_external_addr();
    let seen = timeout(Duration::from_secs(5), observed.next()).await?;
    assert_eq!(seen, Some(own));
    assert!(wants_proof(server).await?);
    Ok(())
}

/// Whether somebody who asks over QUIC first has to show that the address is theirs.
async fn wants_proof(server: &Server) -> anyhow::Result<bool> {
    const RETRY: u8 = 0b1011_0000;

    let (between, own) = (
        UdpSocket::bind((HERE, 0)).await?,
        UdpSocket::bind((HERE, 0)).await?,
    );
    let endpoint = noq::Endpoint::client((Ipv4Addr::LOCALHOST, 0).into())?;
    let client = QuicClient::new(endpoint, server.tls.clone());
    let mut packet = [0; 1_500];
    let len = tokio::select! {
        _ = client.create_conn(between.local_addr()?, HERE) => anyhow::bail!("nobody answers there"),
        len = between.recv(&mut packet) => len?,
    };
    own.send_to(&packet[..len], (HERE, server.ports[2])).await?;
    timeout(Duration::from_secs(5), own.recv(&mut packet)).await??;
    Ok(packet[0] & RETRY == RETRY)
}

/// Asks so often for this socket's address. Returns how often it was told.
async fn ask(server: &Server, count: u8) -> anyhow::Result<usize> {
    let socket = UdpSocket::bind((HERE, 0)).await?;
    socket.connect((HERE, server.ports[3])).await?;
    let mut answers = 0;
    for id in 0..count {
        let mut request = [id; 20];
        request[..8].copy_from_slice(&[0, 1, 0, 0, 0x21, 0x12, 0xa4, 0x42]);
        socket.send(&request).await?;
        let mut answer = [0; 100];
        if let Ok(len) = timeout(Duration::from_millis(100), socket.recv(&mut answer)).await {
            let right = stun::answer(&request, socket.local_addr()?);
            assert_eq!(Some(&answer[..len?]), right.as_deref());
            answers += 1;
        }
    }
    Ok(answers)
}

#[tokio::test]
async fn it_does_its_work_and_writes_down_nobody_unless_asked_to() -> anyhow::Result<()> {
    let until = humantime::format_rfc3339_seconds(SystemTime::now() + Duration::from_secs(3600));
    let asked = format!("log_addresses_until = {until}");
    for (name, more, is_asked) in [("quiet", "", false), ("loud", &asked[..], true)] {
        let server = Server::start(name, more).await?;
        visit(&server).await?;
        assert_eq!(ask(&server, 1).await?, 1);
        let numbers = &server.health().await?["numbers"];
        assert_eq!(numbers["relayed_bytes"], 3 * MESSAGE);
        assert_eq!(numbers["stun_answers"], 1);
        let log = server.end()?;
        assert!(log.contains(&format!("serves {HERE}")), "{log}");
        for what in ["connection", "address discovery", "STUN"] {
            assert_eq!(log.contains(&format!("{what}: {HERE}")), is_asked, "{log}");
        }
        // Its own name is the only one.
        assert_eq!(log.matches(HERE).count() > 1, is_asked, "{log}");
    }
    Ok(())
}

#[tokio::test]
async fn an_address_gets_no_more_than_its_share() -> anyhow::Result<()> {
    let limits = "limits = { relayed_each = [50000, 20000], stun_each = [5, 0.1], open_each = 3 }";
    let server = Server::start("limits", limits).await?;
    let key = SecretKey::generate;
    let mut held = Vec::new();
    for _ in 0..3 {
        held.push(server.connect(&key()).await.context("one of the first")?);
    }
    assert!(server.connect(&key()).await.is_err());
    held.pop();
    sleep(Duration::from_millis(200)).await;
    server
        .connect(&key())
        .await
        .context("a seat that is free again")?;
    drop(held);
    sleep(Duration::from_millis(200)).await;

    // 50 kB at once and 60 more in three seconds, of the 200 that it wants to send.
    let arrived = send(&server, 200, Duration::from_secs(3)).await?;
    assert!((60..=110).contains(&arrived), "{arrived}");
    assert_eq!(ask(&server, 8).await?, 5);

    let ping = "GET /ping HTTP/1.1\r\nhost: here\r\n\r\n";
    let (heads, more) = last_of_200(&server, ping).await?;
    let says_so = |head: &String| head.contains("connection: close");
    assert!(heads.iter().all(|head| head.starts_with("http/1.1 200")));
    assert_eq!(heads.iter().position(says_so), Some(199));
    assert_eq!(more, 0);
    let (heads, more) = last_of_200(&server, UPGRADE).await?;
    assert!(heads[199].starts_with("http/1.1 101") && heads[199].contains("connection: upgrade"));
    // The relay speaks first.
    assert!(more > 0);

    // Whatever waits for its turn is in memory, so it has to be short.
    assert!(!refuses_message(&server, MAX_PACKET_SIZE).await?);
    assert!(refuses_message(&server, 100_000).await?);

    // To one receiver it gets 20 kB across, and to the next one as much again.
    let server = Server::start("to-one", "limits = { relayed_to_one = [20000, 1] }").await?;
    for _ in 0..2 {
        let arrived = send(&server, 200, Duration::from_secs(1)).await?;
        assert!((15..20).contains(&arrived), "{arrived}");
    }
    Ok(())
}
