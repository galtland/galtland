// SPDX-License-Identifier: AGPL-3.0-only

//! What answers on the ports 443 and 80.

use std::convert::Infallible;
use std::net::IpAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http::header::{
    ACCESS_CONTROL_ALLOW_ORIGIN, CONNECTION, CONTENT_TYPE, HeaderName, HeaderValue, LOCATION,
};
use http::{Method, Request, Response, StatusCode};
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::{TokioIo, TokioTimer};
use socket2::SockRef;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{sleep, timeout};

use crate::discovery::Discovery;
use crate::limits::{Limit, Seat, Seats};
use crate::log::AddressLog;
use crate::page::Page;
use crate::relay::Relay;
use crate::stun::Stun;
use crate::tls::Tls;

pub type Body = Full<Bytes>;

pub fn body(content: impl Into<Bytes>) -> Body {
    Full::new(content.into())
}

pub fn empty(status: StatusCode) -> Response<Body> {
    let mut answer = Response::new(Body::default());
    *answer.status_mut() = status;
    answer
}

pub fn text(status: StatusCode, text: &'static str) -> Response<Body> {
    let mut answer = Response::new(body(text));
    *answer.status_mut() = status;
    let kind = HeaderValue::from_static("text/plain; charset=utf-8");
    answer.headers_mut().insert(CONTENT_TYPE, kind);
    answer
}

pub struct Server {
    pub host: String,
    /// The same with the port, unless that is the usual one.
    pub place: String,
    pub started: Instant,
    pub seats: Arc<Seats>,
    pub new: Limit,
    pub tls: Tls,
    pub page: Page,
    pub relay: Arc<Relay>,
    pub discovery: Arc<Discovery>,
    pub stun: Arc<Stun>,
    pub log: AddressLog,
    /// What the page may contact.
    pub policy: HeaderValue,
}

#[derive(Clone, Copy)]
pub enum Port {
    Https,
    Http,
}

impl Server {
    /// How long a connection that is not relayed may take over everything.
    const LONGEST: Duration = Duration::from_secs(300);

    pub async fn accept(self: Arc<Self>, listener: TcpListener, port: Port) {
        loop {
            let (stream, addr) = match listener.accept().await {
                Ok(accepted) => accepted,
                Err(error) => {
                    // Without memory or files for one more, trying at once would fail again.
                    tracing::error!("could not accept a connection: {error}");
                    sleep(Duration::from_millis(500)).await;
                    continue;
                }
            };
            let ip = addr.ip().to_canonical();
            let seat = self.seats.take(ip);
            let Some(seat) = seat.filter(|_| self.new.take(ip, 1).is_ok()) else {
                self.log.note("turned away", ip);
                continue;
            };
            self.log.note("connection", ip);
            let server = self.clone();
            tokio::spawn(async move {
                // Errors are those of the other side, and would name it.
                let _ = timeout(Self::LONGEST, server.serve(stream, ip, seat, port)).await;
            });
        }
    }

    async fn serve(
        self: Arc<Self>,
        stream: TcpStream,
        ip: IpAddr,
        seat: Seat,
        port: Port,
    ) -> anyhow::Result<()> {
        const HANDSHAKE: Duration = Duration::from_secs(10);
        const UNREAD: usize = 32 << 10;

        stream.set_nodelay(true)?;
        // Nobody has much to say here. What waits to be read takes memory, and it holds the seat of whoever is gone.
        SockRef::from(&stream).set_recv_buffer_size(UNREAD)?;
        let seat = Arc::new(seat);
        match port {
            Port::Http => {
                let answer = |request| self.answer_plain(&request, ip);
                converse(stream, answer).await
            }
            Port::Https => {
                let accepted = timeout(HANDSHAKE, self.tls.accept(stream)).await??;
                let Some(stream) = accepted else {
                    return Ok(());
                };
                converse(stream, |request| self.answer(request, ip, &seat)).await
            }
        }
    }

    fn answer(&self, request: Request<Incoming>, ip: IpAddr, seat: &Arc<Seat>) -> Response<Body> {
        // HEAD would take as much from the limits of the page as GET, and cost whoever asks nothing. Monitors use it.
        let is_monitor = request.method() == Method::HEAD && request.uri().path() == "/healthz";
        if request.method() != Method::GET && !is_monitor {
            return text(StatusCode::METHOD_NOT_ALLOWED, "there is only GET here");
        }
        let mut answer = match request.uri().path() {
            "/relay" => return self.relay.upgrade(request, ip, seat.clone()),
            // How long a relay takes to answer decides which one a node prefers.
            "/ping" => {
                let mut answer = empty(StatusCode::OK);
                let any = HeaderValue::from_static("*");
                answer
                    .headers_mut()
                    .insert(ACCESS_CONTROL_ALLOW_ORIGIN, any);
                answer
            }
            "/healthz" => self.health(ip),
            path => self.page.answer(path, request.headers(), ip),
        };
        let headers = answer.headers_mut();
        for (name, value) in [
            ("strict-transport-security", "max-age=31536000"),
            ("x-content-type-options", "nosniff"),
            ("referrer-policy", "no-referrer"),
        ] {
            headers.insert(
                HeaderName::from_static(name),
                HeaderValue::from_static(value),
            );
        }
        let policy = HeaderName::from_static("content-security-policy");
        headers.insert(policy, self.policy.clone());
        answer
    }

    /// Without encryption there are only the test that iroh does for hotel networks, and the way to the page.
    fn answer_plain(&self, request: &Request<Incoming>, ip: IpAddr) -> Response<Body> {
        match request.uri().path() {
            "/generate_204" => {
                let mut answer = empty(StatusCode::NO_CONTENT);
                let asked = request.headers().get("x-iroh-challenge");
                let asked = asked.and_then(|asked| asked.to_str().ok());
                let is_plain = |c: char| c.is_ascii_alphanumeric() || ".-_".contains(c);
                if let Some(asked) =
                    asked.filter(|asked| asked.len() < 64 && asked.chars().all(is_plain))
                    && let Ok(told) = HeaderValue::from_str(&format!("response {asked}"))
                {
                    let name = HeaderName::from_static("x-iroh-response");
                    answer.headers_mut().insert(name, told);
                }
                answer
            }
            "/healthz" => self.health(ip),
            path => {
                let mut answer = empty(StatusCode::PERMANENT_REDIRECT);
                match HeaderValue::from_str(&format!("https://{}{path}", self.place)) {
                    Ok(there) => answer.headers_mut().insert(LOCATION, there),
                    Err(_) => return empty(StatusCode::BAD_REQUEST),
                };
                answer
            }
        }
    }

    /// Whether all is well, for everybody. The numbers are only for whoever is on this computer.
    fn health(&self, ip: IpAddr) -> Response<Body> {
        let trouble = self.tls.certificate.trouble();
        let mut health = serde_json::json!({
            "status": trouble.unwrap_or("ok"),
            "version": crate::VERSION,
        });
        if ip.is_loopback() {
            health["numbers"] = serde_json::json!({
                "seconds_up": self.started.elapsed().as_secs(),
                "connections": self.seats.taken(),
                "relay_clients": self.relay.connected(),
                "relayed_bytes": self.relay.bytes(),
                "page_bytes": self.page.bytes(),
                "discovery_connections": self.discovery.open(),
                "stun_answers": self.stun.answers(),
                "limited": {
                    "open_connections": self.seats.refused(),
                    "new_connections": self.new.refused(),
                    "relayed": self.relay.limit.refused(),
                    "relayed_to_one": self.relay.to_one.refused(),
                    "page": self.page.limit.refused(),
                    "discovery": self.discovery.refused(),
                    "stun": self.stun.refused(),
                },
            });
        }
        let mut answer = Response::new(body(health.to_string()));
        if trouble.is_some() {
            *answer.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
        }
        let kind = HeaderValue::from_static("application/json");
        answer.headers_mut().insert(CONTENT_TYPE, kind);
        answer
    }
}

/// Answers the requests on a connection, until there were many or the other side is quiet for too long. Small answers count
/// against no limit, but new connections do.
async fn converse(
    stream: impl AsyncRead + AsyncWrite + Send + Unpin + 'static,
    answer: impl Fn(Request<Incoming>) -> Response<Body>,
) -> anyhow::Result<()> {
    const QUIET: Duration = Duration::from_secs(20);
    const LONGEST_HEAD: usize = 16 << 10;
    /// The page needs fewer than ten.
    const MOST: u32 = 200;

    let count = AtomicU32::new(1);
    let service = service_fn(|request| {
        let mut answer = answer(request);
        // A connection to the relay is no longer one for requests.
        let is_upgrade = answer.status() == StatusCode::SWITCHING_PROTOCOLS;
        if count.fetch_add(1, Ordering::Relaxed) >= MOST && !is_upgrade {
            let close = HeaderValue::from_static("close");
            answer.headers_mut().insert(CONNECTION, close);
        }
        async move { Ok::<_, Infallible>(answer) }
    });
    http1::Builder::new()
        .timer(TokioTimer::new())
        .header_read_timeout(QUIET)
        .max_buf_size(LONGEST_HEAD)
        .serve_connection(TokioIo::new(stream), service)
        .with_upgrades()
        .await?;
    Ok(())
}
