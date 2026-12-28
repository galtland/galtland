// SPDX-License-Identifier: AGPL-3.0-only

//! Brings nodes and browsers together. The protocol is that of iroh's relay, and so is the code that passes messages
//! on. What is added here is a limit on the bytes that an address may send, over all of its connections.

use std::net::IpAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use anyhow::Context as _;
use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use bytes::Bytes;
use http::header::{
    CONNECTION, HeaderValue, SEC_WEBSOCKET_ACCEPT, SEC_WEBSOCKET_KEY, SEC_WEBSOCKET_PROTOCOL,
    SEC_WEBSOCKET_VERSION, UPGRADE,
};
use http::{Request, Response, StatusCode};
use hyper::body::Incoming;
use hyper::upgrade::Upgraded;
use hyper_util::rt::TokioIo;
use iroh::RelayUrl;
use iroh_relay::http::{CLIENT_AUTH_HEADER, ProtocolVersion};
use iroh_relay::protos::handshake;
use iroh_relay::protos::streams::StreamError;
use iroh_relay::server::client::Config;
use iroh_relay::server::clients::Clients;
use iroh_relay::server::streams::RelayedStream;
use iroh_relay::server::{Access, Metrics, OnDisconnectGuard, RelayUrls};
use iroh_relay::{ExportKeyingMaterial, KeyCache};
use n0_error::anyerr;
use n0_future::{Sink, Stream};
use sha1::{Digest, Sha1};
use tokio::net::TcpStream;
use tokio::time::{Sleep, sleep, timeout};
use tokio_rustls::server::TlsStream;
use tokio_websockets::{Limits, Message, ServerBuilder, WebSocketStream};

use crate::http::{Body, empty, text};
use crate::limits::{Limit, Seat};

/// The only version that signs for which relay it is, so that nobody can use a signature elsewhere.
const VERSION: ProtocolVersion = ProtocolVersion::V3;

pub struct Relay {
    clients: Clients,
    metrics: Arc<Metrics>,
    urls: RelayUrls,
    keys: KeyCache,
    pub limit: Arc<Limit>,
    pub to_one: Arc<Limit>,
}

impl Relay {
    pub fn new(url: RelayUrl, limit: Limit, to_one: Limit) -> anyhow::Result<Self> {
        const KEYS: usize = 16_384;

        Ok(Self {
            clients: Clients::default(),
            metrics: Arc::default(),
            urls: RelayUrls::new([url]).map_err(anyhow::Error::from)?,
            keys: KeyCache::new(KEYS),
            limit: Arc::new(limit),
            to_one: Arc::new(to_one),
        })
    }

    /// Bytes that somebody sent to somebody else.
    pub fn bytes(&self) -> u64 {
        self.metrics.bytes_recv.get()
    }

    pub fn connected(&self) -> u64 {
        let gone = self.metrics.disconnects.get();
        // Read one after the other, so somebody can come and go in between.
        self.metrics.accepts.get().saturating_sub(gone)
    }

    /// Answers a request to become a WebSocket. What comes after that holds the seat.
    pub fn upgrade(
        self: &Arc<Self>,
        mut request: Request<Incoming>,
        ip: IpAddr,
        seat: Arc<Seat>,
    ) -> Response<Body> {
        /// For the exchange of keys and signatures.
        const PATIENCE: Duration = Duration::from_secs(10);

        let headers = request.headers();
        let is = |name, value: &str| {
            let given = headers.get(name).and_then(|given| given.to_str().ok());
            given.is_some_and(|given| given.eq_ignore_ascii_case(value))
        };
        let key = headers.get(SEC_WEBSOCKET_KEY);
        let Some(key) = key.filter(|_| is(UPGRADE, "websocket") && is(SEC_WEBSOCKET_VERSION, "13"))
        else {
            return text(StatusCode::BAD_REQUEST, "this is for relayed connections");
        };
        let mut digest = Sha1::new_with_prefix(key);
        digest.update(b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11");
        let accept = BASE64_STANDARD.encode(digest.finalize());
        let offers = headers.get_all(SEC_WEBSOCKET_PROTOCOL).iter();
        let mut offers = offers
            .filter_map(|offers| offers.to_str().ok())
            .flat_map(|offers| offers.split(','));
        if !offers.any(|offer| offer.trim() == VERSION.to_str()) {
            let mut answer = text(StatusCode::UPGRADE_REQUIRED, "an older version of iroh");
            let ours = HeaderValue::from_static(VERSION.to_str());
            answer.headers_mut().insert(SEC_WEBSOCKET_PROTOCOL, ours);
            return answer;
        }
        let relay = self.clone();
        tokio::spawn(async move {
            // Whoever does not get this far is gone, and there is nobody to tell.
            let _ = timeout(PATIENCE, async {
                let upgraded = hyper::upgrade::on(&mut request).await?;
                let proof = request.headers().get(CLIENT_AUTH_HEADER).cloned();
                relay.register(upgraded, proof, ip, seat).await
            })
            .await;
        });
        let mut answer = empty(StatusCode::SWITCHING_PROTOCOLS);
        let headers = answer.headers_mut();
        headers.insert(UPGRADE, HeaderValue::from_static("websocket"));
        headers.insert(CONNECTION, HeaderValue::from_static("upgrade"));
        let protocol = HeaderValue::from_static(VERSION.to_str());
        headers.insert(SEC_WEBSOCKET_PROTOCOL, protocol);
        if let Ok(accept) = HeaderValue::from_str(&accept) {
            headers.insert(SEC_WEBSOCKET_ACCEPT, accept);
        }
        answer
    }

    async fn register(
        &self,
        upgraded: Upgraded,
        proof: Option<HeaderValue>,
        ip: IpAddr,
        seat: Arc<Seat>,
    ) -> anyhow::Result<()> {
        /// The longest that iroh's relay passes on, and its kind. A message is in memory before any limit counts it, and
        /// stays there while it waits.
        const LONGEST: usize = iroh_relay::MAX_PACKET_SIZE + 8;

        let parts = upgraded.downcast::<TokioIo<TlsStream<TcpStream>>>();
        let parts = parts.ok().context("not a stream of this server")?;
        anyhow::ensure!(parts.read_buf.is_empty(), "it spoke before its turn");
        let limits = Limits::default().max_payload_len(Some(LONGEST));
        let mut socket = Socket {
            inner: ServerBuilder::new()
                .limits(limits)
                .serve(parts.io.into_inner()),
            ip,
            limit: self.limit.clone(),
            to_one: self.to_one.clone(),
            waiting: None,
            _seat: seat,
        };
        let proven = handshake::serverside_url_bound(&mut socket, proof, &self.urls).await?;
        let key = proven.authorize_if(Access::Allow, &mut socket).await?;
        let stream = RelayedStream::new(socket, self.keys.clone());
        let config = Config::new(OnDisconnectGuard::empty(key), stream, VERSION);
        self.clients.register(config, self.metrics.clone());
        Ok(())
    }
}

/// One connection. When its address has sent enough, nothing is read from it for a while, and so it cannot send either.
struct Socket {
    inner: WebSocketStream<TlsStream<TcpStream>>,
    ip: IpAddr,
    limit: Arc<Limit>,
    to_one: Arc<Limit>,
    waiting: Option<(Bytes, Pin<Box<Sleep>>)>,
    _seat: Arc<Seat>,
}

impl Socket {
    fn is_too_much_for_one(&self, message: &[u8]) -> bool {
        const KEY: usize = 32;

        // The kind comes first, whose first two bits say how long it is, and then the receiver.
        let kind = message.first().map_or(1, |first| 1 << (first >> 6));
        let receiver = message.get(kind..kind + KEY);
        receiver.is_some_and(|key| self.to_one.take_for(self.ip, key, message.len()).is_err())
    }
}

impl Stream for Socket {
    type Item = Result<Bytes, StreamError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            if let Some((_, until)) = &mut self.waiting {
                ready!(until.as_mut().poll(cx));
            }
            let message = if let Some((message, _)) = self.waiting.take() {
                message
            } else {
                match ready!(Pin::new(&mut self.inner).poll_next(cx)) {
                    Some(Ok(message)) if message.is_binary() => message.into_payload().into(),
                    Some(Ok(message)) if message.is_close() => return Poll::Ready(None),
                    // No client of iroh sends pings of this kind, and their answers would pile up.
                    Some(Ok(_)) => return Poll::Ready(Some(Err(anyerr!("not a relayed message")))),
                    Some(Err(error)) => return Poll::Ready(Some(Err(anyerr!(error)))),
                    None => return Poll::Ready(None),
                }
            };
            match self.limit.take(self.ip, message.len()) {
                // Whoever is flooded sends answers there. If those had to wait, so would its answers to others.
                Ok(()) if self.is_too_much_for_one(&message) => {}
                Ok(()) => return Poll::Ready(Some(Ok(message))),
                Err(wait) => self.waiting = Some((message, Box::pin(sleep(wait)))),
            }
        }
    }
}

impl Sink<Bytes> for Socket {
    type Error = StreamError;

    fn poll_ready(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        let ready = Pin::new(&mut self.inner).poll_ready(cx);
        ready.map_err(|error| anyerr!(error))
    }

    fn start_send(mut self: Pin<&mut Self>, message: Bytes) -> Result<(), Self::Error> {
        let sent = Pin::new(&mut self.inner).start_send(Message::binary(message));
        sent.map_err(|error| anyerr!(error))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        let flushed = Pin::new(&mut self.inner).poll_flush(cx);
        flushed.map_err(|error| anyerr!(error))
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        let closed = Pin::new(&mut self.inner).poll_close(cx);
        closed.map_err(|error| anyerr!(error))
    }
}

impl ExportKeyingMaterial for Socket {
    fn export_keying_material<T: AsMut<[u8]>>(
        &self,
        output: T,
        label: &[u8],
        context: Option<&[u8]>,
    ) -> Option<T> {
        let (_, tls) = self.inner.get_ref().get_ref();
        tls.export_keying_material(output, label, context).ok()
    }
}
