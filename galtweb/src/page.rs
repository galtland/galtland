// SPDX-License-Identifier: AGPL-3.0-only

//! What `watch.js` uses. Times are in milliseconds since the Unix epoch, as `Date.now()` returns them.

use std::cell::{Cell, RefCell};
use std::fmt::Display;
use std::net::SocketAddr;
use std::rc::{Rc, Weak};
use std::time::Duration;

use galtcore::browser::{ALPN, Ask, Gateway, Reply};
use galtcore::id::{RelayId, Track};
use galtcore::wire::MAX_CONTROL_LEN;
use iroh::endpoint::{Connection, QuicTransportConfig, RecvStream, SendStream, presets};
use iroh::{Endpoint, EndpointAddr, EndpointId, RelayMode, RelayUrl, SecretKey};
use tokio::sync::{Mutex, OnceCell};
use wasm_bindgen::prelude::wasm_bindgen;
use wasm_bindgen::{JsError, UnwrapThrowExt};

use crate::player::{Output, Player, Span};
use crate::sdp;
use crate::viewer::{Action, Greeting, Trouble, Viewer};

fn failed(error: impl Display) -> JsError {
    JsError::new(&format!("{error:#}"))
}

fn us(ms: f64) -> u64 {
    (ms * 1e3) as u64
}

/// Something for the script to do with connection `id`.
#[wasm_bindgen]
pub struct Step {
    pub id: u32,
    message: Option<Vec<u8>>,
    gateway: Option<Gateway>,
}

#[wasm_bindgen]
impl Step {
    /// To send, if any.
    #[wasm_bindgen(getter)]
    pub fn message(&mut self) -> Option<Vec<u8>> {
        self.message.take()
    }

    /// Name of the gateway to connect to. Without this and a message, leave.
    #[wasm_bindgen(getter)]
    pub fn gateway(&self) -> Option<String> {
        self.gateway.map(|gateway| format!("{:?}", gateway.peer))
    }
}

/// Something for the player to do: begin with source buffers of these types, append to one of them, or end.
#[wasm_bindgen]
pub struct Piece {
    mimes: Option<Vec<String>>,
    pub lane: usize,
    bytes: Vec<u8>,
    #[wasm_bindgen(js_name = endMs)]
    pub end_ms: u32,
    #[wasm_bindgen(js_name = longestMs)]
    pub longest_ms: u32,
    #[wasm_bindgen(js_name = isEnd)]
    pub is_end: bool,
}

#[wasm_bindgen]
impl Piece {
    #[wasm_bindgen(getter)]
    pub fn mimes(&mut self) -> Option<Vec<String>> {
        self.mimes.take()
    }

    #[wasm_bindgen(getter)]
    pub fn bytes(&mut self) -> Vec<u8> {
        std::mem::take(&mut self.bytes)
    }
}

/// One broadcast, as this page sees it.
#[wasm_bindgen]
pub struct Watch {
    viewer: Viewer,
    player: Player,
    relays: Vec<(RelayId, RelayUrl)>,
    /// Whether these are the relays of everybody, and not a few that were chosen for this page.
    is_public: bool,
    /// Gateways find a page again by its key, and give it back its slot. It is as old as the page.
    key: SecretKey,
    /// Only while somebody uses it, because its connection to a relay is never quiet.
    endpoint: Weak<OnceCell<Endpoint>>,
    frames: u32,
    payload_bytes: f64,
    /// Of the last frame that passed.
    published_ms: f64,
    age_ms: f64,
    group: f64,
    frame: u32,
}

#[wasm_bindgen]
impl Watch {
    /// Contacts these relays and no others. If there are none, those of the iroh project, like `galt`.
    #[wasm_bindgen(constructor)]
    pub fn new(link: &str, relays: Vec<String>) -> Result<Watch, JsError> {
        let mut urls = Vec::new();
        for relay in relays {
            urls.push(relay.parse::<RelayUrl>().map_err(failed)?);
        }
        let is_public = urls.is_empty();
        if is_public {
            urls = RelayMode::Default.relay_map().urls();
        }
        let relays = urls.into_iter().map(|url| (RelayId::of(url.as_str()), url));
        Ok(Self {
            viewer: Viewer::new(link.parse().map_err(failed)?),
            player: Player::default(),
            relays: relays.collect(),
            is_public,
            key: SecretKey::generate(),
            endpoint: Weak::new(),
            frames: 0,
            payload_bytes: 0.0,
            published_ms: 0.0,
            age_ms: 0.0,
            group: 0.0,
            frame: 0,
        })
    }

    pub fn step(&mut self) -> Option<Step> {
        let (id, message, gateway) = match self.viewer.next_action()? {
            Action::Connect(id, gateway) => (id, None, Some(gateway)),
            Action::Send(id, message) => (id, Some(message), None),
            Action::Leave(id) => (id, None, None),
        };
        Some(Step {
            id,
            message,
            gateway,
        })
    }

    pub fn tick(&mut self, now_ms: f64) {
        self.viewer.tick(us(now_ms));
    }

    /// Milliseconds until the next [`Watch::tick`].
    pub fn due(&self, now_ms: f64) -> Option<f64> {
        let due_us = self.viewer.due_us(us(now_ms))?;
        Some((due_us as f64 / 1e3 - now_ms).max(0.0))
    }

    /// Prepares to meet the gateway of this step.
    pub fn talk(&mut self, step: &Step) -> Result<Talk, JsError> {
        let gateway = step.gateway.ok_or_else(|| failed("no gateway"))?;
        let relay = self
            .relays
            .iter()
            .find(|(id, _)| Some(*id) == gateway.relay);
        let (_, relay) = relay.ok_or_else(|| failed("a relay that is not in the list"))?;
        let id = EndpointId::from_bytes(&gateway.peer.0).map_err(failed)?;
        // If that relay is gone, the gateway is at another of the few that were chosen.
        let mut to = EndpointAddr::new(id).with_relay_url(relay.clone());
        for (_, other) in self.relays.iter().filter(|_| !self.is_public) {
            to = to.with_relay_url(other.clone());
        }
        let endpoint = self.endpoint.upgrade().unwrap_or_default();
        self.endpoint = Rc::downgrade(&endpoint);
        Ok(Talk {
            to,
            track: self.viewer.track(),
            key: self.key.clone(),
            endpoint: RefCell::new(Some(Shared(endpoint))),
            conn: RefCell::new(None),
            is_closed: Cell::new(false),
            asks: Mutex::new(None),
            replies: Mutex::new(None),
            greeting: RefCell::new(None),
        })
    }

    /// Whether to go on after the gateway's greeting.
    pub fn greet(&mut self, id: u32, talk: &Talk, now_ms: f64) -> bool {
        let greeting = talk.greeting.take();
        greeting.is_some_and(|greeting| self.viewer.greet(id, greeting, us(now_ms)))
    }

    /// Whether this gateway may begin wherever it likes. Whoever has a part of the stream says what comes next.
    pub fn begins(&mut self, id: u32) -> bool {
        self.viewer.begins(id)
    }

    pub fn open(&mut self, id: u32, now_ms: f64) {
        self.viewer.open(id, us(now_ms));
    }

    /// There is a path, over which nothing came yet.
    pub fn reach(&mut self, id: u32) {
        self.viewer.reach(id);
    }

    pub fn fail(&mut self, id: u32, now_ms: f64) {
        self.viewer.fail(id, us(now_ms));
    }

    /// Takes in a message. Returns whether it completed a frame that is new.
    pub fn receive(&mut self, id: u32, message: &[u8], now_ms: f64) -> bool {
        let Some(frame) = self.viewer.receive(id, message, us(now_ms)) else {
            return false;
        };
        let position = frame.position();
        let payload = frame.payload().clone();
        self.player.push(position, payload, us(now_ms));
        self.frames += 1;
        self.payload_bytes += frame.payload().len() as f64;
        self.published_ms = position.timestamp_us as f64 / 1e3;
        self.age_ms = now_ms - self.published_ms;
        self.group = position.group as f64;
        self.frame = position.frame;
        true
    }

    /// What the player has to do next, if anything. Fails if this broadcast is nothing that a browser can play.
    pub fn media(&mut self, now_ms: f64) -> Result<Option<Piece>, JsError> {
        let output = self.player.next_output(us(now_ms)).map_err(failed)?;
        let (mut mimes, mut lane, mut bytes, mut span) = (None, 0, Vec::new(), Span::default());
        let is_end = matches!(output, Some(Output::End));
        match output {
            None => return Ok(None),
            Some(Output::Begin(types)) => mimes = Some(types),
            Some(Output::Append(index, data, at)) => (lane, bytes, span) = (index, data, at),
            Some(Output::End) => {}
        }
        Ok(Some(Piece {
            mimes,
            lane,
            bytes,
            end_ms: span.end_ms,
            longest_ms: span.longest_ms,
            is_end,
        }))
    }

    /// When the picture at this time of the player was published, by the publisher's clock.
    #[wasm_bindgen(js_name = publishedMs)]
    pub fn published_ms(&self, shown_ms: f64) -> Option<f64> {
        let published_us = self.player.published_us(shown_ms as u32)?;
        Some(published_us as f64 / 1e3)
    }

    /// Leaves all gateways, because nobody is watching.
    pub fn rest(&mut self) {
        self.viewer.rest();
    }

    /// Begins anew with what is live now.
    pub fn wake(&mut self) {
        self.viewer.wake();
        self.player = Player::default();
    }

    /// Goes on over another network.
    pub fn renew(&mut self, now_ms: f64) {
        self.viewer.renew(us(now_ms));
    }

    /// Frames that passed every check, once each.
    #[wasm_bindgen(getter)]
    pub fn frames(&self) -> u32 {
        self.frames
    }

    #[wasm_bindgen(getter, js_name = payloadBytes)]
    pub fn payload_bytes(&self) -> f64 {
        self.payload_bytes
    }

    /// How long the last frame was on its way, if both clocks are right.
    #[wasm_bindgen(getter, js_name = ageMs)]
    pub fn age_ms(&self) -> f64 {
        self.age_ms
    }

    #[wasm_bindgen(getter, js_name = publishedAt)]
    pub fn published_at(&self) -> f64 {
        self.published_ms
    }

    #[wasm_bindgen(getter)]
    pub fn group(&self) -> f64 {
        self.group
    }

    #[wasm_bindgen(getter)]
    pub fn frame(&self) -> u32 {
        self.frame
    }

    #[wasm_bindgen(getter, js_name = hasEnded)]
    pub fn has_ended(&self) -> bool {
        self.viewer.has_ended()
    }

    /// Why there is nothing to see, if a gateway said or showed why.
    #[wasm_bindgen(getter)]
    pub fn trouble(&self) -> Option<String> {
        let trouble = match self.viewer.trouble()? {
            Trouble::NoAnswer => "noAnswer",
            Trouble::Full => "full",
            Trouble::NoPath => "noPath",
            Trouble::NotStarted => "notStarted",
            Trouble::WrongClock => "wrongClock",
            Trouble::TooSlow => "tooSlow",
        };
        Some(trouble.to_owned())
    }

    /// Whether all gateways broke the protocol, so that there is nobody left to ask.
    #[wasm_bindgen(getter, js_name = isLost)]
    pub fn is_lost(&self) -> bool {
        self.viewer.is_lost()
    }

    /// Gateways that broke the protocol, and how.
    #[wasm_bindgen(getter)]
    pub fn barred(&self) -> Vec<String> {
        let barred = self.viewer.barred();
        barred
            .map(|(peer, why)| format!("{peer:?}: {why}"))
            .collect()
    }
}

/// Closes the endpoint with its last user.
struct Shared(Rc<OnceCell<Endpoint>>);

impl Drop for Shared {
    fn drop(&mut self) {
        if Rc::strong_count(&self.0) == 1
            && let Some(endpoint) = self.0.get().cloned()
        {
            wasm_bindgen_futures::spawn_local(async move { endpoint.close().await });
        }
    }
}

/// A conversation with a gateway through its relay. It carries no media: all it reads are short replies.
#[wasm_bindgen]
pub struct Talk {
    to: EndpointAddr,
    track: Track,
    key: SecretKey,
    endpoint: RefCell<Option<Shared>>,
    conn: RefCell<Option<Connection>>,
    is_closed: Cell<bool>,
    asks: Mutex<Option<SendStream>>,
    replies: Mutex<Option<RecvStream>>,
    greeting: RefCell<Option<Greeting>>,
}

#[wasm_bindgen]
impl Talk {
    /// Finds the gateway, before anything else is asked.
    pub async fn meet(&self) -> Result<(), JsError> {
        let endpoint = self
            .endpoint
            .borrow()
            .as_ref()
            .map(|shared| shared.0.clone());
        let endpoint = endpoint.ok_or_else(|| failed("closed"))?;
        let bound = endpoint.get_or_try_init(|| self.bind()).await?;
        let conn = bound.connect(self.to.clone(), ALPN).await.map_err(failed)?;
        if self.is_closed.get() {
            conn.close(0u8.into(), b"");
            return Err(failed("closed"));
        }
        *self.conn.borrow_mut() = Some(conn.clone());
        let (asks, replies) = conn.open_bi().await.map_err(failed)?;
        *self.asks.lock().await = Some(asks);
        *self.replies.lock().await = Some(replies);
        Ok(())
    }

    /// Returns addresses that tell this browser its own.
    pub async fn hello(&self, now_ms: f64) -> Result<Vec<String>, JsError> {
        let Reply::Welcome {
            has_slot,
            clock_us,
            helpers,
            others,
        } = self.ask(&Ask::Hello(self.track)).await?
        else {
            return Err(failed("the gateway does not have this broadcast"));
        };
        *self.greeting.borrow_mut() = Some(Greeting {
            has_slot,
            others,
            asked_us: us(now_ms),
            answered_us: clock_us,
        });
        Ok(helpers.iter().map(SocketAddr::to_string).collect())
    }

    /// Passes the browser's session description on and returns the gateway's. May be called while [`Talk::hello`] waits.
    /// The stream then begins by itself if [`Watch::begins`].
    pub async fn offer(&self, sdp: &str, begins: bool) -> Result<String, JsError> {
        let offer = sdp::parse(sdp).ok_or_else(|| failed("no use for this description"))?;
        match self.ask(&Ask::Offer(offer, begins)).await? {
            Reply::Answer(answer) => Ok(sdp::answer(&answer)),
            _ => Err(failed("the gateway has no slot any more")),
        }
    }

    /// Passes on another address of this browser, if the gateway can use it. May be called while [`Talk::offer`] waits.
    pub async fn address(&self, candidate: &str) -> Result<(), JsError> {
        if let Some(addr) = sdp::parse_candidate(candidate) {
            self.tell(&Ask::Addr(addr)).await?;
        }
        Ok(())
    }

    /// Call it in any case, and then only [`Talk::release`].
    pub fn close(&self) {
        self.is_closed.set(true);
        if let Some(conn) = self.conn.take() {
            conn.close(0u8.into(), b"");
        }
    }

    /// Lets go of the connection to the relay, which ends with the last that uses it.
    pub fn release(&self) {
        self.endpoint.take();
    }

    async fn bind(&self) -> Result<Endpoint, JsError> {
        /// As in `galt`: how soon to repeat what is lost before the round trip is known.
        const EXPECTED_ROUND_TRIP: Duration = Duration::from_millis(111);

        let transport = QuicTransportConfig::builder().initial_rtt(EXPECTED_ROUND_TRIP);
        // It dials the relay that an address names all the same. Any that it knew it would measure at once, to choose one
        // where others find it, and nobody looks for a browser.
        let endpoint = Endpoint::builder(presets::Minimal)
            .secret_key(self.key.clone())
            .transport_config(transport.build())
            .relay_mode(RelayMode::custom([]));
        endpoint.bind().await.map_err(failed)
    }

    async fn tell(&self, ask: &Ask) -> Result<(), JsError> {
        let mut asks = self.asks.lock().await;
        let asks = asks.as_mut().ok_or_else(|| failed("closed"))?;
        let body = ask.encode();
        let len = u16::try_from(body.len()).unwrap_throw();
        asks.write_all(&len.to_be_bytes()).await.map_err(failed)?;
        asks.write_all(&body).await.map_err(failed)
    }

    async fn ask(&self, ask: &Ask) -> Result<Reply, JsError> {
        self.tell(ask).await?;
        let mut replies = self.replies.lock().await;
        let replies = replies.as_mut().ok_or_else(|| failed("closed"))?;
        let mut len = [0; 2];
        replies.read_exact(&mut len).await.map_err(failed)?;
        let len = usize::from(u16::from_be_bytes(len));
        if len > MAX_CONTROL_LEN {
            return Err(failed("a reply over the limit"));
        }
        let mut body = vec![0; len];
        replies.read_exact(&mut body).await.map_err(failed)?;
        Reply::decode(&body).ok_or_else(|| failed("a malformed reply"))
    }
}
