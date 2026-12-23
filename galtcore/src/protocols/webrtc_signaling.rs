// SPDX-License-Identifier: AGPL-3.0-only

use futures::{io, AsyncRead, AsyncWrite};
use libp2p::request_response::{Codec, Event, Message, ResponseChannel};
use libp2p::{PeerId, Swarm};
use log::warn;
use serde::{Deserialize, Serialize};

use super::ComposedBehaviour;
use crate::utils;
use crate::utils::{read_length_prefixed, read_varint};

#[derive(Clone)]
pub struct WebRtcSignalingProtocol();
#[derive(Clone)]
pub struct WebRtcSignalingCodec();

/// ICE candidate payload for /webrtc-signaling/1. Keep the field order and
/// types stable for compatibility with the original bincode layout.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IceCandidateWire {
    pub candidate: String,
    pub sdp_mid: String,
    pub sdp_mline_index: u16,
    pub username_fragment: String,
}

#[derive(Debug, Default)]
pub struct SignalingRequestOrResponse {
    pub description: Option<Vec<u8>>,
    pub ice_candidates: Vec<Option<Vec<u8>>>,
}

pub struct RequestEvent {
    pub peer: PeerId,
    pub request: SignalingRequestOrResponse,
    pub channel: ResponseChannel<WebRtcSignalingResponseResult>,
}

pub type WebRtcSignalingResponseResult = Result<SignalingRequestOrResponse, String>;

impl AsRef<str> for WebRtcSignalingProtocol {
    fn as_ref(&self) -> &str {
        "/webrtc-signaling/1"
    }
}

const MAX_SIZE: usize = 100_000;


async fn deserialize_request_or_response<T: AsyncRead + Unpin + Send>(
    io: &mut T,
) -> io::Result<SignalingRequestOrResponse> {
    let description = read_length_prefixed(io, MAX_SIZE).await?;
    let description = if description.is_empty() {
        None
    } else {
        Some(description)
    };
    let len = read_varint(io).await?;
    let mut ice_candidates = Vec::with_capacity(len);
    for _ in 0..len {
        let i = read_length_prefixed(io, MAX_SIZE).await?;
        let i = if i.is_empty() { None } else { Some(i) };
        ice_candidates.push(i);
    }
    Ok(SignalingRequestOrResponse {
        description,
        ice_candidates,
    })
}

async fn serialize_request_or_response<T: AsyncWrite + Unpin + Send>(
    io: &mut T,
    r: SignalingRequestOrResponse,
) -> io::Result<()> {
    utils::write_limited_length_prefixed(io, r.description.unwrap_or_default(), MAX_SIZE).await?;
    utils::write_varint(io, r.ice_candidates.len()).await?;
    for i in &r.ice_candidates {
        let i = match i {
            Some(i) => i.as_slice(),
            None => &[],
        };
        utils::write_limited_length_prefixed(io, i, MAX_SIZE).await?;
    }
    Ok(())
}

impl Codec for WebRtcSignalingCodec {
    type Protocol = WebRtcSignalingProtocol;
    type Request = SignalingRequestOrResponse;
    type Response = WebRtcSignalingResponseResult;

    async fn read_request<T>(
        &mut self,
        _: &WebRtcSignalingProtocol,
        io: &mut T,
    ) -> io::Result<Self::Request>
    where
        T: AsyncRead + Unpin + Send,
    {
        deserialize_request_or_response(io).await
    }

    async fn read_response<T>(
        &mut self,
        _: &WebRtcSignalingProtocol,
        io: &mut T,
    ) -> io::Result<Self::Response>
    where
        T: AsyncRead + Unpin + Send,
    {
        match read_varint(io).await? {
            1 => {
                let s = utils::read_to_string(io, MAX_SIZE, "WebRtcSignalingProtocol error string")
                    .await?;
                Ok(Err(s))
            }
            2 => Ok(Ok(deserialize_request_or_response(io).await?)),
            other => Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("Error reading SignalingRequestOrResponse: {other} is a invalid code"),
            )),
        }
    }

    async fn write_request<T>(
        &mut self,
        _: &WebRtcSignalingProtocol,
        io: &mut T,
        r: SignalingRequestOrResponse,
    ) -> io::Result<()>
    where
        T: AsyncWrite + Unpin + Send,
    {
        serialize_request_or_response(io, r).await
    }

    async fn write_response<T>(
        &mut self,
        _: &WebRtcSignalingProtocol,
        io: &mut T,
        r: WebRtcSignalingResponseResult,
    ) -> io::Result<()>
    where
        T: AsyncWrite + Unpin + Send,
    {
        match r {
            Ok(r) => {
                utils::write_varint(io, 2).await?;
                serialize_request_or_response(io, r).await?;
            }
            Err(e) => {
                utils::write_varint(io, 1).await?;
                utils::write_limited_length_prefixed(io, e.as_bytes(), MAX_SIZE).await?;
            }
        };
        Ok(())
    }
}

pub(crate) fn handle_event(
    event: Event<SignalingRequestOrResponse, WebRtcSignalingResponseResult>,
    swarm: &mut Swarm<ComposedBehaviour>,
) {
    match event {
        Event::Message { peer, message, .. } => match message {
            Message::Request {
                request_id,
                request,
                channel,
            } => {
                let offer_len = match &request.description {
                    Some(offer) => offer.len(),
                    None => 0,
                };

                let ice_candidates_len: usize = request
                    .ice_candidates
                    .iter()
                    .map(|i| match i {
                        Some(i) => i.len(),
                        None => 0,
                    })
                    .sum();

                log::debug!(
                    "Message::Request {} {} {} offer bytes {} ice candidates bytes",
                    request_id,
                    peer,
                    offer_len,
                    ice_candidates_len
                );
                if let Err(e) = swarm
                    .behaviour_mut()
                    .webrtc_signaling_sender
                    .send(RequestEvent {
                        peer,
                        request,
                        channel,
                    })
                {
                    log::warn!("Error sending event: {e}")
                }
            }
            Message::Response {
                request_id,
                response,
            } => {
                log::debug!("Message::Response {} {}", request_id, peer);
                if swarm
                    .behaviour_mut()
                    .state
                    .pending_webrtc_signaling_request
                    .remove(&request_id)
                    .expect("Request to still be pending")
                    .send(Ok(response))
                    .is_err()
                {
                    warn!("Unexpected drop of receiver")
                }
            }
        },
        Event::OutboundFailure {
            peer,
            request_id,
            error,
            ..
        } => {
            warn!("Event::OutboundFailure {} {}: {}", peer, request_id, error);
            if let Err(e) = swarm
                .behaviour_mut()
                .state
                .pending_webrtc_signaling_request
                .remove(&request_id)
                .expect("Request to still be pending")
                .send(Err(error))
            {
                warn!("Receiver dropped while trying to send: {e:?}")
            };
        }
        Event::InboundFailure {
            peer,
            request_id,
            error,
            ..
        } => warn!("Event::InboundFailure {} {}: {}", peer, request_id, error),
        Event::ResponseSent {
            peer, request_id, ..
        } => log::debug!("Event::ResponseSent {}: {}", peer, request_id),
    }
}
