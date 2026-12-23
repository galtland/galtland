// SPDX-License-Identifier: AGPL-3.0-only

use libp2p::futures::{io, AsyncRead, AsyncWrite};
use libp2p::request_response::{Codec, Event, Message};
use libp2p::Swarm;
use log::warn;

use super::ComposedBehaviour;
use crate::protocols::InternalNetworkEvent;
use crate::utils;
use crate::utils::{read_length_prefixed, read_varint, write_length_prefixed, write_varint};

// Simple file exchange protocol
#[derive(Debug, Clone)]
pub struct SimpleFileExchangeProtocol();
#[derive(Clone)]
pub struct SimpleFileExchangeCodec();
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SimpleFileRequest {
    pub key: Vec<u8>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
#[must_use]
pub struct SimpleFileResponse {
    pub eof: bool,
    pub data: Vec<u8>,
}

impl AsRef<str> for SimpleFileExchangeProtocol {
    fn as_ref(&self) -> &str {
        "/simple-file-exchange/1"
    }
}

impl Codec for SimpleFileExchangeCodec {
    type Protocol = SimpleFileExchangeProtocol;
    type Request = SimpleFileRequest;
    type Response = Result<SimpleFileResponse, String>;

    async fn read_request<T>(
        &mut self,
        _: &SimpleFileExchangeProtocol,
        io: &mut T,
    ) -> io::Result<Self::Request>
    where
        T: AsyncRead + Unpin + Send,
    {
        let key = read_length_prefixed(io, 10_000_000).await?;

        Ok(SimpleFileRequest { key })
    }

    async fn read_response<T>(
        &mut self,
        _: &SimpleFileExchangeProtocol,
        io: &mut T,
    ) -> io::Result<Self::Response>
    where
        T: AsyncRead + Unpin + Send,
    {
        match read_varint(io).await? {
            usize::MAX => {
                let data =
                    utils::read_to_string(io, 10_000, "SimpleFileExchangeProtocol error string")
                        .await?;
                Ok(Err(data))
            }
            flags => {
                let eof = flags == 1;
                let data = read_length_prefixed(io, 10_000_000).await?;
                Ok(Ok(SimpleFileResponse { eof, data }))
            }
        }
    }

    async fn write_request<T>(
        &mut self,
        _: &SimpleFileExchangeProtocol,
        io: &mut T,
        r: SimpleFileRequest,
    ) -> io::Result<()>
    where
        T: AsyncWrite + Unpin + Send,
    {
        write_length_prefixed(io, r.key).await?;

        Ok(())
    }

    async fn write_response<T>(
        &mut self,
        _: &SimpleFileExchangeProtocol,
        io: &mut T,
        r: Result<SimpleFileResponse, String>,
    ) -> io::Result<()>
    where
        T: AsyncWrite + Unpin + Send,
    {
        match r {
            Ok(r) => {
                let flags = if r.eof { 1 } else { 0 };
                write_varint(io, flags).await?;
                write_length_prefixed(io, r.data).await?;

                Ok(())
            }
            Err(s) => {
                let flags: usize = usize::MAX;
                write_varint(io, flags).await?;
                write_length_prefixed(io, s).await?;

                Ok(())
            }
        }
    }
}

pub(crate) fn handle_event(
    event: Event<SimpleFileRequest, Result<SimpleFileResponse, String>>,
    swarm: &mut Swarm<ComposedBehaviour>,
) {
    match event {
        Event::Message { peer, message, .. } => match message {
            Message::Request {
                request_id,
                request,
                channel,
            } => {
                log::debug!("Message::Request {} {} {:?}", request_id, peer, request);

                let b = swarm.behaviour_mut();
                let key = libp2p::kad::RecordKey::new(&request.key);

                match b.state.published_files_mapping.get(&key).cloned() {
                    Some(filename) => {
                        if b.event_sender
                            .send(InternalNetworkEvent::InboundFileRequest {
                                peer,
                                request,
                                filename,
                                channel,
                            })
                            .is_err()
                        {
                            log::warn!("Event sender dropped while sending inbound request")
                        }
                    }
                    None => warn!(
                        "Received request but no file published for key {:?}",
                        request.key
                    ),
                };
            }
            Message::Response {
                request_id,
                response,
            } => {
                log::debug!("Message::Response {} {}", request_id, peer);
                swarm
                    .behaviour_mut()
                    .state
                    .pending_simple_file_request
                    .remove(&request_id)
                    .expect("Request to still be pending")
                    .send(Ok(response))
                    .expect("Receiver not to be dropped")
            }
        },
        Event::OutboundFailure {
            peer,
            request_id,
            error,
            ..
        } => {
            warn!("Event::OutboundFailure {} {}: {}", peer, request_id, error);
            swarm
                .behaviour_mut()
                .state
                .pending_simple_file_request
                .remove(&request_id)
                .expect("Request to still be pending")
                .send(Err(error))
                .expect("Receiver not to be dropped");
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
