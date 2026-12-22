// SPDX-License-Identifier: AGPL-3.0-only

use libp2p::request_response::{Event, Message};
use libp2p::Swarm;
use log::{debug, warn};

use super::{PaymentInfoRequest, PaymentInfoResponseResult};
use crate::protocols::{ComposedBehaviour, InternalNetworkEvent};

pub(crate) fn handle_event(
    event: Event<PaymentInfoRequest, PaymentInfoResponseResult>,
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
                if swarm
                    .behaviour_mut()
                    .event_sender
                    .send(InternalNetworkEvent::InboundPaymentInfoRequest {
                        peer,
                        request,
                        channel,
                    })
                    .is_err()
                {
                    log::warn!("Event sender dropped while sending inbound payment info request")
                };
            }
            Message::Response {
                request_id,
                response,
            } => {
                debug!("Message::Response {} {}", request_id, peer);
                swarm
                    .behaviour_mut()
                    .state
                    .pending_payment_info_request
                    .remove(&request_id)
                    .expect("Request to still be pending")
                    .send(Ok(response))
                    .expect("Receiver not to be dropped") // FIXME: this happened, handle gracefully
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
                .pending_payment_info_request
                .remove(&request_id)
                .expect("Request to still be pending")
                .send(Err(error))
            {
                log::warn!("Receiver dropped while trying to send: {e:?}")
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
