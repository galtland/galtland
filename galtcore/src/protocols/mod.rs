// SPDX-License-Identifier: AGPL-3.0-only

pub mod dcutr_behaviour;
pub mod delegated_streaming;
pub mod galt_identify;
pub mod gossip;
pub mod kademlia_record;
pub mod media_streaming;
pub mod payment_info;
pub mod relay_client;
pub mod relay_server;
pub mod simple_file_exchange;
pub mod webrtc_signaling;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use anyhow::Context;
use bytes::Bytes;
use itertools::Itertools;
use kademlia_record::KademliaRecord;
use libp2p::core::ConnectedPoint;
use libp2p::identity::Keypair;
use libp2p::kad::store::{MemoryStore, RecordStore};
use libp2p::kad::{
    self, AddProviderOk, GetProvidersError, PutRecordError, PutRecordOk, QueryResult,
    RecordKey as Key,
};
// use libp2p::mdns::MdnsEvent;
use libp2p::rendezvous::{self, Cookie, Namespace};
use libp2p::swarm::dial_opts::{DialOpts, PeerCondition};
use libp2p::swarm::{DialError, SwarmEvent};
use libp2p::{
    dcutr, floodsub, identify, multiaddr, ping, request_response, Multiaddr, PeerId, Swarm,
};
use log::{debug, info, warn};
use media_streaming::{StreamingRequest, WrappedStreamingResponseResult};
use simple_file_exchange::{SimpleFileRequest, SimpleFileResponse};
use tokio::sync::{broadcast, mpsc, oneshot};

use self::delegated_streaming::{DelegatedStreamingRequest, DelegatedStreamingResponseResult};
use self::galt_identify::{GaltIdentifyRequest, GaltIdentifyResponseResult, GaltOrganization};
use self::media_streaming::StreamingResponseResult;
use self::payment_info::{PaymentInfoRequest, PaymentInfoResponseResult};
use self::webrtc_signaling::{SignalingRequestOrResponse, WebRtcSignalingResponseResult};
use crate::configuration::Configuration;
use crate::daemons::internal_network_events::{BroadcastableNetworkEvent, InternalNetworkEvent};
use crate::networkbackendclient::{NetworkBackendCommand, RequestStreamingDataParams};
use crate::utils;

pub const DEFAULT_RENDEZVOUS_NAMESPACE: &str = "d";

// pub(crate) fn handle_mdns_event(event: MdnsEvent, _swarm: &mut Swarm<ComposedBehaviour>) {
//     match event {
//         MdnsEvent::Discovered(_list) => {
//             let mut added_new_peers = false;
//             for (peer_id, multiaddr) in list {
//                 info!("MdnsEvent::Discovered {} at {}", peer_id, multiaddr);
//                 added_new_peers = true;
//                 swarm
//                     .behaviour_mut()
//                     .kademlia
//                     .add_address(&peer_id, multiaddr);
//             }
//             if added_new_peers {
//                 swarm
//                     .behaviour_mut()
//                     .kademlia
//                     .bootstrap()
//                     .expect("be able to start bootstrap process");
//             }
//         }
//         MdnsEvent::Expired(expired) => {
//             for (peer, addr) in expired {
//                 info!("Expired {} at {}", peer, addr);
//             }
//         }
//     }
// }

pub(crate) fn handle_kademlia_event(message: kad::Event, swarm: &mut Swarm<ComposedBehaviour>) {
    match message {
        kad::Event::OutboundQueryProgressed {
            id, result, step, ..
        } => match result {
            QueryResult::GetProviders(Ok(libp2p::kad::GetProvidersOk::FoundProviders {
                key,
                providers,
            })) => {
                if providers.is_empty() {
                    warn!("No providers for {:?}", key);
                }
                for peer in &providers {
                    debug!("Peer {} provides key {:?}", peer, key);
                }
                let b = swarm.behaviour_mut();
                if let Some((acc, _)) = b.state.pending_get_providers.get_mut(&id) {
                    acc.extend(providers);
                }
                if step.last {
                    if let Some((acc, sender)) = b.state.pending_get_providers.remove(&id) {
                        let _ = sender.send(Ok(acc));
                    }
                }
            }
            QueryResult::GetProviders(Ok(
                libp2p::kad::GetProvidersOk::FinishedWithNoAdditionalRecord { .. },
            )) => {
                if let Some((acc, sender)) = swarm
                    .behaviour_mut()
                    .state
                    .pending_get_providers
                    .remove(&id)
                {
                    let _ = sender.send(Ok(acc));
                }
            }
            QueryResult::GetProviders(Err(error)) => {
                warn!("Timeout getting providers on query {:?}", id);
                if let Some((_, sender)) = swarm
                    .behaviour_mut()
                    .state
                    .pending_get_providers
                    .remove(&id)
                {
                    let _ = sender.send(Err(error));
                }
            }
            QueryResult::GetRecord(result) => {
                swarm
                    .behaviour_mut()
                    .state
                    .handle_get_record_result(id, result);
            }
            QueryResult::PutRecord(Ok(PutRecordOk { key })) => {
                debug!("Successfully put record {:?}", key);
                let (record, sender) = swarm
                    .behaviour_mut()
                    .state
                    .pending_put_records
                    .remove(&id)
                    .expect("Completed action to be previously pending");
                sender.send(Ok(())).expect("Receiver not to be dropped");
                if let Err(e) = swarm
                    .behaviour_mut()
                    .broadcast_event_sender
                    .send(BroadcastableNetworkEvent::PutRecord { record })
                {
                    log::warn!("Error sending BroadcastableNetworkEvent::PutRecord: {}", e);
                }
            }
            QueryResult::PutRecord(Err(PutRecordError::QuorumFailed { key, .. })) => {
                warn!("Failed to put record {:?} because lack of quorum", key);
                let (_, sender) = swarm
                    .behaviour_mut()
                    .state
                    .pending_put_records
                    .remove(&id)
                    .expect("Completed action to be previously pending");
                sender
                    .send(Err(anyhow::anyhow!("PutRecordError::QuorumFailed")))
                    .expect("Receiver not to be dropped");
            }
            QueryResult::PutRecord(Err(PutRecordError::Timeout { key, .. })) => {
                warn!("Failed to put record {:?} because of timeout", key);
                let (_, sender) = swarm
                    .behaviour_mut()
                    .state
                    .pending_put_records
                    .remove(&id)
                    .expect("Completed action to be previously pending");
                sender
                    .send(Err(anyhow::anyhow!("PutRecordError::Timeout")))
                    .expect("Receiver not to be dropped");
            }
            QueryResult::StartProviding(Ok(AddProviderOk { key })) => {
                info!("Successfully started providing key {:?}", key);
                let b = swarm.behaviour_mut();
                let result = b
                    .state
                    .pending_start_providing
                    .remove(&id)
                    .expect("Completed action to be previously pending");
                let sender = match result {
                    StartProvidingAction::SimpleFile { filename, sender } => {
                        b.state.published_files_mapping.insert(key, filename); // FIXME: check if already exists and maybe return error, also remove if publish fails
                        sender
                    }
                    StartProvidingAction::MediaStreaming { sender } => sender,
                };
                sender.send(Ok(())).expect("Receiver not to be dropped");
            }
            QueryResult::StartProviding(Err(err)) => {
                warn!("Failed to start providing key: {:?}", err);
                let result = swarm
                    .behaviour_mut()
                    .state
                    .pending_start_providing
                    .remove(&id)
                    .expect("Completed action to be previously pending");
                let sender = match result {
                    StartProvidingAction::SimpleFile { sender, .. } => sender,
                    StartProvidingAction::MediaStreaming { sender, .. } => sender,
                };
                sender.send(Err(err)).expect("Receiver not to be dropped");
            }
            QueryResult::Bootstrap(i) => {
                log::debug!("QueryResult::Bootstrap: {:?}", i);
            }
            QueryResult::GetClosestPeers(i) => {
                log::debug!("QueryResult::GetClosestPeers: {:?}", i);
            }
            QueryResult::RepublishProvider(i) => {
                log::debug!("QueryResult::RepublishProvider: {:?}", i);
            }
            QueryResult::RepublishRecord(i) => {
                log::debug!("QueryResult::RepublishRecord: {:?}", i);
            }
        },
        kad::Event::InboundRequest { request } => match request {
            libp2p::kad::InboundRequest::FindNode { num_closer_peers } => {
                log::debug!("InboundRequest::FindNode {}", num_closer_peers,);
            }
            libp2p::kad::InboundRequest::GetProvider {
                num_closer_peers,
                num_provider_peers,
            } => {
                log::debug!(
                    "InboundRequest::GetProvider {} {}",
                    num_closer_peers,
                    num_provider_peers
                );
            }
            libp2p::kad::InboundRequest::AddProvider {
                record: Some(provider_record),
            } => {
                log::debug!("InboundRequest::GetProvider {:?}", provider_record);
                swarm
                    .behaviour_mut()
                    .kademlia
                    .store_mut()
                    .add_provider(provider_record)
                    .expect("to succeed");
            }
            libp2p::kad::InboundRequest::AddProvider { .. } => {
                log::error!("InboundRequest::GetProvider: configuration should be KademliaStoreInserts::FilterBoth which fills record")
            }
            libp2p::kad::InboundRequest::GetRecord {
                num_closer_peers,
                present_locally,
            } => {
                log::debug!(
                    "InboundRequest::GetRecord {} {}",
                    num_closer_peers,
                    present_locally
                );
            }
            libp2p::kad::InboundRequest::PutRecord {
                source,
                connection: _,
                record: Some(record),
            } => {
                log::debug!("InboundRequest::PutRecord {:?} from {}", record, source);
                let validation: anyhow::Result<KademliaRecord> = (&record).try_into();
                match validation {
                    Ok(_) => swarm
                        .behaviour_mut()
                        .kademlia
                        .store_mut()
                        .put(record)
                        .expect("to succeed"), // FIXME: the data store should be way bigger and handle out of memory gracefully
                    Err(e) => log::warn!("Ignoring invalid record {:?}: {}", record, e),
                };
            }
            libp2p::kad::InboundRequest::PutRecord {
                source: _,
                connection: _,
                record: _,
            } => {
                log::error!("InboundRequest::PutRecord: configuration should be KademliaStoreInserts::FilterBoth which fills record")
            }
        },
        i @ kad::Event::RoutingUpdated { .. } => {
            log::debug!("kad::Event::RoutingUpdated: {:?}", i);
        }
        i @ kad::Event::UnroutablePeer { .. } => {
            log::debug!("kad::Event::UnroutablePeer: {:?}", i);
        }
        i @ kad::Event::RoutablePeer { .. } => {
            log::debug!("kad::Event::RoutablePeer: {:?}", i);
        }
        i @ kad::Event::PendingRoutablePeer { .. } => {
            log::debug!("kad::Event::PendingRoutablePeer: {:?}", i);
        }
        other => {
            log::debug!("kad::Event: {:?}", other);
        }
    }
}

pub(crate) fn handle_rendezvous_server(event: rendezvous::server::Event) {
    match event {
        rendezvous::server::Event::DiscoverServed {
            enquirer,
            registrations,
        } => {
            if !registrations.is_empty() {
                info!(
                    "rendezvous::server::Event::DiscoverServed {enquirer} with {} registrations",
                    registrations.len()
                )
            } else {
                debug!("rendezvous::server::Event::DiscoverServed nothing for peer {enquirer}")
            }
        }
        rendezvous::server::Event::DiscoverNotServed { enquirer, error } => {
            info!("rendezvous::server::Event::DiscoverNotServed {enquirer}: {error:?}")
        }
        rendezvous::server::Event::PeerRegistered { peer, registration } => {
            info!("rendezvous::server::Event::PeerRegistered {peer} {registration:?}")
        }
        rendezvous::server::Event::PeerNotRegistered {
            peer,
            namespace: _,
            error,
        } => info!("rendezvous::server::Event::PeerNotRegistered {peer}: {error:?}"),
        rendezvous::server::Event::PeerUnregistered { peer, namespace } => {
            info!("rendezvous::server::Event::PeerUnregistered {peer} {namespace:?}")
        }
        rendezvous::server::Event::RegistrationExpired(_) => {
            info!("rendezvous::server::Event::RegistrationExpired")
        }
    }
}

pub(crate) fn handle_rendezvous_client(
    event: rendezvous::client::Event,
    swarm: &mut Swarm<ComposedBehaviour>,
) {
    match event {
        rendezvous::client::Event::Discovered {
            rendezvous_node,
            registrations,
            cookie: new_cookie,
        } => {
            if registrations.is_empty() {
                debug!("rendezvous::client::Event::Discovered no registrations on {rendezvous_node} new cookie: {new_cookie:?}")
            }
            if let Some(state) = swarm
                .behaviour_mut()
                .state
                .rendezvous_peers
                .get_mut(&rendezvous_node)
            {
                state
                    .cookie
                    .replace(new_cookie);
            }

            let my_peer_id = *swarm.local_peer_id();
            let mut added_new_peers = false;
            for registration in registrations {
                let peer = registration.record.peer_id();
                let addresses = registration.record.addresses();
                if addresses.is_empty() {
                    debug!("rendezvous::client::Event::Discovered No addresses available on {registration:?}")
                } else {
                    info!("rendezvous::client::Event::Discovered {peer} with {} addresses", addresses.len());
                }
                if peer == my_peer_id {
                    log::trace!("rendezvous::client::Event::Discovered ignoring ourselves");
                    continue;
                }
                let addresses = addresses.iter().filter_map(|a| utils::canonical_address_for_peer_id(a.clone(), &peer).ok()).collect_vec();
                match swarm.dial(
                    DialOpts::peer_id(peer)
                        .addresses(addresses.clone())
                        .condition(PeerCondition::NotDialing)
                        .build()
                ) {
                    Ok(_) => {
                        info!("\tDialing {peer} with {} addresses", addresses.len());
                        added_new_peers = true;
                    }
                    Err(e) => {
                        info!("\tFailed to dial {peer}: {e:?}");
                    }
                }
            //     for address in addresses {
            //         log::info!("rendezvous::client::Event::Discovered peer {peer} at {address}",);
            //         match utils::canonical_address_with_peer_id(address.clone()
            //             , &peer){
            //                 Ok(address_with_p2p) => {
            //                     // swarm
            //                     //     .behaviour_mut()
            //                     //     .kademlia
            //                     //     .add_address(&peer, address_with_p2p);
            //                     added_new_peers = true;
            //                 }
            //                 Err(e) =>
            //                 {log::warn!("Error processing address {address}: {e:?}");}
            //             }
            //     }
            }
            if added_new_peers {
                log::debug!("Starting a kademlia bootstrap because new peers have been added");
                if let Err(e) = swarm
                    .behaviour_mut()
                    .kademlia
                    .bootstrap() {
                        log::warn!("failed to start bootstrap process: {e:?}");
                    }
            }
        }
        rendezvous::client::Event::DiscoverFailed {
            rendezvous_node,
            namespace,
            error,
        } => warn!("rendezvous::client::Event::DiscoverFailed {rendezvous_node} {namespace:?} {error:?}"),
        rendezvous::client::Event::Registered {
            rendezvous_node,
            ttl,
            namespace,
        } => log::debug!(
            "rendezvous::client::Event::Registered for namespace '{namespace}' at rendezvous point {rendezvous_node} for the next {ttl} seconds",
        ),
        rendezvous::client::Event::RegisterFailed {
            rendezvous_node,
            namespace,
            error,
        } => {
            warn!("rendezvous::client::Event::RegisterFailed {rendezvous_node} {namespace}: {error:?}")
        }
        rendezvous::client::Event::Expired { peer } => {
            info!("rendezvous::client::Event::Expired {peer}")
        }
    }
}

pub(crate) fn handle_identity(event: identify::Event, swarm: &mut Swarm<ComposedBehaviour>) {
    match event {
        identify::Event::Received { peer_id, info, .. } => {
            debug!(
                "identify::Event::Received from {peer_id} with {} addresses our address is {}",
                info.listen_addrs.len(),
                info.observed_addr
            );
            if swarm
                .behaviour_mut()
                .broadcast_event_sender
                .send(BroadcastableNetworkEvent::IdentifyInfo {
                    peer: peer_id,
                    info,
                })
                .is_err()
            {
                log::warn!("Error sending BroadcastableNetworkEvent::IdentifyInfo {{ {peer_id} }}");
            }
        }
        identify::Event::Sent { peer_id, .. } => debug!("identify::Event::Sent {}", peer_id),
        identify::Event::Pushed { peer_id, .. } => debug!("identify::Event::Pushed {}", peer_id),
        identify::Event::Error {
            peer_id, error: _, ..
        } => info!("identify::Event::Error {}", peer_id),
    }
}

pub(crate) fn handle_ping(event: ping::Event, swarm: &mut Swarm<ComposedBehaviour>) {
    match event.result {
        Ok(rtt) => {
            let peer = event.peer;
            log::debug!("Success ping {rtt:?} to {peer}");
            if swarm
                .behaviour_mut()
                .broadcast_event_sender
                .send(BroadcastableNetworkEvent::PingInfo {
                    peer,
                    rtt: Some(rtt),
                })
                .is_err()
            {
                log::warn!("Error sending BroadcastableNetworkEvent::PingInfo {{ {peer} }}");
            }
        }
        Err(e) => {
            let peer = event.peer;
            log::info!("Ping failure {e} to {peer}");
            if swarm
                .behaviour_mut()
                .broadcast_event_sender
                .send(BroadcastableNetworkEvent::PingInfo { peer, rtt: None })
                .is_err()
            {
                log::warn!("Error sending BroadcastableNetworkEvent::PingInfo {{ {peer} }}");
            }
        }
    }
}

pub fn handle_network_backend_command(
    command: NetworkBackendCommand,
    swarm: &mut Swarm<ComposedBehaviour>,
) -> anyhow::Result<()> {
    match command {
        NetworkBackendCommand::StartProvidingSimpleFile {
            key,
            filename,
            sender,
        } => {
            let record_key = libp2p::kad::RecordKey::new(&key);
            let b = swarm.behaviour_mut();
            let query_id = b
                .kademlia
                .start_providing(record_key)
                .context("Expected no store error")?;
            b.state.pending_start_providing.insert(
                query_id,
                StartProvidingAction::SimpleFile { filename, sender },
            );
        }
        NetworkBackendCommand::StartProvidingStreaming {
            kad_key,
            streaming_key: _,
            sender,
        } => {
            let record_key = libp2p::kad::RecordKey::new(&kad_key);
            let b = swarm.behaviour_mut();
            let query_id = b
                .kademlia
                .start_providing(record_key)
                .context("Expected no store error")?; //FIXME: we need some sort of store cleanup
            b.state
                .pending_start_providing
                .insert(query_id, StartProvidingAction::MediaStreaming { sender });
        }
        NetworkBackendCommand::GetProviders { key, sender } => {
            let key = libp2p::kad::RecordKey::new(&key);
            let b = swarm.behaviour_mut();
            let query_id = b.kademlia.get_providers(key);
            b.state
                .pending_get_providers
                .insert(query_id, (HashSet::new(), sender));
        }
        NetworkBackendCommand::GetRecord { key, sender } => {
            let b = swarm.behaviour_mut();
            if let Some(cached_record) = b.state.cached_kademlia_records.get(&key) {
                log::debug!("NetworkBackendCommand::GetRecord got cached for {:?}", key);
                if sender.send(Ok(cached_record.clone())).is_err() {
                    log::warn!("Failed to send response");
                };
            } else if let Some(waiters) = b.state.pending_get_records.get_mut(&key) {
                waiters.push(sender);
            } else {
                debug!("NetworkBackendCommand::GetRecord querying for {key:?}");
                let query_id = b.kademlia.get_record(key.clone());
                b.state
                    .pending_get_record_keys
                    .insert(query_id, key.clone());
                b.state.pending_get_records.insert(key, vec![sender]);
            }
        }
        NetworkBackendCommand::PutRecord { record, sender } => match record.clone().into_record() {
            Ok(r) => {
                let b = swarm.behaviour_mut();
                let query_id = b
                    .kademlia
                    .put_record(r, libp2p::kad::Quorum::One)
                    .expect("No store error");
                b.state
                    .pending_put_records
                    .insert(query_id, (record, sender));
            }
            Err(e) => {
                if let Err(e) = sender.send(Err(e)) {
                    log::warn!("Error sending error to receiver: {:?}", e);
                }
            }
        },
        NetworkBackendCommand::RequestSimpleFile {
            file_request,
            peer,
            sender,
        } => {
            let b = swarm.behaviour_mut();
            let request_id = b.simple_file_exchange.send_request(&peer, file_request);
            b.state
                .pending_simple_file_request
                .insert(request_id, sender);
        }
        NetworkBackendCommand::RespondSimpleFile { response, channel } => {
            if swarm
                .behaviour_mut()
                .simple_file_exchange
                .send_response(channel, response)
                .is_err()
            {
                log::warn!("Expected connection to peer to be still open");
            }
        }
        NetworkBackendCommand::GetPublishedFileName { key, sender } => {
            let key = libp2p::kad::RecordKey::new(&key);
            let filename = swarm
                .behaviour_mut()
                .state
                .published_files_mapping
                .get(&key)
                .cloned();
            sender.send(filename).map_err(utils::send_error)?;
        }
        NetworkBackendCommand::RequestStreamingData {
            params: RequestStreamingDataParams { peer, request },
            sender,
        } => {
            let b = swarm.behaviour_mut();
            let request_id = b.media_streaming.send_request(&peer, request);
            b.state.pending_streaming_request.insert(request_id, sender);
        }
        NetworkBackendCommand::RespondStreamingData {
            peer,
            response,
            channel,
        } => {
            if swarm
                .behaviour_mut()
                .media_streaming
                .send_response(
                    channel,
                    WrappedStreamingResponseResult {
                        peer: Some(peer),
                        response,
                    },
                )
                .is_err()
            {
                log::warn!("Expected connection to peer to be still open while sending response");
            };
        }
        NetworkBackendCommand::RespondPaymentInfo { response, channel } => {
            if swarm
                .behaviour_mut()
                .payment_info
                .send_response(channel, response)
                .is_err()
            {
                log::warn!("Expected connection to peer to be still open while sending response");
            };
        }
        NetworkBackendCommand::GetSwarmNetworkInfo { sender } => {
            sender
                .send(crate::networkbackendclient::NetworkInfos {
                    info: swarm.network_info(),
                    external_addresses: swarm.external_addresses().cloned().collect_vec(),
                    connected_peers: swarm.connected_peers().copied().collect_vec(),
                    listen_addresses: swarm.listeners().cloned().collect_vec(),
                })
                .map_err(utils::send_error)?;
        }
        NetworkBackendCommand::PublishGossip {
            data,
            topic,
            sender,
        } => {
            //     match swarm.behaviour_mut().gossip.publish(topic, data) {
            //     Ok(_) => sender.send(Ok(())).map_err(utils::send_error)?,
            //     Err(e) => sender.send(Err(e)).map_err(utils::send_error)?,
            // }
            swarm.behaviour_mut().gossip.publish(topic, data);
            sender.send(()).map_err(utils::send_error)?;
        }
        NetworkBackendCommand::StopProviding { kad_key, sender } => {
            swarm.behaviour_mut().kademlia.stop_providing(&kad_key);
            sender.send(()).map_err(utils::send_error)?;
        }
        NetworkBackendCommand::RemoveRecord { kad_key, sender } => {
            swarm.behaviour_mut().kademlia.remove_record(&kad_key);
            sender.send(()).map_err(utils::send_error)?;
        }
        NetworkBackendCommand::RespondWebRtcSignaling { response, channel } => {
            if swarm
                .behaviour_mut()
                .webrtc_signaling
                .send_response(channel, response)
                .is_err()
            {
                log::warn!("Expected connection to peer to be still open while sending response");
            };
        }
        NetworkBackendCommand::RequestWebRtcSignaling {
            request,
            peer,
            sender,
        } => {
            let b = swarm.behaviour_mut();
            let request_id = b.webrtc_signaling.send_request(&peer, request);
            b.state
                .pending_webrtc_signaling_request
                .insert(request_id, sender);
        }
        NetworkBackendCommand::RequestDelegatedStreaming {
            request,
            peer,
            sender,
        } => {
            let b = swarm.behaviour_mut();
            let request_id = b.delegated_streaming.send_request(&peer, request);
            b.state
                .pending_delegated_streaming_request
                .insert(request_id, sender);
        }
        NetworkBackendCommand::RespondDelegatedStreaming { response, channel } => {
            if swarm
                .behaviour_mut()
                .delegated_streaming
                .send_response(channel, response)
                .is_err()
            {
                log::warn!("Expected connection to peer to be still open while sending response");
            };
        }
        NetworkBackendCommand::RequestGaltIdentify {
            request,
            peer,
            sender,
        } => {
            let b = swarm.behaviour_mut();
            let request_id = b.galt_identify.send_request(&peer, request);
            b.state
                .pending_galt_identify_request
                .insert(request_id, sender);
        }
        NetworkBackendCommand::RespondGaltIdentify { response, channel } => {
            if swarm
                .behaviour_mut()
                .galt_identify
                .send_response(channel, response)
                .is_err()
            {
                log::warn!("Expected connection to peer to be still open while sending response");
            };
        }
        NetworkBackendCommand::Dial {
            peer,
            addresses,
            sender,
        } => {
            let result = swarm.dial(
                DialOpts::peer_id(peer)
                    .addresses(addresses)
                    .condition(PeerCondition::NotDialing)
                    .build(),
            );
            sender.send(result).map_err(utils::send_error)?;
        }
    };
    Ok(())
}

pub fn handle_swarm_event(
    event: SwarmEvent<ComposedEvent>,
    opt: &Configuration,
    swarm: &mut Swarm<ComposedBehaviour>,
) {
    match event {
        SwarmEvent::NewListenAddr { address, .. } => {
            info!("SwarmEvent::NewListenAddr {address}");
            // Confirm bound interface addresses and relay reservations. Identify
            // observations can describe a dialer's ephemeral port.
            let is_direct = match address.iter().next() {
                Some(multiaddr::Protocol::Ip4(ip)) => {
                    !ip.is_unspecified() && !ip.is_loopback() && !ip.is_link_local()
                }
                Some(multiaddr::Protocol::Ip6(ip)) => {
                    !ip.is_unspecified() && !ip.is_loopback() && !ip.is_unicast_link_local()
                }
                _ => false,
            };
            let is_relay = address.iter().any(|p| p == multiaddr::Protocol::P2pCircuit);
            if is_direct || is_relay {
                swarm.add_external_address(address);
            }
        }
        SwarmEvent::IncomingConnection {
            local_addr,
            send_back_addr,
            ..
        } => {
            info!("SwarmEvent::IncomingConnection {local_addr} {send_back_addr}");
        }
        SwarmEvent::IncomingConnectionError {
            local_addr,
            send_back_addr,
            error,
            ..
        } => {
            warn!(
                "SwarmEvent::IncomingConnectionError {} {}: {}",
                local_addr, send_back_addr, error
            );
        }
        SwarmEvent::ConnectionEstablished {
            peer_id,
            endpoint,
            num_established,
            ..
        } => {
            info!(
                "SwarmEvent::ConnectionEstablished {peer_id} at {endpoint:?} (num_established: {num_established:?})"
            );
            match &endpoint {
                ConnectedPoint::Dialer {
                    address,
                    role_override: _,
                    ..
                } => match utils::canonical_address_for_peer_id(address.clone(), &peer_id) {
                    Ok(address) => {
                        swarm
                            .behaviour_mut()
                            .kademlia
                            .add_address(&peer_id, address);
                    }
                    Err(e) => {
                        log::warn!("Failed to add address {address}: {e:?}")
                    }
                },
                ConnectedPoint::Listener { .. } => {
                    // FIXME: do something here?
                    // swarm
                    //     .behaviour_mut()
                    //     .kademlia
                    //     .add_address(&peer_id, send_back_addr.clone());
                }
            };
            // log::debug!("    Starting a kademlia bootstrap because connected to a new peer");
            // swarm
            //     .behaviour_mut()
            //     .kademlia
            //     .bootstrap()
            //     .expect("to be able to start bootstrap process");


            if !opt.disable_rendezvous_discover {
                let endpoint = endpoint.get_remote_address();
                if opt.rendezvous_addresses.contains(endpoint) {
                    log::info!(
                        "    Connected to rendezvous point {:?} ({})",
                        endpoint,
                        peer_id
                    );
                    swarm
                        .behaviour_mut()
                        .state
                        .rendezvous_peers
                        .insert(peer_id, RendezvousState::default());
                }

                if swarm
                    .behaviour_mut()
                    .broadcast_event_sender
                    .send(BroadcastableNetworkEvent::ConnectionEstablished {
                        peer: peer_id,
                        endpoint: endpoint.clone(),
                    })
                    .is_err()
                {
                    log::warn!("Error sending BroadcastableNetworkEvent::ConnectionEstablished {{ {peer_id} }}");
                }
            }
        }
        SwarmEvent::ConnectionClosed {
            peer_id,
            endpoint,
            num_established,
            cause,
            ..
        } => {
            info!(
                "SwarmEvent::ConnectionClosed {} {:?} {} {:?}",
                peer_id, endpoint, num_established, cause
            );
        }
        SwarmEvent::OutgoingConnectionError { peer_id, error, .. } => {
            info!(
                "SwarmEvent::OutgoingConnectionError {:?}: {}",
                peer_id, error
            );
            // Note: if the outgoing connection is to a rendezvous we probably want to keep retrying
            if let Some(peer) = &peer_id {
                if let DialError::Transport(errors) = error {
                    for (address, transport_error) in &errors {
                        // TODO: probably blacklist the address
                        log::debug!("Removing {address} from {peer} because: {transport_error:?}");
                        swarm.behaviour_mut().kademlia.remove_address(peer, address);
                    }
                }
            }
        }
        SwarmEvent::Behaviour(behaviour) => match behaviour {
            ComposedEvent::SimpleFile(event) => simple_file_exchange::handle_event(event, swarm),
            ComposedEvent::MediaStreaming(event) => media_streaming::handle_event(event, swarm),
            ComposedEvent::PaymentInfo(event) => payment_info::handlers::handle_event(event, swarm),
            ComposedEvent::Kademlia(event) => handle_kademlia_event(event, swarm),
            // ComposedEvent::Mdns(event) => handle_mdns_event(event, swarm),
            ComposedEvent::RendezvousServer(event) => handle_rendezvous_server(event),
            ComposedEvent::RendezvousClient(event) => handle_rendezvous_client(event, swarm),
            ComposedEvent::Identify(event) => handle_identity(event, swarm),
            ComposedEvent::Ping(event) => handle_ping(event, swarm),
            ComposedEvent::Gossip(event) => gossip::handle_gossip(event, swarm),
            ComposedEvent::RelayClient(event) => relay_client::handle(event, swarm),
            ComposedEvent::RelayServer(event) => relay_server::handle(event, swarm),
            ComposedEvent::Dcutr(event) => dcutr_behaviour::handle(event, swarm),
            ComposedEvent::WebRtcSignaling(event) => webrtc_signaling::handle_event(event, swarm),
            ComposedEvent::DelegatedStreaming(event) => {
                delegated_streaming::handle_event(event, swarm)
            }
            ComposedEvent::GaltIdentify(event) => galt_identify::handle_event(event, opt, swarm),
        },

        SwarmEvent::ExpiredListenAddr {
            listener_id,
            address,
        } => {
            info!("SwarmEvent::ExpiredListenAddr {listener_id:?} at {address}");
            remove_expired_listener_address(swarm, &address);
        }
        SwarmEvent::ListenerClosed {
            listener_id,
            addresses,
            reason,
        } => {
            info!("SwarmEvent::ListenerClosed {listener_id:?} at {addresses:?}: {reason:?}");
            for address in addresses {
                remove_expired_listener_address(swarm, &address);
            }
        }
        SwarmEvent::ListenerError { listener_id, error } => {
            warn!("SwarmEvent::ListenerError {:?}: {}", listener_id, error);
        }
        SwarmEvent::Dialing { peer_id, .. } => {
            debug!("SwarmEvent::Dialing {:?}", peer_id);
        }
        _ => {}
    }
}

fn remove_expired_listener_address(swarm: &mut Swarm<ComposedBehaviour>, address: &Multiaddr) {
    if !swarm.listeners().any(|a| a == address) && swarm.external_addresses().any(|a| a == address)
    {
        swarm.remove_external_address(address);
    }
}

pub fn handle_discover_tick(opt: &Configuration, swarm: &mut Swarm<ComposedBehaviour>) {
    let rendezvous_peers = swarm.behaviour().state.rendezvous_peers.clone();
    for (peer, state) in rendezvous_peers {
        if swarm.is_connected(&peer) {
            let cookie = state.cookie;
            log::debug!("handle_discover_tick discover {cookie:?} {peer}");
            swarm
                .behaviour_mut()
                .rendezvous_client
                .discover(None, cookie, None, peer);
            if !opt.disable_rendezvous_register {
                log::debug!(
                    "\thandle_discover_tick register {peer} {:?}",
                    swarm.external_addresses().collect_vec()
                );
                if let Err(error) = swarm.behaviour_mut().rendezvous_client.register(
                    Namespace::from_static(DEFAULT_RENDEZVOUS_NAMESPACE),
                    peer,
                    Some(rendezvous::MIN_TTL),
                ) {
                    warn!("handle_discover_tick failed to register with {peer}: {error}");
                }
            }
        } else {
            match swarm.dial(peer) {
                Ok(_) => log::info!("(re)dialing rendezvous {peer}"),
                Err(DialError::NoAddresses) => {
                    if state.addresses.is_empty() {
                        log::warn!(
                            "Error (re)dialing rendezvous {peer}: no addresses found anywhere"
                        )
                    } else {
                        match swarm.dial(
                            DialOpts::peer_id(peer)
                                .addresses(state.addresses.clone())
                                .condition(PeerCondition::NotDialing)
                                .override_dial_concurrency_factor(1u8.try_into().unwrap())
                                .build())
                            {
                            Ok(_) => log::info!("(re)dialing rendezvous {peer} with reset addresses"),
                            Err(e) => log::warn!("Error (re)dialing rendezvous {peer} with reset addresses {:?}: {e}", state.addresses),
                        }
                    }
                }
                Err(e) => log::warn!("Error (re)dialing rendezvous {peer}: {e}"),
                //TODO: perhaps find new rendezvous
            }
        }
    }
}

pub enum StartProvidingAction {
    SimpleFile {
        filename: String,
        sender: oneshot::Sender<Result<(), libp2p::kad::AddProviderError>>,
    },
    MediaStreaming {
        sender: oneshot::Sender<Result<(), libp2p::kad::AddProviderError>>,
    },
}

// #[derive(Debug)]
pub enum ComposedEvent {
    SimpleFile(request_response::Event<SimpleFileRequest, Result<SimpleFileResponse, String>>),
    MediaStreaming(request_response::Event<StreamingRequest, WrappedStreamingResponseResult>),
    PaymentInfo(request_response::Event<PaymentInfoRequest, PaymentInfoResponseResult>),
    WebRtcSignaling(
        request_response::Event<SignalingRequestOrResponse, WebRtcSignalingResponseResult>,
    ),
    DelegatedStreaming(
        request_response::Event<DelegatedStreamingRequest, DelegatedStreamingResponseResult>,
    ),
    GaltIdentify(request_response::Event<GaltIdentifyRequest, GaltIdentifyResponseResult>),
    Kademlia(kad::Event),
    // Mdns(MdnsEvent),
    Identify(identify::Event),
    Ping(ping::Event),
    RendezvousServer(rendezvous::server::Event),
    RendezvousClient(rendezvous::client::Event),
    // Gossip(gossipsub::GossipsubEvent),
    Gossip(floodsub::Event),
    RelayServer(libp2p::relay::Event),
    RelayClient(libp2p::relay::client::Event),
    Dcutr(dcutr::Event),
}

impl From<request_response::Event<SimpleFileRequest, Result<SimpleFileResponse, String>>>
    for ComposedEvent
{
    fn from(
        event: request_response::Event<SimpleFileRequest, Result<SimpleFileResponse, String>>,
    ) -> Self {
        ComposedEvent::SimpleFile(event)
    }
}

impl From<request_response::Event<StreamingRequest, WrappedStreamingResponseResult>>
    for ComposedEvent
{
    fn from(
        event: request_response::Event<StreamingRequest, WrappedStreamingResponseResult>,
    ) -> Self {
        ComposedEvent::MediaStreaming(event)
    }
}

impl From<request_response::Event<PaymentInfoRequest, PaymentInfoResponseResult>>
    for ComposedEvent
{
    fn from(event: request_response::Event<PaymentInfoRequest, PaymentInfoResponseResult>) -> Self {
        ComposedEvent::PaymentInfo(event)
    }
}

impl From<request_response::Event<SignalingRequestOrResponse, WebRtcSignalingResponseResult>>
    for ComposedEvent
{
    fn from(
        event: request_response::Event<SignalingRequestOrResponse, WebRtcSignalingResponseResult>,
    ) -> Self {
        ComposedEvent::WebRtcSignaling(event)
    }
}

impl From<request_response::Event<DelegatedStreamingRequest, DelegatedStreamingResponseResult>>
    for ComposedEvent
{
    fn from(
        event: request_response::Event<DelegatedStreamingRequest, DelegatedStreamingResponseResult>,
    ) -> Self {
        ComposedEvent::DelegatedStreaming(event)
    }
}

impl From<request_response::Event<GaltIdentifyRequest, GaltIdentifyResponseResult>>
    for ComposedEvent
{
    fn from(
        event: request_response::Event<GaltIdentifyRequest, GaltIdentifyResponseResult>,
    ) -> Self {
        ComposedEvent::GaltIdentify(event)
    }
}

impl From<kad::Event> for ComposedEvent {
    fn from(event: kad::Event) -> Self {
        ComposedEvent::Kademlia(event)
    }
}

// impl From<MdnsEvent> for ComposedEvent {
//     fn from(event: MdnsEvent) -> Self {
//         ComposedEvent::Mdns(event)
//     }
// }

impl From<rendezvous::server::Event> for ComposedEvent {
    fn from(event: rendezvous::server::Event) -> Self {
        ComposedEvent::RendezvousServer(event)
    }
}

impl From<rendezvous::client::Event> for ComposedEvent {
    fn from(event: rendezvous::client::Event) -> Self {
        ComposedEvent::RendezvousClient(event)
    }
}

impl From<identify::Event> for ComposedEvent {
    fn from(event: identify::Event) -> Self {
        ComposedEvent::Identify(event)
    }
}

impl From<ping::Event> for ComposedEvent {
    fn from(event: ping::Event) -> Self {
        ComposedEvent::Ping(event)
    }
}

impl From<floodsub::Event> for ComposedEvent {
    fn from(event: floodsub::Event) -> Self {
        ComposedEvent::Gossip(event)
    }
}

impl From<libp2p::relay::Event> for ComposedEvent {
    fn from(event: libp2p::relay::Event) -> Self {
        ComposedEvent::RelayServer(event)
    }
}

impl From<libp2p::relay::client::Event> for ComposedEvent {
    fn from(event: libp2p::relay::client::Event) -> Self {
        ComposedEvent::RelayClient(event)
    }
}

impl From<dcutr::Event> for ComposedEvent {
    fn from(e: dcutr::Event) -> Self {
        ComposedEvent::Dcutr(e)
    }
}

#[derive(Default, Debug, Clone)]
pub struct RendezvousState {
    addresses: Vec<Multiaddr>,
    cookie: Option<Cookie>,
}

#[derive(Default)]
pub struct NetworkState {
    pending_start_providing: HashMap<libp2p::kad::QueryId, StartProvidingAction>,
    pending_get_providers: HashMap<
        libp2p::kad::QueryId,
        (
            HashSet<libp2p::PeerId>,
            oneshot::Sender<Result<HashSet<libp2p::PeerId>, GetProvidersError>>,
        ),
    >,
    pending_get_record_keys: HashMap<kad::QueryId, Key>,
    pending_get_records: HashMap<Key, Vec<oneshot::Sender<anyhow::Result<KademliaRecord>>>>,
    cached_kademlia_records: HashMap<Key, KademliaRecord>,
    pending_put_records:
        HashMap<libp2p::kad::QueryId, (KademliaRecord, oneshot::Sender<anyhow::Result<()>>)>,
    pending_simple_file_request: HashMap<
        libp2p::request_response::OutboundRequestId,
        oneshot::Sender<
            Result<Result<SimpleFileResponse, String>, libp2p::request_response::OutboundFailure>,
        >,
    >,
    pending_streaming_request: HashMap<
        libp2p::request_response::OutboundRequestId,
        oneshot::Sender<Result<StreamingResponseResult, libp2p::request_response::OutboundFailure>>,
    >,
    pending_payment_info_request: HashMap<
        libp2p::request_response::OutboundRequestId,
        oneshot::Sender<
            Result<PaymentInfoResponseResult, libp2p::request_response::OutboundFailure>,
        >,
    >,
    pending_webrtc_signaling_request: HashMap<
        libp2p::request_response::OutboundRequestId,
        oneshot::Sender<
            Result<WebRtcSignalingResponseResult, libp2p::request_response::OutboundFailure>,
        >,
    >,
    pending_delegated_streaming_request: HashMap<
        libp2p::request_response::OutboundRequestId,
        oneshot::Sender<
            Result<DelegatedStreamingResponseResult, libp2p::request_response::OutboundFailure>,
        >,
    >,
    pending_galt_identify_request: HashMap<
        libp2p::request_response::OutboundRequestId,
        oneshot::Sender<
            Result<GaltIdentifyResponseResult, libp2p::request_response::OutboundFailure>,
        >,
    >,
    published_files_mapping: HashMap<libp2p::kad::RecordKey, String>,
    rendezvous_peers: HashMap<PeerId, RendezvousState>,
}


impl NetworkState {
    fn handle_get_record_result(&mut self, id: kad::QueryId, result: kad::GetRecordResult) {
        let Some(key) = self.pending_get_record_keys.get(&id) else {
            return;
        };
        let result = match result {
            Ok(kad::GetRecordOk::FoundRecord(peer_record)) => {
                match KademliaRecord::try_from(&peer_record.record) {
                    Ok(record) if record.key() == key => {
                        self.cached_kademlia_records
                            .insert(key.clone(), record.clone());
                        Ok(record)
                    }
                    Ok(record) => {
                        warn!(
                            "QueryResult::GetRecord returned key {:?} for {key:?}",
                            record.key()
                        );
                        return;
                    }
                    Err(error) => {
                        warn!("QueryResult::GetRecord ignored invalid record for {key:?}: {error}");
                        return;
                    }
                }
            }
            Ok(kad::GetRecordOk::FinishedWithNoAdditionalRecord { .. }) => Err(format!(
                "DHT lookup for {key:?} finished without a valid record"
            )),
            Err(error) => Err(format!("DHT lookup for {key:?} failed: {error}")),
        };

        for sender in self.pending_get_records.remove(key).unwrap_or_default() {
            let response = match &result {
                Ok(record) => Ok(record.clone()),
                Err(error) => Err(anyhow::anyhow!("{error}")),
            };
            if sender.send(response).is_err() {
                warn!("QueryResult::GetRecord receiver dropped for {key:?}");
            }
        }
        self.pending_get_record_keys.remove(&id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dht_lookup_without_valid_record_resolves_all_waiters() -> anyhow::Result<()> {
        let peer = Keypair::generate_ed25519().public().to_peer_id();
        let mut kad = kad::Behaviour::new(peer, MemoryStore::new(peer));
        let key = Key::new(&b"lookup");
        let id = kad.get_record(key.clone());
        let (first_tx, mut first_rx) = oneshot::channel();
        let (second_tx, mut second_rx) = oneshot::channel();
        let mut state = NetworkState::default();
        state.pending_get_record_keys.insert(id, key.clone());
        state
            .pending_get_records
            .insert(key.clone(), vec![first_tx, second_tx]);

        state.handle_get_record_result(
            id,
            Ok(kad::GetRecordOk::FoundRecord(kad::PeerRecord {
                peer: None,
                record: kad::Record::new(key.clone(), vec![0xff]),
            })),
        );
        assert!(matches!(
            first_rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert!(matches!(
            second_rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));

        state.handle_get_record_result(
            id,
            Ok(kad::GetRecordOk::FinishedWithNoAdditionalRecord {
                cache_candidates: Default::default(),
            }),
        );
        assert!(first_rx.try_recv()?.is_err());
        assert!(second_rx.try_recv()?.is_err());
        assert!(!state.pending_get_record_keys.contains_key(&id));
        assert!(!state.pending_get_records.contains_key(&key));
        Ok(())
    }
}

#[derive(libp2p::swarm::NetworkBehaviour)]
#[behaviour(to_swarm = "ComposedEvent")]
pub struct ComposedBehaviour {
    pub simple_file_exchange:
        request_response::Behaviour<simple_file_exchange::SimpleFileExchangeCodec>,
    pub media_streaming: request_response::Behaviour<media_streaming::StreamingCodec>,
    pub webrtc_signaling: request_response::Behaviour<webrtc_signaling::WebRtcSignalingCodec>,
    pub delegated_streaming:
        request_response::Behaviour<delegated_streaming::DelegatedStreamingCodec>,
    pub galt_identify: request_response::Behaviour<galt_identify::GaltIdentifyCodec>,
    pub payment_info: request_response::Behaviour<payment_info::PaymentInfoCodec>,
    pub kademlia: kad::Behaviour<MemoryStore>,
    // mdns: Mdns,
    pub identify: identify::Behaviour,
    pub ping: libp2p::ping::Behaviour,
    pub rendezvous_server: rendezvous::server::Behaviour,
    pub rendezvous_client: rendezvous::client::Behaviour,
    // pub gossip: gossipsub::Gossipsub,
    pub gossip: floodsub::Behaviour,
    pub relay_server: libp2p::relay::Behaviour,
    pub relay_client: libp2p::relay::client::Behaviour,
    pub dcutr: dcutr::Behaviour,
    pub state: NoopBehaviour<NetworkState>,
    pub event_sender: NoopBehaviour<mpsc::UnboundedSender<InternalNetworkEvent>>,
    pub broadcast_event_sender: NoopBehaviour<broadcast::Sender<BroadcastableNetworkEvent>>,
    pub webrtc_signaling_sender:
        NoopBehaviour<mpsc::UnboundedSender<webrtc_signaling::RequestEvent>>,
    pub delegated_streaming_sender:
        NoopBehaviour<mpsc::UnboundedSender<delegated_streaming::RequestEvent>>,
}

#[derive(Clone)]
pub struct NodeIdentity {
    pub keypair: Arc<Keypair>,
    pub peer_id: PeerId,
    pub org: GaltOrganization,
    pub org_keypair: Arc<Keypair>,
    // pub org_namespace: Arc<Namespace>,
    pub org_sig: Bytes,
}

impl NodeIdentity {
    pub fn new(keypair: Keypair, org_keypair: Keypair) -> anyhow::Result<Self> {
        let peer_id = keypair.public().to_peer_id();
        // let org_namespace = Namespace::new(org_keypair.public().to_peer_id().to_base58())?;
        let org_sig = org_keypair.sign(&peer_id.to_bytes())?;
        Ok(Self {
            keypair: Arc::new(keypair),
            org: GaltOrganization::new(org_keypair.public()),
            org_keypair: Arc::new(org_keypair),
            // org_namespace: Arc::new(org_namespace),
            peer_id,
            org_sig: org_sig.into(),
        })
    }
}


#[derive(Default)]
pub struct NoopBehaviour<T>(pub T);

impl<T> std::ops::Deref for NoopBehaviour<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<T> std::ops::DerefMut for NoopBehaviour<T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl<T: 'static> libp2p::swarm::NetworkBehaviour for NoopBehaviour<T> {
    type ConnectionHandler = libp2p::swarm::dummy::ConnectionHandler;
    type ToSwarm = std::convert::Infallible;

    fn handle_established_inbound_connection(
        &mut self,
        _connection_id: libp2p::swarm::ConnectionId,
        _peer: PeerId,
        _local_addr: &Multiaddr,
        _remote_addr: &Multiaddr,
    ) -> Result<libp2p::swarm::THandler<Self>, libp2p::swarm::ConnectionDenied> {
        Ok(libp2p::swarm::dummy::ConnectionHandler)
    }

    fn handle_established_outbound_connection(
        &mut self,
        _connection_id: libp2p::swarm::ConnectionId,
        _peer: PeerId,
        _addr: &Multiaddr,
        _role_override: libp2p::core::Endpoint,
        _port_use: libp2p::core::transport::PortUse,
    ) -> Result<libp2p::swarm::THandler<Self>, libp2p::swarm::ConnectionDenied> {
        Ok(libp2p::swarm::dummy::ConnectionHandler)
    }

    fn on_swarm_event(&mut self, _event: libp2p::swarm::FromSwarm) {}

    fn on_connection_handler_event(
        &mut self,
        _peer_id: PeerId,
        _connection_id: libp2p::swarm::ConnectionId,
        _event: libp2p::swarm::THandlerOutEvent<Self>,
    ) {
    }

    fn poll(
        &mut self,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<libp2p::swarm::ToSwarm<Self::ToSwarm, libp2p::swarm::THandlerInEvent<Self>>>
    {
        std::task::Poll::Pending
    }
}

impl From<std::convert::Infallible> for ComposedEvent {
    fn from(e: std::convert::Infallible) -> Self {
        match e {}
    }
}
