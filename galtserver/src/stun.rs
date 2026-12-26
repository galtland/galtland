// SPDX-License-Identifier: AGPL-3.0-only

//! Tells browsers the address that they come from. Whoever asks can pretend to be somebody else, who then gets the
//! answer. So an answer is hardly longer than its question, and an address gets few.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use galtcore::stun;
use tokio::net::UdpSocket;
use tokio::time::sleep;

use crate::limits::Limit;
use crate::log::AddressLog;

pub struct Stun {
    limit: Limit,
    answers: AtomicU64,
}

impl Stun {
    pub fn new(limit: Limit) -> Self {
        Self {
            limit,
            answers: AtomicU64::new(0),
        }
    }

    pub fn answers(&self) -> u64 {
        self.answers.load(Ordering::Relaxed)
    }

    pub fn refused(&self) -> u64 {
        self.limit.refused()
    }

    pub async fn run(&self, socket: UdpSocket, log: AddressLog) {
        /// Requests of browsers have 20 bytes, or a few more.
        const LONGEST: usize = 548;

        let mut packet = [0; LONGEST];
        loop {
            let (len, from) = match socket.recv_from(&mut packet).await {
                Ok(received) => received,
                Err(_) => {
                    sleep(Duration::from_millis(100)).await;
                    continue;
                }
            };
            if let Some(answer) = self.answer(&packet[..len], from) {
                log.note("STUN", from.ip().to_canonical());
                // The other side asks again if it got lost.
                let _ = socket.try_send_to(&answer, from);
            }
        }
    }

    fn answer(&self, packet: &[u8], from: SocketAddr) -> Option<Vec<u8>> {
        let answer = stun::answer(packet, from)?;
        self.limit.take(from.ip(), 1).ok()?;
        self.answers.fetch_add(1, Ordering::Relaxed);
        Some(answer)
    }
}
