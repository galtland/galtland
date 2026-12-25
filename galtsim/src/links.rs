// SPDX-License-Identifier: AGPL-3.0-only

//! Checks that the simulated links do what every other scenario assumes they do.

use std::time::Duration;

use patchbay::Device;
use serde::Serialize;
use tokio::net::UdpSocket;
use tokio::time::{interval, sleep, timeout};

use crate::measure::quantile;
use crate::network::{Link, Network, PACKET_OVERHEAD, traffic};
use crate::{Verdict, now_us};

#[derive(Debug, Serialize)]
struct Check {
    name: &'static str,
    measured: f64,
    low: f64,
    high: f64,
    pass: bool,
}

impl Check {
    fn new(name: &'static str, measured: f64, low: f64, high: f64) -> Self {
        Self {
            name,
            measured,
            low,
            high,
            pass: (low..=high).contains(&measured),
        }
    }
}

struct Load {
    payload: usize,
    packets_per_ms: u32,
    duration: Duration,
}

struct Received {
    packets_sent: u64,
    packets: u64,
    kbit_per_s: f64,
    median_delay_ms: f64,
    counted_bytes: u64,
}

pub async fn run() -> anyhow::Result<(Verdict, serde_json::Value)> {
    const FAST: u32 = 200_000;
    let link = |up_kbit, down_kbit, delay_ms, loss_pct| Link {
        up_kbit,
        down_kbit,
        delay_ms,
        loss_pct,
    };

    let network = Network::new().await?;
    let narrow_up = network
        .add("narrow-up", link(12_000, FAST, 20, 0.0))
        .await?;
    let narrow_down = network
        .add("narrow-down", link(FAST, 20_000, 30, 0.0))
        .await?;
    let lossy = network.add("lossy", link(FAST, FAST, 0, 0.5)).await?;
    let wide = network.add("wide", link(FAST, FAST, 0, 0.0)).await?;

    // About 34 Mbit/s, more than either narrow link carries.
    let flood = Load {
        payload: 1400,
        packets_per_ms: 3,
        duration: Duration::from_secs(5),
    };
    let trickle = Load {
        payload: 100,
        packets_per_ms: 1,
        duration: Duration::from_secs(2),
    };
    // 50 000 packets put three standard deviations of a 0.5% loss at 0.1%.
    let many = Load {
        payload: 100,
        packets_per_ms: 5,
        duration: Duration::from_secs(10),
    };

    let up = send(&narrow_up, &wide, &flood).await?;
    let down = send(&wide, &narrow_down, &flood).await?;
    let delay = send(&narrow_up, &narrow_down, &trickle).await?;
    let loss = send(&lossy, &wide, &many).await?;
    let clean = send(&wide, &narrow_up, &many).await?;

    let loss_pct = |received: &Received| {
        100.0 * (1.0 - received.packets as f64 / received.packets_sent as f64)
    };
    let received_bytes = up.packets * (flood.payload as u64 + PACKET_OVERHEAD);
    let checks = [
        Check::new(
            "upload limit of 12000 kbit/s",
            up.kbit_per_s,
            11_400.0,
            12_600.0,
        ),
        Check::new(
            "download limit of 20000 kbit/s",
            down.kbit_per_s,
            19_000.0,
            21_000.0,
        ),
        Check::new(
            "one-way delay of 20 + 30 ms",
            delay.median_delay_ms,
            50.0,
            55.0,
        ),
        Check::new("loss of 0.5%", loss_pct(&loss), 0.35, 0.65),
        Check::new("no loss", loss_pct(&clean), 0.0, 0.01),
        Check::new(
            "interface counter over bytes received",
            up.counted_bytes as f64 / received_bytes as f64,
            0.99,
            1.01,
        ),
    ];
    let verdict = if checks.iter().all(|check| check.pass) {
        Verdict::Pass
    } else {
        Verdict::Fail
    };
    Ok((verdict, serde_json::to_value(checks)?))
}

/// Sends timestamped datagrams at a fixed rate and measures what arrives.
async fn send(from: &Device, to: &Device, load: &Load) -> anyhow::Result<Received> {
    /// Longer than any queue plus delay here.
    const SILENCE: Duration = Duration::from_secs(1);

    let Load {
        payload,
        packets_per_ms,
        duration,
    } = *load;
    let counted_before = traffic(from)?.sent;
    let receiver = to
        .spawn(async |_| UdpSocket::bind(("0.0.0.0", 0)).await)?
        .await??;
    let ip = to
        .ip()
        .ok_or_else(|| anyhow::anyhow!("the node has no address"))?;
    let addr = (ip, receiver.local_addr()?.port());

    let sending = from.spawn(async move |_| {
        let socket = UdpSocket::bind(("0.0.0.0", 0)).await?;
        let mut buf = vec![0; payload];
        let mut ticks = interval(Duration::from_millis(1));
        let ticks_total = duration.as_millis() as u64;
        for _ in 0..ticks_total {
            ticks.tick().await;
            for _ in 0..packets_per_ms {
                buf[..8].copy_from_slice(&now_us().to_be_bytes());
                socket.send_to(&buf, addr).await?;
            }
        }
        anyhow::Ok(ticks_total * u64::from(packets_per_ms))
    })?;
    let receiving = to.spawn(async move |_| {
        let mut buf = vec![0; 2048];
        let mut arrivals = Vec::new();
        while let Ok(len) = timeout(SILENCE, receiver.recv(&mut buf)).await {
            let len = len?;
            let sent = buf[..len]
                .first_chunk()
                .map_or(0, |sent| u64::from_be_bytes(*sent));
            arrivals.push((now_us(), sent));
        }
        anyhow::Ok(arrivals)
    })?;
    let packets_sent = sending.await??;
    let arrivals = receiving.await??;
    // Let the shaper's bucket refill before the next measurement.
    sleep(Duration::from_millis(100)).await;

    let mut delays: Vec<u64> = arrivals
        .iter()
        .map(|(arrived, sent)| arrived.saturating_sub(*sent))
        .collect();
    delays.sort_unstable();
    let elapsed_us = match (arrivals.first(), arrivals.last()) {
        (Some((first, _)), Some((last, _))) if last > first => (last - first) as f64,
        _ => anyhow::bail!("nothing arrived"),
    };
    let bits = arrivals.len() as u64 * (payload as u64 + PACKET_OVERHEAD) * 8;
    Ok(Received {
        packets_sent,
        packets: arrivals.len() as u64,
        kbit_per_s: bits as f64 / elapsed_us * 1000.0,
        median_delay_ms: quantile(&delays, 0.5).unwrap_or(u64::MAX) as f64 / 1000.0,
        counted_bytes: traffic(from)?.sent - counted_before,
    })
}
