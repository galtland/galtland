// SPDX-License-Identifier: AGPL-3.0-only

//! Session descriptions, the text that a browser's WebRTC wants. Gateways never see or send any.

use std::fmt::Write;
use std::net::{IpAddr, SocketAddr};

use galtcore::browser::{Description, MAX_CHUNK};

/// What this browser says about itself, without its addresses.
pub fn parse(sdp: &str) -> Option<Description> {
    let field = |name: &str| {
        let mut lines = sdp.lines();
        lines.find_map(|line| line.strip_prefix(name)?.strip_prefix(':'))
    };
    let bytes = field("a=fingerprint")?
        .strip_prefix("sha-256 ")?
        .split(':')
        .map(|byte| u8::from_str_radix(byte, 16).ok())
        .collect::<Option<Vec<u8>>>()?;
    Some(Description {
        user: field("a=ice-ufrag")?.into(),
        password: field("a=ice-pwd")?.into(),
        fingerprint: bytes.try_into().ok()?,
        addrs: Vec::new(),
    })
}

/// The address in a candidate that a gateway can use. Browsers hide those of the local network behind names, and
/// gateways have no IPv6 yet.
pub fn parse_candidate(candidate: &str) -> Option<SocketAddr> {
    let mut fields = candidate.split(' ').skip(2);
    let transport = fields.next()?;
    let ip: IpAddr = fields.nth(1)?.parse().ok()?;
    let port = fields.next()?.parse().ok()?;
    (transport.eq_ignore_ascii_case("udp") && ip.is_ipv4()).then_some((ip, port).into())
}

/// A gateway's answer. Its text was checked when it was decoded, so nothing in it can add a line here.
pub fn answer(gateway: &Description) -> String {
    let Description {
        user,
        password,
        fingerprint,
        addrs,
    } = gateway;
    let fingerprint: Vec<String> = fingerprint.iter().map(|b| format!("{b:02X}")).collect();
    let mut sdp = format!(
        "v=0\r\no=- 1 1 IN IP4 0.0.0.0\r\ns=-\r\nt=0 0\r\na=group:BUNDLE 0\r\n\
         m=application 9 UDP/DTLS/SCTP webrtc-datachannel\r\nc=IN IP4 0.0.0.0\r\na=mid:0\r\n\
         a=ice-ufrag:{user}\r\na=ice-pwd:{password}\r\na=fingerprint:sha-256 {}\r\n\
         a=setup:active\r\na=sctp-port:5000\r\na=max-message-size:{MAX_CHUNK}\r\n",
        fingerprint.join(":")
    );
    for (index, addr) in addrs.iter().enumerate() {
        // The first is the public one, and closer ones come after it. The browser tries all of them anyway.
        let (priority, ip, port) = (1 + index, addr.ip(), addr.port());
        // Writing to a string cannot fail.
        let _ = write!(
            sdp,
            "a=candidate:{index} 1 udp {priority} {ip} {port} typ host\r\n"
        );
    }
    sdp
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_description_survives_as_text() {
        let gateway = Description {
            user: "ab+/".into(),
            password: "p".repeat(24),
            fingerprint: std::array::from_fn(|index| index as u8 * 8),
            addrs: vec![([192, 0, 2, 1], 9).into(), ([198, 51, 100, 7], 10).into()],
        };
        let sdp = answer(&gateway);
        let candidates = sdp.lines().filter_map(|l| l.strip_prefix("a=candidate:"));
        let parsed = Description {
            addrs: candidates.filter_map(parse_candidate).collect(),
            ..parse(&sdp).expect("a valid description")
        };
        assert_eq!(parsed, gateway);
    }

    #[test]
    fn only_addresses_that_a_gateway_can_use_are_passed_on() {
        let parse = |transport, ip| {
            parse_candidate(&format!("candidate:1 1 {transport} 5 {ip} 9 typ host"))
        };
        assert_eq!(parse("UDP", "192.0.2.1"), Some(([192, 0, 2, 1], 9).into()));
        assert_eq!(parse("tcp", "192.0.2.1"), None);
        assert_eq!(parse("udp", "0b6c.local"), None);
        assert_eq!(parse("udp", "2001:db8::1"), None);
        assert_eq!(parse_candidate(""), None);
    }
}
