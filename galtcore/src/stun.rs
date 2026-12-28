// SPDX-License-Identifier: AGPL-3.0-only

//! How somebody with a public address tells a browser where it comes from, and how others see whether somebody does.

use std::net::{IpAddr, SocketAddr};

const REQUEST: [u8; 2] = [0, 1];
const ANSWER: [u8; 2] = [1, 1];
const COOKIE: [u8; 4] = [0x21, 0x12, 0xa4, 0x42];

/// A request that only asks where it came from. The answer has the same `transaction`.
pub fn request(transaction: [u8; 12]) -> Vec<u8> {
    [&REQUEST[..], &[0, 0], &COOKIE, &transaction].concat()
}

/// The transaction that this packet answers, if it is an answer.
pub fn answered(packet: &[u8]) -> Option<[u8; 12]> {
    let (header, _) = packet.split_first_chunk::<20>()?;
    let is_answer = header[..2] == ANSWER && header[4..8] == COOKIE;
    is_answer.then(|| header[8..].try_into().ok()).flatten()
}

/// The answer to a STUN request that only asks where it came from. `None` for anything else, such as the checks of ICE,
/// which name a user.
pub fn answer(packet: &[u8], source: SocketAddr) -> Option<Vec<u8>> {
    const USERNAME: [u8; 2] = [0, 6];

    let (header, mut attributes) = packet.split_first_chunk::<20>()?;
    let len = usize::from(u16::from_be_bytes([header[2], header[3]]));
    if header[..2] != REQUEST || header[4..8] != COOKIE || attributes.len() != len {
        return None;
    }
    while let Some((head, rest)) = attributes.split_first_chunk::<4>() {
        let len = usize::from(u16::from_be_bytes([head[2], head[3]]));
        if head[..2] == USERNAME {
            return None;
        }
        attributes = rest.get(len.next_multiple_of(4)..)?;
    }
    let IpAddr::V4(ip) = source.ip().to_canonical() else {
        return None;
    };
    // XOR-MAPPED-ADDRESS: 8 bytes after its own header of 4.
    let mut out = vec![1, 1, 0, 12];
    out.extend_from_slice(&header[4..]);
    out.extend_from_slice(&[0, 0x20, 0, 8, 0, 1]);
    let plain = source.port().to_be_bytes().into_iter().zip(COOKIE);
    out.extend(plain.map(|(byte, mask)| byte ^ mask));
    out.extend(
        ip.octets()
            .into_iter()
            .zip(COOKIE)
            .map(|(byte, mask)| byte ^ mask),
    );
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stun_tells_the_source_and_leaves_checks_of_ice_alone() {
        // The sample of RFC 5769, 2.2: this address in this transaction.
        let source = ([192, 0, 2, 1], 32853).into();
        let mut request = vec![0, 1, 0, 0, 0x21, 0x12, 0xa4, 0x42];
        request.extend_from_slice(&[
            0xb7, 0xe7, 0xa7, 0x01, 0xbc, 0x34, 0xd6, 0x86, 0xfa, 0x87, 0xdf, 0xae,
        ]);
        let told = answer(&request, source).expect("a plain request");
        assert_eq!(told[..4], [1, 1, 0, 12]);
        assert_eq!(told[4..20], request[4..]);
        let address = [0, 0x20, 0, 8, 0, 1, 0xa1, 0x47, 0xe1, 0x12, 0xa6, 0x43];
        assert_eq!(told[20..], address);

        assert!((0..request.len()).all(|len| answer(&request[..len], source).is_none()));
        request[3] = 8;
        request.extend_from_slice(&[0, 6, 0, 3, b'a', b':', b'b', 0]);
        assert_eq!(answer(&request, source), None);
        let transaction = [7; 12];
        let told = answer(&super::request(transaction), source).expect("a plain request");
        assert_eq!(answered(&told), Some(transaction));
        assert_eq!(answered(&super::request(transaction)), None);
        // An attribute that claims to be longer than the message.
        request[20..24].copy_from_slice(&[0x80, 0x22, 0xff, 0xff]);
        assert_eq!(answer(&request, source), None);
    }
}
