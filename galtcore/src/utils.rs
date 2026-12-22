// SPDX-License-Identifier: AGPL-3.0-only

use std::io;
use std::string::FromUtf8Error;

use bytes::BytesMut;
use itertools::Itertools;
use libp2p::{multiaddr, Multiaddr, PeerId};
use tokio::fs::File;
use tokio::io::{AsyncReadExt, BufReader};

pub type ArcMutex<T> = std::sync::Arc<tokio::sync::Mutex<T>>;

// pub fn to_simple_error<T, E: std::fmt::Debug>(e: E) -> anyhow::Result<T> {
//     Err(anyhow::anyhow!("{:?}", e))
// }

pub async fn blake3_file_hash(filename: &str) -> Result<Vec<u8>, io::Error> {
    let mut hasher = blake3::Hasher::new();
    let f = File::open(filename).await?;
    let mut f = BufReader::with_capacity(8192, f); // TODO: check if makes any difference
    let mut bytes = BytesMut::with_capacity(8192);
    while f.read_buf(&mut bytes).await? > 0 {
        hasher.update(&bytes);
        bytes.clear(); // TODO: check if this is necessary
    }
    let hash = hasher.finalize();
    Ok(hash.as_bytes().to_vec())
}

#[cfg(not(any(target_os = "emscripten", target_os = "wasi", target_os = "unknown")))]
pub fn spawn<F, O: Send + 'static>(fut: F)
where
    F: std::future::Future<Output = O> + Send + 'static,
{
    tokio::spawn(fut);
}

#[cfg(any(target_os = "emscripten", target_os = "wasi", target_os = "unknown"))]
pub fn spawn<F>(fut: F)
where
    F: std::future::Future<Output = ()> + 'static,
{
    wspawn(fut);
}

pub fn wspawn<F>(fut: F)
where
    F: std::future::Future<Output = ()> + 'static,
{
    wasm_bindgen_futures::spawn_local(fut);
}

pub fn spawn_and_log_error<F>(fut: F)
where
    F: std::future::Future<Output = Result<(), anyhow::Error>> + Send + 'static,
{
    spawn(async move {
        if let Err(e) = fut.await {
            log::error!("Spawn future error: {}\n{}", e, e.backtrace())
        }
    })
}

// No 'send' requirements
pub fn wspawn_and_log_error<F>(fut: F)
where
    F: std::future::Future<Output = Result<(), anyhow::Error>> + 'static,
{
    wspawn(async move {
        if let Err(e) = fut.await {
            log::error!("Spawn future error: {}\n{}", e, e.backtrace())
        }
    })
}

fn utf8_error(e: FromUtf8Error, context: &str) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, format!("{context}: {e}"))
}

pub async fn read_to_string<T: futures::AsyncRead + Unpin + Send>(
    io: &mut T,
    max_size: usize,
    context: &str,
) -> Result<String, std::io::Error> {
    let s = read_length_prefixed(io, max_size).await?;
    String::from_utf8(s).map_err(|e| crate::utils::utf8_error(e, context))
}

pub async fn read_varint(
    socket: &mut (impl libp2p::futures::AsyncRead + Unpin),
) -> Result<usize, io::Error> {
    use libp2p::futures::AsyncReadExt;

    let mut buffer = unsigned_varint::encode::usize_buffer();
    let mut buffer_len = 0;

    loop {
        match socket.read(&mut buffer[buffer_len..buffer_len + 1]).await? {
            0 => {
                if buffer_len == 0 {
                    return Err(io::ErrorKind::UnexpectedEof.into());
                } else {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "unexpected EOF while reading varint",
                    ));
                }
            }
            n => debug_assert_eq!(n, 1),
        }

        buffer_len += 1;

        match unsigned_varint::decode::usize(&buffer[..buffer_len]) {
            Ok((len, _)) => return Ok(len),
            Err(unsigned_varint::decode::Error::Insufficient) => {}
            Err(e) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("varint decode error: {e}"),
                ))
            }
        }
    }
}

pub async fn read_length_prefixed(
    socket: &mut (impl libp2p::futures::AsyncRead + Unpin),
    max_size: usize,
) -> Result<Vec<u8>, io::Error> {
    use libp2p::futures::AsyncReadExt;

    let len = read_varint(socket).await?;
    if len > max_size {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Received data size ({len} bytes) exceeds maximum ({max_size} bytes)"),
        ));
    }

    let mut buf = vec![0; len];
    socket.read_exact(&mut buf).await?;
    Ok(buf)
}

pub async fn write_length_prefixed(
    socket: &mut (impl libp2p::futures::AsyncWrite + Unpin),
    data: impl AsRef<[u8]>,
) -> Result<usize, io::Error> {
    use libp2p::futures::AsyncWriteExt;

    let data = data.as_ref();
    let data_len = data.len();
    let mut written_bytes = 0;

    written_bytes += write_varint(socket, data_len).await?;
    socket.write_all(data).await?;
    written_bytes += data_len;

    Ok(written_bytes)
}

pub async fn write_limited_length_prefixed(
    socket: &mut (impl libp2p::futures::AsyncWrite + Unpin),
    data: impl AsRef<[u8]>,
    max_size: usize,
) -> Result<usize, io::Error> {
    let data = data.as_ref();
    let len = data.len();
    if len >= max_size {
        Err(std::io::Error::new(
            std::io::ErrorKind::Other,
            format!("Error serializing response: {len} bytes is too much"),
        ))
    } else {
        write_length_prefixed(socket, data).await
    }
}

pub async fn write_varint(
    socket: &mut (impl libp2p::futures::AsyncWrite + Unpin),
    len: usize,
) -> Result<usize, io::Error> {
    use libp2p::futures::AsyncWriteExt;

    let mut len_data = unsigned_varint::encode::usize_buffer();
    let encoded_len = unsigned_varint::encode::usize(len, &mut len_data).len();
    socket.write_all(&len_data[..encoded_len]).await?;

    Ok(encoded_len)
}

#[allow(dead_code)]
pub fn measure<F: FnOnce() -> R, R>(prefix: &str, block: F) -> R {
    let now = instant::Instant::now();
    let r = block();
    log::debug!("{} took: {:?}", prefix, now.elapsed());
    r
}

#[allow(dead_code)]
pub fn measure_noop<F: FnOnce() -> R, R>(_prefix: &str, block: F) -> R {
    block()
}

pub fn send_error<E>(_: E) -> anyhow::Error {
    anyhow::anyhow!("expected receiver to not be dropped")
}


pub fn canonical_address_for_peer_id(mut m: Multiaddr, p: &PeerId) -> anyhow::Result<Multiaddr> {
    if matches!(m.iter().next(), Some(multiaddr::Protocol::P2p(_))) {
        anyhow::bail!("Address beginning with p2p");
    }

    let mut last = m.pop();

    while last.is_some() && matches!(last, Some(multiaddr::Protocol::P2p(_))) {
        last = m.pop();
    }

    if last.is_none() {
        anyhow::bail!("Address is too short")
    }

    Ok(m.with(last.unwrap()).with(multiaddr::Protocol::P2p(*p)))
}


pub fn canonicalize_addresses(
    addresses: impl Iterator<Item = Multiaddr>,
    p: &PeerId,
) -> Vec<Multiaddr> {
    addresses
        .filter_map(|a| canonical_address_for_peer_id(a, p).ok())
        .dedup()
        .collect_vec()
}


#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use libp2p::multiaddr::Protocol;

    use super::*;

    #[test]
    fn test_canonical_address_with_peer_id() -> anyhow::Result<()> {
        let p1 = PeerId::random();
        let p2 = PeerId::random();
        let p3 = PeerId::random();

        let base = Multiaddr::empty()
            .with(Protocol::from(Ipv4Addr::UNSPECIFIED))
            .with(Protocol::Tcp(1234));


        assert_eq!(
            base.clone().with(Protocol::P2p(p1)),
            canonical_address_for_peer_id(base.clone(), &p1)?
        );


        assert_eq!(
            base.clone().with(Protocol::P2p(p2)),
            canonical_address_for_peer_id(base.clone().with(Protocol::P2p(p1)), &p2)?
        );

        assert_eq!(
            base.clone().with(Protocol::P2p(p3)),
            canonical_address_for_peer_id(
                base.clone().with(Protocol::P2p(p1)).with(Protocol::P2p(p2)),
                &p3
            )?
        );

        assert_eq!(
            base.clone()
                .with(Protocol::P2p(p1))
                .with(Protocol::P2pCircuit)
                .with(Protocol::P2p(p2)),
            canonical_address_for_peer_id(
                base.clone()
                    .with(Protocol::P2p(p1))
                    .with(Protocol::P2pCircuit),
                &p2
            )?
        );

        assert_eq!(
            base.clone()
                .with(Protocol::P2p(p1))
                .with(Protocol::P2pCircuit)
                .with(Protocol::P2p(p3)),
            canonical_address_for_peer_id(
                base.with(Protocol::P2p(p1))
                    .with(Protocol::P2pCircuit)
                    .with(Protocol::P2p(p2)),
                &p3
            )?
        );

        assert!(
            canonical_address_for_peer_id(Multiaddr::empty().with(Protocol::P2p(p1)), &p1).is_err()
        );

        Ok(())
    }

    #[test]
    fn test_varint_and_length_prefixed_roundtrip() -> anyhow::Result<()> {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        rt.block_on(async {
            let mut buf = Vec::new();
            write_varint(&mut buf, 0).await?;
            write_varint(&mut buf, 127).await?;
            write_varint(&mut buf, 16_384).await?;
            write_length_prefixed(&mut buf, b"galtland-wire-test").await?;

            let mut cursor = futures::io::Cursor::new(buf);
            assert_eq!(read_varint(&mut cursor).await?, 0);
            assert_eq!(read_varint(&mut cursor).await?, 127);
            assert_eq!(read_varint(&mut cursor).await?, 16_384);
            assert_eq!(
                read_length_prefixed(&mut cursor, 64).await?,
                b"galtland-wire-test"
            );

            // Exceeding max_size must return InvalidData
            let mut big = Vec::new();
            write_length_prefixed(&mut big, b"0123456789").await?;
            let mut cursor = futures::io::Cursor::new(big);
            let err = read_length_prefixed(&mut cursor, 5).await.unwrap_err();
            assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
            Ok(())
        })
    }
}
