// SPDX-License-Identifier: AGPL-3.0-only

pub mod handlers;
pub mod models;

use futures::{io, AsyncRead, AsyncWrite};
use libp2p::request_response::Codec;
use serde::{Deserialize, Serialize};

use self::models::PaymentInfo;
use crate::utils;
use crate::utils::{read_length_prefixed, read_varint};

#[derive(Debug, Clone)]
pub struct PaymentInfoProtocol();
#[derive(Clone)]
pub struct PaymentInfoCodec();
#[derive(Debug)]
pub struct PaymentInfoRequest {}
#[derive(Serialize, Deserialize, Debug)]
pub struct PaymentInfoResponse {
    pub payment_info: PaymentInfo,
}

pub type PaymentInfoResponseResult = Result<PaymentInfoResponse, String>;

impl AsRef<str> for PaymentInfoProtocol {
    fn as_ref(&self) -> &str {
        "/payment-info/1"
    }
}

const MAX_SIZE: usize = 1_000_000;

impl Codec for PaymentInfoCodec {
    type Protocol = PaymentInfoProtocol;
    type Request = PaymentInfoRequest;
    type Response = PaymentInfoResponseResult;

    async fn read_request<T>(
        &mut self,
        _: &PaymentInfoProtocol,
        io: &mut T,
    ) -> io::Result<Self::Request>
    where
        T: AsyncRead + Unpin + Send,
    {
        let result = read_varint(io).await?;
        if result == 1 {
            Ok(PaymentInfoRequest {})
        } else {
            Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("Received wrong code {result}"),
            ))
        }
    }

    async fn read_response<T>(
        &mut self,
        _: &PaymentInfoProtocol,
        io: &mut T,
    ) -> io::Result<Self::Response>
    where
        T: AsyncRead + Unpin + Send,
    {
        let data = read_length_prefixed(io, MAX_SIZE).await?;
        match bincode::deserialize(&data) {
            Ok(r) => Ok(r),
            Err(e) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::Other,
                    format!("Error deserializing response {e:?}"),
                ))
            }
        }
    }

    async fn write_request<T>(
        &mut self,
        _: &PaymentInfoProtocol,
        io: &mut T,
        _: PaymentInfoRequest,
    ) -> io::Result<()>
    where
        T: AsyncWrite + Unpin + Send,
    {
        utils::write_varint(io, 1usize).await?;
        Ok(())
    }

    async fn write_response<T>(
        &mut self,
        _: &PaymentInfoProtocol,
        io: &mut T,
        r: PaymentInfoResponseResult,
    ) -> io::Result<()>
    where
        T: AsyncWrite + Unpin + Send,
    {
        match bincode::serialize(&r) {
            Ok(r) => {
                utils::write_limited_length_prefixed(io, r, MAX_SIZE).await?;
                Ok(())
            }
            Err(e) => Err(std::io::Error::new(
                std::io::ErrorKind::Other,
                format!("Error serializing response {e:?}"),
            )),
        }
    }
}
