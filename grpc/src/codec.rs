use std::marker::PhantomData;

use bytes::Buf;
use database_protocol::{Codec, ProtocolError, WireMessage};
use tonic::{
    Status,
    codec::{DecodeBuf, Decoder, EncodeBuf, Encoder},
};

// Tonic's generated unary methods construct their own default codec. Scope the
// negotiated decoder to the future polling a reply, so concurrent sessions on
// one channel can apply different limits before Prost discards unknown fields.
tokio::task_local! {
    static REPLY_CODEC: Codec;
}

pub(crate) async fn with_limits<F: Future>(codec: &Codec, call: F) -> F::Output {
    REPLY_CODEC.scope(codec.clone(), call).await
}

/// Both generated sides enforce at least the v1 ceilings before dispatch.
#[derive(Default)]
pub(crate) struct DatabaseCodec<T, U>(PhantomData<(T, U)>);

impl<T: WireMessage + 'static, U: WireMessage + 'static> tonic::codec::Codec
    for DatabaseCodec<T, U>
{
    type Encode = T;
    type Decode = U;
    type Encoder = Self;
    type Decoder = Self;

    fn encoder(&mut self) -> Self {
        Self::default()
    }

    fn decoder(&mut self) -> Self {
        Self::default()
    }
}

impl<T: WireMessage, U> Encoder for DatabaseCodec<T, U> {
    type Item = T;
    type Error = Status;

    fn encode(&mut self, item: T, dst: &mut EncodeBuf<'_>) -> Result<(), Status> {
        Codec::default().validate(&item).map_err(status)?;
        item.encode(dst)
            .map_err(|_| Status::internal("cannot encode database message"))
    }
}

impl<T, U: WireMessage> Decoder for DatabaseCodec<T, U> {
    type Item = U;
    type Error = Status;

    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<U>, Status> {
        // Tonic has isolated one payload, including the zero-byte Empty message.
        let payload = src.copy_to_bytes(src.remaining());
        REPLY_CODEC
            .try_with(|codec| codec.decode(&payload))
            .unwrap_or_else(|_| Codec::default().decode(&payload))
            .map(Some)
            .map_err(status)
    }
}

fn status(error: ProtocolError) -> Status {
    match error {
        ProtocolError::LimitExceeded { .. } => Status::resource_exhausted(error.to_string()),
        ProtocolError::UnsupportedVersion { .. } | ProtocolError::UnsupportedFeature(_) => {
            Status::failed_precondition(error.to_string())
        }
        _ => Status::invalid_argument(error.to_string()),
    }
}
