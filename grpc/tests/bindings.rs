use std::convert::Infallible;

use bytes::Bytes;
use database_grpc::{client, database_server::Database, server};
use database_protocol::{
    Codec, DEFAULT_LIMITS, HANDLE_BYTES, PROTOCOL_MAJOR, PROTOCOL_MINOR, v1::*,
};
use http_body::Frame;
use http_body_util::{BodyExt, StreamBody};
use tonic::{
    Code, Request, Response, Status,
    codegen::{Service, http},
};

struct TestService;

#[tonic::async_trait]
impl Database for TestService {
    async fn open_session(
        &self,
        request: Request<OpenSessionRequest>,
    ) -> Result<Response<OpenSessionReply>, Status> {
        let offer = request.into_inner();
        Ok(Response::new(OpenSessionReply {
            outcome: Some(open_session_reply::Outcome::Opened(SessionOpened {
                session_id: vec![7; HANDLE_BYTES],
                protocol_major: PROTOCOL_MAJOR,
                protocol_minor: PROTOCOL_MINOR,
                features: offer.required_features,
                limits: Some(DEFAULT_LIMITS),
            })),
        }))
    }

    async fn cancel_session(
        &self,
        request: Request<CancelSessionRequest>,
    ) -> Result<Response<Empty>, Status> {
        assert_eq!(request.into_inner().session_id, vec![7; HANDLE_BYTES]);
        Ok(Response::new(Empty {}))
    }

    async fn fetch_rows(
        &self,
        request: Request<FetchRowsRequest>,
    ) -> Result<Response<FetchRowsReply>, Status> {
        // Deliberately violate the contract with a nonterminal empty page.
        Ok(Response::new(FetchRowsReply {
            sequence: request.into_inner().sequence,
            outcome: Some(fetch_rows_reply::Outcome::Page(RowPage::default())),
        }))
    }

    async fn apply(&self, _: Request<SessionRequest>) -> Result<Response<SessionReply>, Status> {
        panic!("invalid command reached the service")
    }

    async fn release_result(&self, _: Request<ResultRequest>) -> Result<Response<Empty>, Status> {
        unreachable!()
    }

    async fn renew(&self, _: Request<RenewRequest>) -> Result<Response<RenewReply>, Status> {
        unreachable!()
    }
}

#[tokio::test]
async fn handshake_and_zero_byte_acknowledgement_cross_the_grpc_boundary() {
    let mut client = client(server(TestService));
    let offer = OpenSessionRequest {
        protocol_major: PROTOCOL_MAJOR,
        protocol_minor: PROTOCOL_MINOR,
        required_features: vec![Feature::TypedParameters as i32],
    };
    let reply = client
        .open_session(offer.clone())
        .await
        .unwrap()
        .into_inner();
    let Some(open_session_reply::Outcome::Opened(session)) = reply.outcome else {
        panic!("expected a session")
    };
    Codec::default().negotiated(&offer, &session).unwrap();
    let ack = client
        .cancel_session(CancelSessionRequest {
            session_id: session.session_id,
            only_if_inflight_sequence: None,
        })
        .await
        .unwrap();
    assert_eq!(ack.into_inner(), Empty {});
}

#[tokio::test]
async fn decoder_rejects_invalid_commands_before_dispatch() {
    let mut server = server(TestService);
    // Bypass the client's encoder. Send an absent command, a truncated bytes
    // field and an excessive frame length with no payload.
    for (frame, code) in [
        ("\0\0\0\0\0", Code::InvalidArgument),
        ("\0\0\0\0\x01\x0a", Code::InvalidArgument),
        ("\0\x01\0\0\0", Code::OutOfRange),
    ] {
        let request = http::Request::post("/database.v1.Database/Apply")
            .header("content-type", "application/grpc")
            .body(frame.to_owned())
            .unwrap();
        let response = server.call(request).await.unwrap();
        let error = Status::from_header_map(response.headers()).unwrap();
        assert_eq!(error.code(), code);
    }
}

async fn fragmented_open(parts: &[&[u8]]) -> http::Response<tonic::body::Body> {
    let frames: Vec<_> = parts
        .iter()
        .map(|part| Ok::<_, Infallible>(Frame::data(Bytes::copy_from_slice(part))))
        .collect();
    let request = http::Request::post("/database.v1.Database/OpenSession")
        .header("content-type", "application/grpc")
        .body(StreamBody::new(futures_util::stream::iter(frames)))
        .unwrap();
    server(TestService).call(request).await.unwrap()
}

#[tokio::test]
async fn fragmented_handshake_requires_a_complete_header_and_payload() {
    // The third fragment straddles the five-byte gRPC header and payload.
    // Offer major 1 and a packed list with the typed-parameters feature.
    let parts: &[&[u8]] = &[&[0, 0], &[0, 0], &[5, 8], &[1, 26, 1], &[1]];
    let reply = fragmented_open(parts).await;
    let frame = reply.into_body().collect().await.unwrap().to_bytes();
    let decoded = Codec::default()
        .decode::<OpenSessionReply>(&frame[5..])
        .unwrap();
    let Some(open_session_reply::Outcome::Opened(opened)) = decoded.outcome else {
        panic!("expected a successful handshake")
    };
    assert_eq!(opened.features, [Feature::TypedParameters as i32]);

    for truncated in [&parts[..2], &parts[..4]] {
        let reply = fragmented_open(truncated).await;
        assert_eq!(
            Status::from_header_map(reply.headers()).unwrap().code(),
            Code::Internal
        );
    }
}

#[tokio::test]
async fn fragmented_handshake_rejects_an_incompatible_major_and_oversized_payload() {
    let reply = fragmented_open(&[&[0, 0], &[0, 0, 2, 8], &[2]]).await;
    assert_eq!(
        Status::from_header_map(reply.headers()).unwrap().code(),
        Code::FailedPrecondition
    );

    // A valid unknown field puts this request over the SQL protocol limit
    // while remaining inside Tonic's transport limit.
    let padding = DEFAULT_LIMITS.max_request_bytes as usize;
    let mut prefix = vec![8, 1, 0x7a];
    prost::encode_length_delimiter(padding, &mut prefix).unwrap();
    let len = ((prefix.len() + padding) as u32).to_be_bytes();
    let reply = fragmented_open(&[&[0], &len, &prefix, &vec![0; padding]]).await;
    assert_eq!(
        Status::from_header_map(reply.headers()).unwrap().code(),
        Code::ResourceExhausted
    );
}

#[tokio::test]
async fn invalid_page_is_reported_as_an_rpc_error() {
    let mut client = client(server(TestService));
    let error = client
        .fetch_rows(FetchRowsRequest {
            result_id: vec![8; HANDLE_BYTES],
            sequence: 0,
        })
        .await
        .unwrap_err();
    // Tonic maps failures while encoding a server response to INTERNAL.
    assert_eq!(error.code(), Code::Internal);
}
