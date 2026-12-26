use database_protocol::{
    Codec, DEFAULT_LIMITS, HANDLE_BYTES, MAX_DIAGNOSTIC_BYTES, ProtocolError, WireMessage, v1::*,
};
use prost::Message;

fn rejects_both_ways<M: WireMessage>(limits: Limits, message: &M) {
    let codec = Codec::new(limits).unwrap();
    assert!(matches!(
        codec.encode(message),
        Err(ProtocolError::LimitExceeded { .. })
    ));
    assert!(matches!(
        codec.decode::<M>(&message.encode_to_vec()),
        Err(ProtocolError::LimitExceeded { .. })
    ));
}

#[test]
fn original_request_bytes_count_before_unknown_fields_are_dropped() {
    let request = SessionRequest {
        session_id: vec![5; HANDLE_BYTES],
        sequence: 1,
        action: Some(session_request::Action::Begin(Empty {})),
    };
    let size = request.encoded_len() as u64;
    rejects_both_ways(
        Limits {
            max_request_bytes: size - 1,
            ..DEFAULT_LIMITS
        },
        &request,
    );
    let codec = Codec::new(Limits {
        max_request_bytes: size,
        ..DEFAULT_LIMITS
    })
    .unwrap();
    let mut bytes = codec.encode(&request).unwrap();
    assert_eq!(codec.decode::<SessionRequest>(&bytes).unwrap(), request);
    bytes.extend_from_slice(&[0xa0, 6, 1]);
    assert_eq!(SessionRequest::decode(&bytes[..]).unwrap(), request);
    assert!(matches!(
        codec.decode::<SessionRequest>(&bytes),
        Err(ProtocolError::LimitExceeded { .. })
    ));
}

#[test]
fn limits_count_utf8_bytes_parameters_and_diagnostics() {
    let query = Execute {
        sql: "λ".into(),
        parameters: vec![
            Value {
                kind: Some(value::Kind::Text("é".into()))
            };
            2
        ],
    };
    rejects_both_ways(
        Limits {
            max_sql_bytes: 1,
            ..DEFAULT_LIMITS
        },
        &query,
    );
    rejects_both_ways(
        Limits {
            max_text_bytes: 1,
            ..DEFAULT_LIMITS
        },
        &query,
    );
    rejects_both_ways(
        Limits {
            max_parameters: 1,
            ..DEFAULT_LIMITS
        },
        &query,
    );
    rejects_both_ways(
        DEFAULT_LIMITS,
        &Failure {
            code: FailureCode::FailureBackend.into(),
            knowledge: ExecutionKnowledge::Finished.into(),
            message: "x".repeat(MAX_DIAGNOSTIC_BYTES as usize + 1),
        },
    );
}

#[test]
fn row_and_page_caps_include_protobuf_overhead() {
    let row = Row {
        values: vec![Value {
            kind: Some(value::Kind::Integer(42)),
        }],
    };
    let reply = FetchRowsReply {
        sequence: 123,
        outcome: Some(fetch_rows_reply::Outcome::Page(RowPage {
            rows: vec![row.clone(); 2],
            eof: true,
        })),
    };
    let limits = Limits {
        max_encoded_page_bytes: reply.encoded_len() as u64,
        max_encoded_row_bytes: row.encoded_len() as u64,
        ..DEFAULT_LIMITS
    };
    let codec = Codec::new(limits).unwrap();
    let bytes = codec.encode(&reply).unwrap();
    assert_eq!(codec.decode::<FetchRowsReply>(&bytes).unwrap(), reply);
    rejects_both_ways(
        Limits {
            max_encoded_page_bytes: limits.max_encoded_page_bytes - 1,
            ..limits
        },
        &reply,
    );
    rejects_both_ways(
        Limits {
            max_encoded_row_bytes: limits.max_encoded_row_bytes - 1,
            ..limits
        },
        &reply,
    );
    rejects_both_ways(
        Limits {
            max_page_rows: 1,
            ..limits
        },
        &reply,
    );

    // A nested row with an extra varint is six bytes on the wire, four after decoding.
    let padded = [0x12, 8, 10, 6, 10, 2, 16, 84, 16, 1];
    assert!(matches!(
        codec.decode::<FetchRowsReply>(&padded),
        Err(ProtocolError::LimitExceeded {
            actual: 6,
            limit: 4,
            ..
        })
    ));
}

#[test]
fn excessive_repeated_fields_fail_before_decoding_their_contents() {
    let codec = Codec::new(Limits {
        max_parameters: 1,
        ..DEFAULT_LIMITS
    })
    .unwrap();
    // Two Execute fragments, each containing one parameter. The last value is
    // malformed. Detect the combined count before decoding either value.
    let split = [0x52, 2, 0x12, 0, 0x52, 3, 0x12, 1, 0xff];
    assert!(matches!(
        codec.decode::<SessionRequest>(&split),
        Err(ProtocolError::LimitExceeded {
            actual: 2,
            limit: 1,
            ..
        })
    ));
    assert!(
        codec
            .decode::<SessionRequest>(&[0x52, 0xff, 0xff, 0xff, 0xff, 7])
            .is_err()
    );
}

#[test]
fn feature_count_combines_packed_and_unpacked_fields() {
    let codec = Codec::default();
    let mut bytes = vec![8, 1, 24, 1, 26, 2, 2, 3];
    let request = codec.decode::<OpenSessionRequest>(&bytes).unwrap();
    assert_eq!(request.required_features, [1, 2, 3]);
    bytes.extend([24, 1]);
    assert!(matches!(
        codec.decode::<OpenSessionRequest>(&bytes),
        Err(ProtocolError::LimitExceeded { actual: 4, .. })
    ));
}

#[test]
fn peer_cannot_disable_or_raise_local_ceilings() {
    for limits in [
        Limits {
            max_message_bytes: 0,
            ..DEFAULT_LIMITS
        },
        Limits {
            max_columns: u32::MAX,
            ..DEFAULT_LIMITS
        },
        Limits {
            session_idle_ms: 0,
            ..DEFAULT_LIMITS
        },
    ] {
        assert!(Codec::new(limits).is_err());
    }
    rejects_both_ways(
        Limits {
            max_message_bytes: 1,
            ..DEFAULT_LIMITS
        },
        &ResultRequest {
            result_id: vec![1; HANDLE_BYTES],
        },
    );
}
