//! Fixed v1 Protobuf payloads, without the gRPC transport envelope.

use database_protocol::{Codec, v1::*};

#[test]
fn execute_keeps_sql_and_typed_parameters_separate() {
    let codec = Codec::default();
    let request = SessionRequest {
        session_id: vec![0xab; 32],
        sequence: 1,
        action: Some(session_request::Action::Execute(Execute {
            sql: "INSERT INTO t VALUES (?)".into(),
            parameters: vec![Value {
                kind: Some(value::Kind::Integer(-1)),
            }],
        })),
    };
    let mut wire = vec![0x0a, 32];
    wire.extend([0xab; 32]);
    wire.extend(b"\x10\x01\x52\x1e\x0a\x18INSERT INTO t VALUES (?)\x12\x02\x10\x01");
    assert_eq!(codec.encode(&request).unwrap(), wire);
    assert_eq!(codec.decode::<SessionRequest>(&wire).unwrap(), request);
}

#[test]
fn command_reply_preserves_absent_and_zero_affected_counts() {
    let codec = Codec::default();
    for (affected_rows, wire) in [
        (None, &[8, 1, 16, 1, 0x72, 2, 0x12, 0][..]),
        (Some(0), &[8, 1, 16, 1, 0x72, 4, 0x12, 2, 8, 0]),
    ] {
        let reply = SessionReply {
            sequence: 1,
            phase: SessionPhase::Idle.into(),
            transaction_generation: 0,
            outcome: Some(session_reply::Outcome::Command(Command {
                kind: Some(command::Kind::Dml(Dml { affected_rows })),
            })),
        };
        assert_eq!(codec.encode(&reply).unwrap(), wire);
        assert_eq!(codec.decode::<SessionReply>(wire).unwrap(), reply);
    }
}

#[test]
fn empty_result_still_has_an_explicit_terminal_page() {
    let codec = Codec::default();
    let reply = FetchRowsReply {
        sequence: 0,
        outcome: Some(fetch_rows_reply::Outcome::Page(RowPage {
            rows: Vec::new(),
            eof: true,
        })),
    };
    let wire = [0x12, 2, 0x10, 1];
    assert_eq!(codec.encode(&reply).unwrap(), wire);
    assert_eq!(codec.decode::<FetchRowsReply>(&wire).unwrap(), reply);
}

fn check_value(kind: value::Kind, wire: &[u8]) {
    let codec = Codec::default();
    let decoded = codec.decode::<Value>(wire).unwrap();
    assert_eq!(decoded.kind, Some(kind));
    // Re-encoding also checks the sign bit, since -0.0 == 0.0.
    assert_eq!(codec.encode(&decoded).unwrap(), wire);
}

#[test]
fn scalar_tags_preserve_defaults_and_signed_extremes() {
    use value::Kind::*;
    check_value(Null(Empty {}), &[0x0a, 0]);
    check_value(
        Integer(i64::MIN),
        b"\x10\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01",
    );
    check_value(
        Integer(i64::MAX),
        b"\x10\xfe\xff\xff\xff\xff\xff\xff\xff\xff\x01",
    );
    check_value(Floating(-0.0), &[0x19, 0, 0, 0, 0, 0, 0, 0, 0x80]);
    check_value(Text("λ".into()), &[0x22, 2, 0xce, 0xbb]);
    check_value(Boolean(false), &[0x28, 0]);
}

#[test]
fn calendar_boundaries_and_unusual_leap_position_survive() {
    check_value(
        value::Kind::Date(Date {
            year: -262143,
            month: 1,
            day: 1,
        }),
        &[0x32, 8, 8, 0xfd, 0xff, 0x1f, 16, 1, 24, 1],
    );
    check_value(
        value::Kind::Date(Date {
            year: 262142,
            month: 12,
            day: 31,
        }),
        &[0x32, 8, 8, 0xfc, 0xff, 0x1f, 16, 12, 24, 31],
    );
    check_value(
        value::Kind::Time(Time {
            seconds_from_midnight: 1,
            nanoseconds: 1_999_999_999,
        }),
        &[0x3a, 8, 8, 1, 16, 0xff, 0xa7, 0xd6, 0xb9, 7],
    );
}

#[test]
fn unknown_additive_fields_are_ignored_but_cannot_supply_a_missing_value() {
    let codec = Codec::default();
    // Field 100 is unknown to v1.
    let decoded = codec.decode::<Value>(&[0x10, 2, 0xa0, 6, 7]).unwrap();
    assert_eq!(decoded.kind, Some(value::Kind::Integer(1)));
    assert!(codec.decode::<Value>(&[0xa0, 6, 7]).is_err());
}

#[test]
fn malformed_protobuf_fails_even_after_a_valid_field() {
    let codec = Codec::default();
    for wire in [
        &[0x22, 1, 0xff][..], // invalid UTF-8
        &[0x22, 2, b'a'],     // truncated text
        &[0x10, 0x80],        // truncated integer
        &[0x19, 1, 2],        // truncated double
        &[0x10, 2, 0],        // field number zero
        &[0x10, 2, 0x0f],     // unknown wire type
    ] {
        assert!(codec.decode::<Value>(wire).is_err(), "{wire:02x?}");
    }
}
