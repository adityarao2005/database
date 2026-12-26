use chrono::{NaiveDate, NaiveTime, Timelike};
use database_protocol::{Codec, DEFAULT_LIMITS, HANDLE_BYTES, ProtocolError, v1::*};
use fetch_rows_reply::Outcome::Page;
use prost::Message;
use value::Kind;

fn value(kind: Kind) -> Value {
    Value { kind: Some(kind) }
}

fn result() -> RowsOpened {
    let column = Column {
        name: "alias".into(),
        r#type: Some(SqlType {
            kind: SqlTypeKind::SqlTypeVarchar.into(),
            length: 0,
        }),
    };
    RowsOpened {
        result_id: vec![7; HANDLE_BYTES],
        columns: vec![column.clone(), column],
        origin_transaction_generation: 4,
    }
}

fn fetch(rows: Vec<Row>, eof: bool) -> FetchRowsReply {
    FetchRowsReply {
        sequence: 0,
        outcome: Some(Page(RowPage { rows, eof })),
    }
}

#[test]
fn duplicate_names_and_inferred_empty_string_types_survive_even_without_rows() {
    let codec = Codec::default();
    let mut reply = SessionReply {
        sequence: 6,
        phase: SessionPhase::Active.into(),
        transaction_generation: 4,
        outcome: Some(session_reply::Outcome::Rows(result())),
    };
    let bytes = codec.encode(&reply).unwrap();
    assert_eq!(codec.decode::<SessionReply>(&bytes).unwrap(), reply);
    reply.transaction_generation += 1;
    assert!(codec.encode(&reply).is_err());

    let mut request = FetchRowsRequest {
        result_id: result().result_id,
        sequence: 0,
    };
    let wire = codec.encode(&request).unwrap();
    assert_eq!(codec.decode::<FetchRowsRequest>(&wire).unwrap(), request);
    let eof = fetch(vec![], true);
    eof.check_request(&request, &result()).unwrap();
    request.sequence += 1;
    assert!(eof.check_request(&request, &result()).is_err());
    assert!(codec.decode::<FetchRowsReply>(&[0x12, 0]).is_err());
    assert!(codec.decode::<FetchRowsReply>(&[]).is_err());
}

#[test]
fn verify_both_page_consistency_and_width_against_original_metadata() {
    let codec = Codec::default();
    let request = FetchRowsRequest {
        result_id: result().result_id,
        sequence: 0,
    };
    let short = Row {
        values: vec![value(Kind::Null(Empty {}))],
    };
    let full = Row {
        values: vec![
            value(Kind::Text(String::new())),
            value(Kind::Null(Empty {})),
        ],
    };
    let page = fetch(vec![full.clone()], true);
    let wire = codec.encode(&page).unwrap();
    let decoded = codec.decode::<FetchRowsReply>(&wire).unwrap();
    assert_eq!(decoded, page);
    decoded.check_request(&request, &result()).unwrap();
    assert!(matches!(
        fetch(vec![short.clone(), short.clone()], false).check_request(&request, &result()),
        Err(ProtocolError::RowWidth {
            expected: 2,
            actual: 1
        })
    ));
    let mixed = fetch(vec![short, full], false);
    assert!(matches!(
        codec.decode::<FetchRowsReply>(&mixed.encode_to_vec()),
        Err(ProtocolError::RowWidth { .. })
    ));
}

#[test]
fn missing_unknown_and_inconsistent_column_types_are_rejected() {
    let codec = Codec::default();
    for (kind, length) in [
        (0, 0),
        (99, 0),
        (SqlTypeKind::SqlTypeInt.into(), 1),
        (SqlTypeKind::SqlTypeChar.into(), 0),
    ] {
        let column = Column {
            name: "a".into(),
            r#type: Some(SqlType { kind, length }),
        };
        assert!(codec.decode::<Column>(&column.encode_to_vec()).is_err());
    }
    assert!(codec.decode::<Column>(&[]).is_err());
    let codec = Codec::new(Limits {
        max_columns: 1,
        ..DEFAULT_LIMITS
    })
    .unwrap();
    assert!(codec.encode(&result()).is_err());
    assert!(
        codec
            .decode::<RowsOpened>(&result().encode_to_vec())
            .is_err()
    );
}

#[test]
fn invalid_values_are_refused_in_both_parameters_and_rows() {
    let codec = Codec::default();
    let invalid = [
        Value::default(),
        value(Kind::Floating(f64::NAN)),
        value(Kind::Floating(f64::INFINITY)),
        value(Kind::Floating(f64::NEG_INFINITY)),
        value(Kind::Date(Date {
            year: 1900,
            month: 2,
            day: 29,
        })),
        value(Kind::Date(Date {
            year: -262144,
            month: 12,
            day: 31,
        })),
        value(Kind::Date(Date {
            year: 262143,
            month: 1,
            day: 1,
        })),
        value(Kind::Time(Time {
            seconds_from_midnight: 86_400,
            nanoseconds: 0,
        })),
        value(Kind::Time(Time {
            seconds_from_midnight: 59,
            nanoseconds: 2_000_000_000,
        })),
    ];
    for v in invalid {
        let query = Execute {
            sql: "SELECT ? FROM t".into(),
            parameters: vec![v.clone()],
        };
        assert!(codec.encode(&query).is_err());
        let bad_page = fetch(vec![Row { values: vec![v] }], true);
        assert!(
            codec
                .decode::<FetchRowsReply>(&bad_page.encode_to_vec())
                .is_err()
        );
    }
}

#[test]
fn chrono_conversion_preserves_year_zero_and_raw_leap_positions() {
    let date = NaiveDate::from_ymd_opt(0, 2, 29).unwrap();
    let time = NaiveTime::from_hms_opt(23, 56, 4)
        .unwrap()
        .with_nanosecond(1_765_432_100)
        .unwrap();
    let codec = Codec::default();
    let date_wire = codec.encode(&Date::from(date)).unwrap();
    let time_wire = codec.encode(&Time::from(time)).unwrap();
    assert_eq!(
        NaiveDate::try_from(codec.decode::<Date>(&date_wire).unwrap()).unwrap(),
        date
    );
    assert_eq!(
        NaiveTime::try_from(codec.decode::<Time>(&time_wire).unwrap()).unwrap(),
        time
    );
}
