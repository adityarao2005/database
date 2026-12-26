//! Conversion between engine-owned data and database.v1 messages.

use std::sync::Arc;

use database_protocol::v1::{self, SqlTypeKind::*, value::Kind};
use engine::helpers::{
    Column, DataType, ResultSet, Value,
    errors::{ExecutionError, RowStreamError},
};

pub(crate) fn parameters(
    values: &[Value],
    limits: &v1::Limits,
) -> Result<Vec<v1::Value>, ExecutionError> {
    use ExecutionError::InvalidParameters;
    if values.len() > limits.max_parameters as usize {
        return Err(InvalidParameters("too many parameters".into()));
    }
    // Bound the total copied text before allocating. The session codec checks
    // the complete request, including SQL and Protobuf overhead.
    let mut remaining = limits.max_request_bytes.min(limits.max_message_bytes);
    for value in values {
        match value {
            Value::Float(n) if !n.is_finite() => {
                return Err(InvalidParameters("non-finite float".into()));
            }
            Value::String(text) => {
                let bytes = text.len() as u64;
                if bytes > limits.max_text_bytes.min(remaining) {
                    return Err(InvalidParameters(
                        "parameter text exceeds byte limit".into(),
                    ));
                }
                remaining -= bytes;
            }
            _ => {}
        }
    }
    values
        .iter()
        .map(|value| {
            let kind = match value {
                Value::Null => Kind::Null(v1::Empty {}),
                Value::Int(n) => Kind::Integer(*n),
                Value::Float(n) => Kind::Floating(*n),
                Value::String(text) => Kind::Text(text.clone()),
                Value::Boolean(b) => Kind::Boolean(*b),
                Value::Date(date) => Kind::Date((*date).into()),
                Value::Time(time) => Kind::Time((*time).into()),
                _ => return Err(InvalidParameters("unsupported parameter type".into())),
            };
            Ok(v1::Value { kind: Some(kind) })
        })
        .collect()
}

pub(crate) fn columns(columns: &[v1::Column]) -> Result<Arc<[Column]>, ExecutionError> {
    let invalid = || ExecutionError::ConnectionLost("invalid result column type".into());
    columns
        .iter()
        .map(|column| {
            let ty = column.r#type.ok_or_else(invalid)?;
            let length = usize::try_from(ty.length).map_err(|_| invalid())?;
            let data_type = match (ty.kind(), length) {
                (SqlTypeNull, 0) => DataType::Null,
                (SqlTypeInt, 0) => DataType::Int,
                (SqlTypeFloat, 0) => DataType::Float,
                (SqlTypeBoolean, 0) => DataType::Boolean,
                (SqlTypeDate, 0) => DataType::Date,
                (SqlTypeTime, 0) => DataType::Time,
                (SqlTypeChar, 1..) => DataType::Char { length },
                (SqlTypeVarchar, _) => DataType::Varchar { max_length: length },
                _ => return Err(invalid()),
            };
            Ok(Column {
                name: column.name.clone(),
                data_type,
            })
        })
        .collect()
}

pub(crate) fn row(row: v1::Row, columns: &[Column]) -> Result<Vec<Value>, RowStreamError> {
    if row.values.len() != columns.len() {
        return Err(RowStreamError::InvalidRowWidth {
            expected: columns.len(),
            actual: row.values.len(),
        });
    }
    row.values
        .into_iter()
        .zip(columns)
        .map(|(value, column)| {
            let invalid = || {
                RowStreamError::Execution(ExecutionError::Backend(
                    "result value does not match its column type".into(),
                ))
            };
            match (value.kind.ok_or_else(invalid)?, &column.data_type) {
                (Kind::Null(_), _) => Ok(Value::Null),
                (Kind::Integer(n), DataType::Int) => Ok(Value::Int(n)),
                (Kind::Floating(n), DataType::Float) if n.is_finite() => Ok(Value::Float(n)),
                (Kind::Boolean(b), DataType::Boolean) => Ok(Value::Boolean(b)),
                (Kind::Date(d), DataType::Date) => {
                    Ok(Value::Date(d.try_into().map_err(|_| invalid())?))
                }
                (Kind::Time(t), DataType::Time) => {
                    Ok(Value::Time(t.try_into().map_err(|_| invalid())?))
                }
                (
                    Kind::Text(text),
                    DataType::Char { length } | DataType::Varchar { max_length: length },
                ) if text.chars().count() <= *length => Ok(Value::String(text)),
                _ => Err(invalid()),
            }
        })
        .collect()
}

pub(crate) fn command(command: v1::Command) -> Result<ResultSet, ExecutionError> {
    match command.kind {
        Some(v1::command::Kind::Ddl(_)) => Ok(ResultSet::DDLSuccess),
        Some(v1::command::Kind::Dml(dml)) => Ok(ResultSet::DMLSuccess {
            affected_rows: dml.affected_rows,
        }),
        None => Err(ExecutionError::ConnectionLost(
            "missing command result".into(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{NaiveDate, NaiveTime, Timelike};
    use database_protocol::{Codec, DEFAULT_LIMITS};

    fn column(kind: v1::SqlTypeKind, length: u64) -> v1::Column {
        v1::Column {
            name: "duplicate".into(),
            r#type: Some(v1::SqlType {
                kind: kind.into(),
                length,
            }),
        }
    }

    #[test]
    fn typed_parameters_survive_wire_and_result_conversion() {
        let input = vec![
            Value::Null,
            Value::Int(i64::MIN),
            Value::Float(-0.0),
            Value::Boolean(false),
            Value::Date(NaiveDate::from_ymd_opt(0, 2, 29).unwrap()),
            Value::Time(NaiveTime::MIN.with_nanosecond(1_100_000_000).unwrap()),
            Value::String("λ".into()),
            Value::String(String::new()),
            Value::Null,
        ];
        let metadata = columns(&[
            column(SqlTypeNull, 0),
            column(SqlTypeInt, 0),
            column(SqlTypeFloat, 0),
            column(SqlTypeBoolean, 0),
            column(SqlTypeDate, 0),
            column(SqlTypeTime, 0),
            column(SqlTypeChar, 1),
            column(SqlTypeVarchar, 0),
            column(SqlTypeInt, 0),
        ])
        .unwrap();
        let codec = Codec::default();
        let wire = codec
            .encode(&v1::Row {
                values: parameters(&input, &DEFAULT_LIMITS).unwrap(),
            })
            .unwrap();
        let output = row(codec.decode(&wire).unwrap(), &metadata).unwrap();
        assert_eq!(output, input);
        assert!(matches!(output[2], Value::Float(f) if f.is_sign_negative()));
    }

    #[test]
    fn parameter_limits_count_individual_and_combined_text_bytes() {
        let limits = v1::Limits {
            max_parameters: 2,
            max_text_bytes: 3,
            max_request_bytes: 5,
            ..DEFAULT_LIMITS
        };
        for values in [
            vec![Value::Null; 3],
            vec![Value::String("λλ".into())],
            vec![Value::String("日".into()); 2],
            vec![Value::Float(f64::INFINITY)],
        ] {
            assert!(matches!(
                parameters(&values, &limits),
                Err(ExecutionError::InvalidParameters(_))
            ));
        }
    }

    #[test]
    fn result_validation_checks_width_type_and_character_length() {
        let metadata = columns(&[column(SqlTypeVarchar, 1)]).unwrap();
        assert!(matches!(
            row(v1::Row::default(), &metadata),
            Err(RowStreamError::InvalidRowWidth {
                expected: 1,
                actual: 0
            })
        ));
        for kind in [Kind::Integer(1), Kind::Text("λλ".into())] {
            let bad = v1::Row {
                values: vec![v1::Value { kind: Some(kind) }],
            };
            assert!(matches!(
                row(bad, &metadata),
                Err(RowStreamError::Execution(_))
            ));
        }
    }

    #[test]
    fn command_preserves_unknown_and_zero_affected_counts() {
        for count in [None, Some(0), Some(u64::MAX)] {
            let reply = v1::Command {
                kind: Some(v1::command::Kind::Dml(v1::Dml {
                    affected_rows: count,
                })),
            };
            assert!(
                matches!(command(reply), Ok(ResultSet::DMLSuccess { affected_rows }) if affected_rows == count)
            );
        }
    }
}
