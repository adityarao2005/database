use database_protocol::{
    MAX_DIAGNOSTIC_BYTES,
    v1::{self, Failure, FailureCode::*, SqlTypeKind::*, value::Kind},
};
use engine::helpers::{
    Column, DataType, Value,
    errors::{ExecutionError, TransactionError},
};

pub(super) fn failure(code: v1::FailureCode, message: impl Into<String>) -> Failure {
    let mut message = message.into();
    message.truncate(message.floor_char_boundary(MAX_DIAGNOSTIC_BYTES as usize));
    Failure {
        code: code.into(),
        message,
        knowledge: if code == FailureCompletionLost {
            v1::ExecutionKnowledge::Unknown
        } else {
            v1::ExecutionKnowledge::Finished
        }
        .into(),
    }
}

pub(super) fn execution(error: ExecutionError) -> Failure {
    match error {
        ExecutionError::InvalidQuery(m) => failure(FailureInvalidQuery, m),
        ExecutionError::UnsupportedFeature(m) => failure(FailureUnsupportedFeature, m),
        ExecutionError::InvalidParameters(m) => failure(FailureInvalidParameters, m),
        ExecutionError::ConstraintViolation(m) => failure(FailureConstraintViolation, m),
        ExecutionError::ResourceExhausted(m) => failure(FailureResourceExhausted, m),
        ExecutionError::ConnectionLost(_) => failure(FailureUnusableSession, "session lost"),
        _ => failure(FailureBackend, "database execution failed"),
    }
}

pub(super) fn transaction(error: TransactionError) -> Failure {
    match error {
        TransactionError::InvalidState(m) => failure(FailureInvalidTransactionState, m),
        TransactionError::Conflict(m) => failure(FailureConflict, m),
        TransactionError::CompletionLost => failure(FailureCompletionLost, "completion unknown"),
        TransactionError::ConnectionLost(_) => failure(FailureUnusableSession, "session lost"),
        _ => failure(FailureBackend, "transaction failed"),
    }
}

pub(super) fn parameters(parameters: Vec<v1::Value>) -> Result<Vec<Value>, Failure> {
    let invalid = || failure(FailureInvalidParameters, "invalid scalar parameter");
    parameters
        .into_iter()
        .map(|param| {
            Ok(match param.kind.ok_or_else(invalid)? {
                Kind::Integer(n) => Value::Int(n),
                Kind::Floating(n) => Value::Float(n),
                Kind::Text(text) => Value::String(text),
                Kind::Boolean(b) => Value::Boolean(b),
                Kind::Null(_) => Value::Null,
                Kind::Time(t) => Value::Time(t.try_into().map_err(|_| invalid())?),
                Kind::Date(d) => Value::Date(d.try_into().map_err(|_| invalid())?),
            })
        })
        .collect()
}

pub(super) fn column(column: &Column) -> v1::Column {
    let (kind, length) = match column.data_type {
        DataType::Int => (SqlTypeInt, 0),
        DataType::Float => (SqlTypeFloat, 0),
        DataType::Boolean => (SqlTypeBoolean, 0),
        DataType::Null => (SqlTypeNull, 0),
        DataType::Date => (SqlTypeDate, 0),
        DataType::Time => (SqlTypeTime, 0),
        DataType::Char { length } => (SqlTypeChar, length),
        DataType::Varchar { max_length } => (SqlTypeVarchar, max_length),
    };
    v1::Column {
        name: column.name.clone(),
        r#type: Some(v1::SqlType {
            kind: kind.into(),
            length: length as u64,
        }),
    }
}

pub(super) fn row(values: Vec<Value>) -> Result<v1::Row, Failure> {
    let values = values
        .into_iter()
        .map(|value| {
            let kind = match value {
                Value::Int(n) => Kind::Integer(n),
                Value::Float(n) => Kind::Floating(n),
                Value::String(text) => Kind::Text(text),
                Value::Boolean(b) => Kind::Boolean(b),
                Value::Null => Kind::Null(v1::Empty {}),
                Value::Date(date) => Kind::Date(date.into()),
                Value::Time(time) => Kind::Time(time.into()),
                _ => return Err(failure(FailureBackend, "unsupported result type")),
            };
            Ok(v1::Value { kind: Some(kind) })
        })
        .collect::<Result<_, _>>()?;
    Ok(v1::Row { values })
}
