use std::cmp::Ordering;

use engine::helpers::{DataType, Value, errors::ExecutionError};

use crate::query::{BinaryOperator as B, Expression, UnaryOperator as U};

use super::invalid;

pub(super) struct BoundExpression {
    pub data_type: Option<DataType>,
    kind: Kind,
}

enum Kind {
    Constant(Value),
    Column(usize),
    Unary(U, Box<BoundExpression>),
    Binary(Box<BoundExpression>, B, Box<BoundExpression>),
    IsNull(Box<BoundExpression>, bool),
}

fn numeric(t: &DataType) -> bool {
    matches!(t, DataType::Int | DataType::Float)
}
fn text(t: &DataType) -> bool {
    matches!(t, DataType::Char { .. } | DataType::Varchar { .. })
}

pub(super) fn compatible(left: &DataType, right: &DataType) -> bool {
    left == right || (numeric(left) && numeric(right)) || (text(left) && text(right))
}

pub(super) fn value_type(value: &Value) -> Result<Option<DataType>, ExecutionError> {
    Ok(Some(match value {
        Value::Null => return Ok(None),
        Value::Int(_) => DataType::Int,
        Value::Float(f) if f.is_finite() => DataType::Float,
        Value::String(s) => DataType::Varchar {
            max_length: s.chars().count(),
        },
        Value::Boolean(_) => DataType::Boolean,
        Value::Date(_) => DataType::Date,
        Value::Time(_) => DataType::Time,
        _ => return Err(invalid("unsupported or non-finite value")),
    }))
}

impl BoundExpression {
    pub fn bind(
        expr: &Expression,
        columns: &[(String, DataType)],
        parameters: &[Value],
    ) -> Result<Self, ExecutionError> {
        let (kind, data_type) = match expr {
            Expression::Literal(value) => (Kind::Constant(value.clone()), value_type(value)?),
            Expression::Parameter(index) => {
                let value = parameters
                    .get(*index)
                    .ok_or_else(|| ExecutionError::InvalidParameters("missing parameter".into()))?;
                (Kind::Constant(value.clone()), value_type(value)?)
            }
            Expression::Column { name, .. } => {
                let index = columns
                    .iter()
                    .position(|(n, _)| n == name)
                    .ok_or_else(|| invalid(format!("unknown column: {name}")))?;
                (Kind::Column(index), Some(columns[index].1.clone()))
            }
            Expression::IsNull { expr, negated } => (
                Kind::IsNull(Box::new(Self::bind(expr, columns, parameters)?), *negated),
                Some(DataType::Boolean),
            ),
            Expression::Unary { op, expr } => {
                let expr = Self::bind(expr, columns, parameters)?;
                let valid = expr.data_type.as_ref().is_none_or(|t| {
                    if *op == U::Not {
                        *t == DataType::Boolean
                    } else {
                        numeric(t)
                    }
                });
                if !valid {
                    return Err(invalid("invalid unary operand type"));
                }
                let data_type = if *op == U::Not {
                    Some(DataType::Boolean)
                } else {
                    expr.data_type.clone()
                };
                (Kind::Unary(*op, Box::new(expr)), data_type)
            }
            Expression::Binary { left, op, right } => {
                let left = Self::bind(left, columns, parameters)?;
                let right = Self::bind(right, columns, parameters)?;
                let types = [left.data_type.as_ref(), right.data_type.as_ref()];
                let data_type = match op {
                    B::And | B::Or => {
                        if types.into_iter().flatten().any(|t| *t != DataType::Boolean) {
                            return Err(invalid("AND and OR require Boolean operands"));
                        }
                        Some(DataType::Boolean)
                    }
                    B::Add | B::Subtract | B::Multiply | B::Divide | B::Modulo => {
                        if types.into_iter().flatten().any(|t| !numeric(t)) {
                            return Err(invalid("arithmetic requires numeric operands"));
                        }
                        if types.contains(&Some(&DataType::Float)) {
                            Some(DataType::Float)
                        } else {
                            Some(DataType::Int)
                        }
                    }
                    _ => {
                        if let (Some(l), Some(r)) = (types[0], types[1])
                            && !compatible(l, r)
                        {
                            return Err(invalid("incompatible comparison operands"));
                        }
                        Some(DataType::Boolean)
                    }
                };
                (
                    Kind::Binary(Box::new(left), *op, Box::new(right)),
                    data_type,
                )
            }
        };
        Ok(Self { kind, data_type })
    }

    pub fn require_boolean(&self) -> Result<(), ExecutionError> {
        if self
            .data_type
            .as_ref()
            .is_none_or(|t| *t == DataType::Boolean)
        {
            Ok(())
        } else {
            Err(invalid("WHERE requires a Boolean expression"))
        }
    }

    pub fn evaluate(&self, row: &[Value]) -> Result<Value, ExecutionError> {
        Ok(match &self.kind {
            Kind::Constant(v) => v.clone(),
            Kind::Column(i) => row
                .get(*i)
                .ok_or_else(|| {
                    ExecutionError::Backend("storage returned an invalid row width".into())
                })?
                .clone(),
            Kind::IsNull(expr, negated) => {
                Value::Boolean(matches!(expr.evaluate(row)?, Value::Null) != *negated)
            }
            Kind::Unary(op, expr) => match (op, expr.evaluate(row)?) {
                (_, Value::Null) => Value::Null,
                (U::Plus, v) => v,
                (U::Not, Value::Boolean(b)) => Value::Boolean(!b),
                (U::Minus, Value::Int(n)) => {
                    Value::Int(n.checked_neg().ok_or_else(|| invalid("integer overflow"))?)
                }
                (U::Minus, Value::Float(n)) => Value::Float(-n),
                _ => return Err(invalid("invalid unary operand")),
            },
            Kind::Binary(left, op, right) => {
                let left = left.evaluate(row)?;
                // Three-valued Boolean logic with short circuit evaluation.
                if *op == B::And && left == Value::Boolean(false) {
                    return Ok(Value::Boolean(false));
                }
                if *op == B::Or && left == Value::Boolean(true) {
                    return Ok(Value::Boolean(true));
                }
                let right = right.evaluate(row)?;
                if matches!(op, B::And | B::Or) {
                    match (op, left, right) {
                        (B::And, _, Value::Boolean(false)) => Value::Boolean(false),
                        (B::Or, _, Value::Boolean(true)) => Value::Boolean(true),
                        (_, Value::Null, _) | (_, _, Value::Null) => Value::Null,
                        (B::And, Value::Boolean(l), Value::Boolean(r)) => Value::Boolean(l && r),
                        (B::Or, Value::Boolean(l), Value::Boolean(r)) => Value::Boolean(l || r),
                        _ => return Err(invalid("invalid Boolean operand")),
                    }
                } else if matches!(left, Value::Null) || matches!(right, Value::Null) {
                    Value::Null
                } else if matches!(
                    op,
                    B::Add | B::Subtract | B::Multiply | B::Divide | B::Modulo
                ) {
                    arithmetic(&left, *op, &right)?
                } else {
                    let order = compare(&left, &right)?;
                    Value::Boolean(match op {
                        B::Equal => order.is_eq(),
                        B::NotEqual => !order.is_eq(),
                        B::Less => order.is_lt(),
                        B::LessOrEqual => !order.is_gt(),
                        B::Greater => order.is_gt(),
                        B::GreaterOrEqual => !order.is_lt(),
                        _ => return Err(invalid("unsupported comparison")),
                    })
                }
            }
        })
    }
}

fn arithmetic(left: &Value, op: B, right: &Value) -> Result<Value, ExecutionError> {
    if let (Value::Int(l), Value::Int(r)) = (left, right) {
        let value = match op {
            B::Add => l.checked_add(*r),
            B::Subtract => l.checked_sub(*r),
            B::Multiply => l.checked_mul(*r),
            B::Divide => l.checked_div(*r),
            B::Modulo => l.checked_rem(*r),
            _ => None,
        }
        .ok_or_else(|| invalid("integer overflow or division by zero"))?;
        return Ok(Value::Int(value));
    }
    let float = |v: &Value| match v {
        Value::Int(n) => Ok(*n as f64),
        Value::Float(f) => Ok(*f),
        _ => Err(invalid("numeric operand required")),
    };
    let (l, r) = (float(left)?, float(right)?);
    if r == 0.0 && matches!(op, B::Divide | B::Modulo) {
        return Err(invalid("division by zero"));
    }
    let result = match op {
        B::Add => l + r,
        B::Subtract => l - r,
        B::Multiply => l * r,
        B::Divide => l / r,
        B::Modulo => l % r,
        _ => return Err(invalid("invalid arithmetic operator")),
    };
    if !result.is_finite() {
        return Err(invalid("floating-point overflow"));
    }
    Ok(Value::Float(result))
}

/// Compare finite values without losing integer precision in mixed comparisons.
pub(super) fn compare(left: &Value, right: &Value) -> Result<Ordering, ExecutionError> {
    Ok(match (left, right) {
        (Value::Int(l), Value::Int(r)) => l.cmp(r),
        (Value::Float(l), Value::Float(r)) => l
            .partial_cmp(r)
            .ok_or_else(|| invalid("non-finite comparison"))?,
        (Value::Int(l), Value::Float(r)) => int_float(*l, *r),
        (Value::Float(l), Value::Int(r)) => int_float(*r, *l).reverse(),
        (Value::String(l), Value::String(r)) => l.cmp(r),
        (Value::Boolean(l), Value::Boolean(r)) => l.cmp(r),
        (Value::Date(l), Value::Date(r)) => l.cmp(r),
        (Value::Time(l), Value::Time(r)) => l.cmp(r),
        _ => return Err(invalid("incompatible comparison values")),
    })
}

fn int_float(integer: i64, float: f64) -> Ordering {
    if float >= 9_223_372_036_854_775_808.0 {
        return Ordering::Less;
    }
    if float < -9_223_372_036_854_775_808.0 {
        return Ordering::Greater;
    }
    integer.cmp(&(float as i64)).then_with(|| {
        0.0_f64
            .partial_cmp(&float.fract())
            .unwrap_or(Ordering::Equal)
    })
}

pub(super) fn assignment_type(
    actual: Option<&DataType>,
    target: &DataType,
) -> Result<(), ExecutionError> {
    if actual.is_none_or(|a| {
        a == target
            || (text(a) && text(target))
            || (*a == DataType::Int && *target == DataType::Float)
    }) {
        Ok(())
    } else {
        Err(invalid("assignment type does not match the target column"))
    }
}

pub(super) fn assign(
    value: Value,
    target: &DataType,
    nullable: bool,
) -> Result<Value, ExecutionError> {
    if matches!(value, Value::Null) && !nullable {
        return Err(ExecutionError::ConstraintViolation(
            "NULL in a NOT NULL column".into(),
        ));
    }
    assignment_type(value_type(&value)?.as_ref(), target)?;
    if let (Value::String(s), DataType::Char { length } | DataType::Varchar { max_length: length }) =
        (&value, target)
        && s.chars().count() > *length
    {
        return Err(ExecutionError::ConstraintViolation(
            "text exceeds column length".into(),
        ));
    }
    Ok(match (value, target) {
        (Value::Int(n), DataType::Float) => Value::Float(n as f64),
        (v, _) => v,
    })
}
