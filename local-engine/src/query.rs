//! SQL preparation. Upstream syntax trees stay private to this module.
//!
//! Preparation does not execute SQL or change transaction state. Callers must
//! apply the connection's statement-failure policy when preparation fails.

use engine::helpers::{DataType, Value, errors::ExecutionError};
use sqlparser::{ast as sql, dialect::GenericDialect, parser::Parser, tokenizer::Tokenizer};
use std::collections::HashSet;

mod binding;
mod decode;
pub use binding::prepare_query_with_catalog;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryType {
    DQL,
    DDL,
    DML,
}

/// Unquoted names fold to lowercase; double-quoted names preserve case.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Relation {
    pub name: String,
    pub alias: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Expression {
    Literal(Value),
    Column {
        relation: Option<String>,
        name: String,
    },
    /// Zero-based position in the caller's parameter slice.
    Parameter(usize),
    Unary {
        op: UnaryOperator,
        expr: Box<Expression>,
    },
    Binary {
        left: Box<Expression>,
        op: BinaryOperator,
        right: Box<Expression>,
    },
    IsNull {
        expr: Box<Expression>,
        negated: bool,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnaryOperator {
    Plus,
    Minus,
    Not,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinaryOperator {
    Add,
    Subtract,
    Multiply,
    Divide,
    Modulo,
    Equal,
    NotEqual,
    Less,
    LessOrEqual,
    Greater,
    GreaterOrEqual,
    And,
    Or,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Projection {
    Wildcard(Option<String>),
    Expression {
        expr: Expression,
        alias: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub struct Ordering {
    pub expr: Expression,
    pub ascending: bool,
    pub nulls_first: Option<bool>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Select {
    pub relation: Option<Relation>,
    pub projection: Vec<Projection>,
    pub selection: Option<Expression>,
    pub order_by: Vec<Ordering>,
    pub limit: Option<Expression>,
    pub offset: Option<Expression>,
}

/// Name-based prepared operations. Execution resolves stable IDs, binds and
/// checks expressions, assembles complete rows, and validates DDL dependencies.
pub enum Statement {
    Select(Select),
    Insert {
        table: String,
        columns: Vec<String>,
        rows: Vec<Vec<Expression>>,
    },
    Update {
        relation: Relation,
        assignments: Vec<(String, Expression)>,
        selection: Option<Expression>,
    },
    Delete {
        relation: Relation,
        selection: Option<Expression>,
    },
    CreateTable {
        constraints: Vec<KeyConstraint>,
        definition: crate::storage::schema::CreateTable,
        if_not_exists: bool,
    },
    CreateIndex {
        name: String,
        table: String,
        columns: Vec<String>,
        unique: bool,
        if_not_exists: bool,
    },
    Drop {
        kind: ObjectKind,
        name: String,
        if_exists: bool,
    },
    RenameTable {
        table: String,
        name: String,
    },
    RenameColumn {
        table: String,
        column: String,
        name: String,
    },
}

/// A SQL key definition; stable column IDs are resolved during execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyConstraint {
    pub name: String,
    pub columns: Vec<String>,
    pub primary: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObjectKind {
    Table,
    Index,
    View,
}

pub struct PreparedQuery {
    pub statement: Statement,
    pub parameter_count: usize,
}

impl PreparedQuery {
    pub fn query_type(&self) -> QueryType {
        match self.statement {
            Statement::Select(_) => QueryType::DQL,
            Statement::Insert { .. } | Statement::Update { .. } | Statement::Delete { .. } => {
                QueryType::DML
            }
            _ => QueryType::DDL,
        }
    }

    /// Validate arity without interpolating values into SQL. Parameter types
    /// must also be checked by the executor against their expression context.
    pub fn validate_parameters(&self, values: &[Value]) -> Result<(), ExecutionError> {
        if values.len() != self.parameter_count {
            return Err(ExecutionError::InvalidParameters(format!(
                "expected {} parameters, received {}",
                self.parameter_count,
                values.len()
            )));
        }
        if values
            .iter()
            .any(|v| matches!(v, Value::Float(f) if !f.is_finite()))
        {
            return Err(ExecutionError::InvalidParameters(
                "non-finite floats are unsupported".into(),
            ));
        }
        if let Statement::Select(select) = &self.statement {
            for expr in [select.limit.as_ref(), select.offset.as_ref()]
                .into_iter()
                .flatten()
            {
                if let Expression::Parameter(index) = expr
                    && !matches!(values.get(*index), Some(Value::Int(n)) if *n >= 0)
                {
                    return Err(ExecutionError::InvalidParameters(
                        "LIMIT and OFFSET parameters must be nonnegative integers".into(),
                    ));
                }
            }
        }
        Ok(())
    }
}

/// Parse exactly one statement and lower the supported subset into engine types.
pub fn prepare_query(query: &str) -> Result<PreparedQuery, ExecutionError> {
    let tokens = Tokenizer::new(&GenericDialect, query)
        .tokenize_with_location()
        .map_err(|e| invalid(e.to_string()))?;
    let mut decoder = decode::Decoder::new(&tokens);
    let mut statements = Parser::new(&GenericDialect)
        .with_tokens_with_locations(tokens)
        .parse_statements()
        .map_err(|e| invalid(e.to_string()))?;
    if statements.len() != 1 {
        return Err(invalid("expected exactly one SQL statement"));
    }
    let statement = decoder.statement(statements.remove(0))?;
    decoder.finish(statement)
}

/// Compatibility entry point for callers needing only classification.
pub fn decode_query(query: &str) -> Result<QueryType, String> {
    prepare_query(query)
        .map(|q| q.query_type())
        .map_err(|e| e.to_string())
}

fn invalid(message: impl Into<String>) -> ExecutionError {
    ExecutionError::InvalidQuery(message.into())
}
fn unsupported(message: impl Into<String>) -> ExecutionError {
    ExecutionError::UnsupportedFeature(message.into())
}
fn require(condition: bool, feature: &str) -> Result<(), ExecutionError> {
    if condition {
        Ok(())
    } else {
        Err(unsupported(feature))
    }
}
fn identifier(id: &sql::Ident) -> Result<String, ExecutionError> {
    match id.quote_style {
        None => Ok(id.value.to_lowercase()),
        Some('"') => Ok(id.value.clone()),
        _ => Err(unsupported("use double quotes for quoted identifiers")),
    }
}
fn name(name: &sql::ObjectName) -> Result<String, ExecutionError> {
    match name.0.as_slice() {
        [sql::ObjectNamePart::Identifier(id)] => identifier(id),
        _ => Err(unsupported(
            "qualified object names; only one catalog namespace is supported",
        )),
    }
}
fn distinct(names: &[String]) -> Result<(), ExecutionError> {
    let mut seen = HashSet::new();
    for name in names {
        if !seen.insert(name) {
            return Err(invalid(format!("duplicate column: {name}")));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
