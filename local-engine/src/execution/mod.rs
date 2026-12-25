//! Materialized, single-relation execution over a storage transaction.

mod expression;

use std::{cmp::Ordering, future::poll_fn};

use engine::helpers::{DataType, ResultSet, Value, errors::ExecutionError};
use futures_channel::mpsc;

use crate::{
    catalog::{RelationDefinition, resolve_relation},
    query::{Expression, ObjectKind, Projection, Select, Statement, prepare_query_with_catalog},
    storage::{
        StorageError, StorageManager,
        catalog::{CatalogObjectId, CatalogRead, RelationId},
        rows::{Row, RowRead, RowWrite},
        schema::{SchemaWrite, TableAlteration, TableDefinition},
    },
};
use expression::{BoundExpression, assign, assignment_type, compare};

pub(crate) enum Output {
    Rows(Vec<Vec<Value>>),
    Ddl,
    Dml(u64),
}

impl Output {
    pub fn into_result(self) -> Result<ResultSet, ExecutionError> {
        Ok(match self {
            Self::Ddl => ResultSet::DDLSuccess,
            Self::Dml(count) => ResultSet::DMLSuccess {
                affected_rows: Some(count),
            },
            Self::Rows(rows) => {
                // All evaluation and storage work finishes before returning. No
                // task, live cursor, or transaction is retained by the receiver.
                let (mut sender, receiver) = mpsc::channel(rows.len());
                for row in rows {
                    sender
                        .try_send(Ok(row))
                        .map_err(|e| ExecutionError::Backend(e.to_string()))?;
                }
                drop(sender);
                ResultSet::Rows(receiver)
            }
        })
    }
}

pub(crate) fn invalid(message: impl Into<String>) -> ExecutionError {
    ExecutionError::InvalidQuery(message.into())
}
fn unsupported(message: impl Into<String>) -> ExecutionError {
    ExecutionError::UnsupportedFeature(message.into())
}
fn storage_error(error: StorageError) -> ExecutionError {
    match error {
        StorageError::UnsupportedOperation(m) => unsupported(m),
        StorageError::ConstraintViolation(m) => ExecutionError::ConstraintViolation(m),
        StorageError::NotFound(m)
        | StorageError::AlreadyExists(m)
        | StorageError::InvalidInput(m)
        | StorageError::DependencyExists(m) => invalid(m),
        _ => ExecutionError::Backend(error.to_string()),
    }
}

async fn table<SM: StorageManager>(
    tx: &SM::Tx,
    name: &str,
) -> Result<TableDefinition<SM>, ExecutionError> {
    match resolve_relation::<SM>(tx, name)
        .await
        .map_err(storage_error)?
    {
        RelationDefinition::Table(t) => Ok(t),
        RelationDefinition::View(_) => Err(unsupported("view execution is not implemented")),
    }
}

fn schema<SM: StorageManager>(table: &TableDefinition<SM>) -> Vec<(String, DataType)> {
    table
        .columns
        .iter()
        .map(|c| (c.spec.name.clone(), c.spec.data_type.clone()))
        .collect()
}

async fn scan<SM: StorageManager>(
    tx: &SM::Tx,
    table: &TableDefinition<SM>,
) -> Result<Vec<Row<SM>>, ExecutionError> {
    let mut stream = tx.scan(table.id.clone()).await.map_err(storage_error)?;
    let mut rows = Vec::new();
    while let Some(row) = poll_fn(|cx| stream.as_mut().poll_next(cx)).await {
        let mut row = row.map_err(storage_error)?;
        if row.values.len() != table.columns.len() {
            return Err(ExecutionError::Backend(
                "storage returned an invalid row width".into(),
            ));
        }
        for (v, c) in row.values.iter_mut().zip(table.columns.iter()) {
            *v = assign(v.clone(), &c.spec.data_type, c.spec.is_nullable)?;
        }
        rows.push(row);
    }
    Ok(rows)
}

fn predicate(
    expr: Option<&Expression>,
    columns: &[(String, DataType)],
    parameters: &[Value],
) -> Result<Option<BoundExpression>, ExecutionError> {
    expr.map(|e| {
        let e = BoundExpression::bind(e, columns, parameters)?;
        e.require_boolean()?;
        Ok(e)
    })
    .transpose()
}
fn matches(expr: Option<&BoundExpression>, row: &[Value]) -> Result<bool, ExecutionError> {
    expr.map_or(Ok(true), |e| Ok(e.evaluate(row)? == Value::Boolean(true)))
}

pub(crate) async fn execute<SM: StorageManager>(
    tx: &mut SM::Tx,
    sql: &str,
    parameters: &[Value],
) -> Result<Output, ExecutionError> {
    let prepared = prepare_query_with_catalog::<SM>(sql, tx).await?;
    prepared.validate_parameters(parameters)?;
    match prepared.statement {
        Statement::Select(select) => select_rows::<SM>(tx, select, parameters).await,
        Statement::Insert {
            table: name,
            columns: targets,
            rows,
        } => {
            let table = table::<SM>(tx, &name).await?;
            let positions: Vec<usize> = if targets.is_empty() {
                (0..table.columns.len()).collect()
            } else {
                targets
                    .iter()
                    .map(|n| {
                        table
                            .columns
                            .iter()
                            .position(|c| c.spec.name == *n)
                            .ok_or_else(|| invalid(format!("unknown column: {n}")))
                    })
                    .collect::<Result<_, _>>()?
            };
            let mut tuples = Vec::new();
            for row in rows {
                let mut tuple = vec![Value::Null; table.columns.len()];
                for (expr, index) in row.iter().zip(&positions) {
                    tuple[*index] = BoundExpression::bind(expr, &[], parameters)?.evaluate(&[])?;
                }
                for (v, c) in tuple.iter_mut().zip(table.columns.iter()) {
                    *v = assign(v.clone(), &c.spec.data_type, c.spec.is_nullable)?;
                }
                tuples.push(tuple);
            }
            let count = tuples.len() as u64;
            let refs: Vec<_> = tuples.iter().map(Vec::as_slice).collect();
            tx.insert(table.id, &refs).await.map_err(storage_error)?;
            Ok(Output::Dml(count))
        }
        Statement::Update {
            relation,
            assignments,
            selection,
        } => {
            let table = table::<SM>(tx, &relation.name).await?;
            let columns = schema(&table);
            let filter = predicate(selection.as_ref(), &columns, parameters)?;
            let assignments = assignments
                .iter()
                .map(|(name, expr)| {
                    let index = columns
                        .iter()
                        .position(|(n, _)| n == name)
                        .ok_or_else(|| invalid("unknown assignment column"))?;
                    let expr = BoundExpression::bind(expr, &columns, parameters)?;
                    assignment_type(expr.data_type.as_ref(), &columns[index].1)?;
                    Ok((index, expr))
                })
                .collect::<Result<Vec<_>, ExecutionError>>()?;
            let mut updates = Vec::new();
            for row in scan::<SM>(tx, &table).await? {
                if !matches(filter.as_ref(), &row.values)? {
                    continue;
                }
                let mut tuple = row.values.clone();
                for (index, expr) in &assignments {
                    let c = &table.columns[*index].spec;
                    tuple[*index] =
                        assign(expr.evaluate(&row.values)?, &c.data_type, c.is_nullable)?;
                }
                updates.push((row.row_id, tuple));
            }
            let count = updates.len() as u64;
            if !updates.is_empty() {
                let refs: Vec<_> = updates
                    .iter()
                    .map(|(id, row)| (id.clone(), row.as_slice()))
                    .collect();
                tx.update(table.id, &refs).await.map_err(storage_error)?;
            }
            Ok(Output::Dml(count))
        }
        Statement::Delete {
            relation,
            selection,
        } => {
            let table = table::<SM>(tx, &relation.name).await?;
            let filter = predicate(selection.as_ref(), &schema(&table), parameters)?;
            let mut ids = Vec::new();
            for row in scan::<SM>(tx, &table).await? {
                if matches(filter.as_ref(), &row.values)? {
                    ids.push(row.row_id);
                }
            }
            let count = ids.len() as u64;
            if !ids.is_empty() {
                tx.delete(table.id, &ids).await.map_err(storage_error)?;
            }
            Ok(Output::Dml(count))
        }
        Statement::CreateTable {
            definition,
            if_not_exists,
        } => {
            if let Some(existing) = tx
                .resolve_relation(&definition.name)
                .await
                .map_err(storage_error)?
            {
                if if_not_exists && matches!(existing, RelationId::Table(_)) {
                    return Ok(Output::Ddl);
                }
                return Err(invalid(format!(
                    "relation already exists: {}",
                    definition.name
                )));
            }
            tx.create_table(definition).await.map_err(storage_error)?;
            Ok(Output::Ddl)
        }
        Statement::Drop {
            kind,
            name,
            if_exists,
        } => {
            if kind == ObjectKind::Index {
                return Err(unsupported(
                    "DROP INDEX requires catalog lookup by index name",
                ));
            }
            let Some(id) = tx.resolve_relation(&name).await.map_err(storage_error)? else {
                return if if_exists {
                    Ok(Output::Ddl)
                } else {
                    Err(invalid(format!("unknown relation: {name}")))
                };
            };
            match (kind, id) {
                (ObjectKind::Table, RelationId::Table(id)) => {
                    dependencies::<SM>(tx, CatalogObjectId::Table(id.clone())).await?;
                    tx.drop_table(id).await.map_err(storage_error)?;
                }
                (ObjectKind::View, RelationId::View(id)) => {
                    dependencies::<SM>(tx, CatalogObjectId::View(id.clone())).await?;
                    tx.drop_view(id).await.map_err(storage_error)?;
                }
                _ => {
                    return Err(invalid(
                        "DROP object kind does not match the stored relation",
                    ));
                }
            }
            Ok(Output::Ddl)
        }
        Statement::RenameTable {
            table: name,
            name: new_name,
        } => {
            let table = table::<SM>(tx, &name).await?;
            if tx
                .resolve_relation(&new_name)
                .await
                .map_err(storage_error)?
                .is_some()
            {
                return Err(invalid("new relation name already exists"));
            }
            tx.alter_table(table.id, TableAlteration::Rename { name: new_name })
                .await
                .map_err(storage_error)?;
            Ok(Output::Ddl)
        }
        Statement::RenameColumn {
            table: name,
            column,
            name: new_name,
        } => {
            let table = table::<SM>(tx, &name).await?;
            if table.columns.iter().any(|c| c.spec.name == new_name) {
                return Err(invalid("new column name already exists"));
            }
            let column = table
                .columns
                .iter()
                .find(|c| c.spec.name == column)
                .ok_or_else(|| invalid("unknown column"))?;
            tx.alter_table(
                table.id,
                TableAlteration::RenameColumn {
                    column_id: column.id.clone(),
                    name: new_name,
                },
            )
            .await
            .map_err(storage_error)?;
            Ok(Output::Ddl)
        }
    }
}

async fn dependencies<SM: StorageManager>(
    tx: &SM::Tx,
    id: CatalogObjectId<SM>,
) -> Result<(), ExecutionError> {
    if !tx
        .get_dependents(id)
        .await
        .map_err(storage_error)?
        .is_empty()
    {
        return Err(invalid("dependent objects prevent restricted DROP"));
    }
    Ok(())
}

async fn select_rows<SM: StorageManager>(
    tx: &SM::Tx,
    select: Select,
    parameters: &[Value],
) -> Result<Output, ExecutionError> {
    let table = if let Some(r) = &select.relation {
        Some(table::<SM>(tx, &r.name).await?)
    } else {
        None
    };
    let columns = table.as_ref().map(schema).unwrap_or_default();
    let filter = predicate(select.selection.as_ref(), &columns, parameters)?;
    let mut projection = Vec::new();
    for item in &select.projection {
        match item {
            Projection::Expression { expr, .. } => {
                projection.push(BoundExpression::bind(expr, &columns, parameters)?)
            }
            Projection::Wildcard(_) => {
                for (name, _) in &columns {
                    projection.push(BoundExpression::bind(
                        &Expression::Column {
                            relation: None,
                            name: name.clone(),
                        },
                        &columns,
                        parameters,
                    )?);
                }
            }
        }
    }
    let orders = select
        .order_by
        .iter()
        .map(|o| {
            let expr = if let Expression::Column {
                relation: None,
                name,
            } = &o.expr
            {
                select
                    .projection
                    .iter()
                    .find_map(|p| match p {
                        Projection::Expression {
                            expr,
                            alias: Some(alias),
                        } if alias == name => Some(expr),
                        _ => None,
                    })
                    .unwrap_or(&o.expr)
            } else {
                &o.expr
            };
            BoundExpression::bind(expr, &columns, parameters)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let count = |expr: Option<&Expression>, default| -> Result<usize, ExecutionError> {
        let Some(expr) = expr else {
            return Ok(default);
        };
        match BoundExpression::bind(expr, &[], parameters)?.evaluate(&[])? {
            Value::Int(n) if n >= 0 => Ok(usize::try_from(n).unwrap_or(usize::MAX)),
            _ => Err(invalid("LIMIT and OFFSET require nonnegative integers")),
        }
    };
    let limit = count(select.limit.as_ref(), usize::MAX)?;
    let offset = count(select.offset.as_ref(), 0)?;
    let source = if let Some(table) = &table {
        scan::<SM>(tx, table)
            .await?
            .into_iter()
            .map(|r| r.values)
            .collect()
    } else {
        vec![vec![]]
    };
    let mut rows = Vec::new();
    for row in source {
        if !matches(filter.as_ref(), &row)? {
            continue;
        }
        let values = projection
            .iter()
            .map(|e| e.evaluate(&row))
            .collect::<Result<Vec<_>, _>>()?;
        let keys = orders
            .iter()
            .map(|e| e.evaluate(&row))
            .collect::<Result<Vec<_>, _>>()?;
        rows.push((values, keys));
    }
    let mut error = None;
    rows.sort_by(|(_, left), (_, right)| {
        for ((l, r), order) in left.iter().zip(right).zip(&select.order_by) {
            let nulls_first = order.nulls_first.unwrap_or(!order.ascending);
            let result = match (l, r) {
                (Value::Null, Value::Null) => Ordering::Equal,
                (Value::Null, _) => {
                    if nulls_first {
                        Ordering::Less
                    } else {
                        Ordering::Greater
                    }
                }
                (_, Value::Null) => {
                    if nulls_first {
                        Ordering::Greater
                    } else {
                        Ordering::Less
                    }
                }
                _ => match compare(l, r) {
                    Ok(c) => {
                        if order.ascending {
                            c
                        } else {
                            c.reverse()
                        }
                    }
                    Err(e) => {
                        error = Some(e);
                        Ordering::Equal
                    }
                },
            };
            if !result.is_eq() {
                return result;
            }
        }
        Ordering::Equal
    });
    if let Some(error) = error {
        return Err(error);
    }
    Ok(Output::Rows(
        rows.into_iter()
            .skip(offset)
            .take(limit)
            .map(|(values, _)| values)
            .collect(),
    ))
}
