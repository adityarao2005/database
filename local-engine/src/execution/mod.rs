//! Single-relation execution with bounded, temporary result spooling.

mod expression;
mod index;
pub(crate) mod limits;
mod sort;
mod spool;
#[cfg(test)]
pub(crate) use spool::{corrupt_next_result, created_paths, fail_next_write};

use std::{future::poll_fn, sync::Arc, task::Poll};

use engine::helpers::{Column, DataType, ResultSet, RowSet, Value, errors::ExecutionError};

use crate::{
    catalog::{RelationDefinition, resolve_relation},
    query::{Expression, ObjectKind, Projection, Select, Statement, prepare_query_with_catalog},
    storage::{
        StorageError, StorageManager,
        catalog::{CatalogObjectId, CatalogRead, RelationId},
        rows::{Row, RowRead, RowWrite},
        schema::{
            CreateIndex, IndexAccess, SchemaWrite, TableAlteration, TableDefinition,
            constraints::{ConstraintKind, CreateConstraint},
        },
    },
};
use expression::{BoundExpression, assign, assignment_type};

pub(crate) enum Output {
    Rows(RowSet),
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
            Self::Rows(rows) => ResultSet::Rows(rows),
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
    budget: Option<&Arc<limits::TempBudget>>,
) -> Result<Output, ExecutionError> {
    let prepared = prepare_query_with_catalog::<SM>(sql, tx).await?;
    prepared.validate_parameters(parameters)?;
    match prepared.statement {
        Statement::Select(select) => select_rows::<SM>(tx, select, parameters, budget).await,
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
            constraints,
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
            let id = tx.create_table(definition).await.map_err(storage_error)?;
            let table = tx
                .get_table(id.clone())
                .await
                .map_err(storage_error)?
                .ok_or_else(|| invalid("created table missing"))?;
            for key in constraints {
                let columns = key
                    .columns
                    .iter()
                    .map(|name| {
                        table
                            .columns
                            .iter()
                            .find(|c| c.spec.name == *name)
                            .map(|c| c.id.clone())
                            .ok_or_else(|| invalid("unknown key column"))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                let kind = if key.primary {
                    ConstraintKind::PrimaryKey { columns }
                } else {
                    ConstraintKind::Unique { columns }
                };
                tx.create_constraint(
                    id.clone(),
                    CreateConstraint {
                        name: key.name,
                        kind,
                    },
                )
                .await
                .map_err(storage_error)?;
            }
            Ok(Output::Ddl)
        }
        Statement::CreateIndex {
            name,
            table: table_name,
            columns,
            unique,
            if_not_exists,
        } => {
            if tx
                .resolve_index(&name)
                .await
                .map_err(storage_error)?
                .is_some()
            {
                return if if_not_exists {
                    Ok(Output::Ddl)
                } else {
                    Err(invalid("index already exists"))
                };
            }
            let table = table::<SM>(tx, &table_name).await?;
            let columns = columns
                .iter()
                .map(|name| {
                    table
                        .columns
                        .iter()
                        .find(|c| c.spec.name == *name)
                        .map(|c| c.id.clone())
                        .ok_or_else(|| invalid(format!("unknown index column: {name}")))
                })
                .collect::<Result<Vec<_>, _>>()?;
            tx.create_index(CreateIndex {
                table_id: table.id,
                name,
                columns,
                is_unique: unique,
                access: IndexAccess::Ordered,
            })
            .await
            .map_err(storage_error)?;
            Ok(Output::Ddl)
        }
        Statement::Drop {
            kind,
            name,
            if_exists,
        } => {
            if kind == ObjectKind::Index {
                return match tx.resolve_index(&name).await.map_err(storage_error)? {
                    Some(id) => {
                        tx.drop_index(id).await.map_err(storage_error)?;
                        Ok(Output::Ddl)
                    }
                    None if if_exists => Ok(Output::Ddl),
                    None => Err(invalid(format!("unknown index: {name}"))),
                };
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
    budget: Option<&Arc<limits::TempBudget>>,
) -> Result<Output, ExecutionError> {
    let table = if let Some(r) = &select.relation {
        Some(table::<SM>(tx, &r.name).await?)
    } else {
        None
    };
    let columns = table.as_ref().map(schema).unwrap_or_default();
    let filter = predicate(select.selection.as_ref(), &columns, parameters)?;
    let mut projection = Vec::new();
    let mut metadata = Vec::new();
    for item in &select.projection {
        match item {
            Projection::Expression { expr, alias } => {
                let bound = BoundExpression::bind(expr, &columns, parameters)?;
                let name = alias.clone().unwrap_or_else(|| match expr {
                    Expression::Column { name, .. } => name.clone(),
                    _ => format!("expr{}", metadata.len() + 1),
                });
                metadata.push(Column {
                    name,
                    data_type: bound.data_type.clone().unwrap_or(DataType::Null),
                });
                projection.push(bound);
            }
            Projection::Wildcard(_) => {
                for (name, data_type) in &columns {
                    projection.push(BoundExpression::bind(
                        &Expression::Column {
                            relation: None,
                            name: name.clone(),
                        },
                        &columns,
                        parameters,
                    )?);
                    metadata.push(Column {
                        name: name.clone(),
                        data_type: data_type.clone(),
                    });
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
    let metadata: Arc<[Column]> = metadata.into();
    let budget = budget.map(limits::TempBudget::statement);
    let mut output = spool::Writer::new(projection.len(), budget.as_ref().map(|b| b.output()))
        .map_err(spool::error)?;
    if limit == 0 {
        return Ok(Output::Rows(RowSet::new(
            metadata,
            output.finish().map_err(spool::error)?,
        )));
    }
    let mut source = if let Some(table) = &table {
        Some(
            match index::access::<SM>(tx, table, select.selection.as_ref(), parameters).await? {
                Some((id, search)) => tx.lookup(id, search).await.map_err(storage_error)?,
                None => tx.scan(table.id.clone()).await.map_err(storage_error)?,
            },
        )
    } else {
        None
    };
    let mut constant_pending = table.is_none();
    let mut sorter = (!orders.is_empty())
        .then(|| sort::Sorter::new(select.order_by, orders.len() + projection.len(), budget));
    let mut skip = offset;
    let mut produced = 0;
    let mut scanned = 0;
    loop {
        let values = if let Some(source) = &mut source {
            let Some(row) = poll_fn(|cx| source.as_mut().poll_next(cx)).await else {
                break;
            };
            let row = row.map_err(storage_error)?;
            let mut values = row.values;
            let table = table.as_ref().expect("table scan has metadata");
            if values.len() != table.columns.len() {
                return Err(ExecutionError::Backend(
                    "storage returned an invalid row width".into(),
                ));
            }
            for (value, column) in values.iter_mut().zip(table.columns.iter()) {
                *value = assign(
                    value.clone(),
                    &column.spec.data_type,
                    column.spec.is_nullable,
                )?;
            }
            values
        } else if constant_pending {
            constant_pending = false;
            vec![]
        } else {
            break;
        };
        scanned += 1;
        if scanned % sort::BATCH_ROWS == 0 {
            // Give cancellation a poll boundary even for always-ready providers.
            let mut yielded = false;
            poll_fn(|cx| {
                if yielded {
                    Poll::Ready(())
                } else {
                    yielded = true;
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
            })
            .await;
        }
        if !matches(filter.as_ref(), &values)? {
            continue;
        }
        if sorter.is_none() && skip > 0 {
            skip -= 1;
            continue;
        }
        let row = projection
            .iter()
            .map(|e| e.evaluate(&values))
            .collect::<Result<Vec<_>, _>>()?;
        if let Some(sorter) = &mut sorter {
            let mut keys = orders
                .iter()
                .map(|e| e.evaluate(&values))
                .collect::<Result<Vec<_>, _>>()?;
            keys.extend(row);
            sorter.push(keys)?;
        } else {
            output.append(&row).map_err(spool::error)?;
            produced += 1;
            if produced == limit {
                break;
            }
        }
    }
    drop(source);
    if let Some(sorter) = sorter {
        let mut sorted = sorter.finish()?;
        let mut skipped = 0;
        while produced < limit {
            let Some(row) = sorted.next_record().map_err(spool::error)? else {
                break;
            };
            if skipped < offset {
                skipped += 1;
                continue;
            }
            output.append(&row[orders.len()..]).map_err(spool::error)?;
            produced += 1;
        }
    }
    Ok(Output::Rows(RowSet::new(
        metadata,
        output.finish().map_err(spool::error)?,
    )))
}
