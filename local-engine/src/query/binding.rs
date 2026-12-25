use super::*;
use crate::{
    catalog::{RelationDefinition, resolve_relation},
    storage::{StorageError, StorageManager},
};

/// Validate DQL/DML names and INSERT widths against transaction-visible metadata.
/// This is not a physical plan: IDs, expression types, view expansion, and DDL
/// dependency checks remain execution/planning responsibilities.
pub async fn prepare_query_with_catalog<SM: StorageManager>(
    query: &str,
    transaction: &SM::Tx,
) -> Result<PreparedQuery, ExecutionError> {
    let prepared = prepare_query(query)?;
    let (relation, writing) = match &prepared.statement {
        Statement::Select(s) => (s.relation.clone(), false),
        Statement::Insert { table, .. } => (
            Some(Relation {
                name: table.clone(),
                alias: None,
            }),
            true,
        ),
        Statement::Update { relation, .. } | Statement::Delete { relation, .. } => {
            (Some(relation.clone()), true)
        }
        _ => return Ok(prepared),
    };
    let columns = if let Some(r) = &relation {
        match resolve_relation::<SM>(transaction, &r.name)
            .await
            .map_err(storage_error)?
        {
            RelationDefinition::Table(t) => t.columns.iter().map(|c| c.spec.name.clone()).collect(),
            RelationDefinition::View(v) => {
                require(!writing, "writes to views")?;
                v.columns.iter().map(|c| c.spec.name.clone()).collect()
            }
        }
    } else {
        Vec::new()
    };
    validate(&prepared.statement, relation.as_ref(), &columns)?;
    Ok(prepared)
}

fn storage_error(error: StorageError) -> ExecutionError {
    match error {
        StorageError::NotFound(m) | StorageError::InvalidInput(m) => invalid(m),
        StorageError::UnsupportedOperation(m) => unsupported(m),
        _ => ExecutionError::Backend(error.to_string()),
    }
}

fn validate(
    statement: &Statement,
    relation: Option<&Relation>,
    columns: &[String],
) -> Result<(), ExecutionError> {
    let scope = Scope { relation, columns };
    match statement {
        Statement::Select(s) => {
            for projection in &s.projection {
                match projection {
                    Projection::Wildcard(qualifier) => scope.qualifier(qualifier.as_deref())?,
                    Projection::Expression { expr, .. } => scope.expr(expr)?,
                }
            }
            scope.optional(s.selection.as_ref())?;
            // ORDER BY may refer to a unique output alias.
            for order in &s.order_by {
                if let Expression::Column {
                    relation: None,
                    name,
                } = &order.expr
                {
                    let aliases = s.projection.iter().filter(|p| matches!(p, Projection::Expression { alias: Some(a), .. } if a == name)).count();
                    if aliases > 1 {
                        return Err(invalid(format!("ambiguous output alias: {name}")));
                    }
                    if aliases == 1 {
                        continue;
                    }
                }
                scope.expr(&order.expr)?;
            }
        }
        Statement::Insert {
            columns: targets,
            rows,
            ..
        } => {
            let width = if targets.is_empty() {
                columns.len()
            } else {
                targets.len()
            };
            for column in targets {
                scope.column(None, column)?;
            }
            if rows.iter().any(|r| r.len() != width) {
                return Err(invalid("INSERT width does not match the target columns"));
            }
            // VALUES cannot reference columns from the target table.
            let empty = Scope {
                relation: None,
                columns: &[],
            };
            for row in rows {
                for expr in row {
                    empty.expr(expr)?;
                }
            }
        }
        Statement::Update {
            assignments,
            selection,
            ..
        } => {
            for (column, expr) in assignments {
                scope.column(None, column)?;
                scope.expr(expr)?;
            }
            scope.optional(selection.as_ref())?;
        }
        Statement::Delete { selection, .. } => scope.optional(selection.as_ref())?,
        _ => {}
    }
    Ok(())
}

struct Scope<'a> {
    relation: Option<&'a Relation>,
    columns: &'a [String],
}

impl Scope<'_> {
    fn qualifier(&self, qualifier: Option<&str>) -> Result<(), ExecutionError> {
        let Some(relation) = self.relation else {
            return Err(invalid("column reference requires a FROM relation"));
        };
        if let Some(q) = qualifier
            && q != relation.alias.as_deref().unwrap_or(&relation.name)
        {
            return Err(invalid(format!("unknown relation qualifier: {q}")));
        }
        Ok(())
    }
    fn column(&self, qualifier: Option<&str>, name: &str) -> Result<(), ExecutionError> {
        self.qualifier(qualifier)?;
        if !self.columns.iter().any(|c| c == name) {
            return Err(invalid(format!("unknown column: {name}")));
        }
        Ok(())
    }
    fn optional(&self, expr: Option<&Expression>) -> Result<(), ExecutionError> {
        expr.map_or(Ok(()), |e| self.expr(e))
    }
    fn expr(&self, expr: &Expression) -> Result<(), ExecutionError> {
        match expr {
            Expression::Column { relation, name } => self.column(relation.as_deref(), name),
            Expression::Unary { expr, .. } | Expression::IsNull { expr, .. } => self.expr(expr),
            Expression::Binary { left, right, .. } => {
                self.expr(left)?;
                self.expr(right)
            }
            _ => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_validate_names_and_alias_scope() {
        let columns = vec!["id".into(), "name".into()];
        let relation = Relation {
            name: "users".into(),
            alias: Some("u".into()),
        };
        for sql in [
            "SELECT u.id AS key FROM users u ORDER BY key",
            "SELECT u.* FROM users u",
            "UPDATE users u SET name = 'x' WHERE u.id = 1",
        ] {
            let q = prepare_query(sql).unwrap();
            assert!(
                validate(&q.statement, Some(&relation), &columns).is_ok(),
                "{sql}"
            );
        }
        for sql in [
            "SELECT missing FROM users u",
            "SELECT users.id FROM users u",
            "SELECT bad.* FROM users u",
            "UPDATE users u SET missing = 1",
            "SELECT id AS k, name AS k FROM users u ORDER BY k",
        ] {
            let q = prepare_query(sql).unwrap();
            assert!(
                matches!(
                    validate(&q.statement, Some(&relation), &columns),
                    Err(ExecutionError::InvalidQuery(_))
                ),
                "{sql}"
            );
        }
    }

    #[test]
    fn test_insert_width_and_column_references() {
        let columns = vec!["id".into(), "name".into()];
        let relation = Relation {
            name: "users".into(),
            alias: None,
        };
        for sql in [
            "INSERT INTO users VALUES (1)",
            "INSERT INTO users (missing) VALUES (1)",
            "INSERT INTO users (id) VALUES (id)",
        ] {
            let q = prepare_query(sql).unwrap();
            assert!(
                validate(&q.statement, Some(&relation), &columns).is_err(),
                "{sql}"
            );
        }
        let q = prepare_query("INSERT INTO users (id) VALUES (1)").unwrap();
        assert!(validate(&q.statement, Some(&relation), &columns).is_ok());
        let q = prepare_query("SELECT id").unwrap();
        assert!(validate(&q.statement, None, &[]).is_err());
    }
}
