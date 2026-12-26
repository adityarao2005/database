//! Conservative single-table access selection. Every candidate is still checked
//! by the complete bound WHERE predicate; index iteration implies no SQL order.
use super::*;
use crate::{
    query::BinaryOperator as B,
    storage::{index::matches_type, rows::IndexSearch, schema::IndexAccess},
};
use std::ops::Bound;

fn constant(expr: &Expression, parameters: &[Value]) -> Option<Value> {
    match expr {
        Expression::Literal(v) => Some(v.clone()),
        Expression::Parameter(i) => parameters.get(*i).cloned(),
        Expression::Unary { expr: inner, .. } if constant(inner, parameters).is_some() => {
            BoundExpression::bind(expr, &[], parameters)
                .ok()?
                .evaluate(&[])
                .ok()
        }
        _ => None,
    }
}
fn comparisons(expr: &Expression, parameters: &[Value], out: &mut Vec<(String, B, Value)>) {
    let Expression::Binary { left, op, right } = expr else {
        return;
    };
    if *op == B::And {
        comparisons(left, parameters, out);
        comparisons(right, parameters, out);
        return;
    }
    if !matches!(
        op,
        B::Equal | B::Less | B::LessOrEqual | B::Greater | B::GreaterOrEqual
    ) {
        return;
    }
    if let Expression::Column { name, .. } = left.as_ref() {
        if let Some(value) = constant(right, parameters) {
            out.push((name.clone(), *op, value));
        }
    } else if let Expression::Column { name, .. } = right.as_ref() {
        let reversed = match op {
            B::Less => B::Greater,
            B::LessOrEqual => B::GreaterOrEqual,
            B::Greater => B::Less,
            B::GreaterOrEqual => B::LessOrEqual,
            _ => *op,
        };
        if let Some(value) = constant(left, parameters) {
            out.push((name.clone(), reversed, value));
        }
    }
}

pub(super) async fn access<SM: StorageManager>(
    tx: &SM::Tx,
    table: &TableDefinition<SM>,
    selection: Option<&Expression>,
    parameters: &[Value],
) -> Result<Option<(SM::IndexId, IndexSearch)>, ExecutionError> {
    let Some(selection) = selection else {
        return Ok(None);
    };
    let mut terms = Vec::new();
    comparisons(selection, parameters, &mut terms);
    let mut best = None;
    let mut score = 0;
    for index in table.indexes.iter() {
        let mut columns = Vec::new();
        for id in index.columns.iter() {
            columns.push(
                tx.get_column(table.id.clone(), id.clone())
                    .await
                    .map_err(storage_error)?
                    .ok_or_else(|| ExecutionError::Backend("missing index column".into()))?,
            );
        }
        if columns.is_empty() {
            continue;
        }
        let mut prefix = Vec::new();
        for c in &columns {
            if let Some((_, _, v)) = terms.iter().find(|(n, op, v)| {
                *n == c.spec.name && *op == B::Equal && matches_type(v, &c.spec.data_type)
            }) {
                prefix.push(v.clone());
            } else {
                break;
            }
        }
        if prefix.len() == columns.len() {
            let rank = prefix.len() * 2 + 1;
            if rank > score {
                score = rank;
                best = Some((index.id.clone(), IndexSearch::Exact { key: prefix }));
            }
            continue;
        }
        if index.access != IndexAccess::Ordered {
            continue;
        }
        let c = &columns[prefix.len()].spec;
        let mut lower = Bound::Unbounded;
        let mut upper = Bound::Unbounded;
        for (_, op, v) in terms
            .iter()
            .filter(|(n, _, v)| *n == c.name && matches_type(v, &c.data_type))
        {
            match op {
                B::Greater => lower = Bound::Excluded(v.clone()),
                B::GreaterOrEqual => lower = Bound::Included(v.clone()),
                B::Less => upper = Bound::Excluded(v.clone()),
                B::LessOrEqual => upper = Bound::Included(v.clone()),
                _ => {}
            }
        }
        // Contradictory bounds must produce no rows, rather than a storage error.
        // Use one side and let the full predicate reject the remaining candidates.
        if !matches!(lower, Bound::Unbounded) && !matches!(upper, Bound::Unbounded) {
            upper = Bound::Unbounded;
        }
        if prefix.is_empty() && matches!((&lower, &upper), (Bound::Unbounded, Bound::Unbounded)) {
            continue;
        }
        let rank = prefix.len() * 2 + 1;
        if rank > score {
            score = rank;
            best = Some((
                index.id.clone(),
                IndexSearch::PrefixRange {
                    prefix,
                    lower,
                    upper,
                },
            ));
        }
    }
    Ok(best)
}
