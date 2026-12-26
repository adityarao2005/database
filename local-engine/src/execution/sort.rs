use engine::helpers::{Value, errors::ExecutionError};
use std::{cmp::Ordering, sync::Arc};

use super::{
    expression::compare,
    limits::StatementBudget,
    spool::{self, Reader, Writer},
};
use crate::query::Ordering as SortOrder;

pub(super) const BATCH_ROWS: usize = 128;
const BATCH_BYTES: usize = 256 * 1024;

pub(super) struct Sorter {
    orders: Vec<SortOrder>,
    width: usize,
    batch: Vec<Vec<Value>>,
    bytes: usize,
    runs: Vec<Option<Reader>>,
    budget: Option<Arc<StatementBudget>>,
    #[cfg(test)]
    peak_rows: usize,
    #[cfg(test)]
    peak_bytes: usize,
}

impl Sorter {
    pub fn new(orders: Vec<SortOrder>, width: usize, budget: Option<Arc<StatementBudget>>) -> Self {
        Self {
            orders,
            width,
            batch: Vec::new(),
            bytes: 0,
            runs: Vec::new(),
            budget,
            #[cfg(test)]
            peak_rows: 0,
            #[cfg(test)]
            peak_bytes: 0,
        }
    }

    pub fn push(&mut self, row: Vec<Value>) -> Result<(), ExecutionError> {
        let bytes = row
            .iter()
            .map(|v| match v {
                Value::String(s) => s.len() + 32,
                _ => 32,
            })
            .sum::<usize>();
        if !self.batch.is_empty()
            && (self.batch.len() == BATCH_ROWS || self.bytes.saturating_add(bytes) > BATCH_BYTES)
        {
            self.flush()?;
        }
        self.bytes = self.bytes.saturating_add(bytes);
        self.batch.push(row);
        #[cfg(test)]
        {
            self.peak_rows = self.peak_rows.max(self.batch.len());
            self.peak_bytes = self.peak_bytes.max(self.bytes);
        }
        if self.bytes >= BATCH_BYTES {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<(), ExecutionError> {
        if self.batch.is_empty() {
            return Ok(());
        }
        let mut failure = None;
        self.batch
            .sort_by(|l, r| match compare_keys(l, r, &self.orders) {
                Ok(o) => o,
                Err(e) => {
                    failure = Some(e);
                    Ordering::Equal
                }
            });
        if let Some(e) = failure {
            return Err(e);
        }
        let mut writer = Writer::new(self.width, self.budget.as_ref().map(|b| b.sort_run()))
            .map_err(spool::error)?;
        for row in self.batch.drain(..) {
            writer.append(&row).map_err(spool::error)?;
        }
        self.bytes = 0;
        let mut run = writer.finish().map_err(spool::error)?;
        let mut level = 0;
        loop {
            if level == self.runs.len() {
                self.runs.push(None);
            }
            match self.runs[level].take() {
                None => {
                    self.runs[level] = Some(run);
                    break;
                }
                Some(left) => {
                    run = merge(left, run, self.width, &self.orders, self.budget.as_ref())?
                }
            }
            level += 1;
        }
        Ok(())
    }

    pub fn finish(mut self) -> Result<Reader, ExecutionError> {
        self.flush()?;
        let mut result = None;
        for run in self.runs.into_iter().rev().flatten() {
            result = Some(match result {
                None => run,
                Some(left) => merge(left, run, self.width, &self.orders, self.budget.as_ref())?,
            });
        }
        match result {
            Some(run) => Ok(run),
            None => Writer::new(self.width, self.budget.as_ref().map(|b| b.sort_run()))
                .and_then(Writer::finish)
                .map_err(spool::error),
        }
    }
}

fn merge(
    mut left: Reader,
    mut right: Reader,
    width: usize,
    orders: &[SortOrder],
    budget: Option<&Arc<StatementBudget>>,
) -> Result<Reader, ExecutionError> {
    let mut writer = Writer::new(width, budget.map(|b| b.sort_run())).map_err(spool::error)?;
    let mut l = left.next_record().map_err(spool::error)?;
    let mut r = right.next_record().map_err(spool::error)?;
    loop {
        let from_left = match (&l, &r) {
            (None, None) => break,
            (Some(_), None) => true,
            (None, Some(_)) => false,
            (Some(l), Some(r)) => !compare_keys(l, r, orders)?.is_gt(),
        };
        if from_left {
            writer
                .append(l.as_ref().expect("left row exists"))
                .map_err(spool::error)?;
            l = left.next_record().map_err(spool::error)?;
        } else {
            writer
                .append(r.as_ref().expect("right row exists"))
                .map_err(spool::error)?;
            r = right.next_record().map_err(spool::error)?;
        }
    }
    writer.finish().map_err(spool::error)
}

fn compare_keys(
    left: &[Value],
    right: &[Value],
    orders: &[SortOrder],
) -> Result<Ordering, ExecutionError> {
    for ((l, r), order) in left.iter().zip(right).zip(orders) {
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
            _ => {
                let c = compare(l, r)?;
                if order.ascending { c } else { c.reverse() }
            }
        };
        if !result.is_eq() {
            return Ok(result);
        }
    }
    Ok(Ordering::Equal)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::Expression;
    #[test]
    fn test_external_sort_bounds_and_multiple_merge_levels() {
        let orders = vec![SortOrder {
            expr: Expression::Literal(Value::Null),
            ascending: true,
            nulls_first: None,
        }];
        let mut sorter = Sorter::new(orders, 2, None);
        for n in (0..4097).rev() {
            sorter
                .push(vec![Value::Int(n), Value::String("x".repeat(2048))])
                .unwrap();
        }
        assert!(sorter.peak_rows <= BATCH_ROWS);
        assert!(sorter.peak_bytes <= BATCH_BYTES);
        assert!(sorter.runs.len() < 16);
        let mut result = sorter.finish().unwrap();
        for n in 0..4097 {
            assert_eq!(result.next_record().unwrap().unwrap()[0], Value::Int(n));
        }
        assert!(result.next_record().unwrap().is_none());
    }
}
