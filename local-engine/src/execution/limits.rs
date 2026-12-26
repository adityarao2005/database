//! Live bytes in temporary files. The reservation follows each file from the
//! writer through every reader, including results retained after disconnect.
use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

/// Inclusive limits on temporary result and sort files, in encoded bytes.
/// Set a field to zero to disallow any bytes in that scope. These limits
/// exclude database files, filesystem overhead and memory used by execution.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExecutionLimits {
    /// One final result spool, excluding its intermediate sort runs.
    pub max_output_bytes: u64,
    /// All live files for a single statement, including merge inputs and output.
    pub max_statement_bytes: u64,
    /// All live statements and unread results for this engine.
    pub max_total_bytes: u64,
}

impl Default for ExecutionLimits {
    fn default() -> Self {
        Self {
            max_output_bytes: 64 * 1024 * 1024,
            max_statement_bytes: 128 * 1024 * 1024,
            max_total_bytes: 1024 * 1024 * 1024,
        }
    }
}

pub(crate) struct TempBudget {
    limits: ExecutionLimits,
    used: AtomicU64,
}

impl TempBudget {
    pub(crate) fn new(limits: ExecutionLimits) -> Self {
        Self {
            limits,
            used: AtomicU64::new(0),
        }
    }

    pub(super) fn statement(self: &Arc<Self>) -> Arc<StatementBudget> {
        Arc::new(StatementBudget {
            engine: self.clone(),
            used: AtomicU64::new(0),
        })
    }
}

pub(super) struct StatementBudget {
    engine: Arc<TempBudget>,
    used: AtomicU64,
}

impl StatementBudget {
    pub(super) fn output(self: &Arc<Self>) -> Reservation {
        Reservation {
            statement: self.clone(),
            bytes: 0,
            limit: self.engine.limits.max_output_bytes,
        }
    }

    pub(super) fn sort_run(self: &Arc<Self>) -> Reservation {
        Reservation {
            statement: self.clone(),
            bytes: 0,
            limit: u64::MAX,
        }
    }
}

pub(super) struct Reservation {
    statement: Arc<StatementBudget>,
    bytes: u64,
    limit: u64,
}

fn exhausted(scope: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::StorageFull, scope)
}

// These counters only protect capacity, never access to files or their data.
fn claim(counter: &AtomicU64, bytes: u64, limit: u64) -> bool {
    counter
        .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
            used.checked_add(bytes).filter(|&n| n <= limit)
        })
        .is_ok()
}

impl Reservation {
    pub(super) fn grow(&mut self, bytes: u64) -> io::Result<()> {
        let engine = &self.statement.engine;
        if bytes > self.limit - self.bytes {
            return Err(exhausted("result spool byte limit exceeded"));
        }
        if !claim(
            &self.statement.used,
            bytes,
            engine.limits.max_statement_bytes,
        ) {
            return Err(exhausted("statement temporary file byte limit exceeded"));
        }
        if !claim(&engine.used, bytes, engine.limits.max_total_bytes) {
            self.statement.used.fetch_sub(bytes, Ordering::Relaxed);
            return Err(exhausted("engine temporary file byte limit exceeded"));
        }
        self.bytes += bytes;
        Ok(())
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.statement.used.fetch_sub(self.bytes, Ordering::Relaxed);
        self.statement
            .engine
            .used
            .fetch_sub(self.bytes, Ordering::Relaxed);
    }
}
