use super::{MockStorage, Outcome, engine, ready};
use crate::*;
use std::{
    future::Future,
    sync::atomic::Ordering,
    task::{Context, Waker},
};

fn next_result(
    rows: &mut engine::helpers::RowSet,
) -> Option<Result<Vec<Value>, engine::helpers::errors::RowStreamError>> {
    ready(std::future::poll_fn(|cx| {
        std::pin::Pin::new(&mut *rows).poll_next(cx)
    }))
}
use futures_core::Stream;

#[test]
fn test_limit_stops_scan_and_preserves_metadata_without_rows() {
    let engine = engine(MockStorage {
        scan_rows: 10000,
        ..Default::default()
    });
    let mut handle = LocalConnectionHandle::new(&engine);
    let ResultSet::Rows(mut rows) =
        ready(handle.execute("SELECT id AS key FROM t LIMIT 1", &[])).unwrap()
    else {
        panic!("rows expected")
    };
    assert_eq!(engine.storage_manager.scanned.load(Ordering::SeqCst), 1);
    assert_eq!(
        engine.storage_manager.scans_dropped.load(Ordering::SeqCst),
        1
    );
    assert_eq!(rows.columns()[0].name, "key");
    assert_eq!(
        next_result(&mut rows).unwrap().unwrap(),
        vec![Value::Int(1)]
    );
    assert!(next_result(&mut rows).is_none());
    let ResultSet::Rows(mut rows) = ready(handle.execute("SELECT id FROM t LIMIT 0", &[])).unwrap()
    else {
        panic!("rows expected")
    };
    assert_eq!(rows.columns().len(), 1);
    assert!(next_result(&mut rows).is_none());
    assert_eq!(engine.storage_manager.scanned.load(Ordering::SeqCst), 1);
}

#[test]
fn test_cancelled_spool_production_releases_scan_files_and_transaction() {
    for (explicit, ordered) in [(false, false), (true, false), (false, true), (true, true)] {
        crate::execution::created_paths();
        let engine = LocalEngine::with_limits(
            MockStorage {
                scan_rows: 10000,
                ..Default::default()
            },
            ExecutionLimits {
                max_total_bytes: 4096,
                ..Default::default()
            },
        );
        let mut handle = LocalConnectionHandle::new(&engine);
        if explicit {
            ready(handle.begin_transaction()).unwrap();
        }
        {
            let sql = if ordered {
                "SELECT id FROM t ORDER BY id DESC"
            } else {
                "SELECT id FROM t"
            };
            let mut future = Box::pin(handle.execute(sql, &[]));
            assert!(
                future
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            assert!(engine.storage_manager.scanned.load(Ordering::SeqCst) <= 128);
            if ordered {
                assert!(
                    future
                        .as_mut()
                        .poll(&mut Context::from_waker(Waker::noop()))
                        .is_pending()
                );
            }
        }
        assert_eq!(
            engine.storage_manager.scans_dropped.load(Ordering::SeqCst),
            1
        );
        let paths = crate::execution::created_paths();
        assert!(paths.len() >= if ordered { 2 } else { 1 });
        assert!(paths.iter().all(|p| !p.exists()));
        if explicit {
            assert!(matches!(
                handle.current_transaction,
                TransactionState::Aborted(_)
            ));
            ready(handle.rollback_transaction()).unwrap();
        } else {
            assert!(matches!(handle.current_transaction, TransactionState::Idle));
        }
        assert_eq!(engine.storage_manager.rollbacks.load(Ordering::SeqCst), 1);
        // The cancelled output or sort run must have returned every byte.
        let text = Value::String("x".repeat(4096 - 9));
        ready(handle.execute("SELECT ?", &[text])).unwrap();
    }
}

#[test]
fn output_budget_fails_before_commit_and_returns_partial_write_capacity() {
    for explicit in [false, true] {
        let engine = LocalEngine::with_limits(
            MockStorage::default(),
            ExecutionLimits {
                max_output_bytes: 10,
                max_total_bytes: 11,
                ..Default::default()
            },
        );
        let mut handle = LocalConnectionHandle::new(&engine);
        if explicit {
            ready(handle.begin_transaction()).unwrap();
        }
        // A tag, an eight-byte length and two UTF-8 bytes are one byte too many.
        let query = "SELECT ?";
        assert!(matches!(
            ready(handle.execute(query, &[Value::String("λ".into())])),
            Err(ExecutionError::ResourceExhausted(_))
        ));
        if explicit {
            assert!(matches!(
                handle.current_transaction,
                TransactionState::Aborted(_)
            ));
            assert!(matches!(
                ready(handle.commit_transaction()),
                Err(TransactionError::InvalidState(_))
            ));
        }
        assert_eq!(engine.storage_manager.commits.load(Ordering::SeqCst), 0);
        assert_eq!(engine.storage_manager.rollbacks.load(Ordering::SeqCst), 1);
        ready(handle.execute(query, &[Value::String("x".into())])).unwrap();
    }
}

#[test]
fn retained_results_share_engine_budget_until_release() {
    let engine = LocalEngine::with_limits(
        MockStorage::default(),
        ExecutionLimits {
            max_total_bytes: 9,
            ..Default::default()
        },
    );
    let mut second = ready(engine.connect()).unwrap();
    for release in ["close", "drop", "eof", "error"] {
        let mut first = ready(engine.connect()).unwrap();
        if release == "error" {
            crate::execution::corrupt_next_result();
        }
        let ResultSet::Rows(mut rows) = ready(first.execute("SELECT 1", &[])).unwrap() else {
            panic!("expected result")
        };
        drop(first);
        assert!(matches!(
            ready(second.execute("SELECT 2", &[])),
            Err(ExecutionError::ResourceExhausted(_))
        ));
        match release {
            "close" => rows.close(),
            "drop" => drop(rows),
            "eof" => {
                assert_eq!(next_result(&mut rows).unwrap().unwrap(), [Value::Int(1)]);
                assert!(next_result(&mut rows).is_none());
            }
            "error" => assert!(next_result(&mut rows).unwrap().is_err()),
            _ => unreachable!(),
        }
        ready(second.execute("SELECT 2", &[])).unwrap();
    }
}

#[test]
fn statement_budget_counts_sort_inputs_and_output_simultaneously() {
    // A sorted record holds a key and value (18 bytes), the projection only
    // the value (9 bytes). 129 records force a merge of two live runs.
    for (rows, peak) in [(1, 18 + 9), (129, 2 * 129 * 18)] {
        for fits in [false, true] {
            crate::execution::created_paths();
            let engine = LocalEngine::with_limits(
                MockStorage {
                    scan_rows: rows,
                    ..Default::default()
                },
                ExecutionLimits {
                    max_output_bytes: 9,
                    max_statement_bytes: peak - u64::from(!fits),
                    max_total_bytes: peak,
                },
            );
            let mut handle = LocalConnectionHandle::new(&engine);
            let mut query = Box::pin(handle.execute("SELECT id FROM t ORDER BY id LIMIT 1", &[]));
            if rows > 128 {
                assert!(
                    query
                        .as_mut()
                        .poll(&mut Context::from_waker(Waker::noop()))
                        .is_pending()
                );
            }
            match ready(query) {
                Ok(ResultSet::Rows(mut result)) if fits => {
                    assert_eq!(next_result(&mut result).unwrap().unwrap(), [Value::Int(1)]);
                }
                Err(ExecutionError::ResourceExhausted(_)) if !fits => {}
                _ => panic!("unexpected result for {rows} rows, fits={fits}"),
            }
            assert_eq!(
                engine.storage_manager.commits.load(Ordering::SeqCst),
                usize::from(fits)
            );
            assert_eq!(
                engine.storage_manager.rollbacks.load(Ordering::SeqCst),
                usize::from(!fits)
            );
            assert!(
                crate::execution::created_paths()
                    .iter()
                    .all(|p| !p.exists())
            );
            ready(handle.execute("SELECT 2", &[])).unwrap();
        }
    }
}

#[test]
fn test_spool_write_and_mid_scan_failures_rollback_and_clean_files() {
    for fail_write in [false, true] {
        crate::execution::created_paths();
        let engine = engine(MockStorage {
            scan_rows: 3,
            scan_error_after: (!fail_write).then_some(1),
            ..Default::default()
        });
        let mut handle = LocalConnectionHandle::new(&engine);
        if fail_write {
            crate::execution::fail_next_write();
        }
        assert!(matches!(
            ready(handle.execute("SELECT id FROM t", &[])),
            Err(ExecutionError::Backend(_))
        ));
        assert!(
            crate::execution::created_paths()
                .iter()
                .all(|p| !p.exists())
        );
        assert_eq!(engine.storage_manager.rollbacks.load(Ordering::SeqCst), 1);
        assert_eq!(
            engine.storage_manager.scans_dropped.load(Ordering::SeqCst),
            1
        );
        assert!(matches!(handle.current_transaction, TransactionState::Idle));
    }
}

#[test]
fn test_delivery_error_aborts_originating_transaction_and_is_terminal() {
    for commit in [false, true] {
        crate::execution::created_paths();
        let engine = engine(MockStorage::default());
        let mut handle = LocalConnectionHandle::new(&engine);
        ready(handle.begin_transaction()).unwrap();
        crate::execution::corrupt_next_result();
        let ResultSet::Rows(mut rows) = ready(handle.execute("SELECT 1", &[])).unwrap() else {
            panic!("rows expected")
        };
        assert!(next_result(&mut rows).unwrap().is_err());
        assert!(next_result(&mut rows).is_none());
        assert!(
            crate::execution::created_paths()
                .iter()
                .all(|p| !p.exists())
        );
        if commit {
            assert!(ready(handle.commit_transaction()).is_err());
            assert!(matches!(handle.current_transaction, TransactionState::Idle));
        } else {
            assert!(ready(handle.execute("SELECT 2", &[])).is_err());
            assert!(matches!(
                handle.current_transaction,
                TransactionState::Aborted(_)
            ));
            ready(handle.rollback_transaction()).unwrap();
        }
    }
}

#[test]
fn test_late_delivery_error_cannot_poison_later_transaction() {
    let engine = engine(MockStorage::default());
    let mut handle = LocalConnectionHandle::new(&engine);
    ready(handle.begin_transaction()).unwrap();
    crate::execution::corrupt_next_result();
    let ResultSet::Rows(mut old_rows) = ready(handle.execute("SELECT 1", &[])).unwrap() else {
        panic!("rows expected")
    };
    ready(handle.commit_transaction()).unwrap();
    ready(handle.begin_transaction()).unwrap();
    assert!(next_result(&mut old_rows).unwrap().is_err());
    assert!(ready(handle.execute("SELECT 2", &[])).is_ok());
    ready(handle.commit_transaction()).unwrap();
}

#[test]
fn test_close_and_drop_result_remove_files_without_holding_session() {
    for close in [false, true] {
        crate::execution::created_paths();
        let engine = engine(MockStorage::default());
        let mut handle = LocalConnectionHandle::new(&engine);
        let ResultSet::Rows(mut rows) = ready(handle.execute("SELECT 1", &[])).unwrap() else {
            panic!("rows expected")
        };
        let paths = crate::execution::created_paths();
        assert!(paths.iter().all(|p| p.exists()));
        if close {
            rows.close();
        } else {
            drop(rows);
        }
        assert!(paths.iter().all(|p| !p.exists()));
        assert!(ready(handle.execute("SELECT 2", &[])).is_ok());
    }
}

#[test]
fn test_cancelled_scan_rolls_back_autocommit_and_aborts_explicit_transaction() {
    for explicit in [false, true] {
        let engine = engine(MockStorage {
            scan: Outcome::Pending,
            ..Default::default()
        });
        let mut handle = LocalConnectionHandle::new(&engine);
        if explicit {
            ready(handle.begin_transaction()).unwrap();
        }
        {
            let mut execute = Box::pin(handle.execute("SELECT * FROM t", &[]));
            assert!(
                execute
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
        }
        if explicit {
            assert!(matches!(
                handle.current_transaction,
                TransactionState::Aborted(_)
            ));
            assert!(ready(handle.execute("SELECT 1", &[])).is_err());
            ready(handle.rollback_transaction()).unwrap();
        } else {
            assert!(matches!(handle.current_transaction, TransactionState::Idle));
        }
        assert_eq!(engine.storage_manager.rollbacks.load(Ordering::SeqCst), 1);
        assert!(ready(handle.execute("SELECT 1", &[])).is_ok());
    }
}

#[test]
fn test_scan_error_rolls_back_and_preserves_original_error() {
    let engine = engine(MockStorage {
        scan: Outcome::Error,
        ..Default::default()
    });
    let mut handle = LocalConnectionHandle::new(&engine);
    assert!(
        matches!(ready(handle.execute("SELECT * FROM t", &[])), Err(ExecutionError::Backend(m)) if m.contains("injected scan failure"))
    );
    assert!(matches!(handle.current_transaction, TransactionState::Idle));
    assert_eq!(engine.storage_manager.rollbacks.load(Ordering::SeqCst), 1);
}

#[test]
fn test_rollback_failure_preserves_statement_error_and_poisons_session() {
    let engine = engine(MockStorage {
        rollback: Outcome::Error,
        ..Default::default()
    });
    let mut handle = LocalConnectionHandle::new(&engine);
    assert!(matches!(
        ready(handle.execute("SELECT (", &[])),
        Err(ExecutionError::InvalidQuery(_))
    ));
    assert!(matches!(
        handle.current_transaction,
        TransactionState::Unusable
    ));
    assert!(matches!(
        ready(handle.execute("SELECT 1", &[])),
        Err(ExecutionError::ConnectionLost(_))
    ));
    assert_eq!(engine.storage_manager.rollbacks.load(Ordering::SeqCst), 1);
}

#[test]
fn test_autocommit_commit_error_does_not_deliver_rows() {
    let engine = engine(MockStorage {
        commit: Outcome::Error,
        ..Default::default()
    });
    let mut handle = LocalConnectionHandle::new(&engine);
    assert!(matches!(
        ready(handle.execute("SELECT 1", &[])),
        Err(ExecutionError::Backend(_))
    ));
    assert!(matches!(
        handle.current_transaction,
        TransactionState::Unusable
    ));
    assert_eq!(engine.storage_manager.commits.load(Ordering::SeqCst), 1);
    assert_eq!(engine.storage_manager.rollbacks.load(Ordering::SeqCst), 0);
}

#[test]
fn test_cancelled_autocommit_completion_or_startup_poisons_session() {
    for storage in [
        MockStorage {
            begin: Outcome::Pending,
            ..Default::default()
        },
        MockStorage {
            commit: Outcome::Pending,
            ..Default::default()
        },
    ] {
        let engine = engine(storage);
        let mut handle = LocalConnectionHandle::new(&engine);
        {
            let mut execute = Box::pin(handle.execute("SELECT 1", &[]));
            assert!(
                execute
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
        }
        assert!(matches!(
            handle.current_transaction,
            TransactionState::Unusable
        ));
        assert!(ready(handle.execute("SELECT 1", &[])).is_err());
    }
}

#[test]
fn test_delivery_error_before_commit_observation_rolls_back_without_starting_commit() {
    let gate = Arc::new(AtomicBool::new(false));
    let engine = engine(MockStorage {
        commit_ready: Some(gate),
        ..Default::default()
    });
    let mut connection = ready(engine.connect()).unwrap();
    let mut tx = ready(connection.begin_transaction()).unwrap();
    crate::execution::corrupt_next_result();
    let ResultSet::Rows(mut result) = ready(tx.execute("SELECT 1", &[])).unwrap() else {
        panic!()
    };
    assert!(next_result(&mut result).unwrap().is_err());
    assert!(matches!(
        ready(tx.commit()),
        Err(TransactionError::InvalidState(_))
    ));
    assert_eq!(engine.storage_manager.commits.load(Ordering::SeqCst), 0);
    assert_eq!(engine.storage_manager.rollbacks.load(Ordering::SeqCst), 1);
    assert_eq!(
        engine
            .storage_manager
            .transactions_dropped
            .load(Ordering::SeqCst),
        1
    );
    // The unopened commit gate cannot block reuse after the aborted guard cleaned up.
    let tx = ready(connection.begin_transaction()).unwrap();
    ready(tx.rollback()).unwrap();
}

#[test]
fn test_delivery_error_after_commit_transfer_cannot_veto_or_repeat_completion() {
    for outcome in [Outcome::Success, Outcome::Error, Outcome::Pending] {
        let gate = Arc::new(AtomicBool::new(false));
        let engine = engine(MockStorage {
            commit: outcome,
            commit_ready: Some(gate.clone()),
            ..Default::default()
        });
        let mut connection = ready(engine.connect()).unwrap();
        let mut tx = ready(connection.begin_transaction()).unwrap();
        crate::execution::corrupt_next_result();
        let ResultSet::Rows(mut result) = ready(tx.execute("SELECT 1", &[])).unwrap() else {
            panic!()
        };
        let mut completion = Box::pin(tx.commit());
        assert!(
            completion
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert_eq!(engine.storage_manager.commits.load(Ordering::SeqCst), 1);
        assert_eq!(
            engine
                .storage_manager
                .transactions_dropped
                .load(Ordering::SeqCst),
            0
        );
        assert!(next_result(&mut result).unwrap().is_err());
        assert!(next_result(&mut result).is_none());
        match outcome {
            Outcome::Pending => drop(completion), // Cancel the polled public guard's commit.
            Outcome::Success | Outcome::Error => {
                gate.store(true, Ordering::Release);
                let answer = ready(completion);
                if matches!(outcome, Outcome::Success) {
                    answer.unwrap();
                } else {
                    assert_eq!(answer, Err(super::failure()));
                }
            }
        }
        assert_eq!(engine.storage_manager.commits.load(Ordering::SeqCst), 1);
        assert_eq!(engine.storage_manager.rollbacks.load(Ordering::SeqCst), 0);
        assert_eq!(
            engine
                .storage_manager
                .transactions_dropped
                .load(Ordering::SeqCst),
            1
        );
        if matches!(outcome, Outcome::Success) {
            let mut tx = ready(connection.begin_transaction()).unwrap();
            assert!(ready(tx.execute("SELECT 2", &[])).is_ok());
            ready(tx.rollback()).unwrap();
        } else {
            assert!(matches!(
                ready(connection.execute("SELECT 2", &[])),
                Err(ExecutionError::ConnectionLost(_))
            ));
        }
        drop(connection);
        assert_eq!(
            engine.storage_manager.rollbacks.load(Ordering::SeqCst),
            usize::from(matches!(outcome, Outcome::Success))
        );
    }
}
