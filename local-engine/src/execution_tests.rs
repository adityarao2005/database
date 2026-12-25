use super::{MockStorage, Outcome, engine, ready};
use crate::*;
use std::{
    future::Future,
    sync::atomic::Ordering,
    task::{Context, Waker},
};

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
            handle.rollback_transaction().unwrap();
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
