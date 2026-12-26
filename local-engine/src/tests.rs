use super::*;
use crate::storage::{
    StorageError,
    schema::{CreateIndex, CreateView, TableAlteration},
};
use crate::storage::{
    catalog::{CatalogObjectId, CatalogRead, RelationId},
    rows::{IndexSearch, RowRead, RowStream, RowWrite},
    schema::{
        ColumnDefinition, CreateTable, IndexDefinition, SchemaWrite, TableDefinition,
        ViewDefinition, constraints::CreateConstraint,
    },
};
use std::{
    future::{Future, pending},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll, Waker},
};

#[path = "execution_tests.rs"]
mod execution_tests;

#[derive(Clone, Copy, Default)]
enum Outcome {
    #[default]
    Success,
    Error,
    Pending,
}
#[derive(Default)]
struct MockStorage {
    begin: Outcome,
    commit: Outcome,
    rollback: Outcome,
    scan: Outcome,
    scan_rows: usize,
    scan_error_after: Option<usize>,
    scanned: Arc<AtomicUsize>,
    scans_dropped: Arc<AtomicUsize>,
    begins: AtomicUsize,
    commits: Arc<AtomicUsize>,
    rollbacks: Arc<AtomicUsize>,
    commit_ready: Option<Arc<AtomicBool>>,
    transactions_dropped: Arc<AtomicUsize>,
}
struct MockTx {
    commit: Outcome,
    rollback: Outcome,
    scan: Outcome,
    scan_rows: usize,
    scan_error_after: Option<usize>,
    scanned: Arc<AtomicUsize>,
    scans_dropped: Arc<AtomicUsize>,
    commits: Arc<AtomicUsize>,
    rollbacks: Arc<AtomicUsize>,
    commit_ready: Option<Arc<AtomicBool>>,
    transactions_dropped: Arc<AtomicUsize>,
}
impl Drop for MockTx {
    fn drop(&mut self) {
        self.transactions_dropped.fetch_add(1, Ordering::SeqCst);
    }
}

fn failure() -> TransactionError {
    TransactionError::Backend("injected failure".into())
}
#[async_trait]
impl StorageManager for MockStorage {
    type TableId = ();
    type IndexId = ();
    type RowId = ();
    type ViewId = ();
    type ColumnId = ();
    type ConstraintId = ();
    type Tx = MockTx;
    async fn begin_transaction(&self) -> Result<MockTx, TransactionError> {
        self.begins.fetch_add(1, Ordering::SeqCst);
        match self.begin {
            Outcome::Error => return Err(failure()),
            Outcome::Pending => return pending().await,
            Outcome::Success => {}
        }
        Ok(MockTx {
            commit: self.commit,
            rollback: self.rollback,
            scan: self.scan,
            scan_rows: self.scan_rows,
            scan_error_after: self.scan_error_after,
            scanned: self.scanned.clone(),
            scans_dropped: self.scans_dropped.clone(),
            commits: self.commits.clone(),
            rollbacks: self.rollbacks.clone(),
            commit_ready: self.commit_ready.clone(),
            transactions_dropped: self.transactions_dropped.clone(),
        })
    }
}
#[async_trait]
#[allow(unused_variables)]
impl CatalogRead<MockStorage> for MockTx {
    async fn resolve_relation(
        &self,
        name: &str,
    ) -> Result<Option<RelationId<MockStorage>>, StorageError> {
        Ok((name == "t").then_some(RelationId::Table(())))
    }
    async fn get_table(
        &self,
        id: (),
    ) -> Result<Option<TableDefinition<MockStorage>>, StorageError> {
        Ok(Some(TableDefinition {
            id: (),
            name: "t".into(),
            columns: vec![ColumnDefinition {
                id: (),
                spec: crate::storage::schema::ColumnSpec {
                    name: "id".into(),
                    data_type: engine::helpers::DataType::Int,
                    is_nullable: true,
                },
            }]
            .into(),
            indexes: Arc::new([]),
            constraints: Arc::new([]),
        }))
    }
    async fn get_index(
        &self,
        id: (),
    ) -> Result<Option<IndexDefinition<MockStorage>>, StorageError> {
        unreachable!("not used by transaction lifecycle tests")
    }
    async fn get_column(
        &self,
        table_id: (),
        id: (),
    ) -> Result<Option<ColumnDefinition<MockStorage>>, StorageError> {
        unreachable!("not used by transaction lifecycle tests")
    }
    async fn get_view(&self, id: ()) -> Result<Option<ViewDefinition<MockStorage>>, StorageError> {
        unreachable!("not used by transaction lifecycle tests")
    }
    async fn get_dependents(
        &self,
        id: CatalogObjectId<MockStorage>,
    ) -> Result<Vec<CatalogObjectId<MockStorage>>, StorageError> {
        unreachable!("not used by transaction lifecycle tests")
    }
}

#[async_trait]
#[allow(unused_variables)]
impl SchemaWrite<MockStorage> for MockTx {
    async fn create_table(&mut self, definition: CreateTable) -> Result<(), StorageError> {
        unreachable!("not used by transaction lifecycle tests")
    }
    async fn create_constraint(
        &mut self,
        table_id: (),
        definition: CreateConstraint<MockStorage>,
    ) -> Result<(), StorageError> {
        unreachable!("not used by transaction lifecycle tests")
    }
    async fn drop_constraint(&mut self, table_id: (), id: ()) -> Result<(), StorageError> {
        unreachable!("not used by transaction lifecycle tests")
    }
    async fn alter_table(
        &mut self,
        id: (),
        alteration: TableAlteration<MockStorage>,
    ) -> Result<(), StorageError> {
        unreachable!("not used by transaction lifecycle tests")
    }
    async fn drop_table(&mut self, id: ()) -> Result<(), StorageError> {
        unreachable!("not used by transaction lifecycle tests")
    }
    async fn create_index(
        &mut self,
        definition: CreateIndex<MockStorage>,
    ) -> Result<(), StorageError> {
        unreachable!("not used by transaction lifecycle tests")
    }
    async fn drop_index(&mut self, id: ()) -> Result<(), StorageError> {
        unreachable!("not used by transaction lifecycle tests")
    }
    async fn replace_view(&mut self, id: (), definition: CreateView) -> Result<(), StorageError> {
        unreachable!("not used by transaction lifecycle tests")
    }
    async fn create_view(&mut self, definition: CreateView) -> Result<(), StorageError> {
        unreachable!("not used by transaction lifecycle tests")
    }
    async fn drop_view(&mut self, id: ()) -> Result<(), StorageError> {
        unreachable!("not used by transaction lifecycle tests")
    }
}

#[async_trait]
#[allow(unused_variables)]
impl RowRead<MockStorage> for MockTx {
    async fn scan(&self, id: ()) -> Result<RowStream<MockStorage>, StorageError> {
        match self.scan {
            Outcome::Pending => pending().await,
            Outcome::Error => Err(StorageError::Unusable("injected scan failure".into())),
            Outcome::Success => Ok(Box::pin(TestRows {
                rows: self.scan_rows,
                error_after: self.scan_error_after,
                position: 0,
                scanned: self.scanned.clone(),
                dropped: self.scans_dropped.clone(),
            })),
        }
    }
    async fn lookup(
        &self,
        id: (),
        search: IndexSearch,
    ) -> Result<RowStream<MockStorage>, StorageError> {
        unreachable!("not used by transaction lifecycle tests")
    }
}

struct TestRows {
    rows: usize,
    error_after: Option<usize>,
    position: usize,
    scanned: Arc<AtomicUsize>,
    dropped: Arc<AtomicUsize>,
}
impl Drop for TestRows {
    fn drop(&mut self) {
        self.dropped.fetch_add(1, Ordering::SeqCst);
    }
}
impl futures_core::Stream for TestRows {
    type Item = Result<crate::storage::rows::Row<MockStorage>, StorageError>;
    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        self.scanned.fetch_add(1, Ordering::SeqCst);
        if self.error_after == Some(self.position) {
            self.error_after = None;
            return Poll::Ready(Some(Err(StorageError::Unusable(
                "injected row failure".into(),
            ))));
        }
        if self.position == self.rows {
            return Poll::Ready(None);
        }
        self.position += 1;
        Poll::Ready(Some(Ok(crate::storage::rows::Row {
            columns: Arc::new([]),
            values: vec![Value::Int(self.position as i64)],
            row_id: (),
        })))
    }
}

#[async_trait]
#[allow(unused_variables)]
impl RowWrite<MockStorage> for MockTx {
    async fn delete(&mut self, table_id: (), row_ids: &[()]) -> Result<(), StorageError> {
        unreachable!("not used by transaction lifecycle tests")
    }
    async fn insert(&mut self, table_id: (), values: &[&[Value]]) -> Result<Vec<()>, StorageError> {
        unreachable!("not used by transaction lifecycle tests")
    }
    async fn update(
        &mut self,
        table_id: (),
        updates: &[((), &[Value])],
    ) -> Result<(), StorageError> {
        unreachable!("not used by transaction lifecycle tests")
    }
}

#[async_trait]
impl Transaction<MockStorage> for MockTx {
    async fn commit(self) -> Result<(), TransactionError> {
        self.commits.fetch_add(1, Ordering::SeqCst);
        if let Some(ready) = &self.commit_ready {
            // Tests explicitly poll the observer again after opening this gate.
            std::future::poll_fn(|_| {
                if ready.load(Ordering::Acquire) {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
            .await;
        }
        match self.commit {
            Outcome::Success => Ok(()),
            Outcome::Error => Err(failure()),
            Outcome::Pending => pending().await,
        }
    }
    fn rollback(self) -> Result<(), TransactionError> {
        self.rollbacks.fetch_add(1, Ordering::SeqCst);
        match self.rollback {
            Outcome::Success => Ok(()),
            Outcome::Error => Err(failure()),
            Outcome::Pending => unreachable!(),
        }
    }
}
fn ready<F: Future>(future: F) -> F::Output {
    match std::pin::pin!(future)
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    {
        Poll::Ready(value) => value,
        Poll::Pending => panic!("expected immediate completion"),
    }
}
fn engine(storage: MockStorage) -> LocalEngine<MockStorage> {
    LocalEngine::new(storage)
}
fn assert_unusable(handle: &mut LocalConnectionHandle<'_, MockStorage>) {
    assert!(matches!(
        handle.current_transaction,
        TransactionState::Unusable
    ));
    assert!(matches!(
        ready(handle.begin_transaction()),
        Err(TransactionError::InvalidState(_))
    ));
    assert!(matches!(
        ready(handle.commit_transaction()),
        Err(TransactionError::InvalidState(_))
    ));
    assert!(matches!(
        ready(handle.rollback_transaction()),
        Err(TransactionError::InvalidState(_))
    ));
    assert!(matches!(
        handle.current_transaction,
        TransactionState::Unusable
    ));
    assert_eq!(
        handle.engine.storage_manager.begins.load(Ordering::SeqCst),
        1
    );
}
#[test]
fn test_successful_completion_allows_another_transaction() {
    let engine = engine(MockStorage::default());
    let mut handle = LocalConnectionHandle::new(&engine);
    ready(handle.begin_transaction()).unwrap();
    ready(handle.commit_transaction()).unwrap();
    assert!(matches!(handle.current_transaction, TransactionState::Idle));
    ready(handle.begin_transaction()).unwrap();
    ready(handle.rollback_transaction()).unwrap();
    assert!(matches!(handle.current_transaction, TransactionState::Idle));
    ready(handle.begin_transaction()).unwrap();
    ready(handle.rollback_transaction()).unwrap();
    assert_eq!(engine.storage_manager.commits.load(Ordering::SeqCst), 1);
    assert_eq!(engine.storage_manager.rollbacks.load(Ordering::SeqCst), 2);
}
#[test]
fn test_begin_rejects_nested_transaction_without_replacing_it() {
    let engine = engine(MockStorage::default());
    let mut handle = LocalConnectionHandle::new(&engine);
    ready(handle.begin_transaction()).unwrap();
    assert!(matches!(
        ready(handle.begin_transaction()),
        Err(TransactionError::InvalidState(_))
    ));
    assert!(matches!(
        handle.current_transaction,
        TransactionState::Active(_)
    ));
    assert_eq!(engine.storage_manager.begins.load(Ordering::SeqCst), 1);
    ready(handle.rollback_transaction()).unwrap();
}
#[test]
fn test_failed_begin_preserves_idle() {
    let engine = engine(MockStorage {
        begin: Outcome::Error,
        ..Default::default()
    });
    let mut handle = LocalConnectionHandle::new(&engine);
    assert_eq!(ready(handle.begin_transaction()), Err(failure()));
    assert!(matches!(handle.current_transaction, TransactionState::Idle));
}
#[test]
fn test_completion_without_transaction_preserves_idle() {
    let engine = engine(MockStorage::default());
    let mut handle = LocalConnectionHandle::new(&engine);
    assert!(matches!(
        ready(handle.commit_transaction()),
        Err(TransactionError::InvalidState(_))
    ));
    assert!(matches!(handle.current_transaction, TransactionState::Idle));
    assert!(matches!(
        ready(handle.rollback_transaction()),
        Err(TransactionError::InvalidState(_))
    ));
    assert!(matches!(handle.current_transaction, TransactionState::Idle));
    ready(handle.begin_transaction()).unwrap();
    ready(handle.rollback_transaction()).unwrap();
    assert_eq!(engine.storage_manager.commits.load(Ordering::SeqCst), 0);
}
#[test]
fn test_failed_commit_poisons_connection_and_preserves_error() {
    let engine = engine(MockStorage {
        commit: Outcome::Error,
        ..Default::default()
    });
    let mut handle = LocalConnectionHandle::new(&engine);
    ready(handle.begin_transaction()).unwrap();
    assert_eq!(ready(handle.commit_transaction()), Err(failure()));
    assert_unusable(&mut handle);
    assert_eq!(engine.storage_manager.commits.load(Ordering::SeqCst), 1);
    assert_eq!(engine.storage_manager.rollbacks.load(Ordering::SeqCst), 0);
}
#[test]
fn test_failed_rollback_poisons_connection_and_preserves_error() {
    let engine = engine(MockStorage {
        rollback: Outcome::Error,
        ..Default::default()
    });
    let mut handle = LocalConnectionHandle::new(&engine);
    ready(handle.begin_transaction()).unwrap();
    assert_eq!(ready(handle.rollback_transaction()), Err(failure()));
    assert_unusable(&mut handle);
    assert_eq!(engine.storage_manager.rollbacks.load(Ordering::SeqCst), 1);
}
#[test]
fn test_failing_drop_cleanup_prevents_reuse() {
    let engine = engine(MockStorage {
        rollback: Outcome::Error,
        ..Default::default()
    });
    let mut connection = ready(engine.connect()).unwrap();
    let tx = ready(connection.begin_transaction()).unwrap();
    drop(tx);
    assert!(matches!(
        ready(connection.execute("SELECT 1", &[])),
        Err(ExecutionError::ConnectionLost(_))
    ));
    drop(connection);
    assert_eq!(engine.storage_manager.begins.load(Ordering::SeqCst), 1);
    assert_eq!(engine.storage_manager.rollbacks.load(Ordering::SeqCst), 1);
}
#[test]
fn test_cancelled_pending_commit_leaves_connection_unusable() {
    let engine = engine(MockStorage {
        commit: Outcome::Pending,
        ..Default::default()
    });
    let mut handle = LocalConnectionHandle::new(&engine);
    ready(handle.begin_transaction()).unwrap();
    {
        let mut commit = Box::pin(handle.commit_transaction());
        assert!(
            commit
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        // Dropping the polled future releases its mutable borrow of the handle.
    }
    assert_unusable(&mut handle);
    assert_eq!(engine.storage_manager.commits.load(Ordering::SeqCst), 1);
    assert_eq!(engine.storage_manager.rollbacks.load(Ordering::SeqCst), 0);
}
#[test]
fn test_unpolled_handle_completions_leave_transaction_for_drop_cleanup() {
    let engine = engine(MockStorage::default());
    let mut handle = LocalConnectionHandle::new(&engine);
    ready(handle.begin_transaction()).unwrap();
    drop(handle.commit_transaction());
    drop(handle.rollback_transaction());
    assert!(matches!(
        handle.current_transaction,
        TransactionState::Active(_)
    ));
    assert_eq!(engine.storage_manager.commits.load(Ordering::SeqCst), 0);
    assert_eq!(engine.storage_manager.rollbacks.load(Ordering::SeqCst), 0);
    handle.request_rollback();
    handle.request_rollback();
    assert_eq!(engine.storage_manager.rollbacks.load(Ordering::SeqCst), 1);
    assert!(matches!(handle.current_transaction, TransactionState::Idle));
}

#[test]
fn test_exact_lookup_requires_full_nonempty_key() {
    use crate::storage::schema::IndexAccess;
    for count in [0, 1, 3] {
        let search = IndexSearch::Exact {
            key: vec![Value::Int(5), Value::Int(6)],
        };
        assert!(matches!(
            search.validate(IndexAccess::Exact, count),
            Err(StorageError::InvalidInput(_))
        ));
    }
    let search = IndexSearch::Exact {
        key: vec![Value::Int(5), Value::Int(6)],
    };
    assert_eq!(search.validate(IndexAccess::Exact, 2), Ok(()));
    assert_eq!(search.validate(IndexAccess::Ordered, 2), Ok(()));
}

#[test]
fn test_range_lookup_requires_ordered_access_and_a_next_column() {
    use crate::storage::schema::IndexAccess;
    use std::ops::Bound;
    let search = IndexSearch::PrefixRange {
        prefix: vec![Value::Int(5)],
        lower: Bound::Excluded(Value::Int(5)),
        upper: Bound::Unbounded,
    };
    assert!(matches!(
        search.validate(IndexAccess::Exact, 3),
        Err(StorageError::UnsupportedOperation(_))
    ));
    assert!(matches!(
        search.validate(IndexAccess::Ordered, 1),
        Err(StorageError::InvalidInput(_))
    ));
    assert_eq!(search.validate(IndexAccess::Ordered, 3), Ok(()));
    let leading_range = IndexSearch::PrefixRange {
        prefix: vec![],
        lower: Bound::Unbounded,
        upper: Bound::Included(Value::Int(9)),
    };
    assert_eq!(leading_range.validate(IndexAccess::Ordered, 3), Ok(()));
}

#[test]
fn test_null_lookup_components_are_explicitly_unsupported() {
    use crate::storage::schema::IndexAccess;
    use std::ops::Bound;
    let searches = [
        IndexSearch::Exact {
            key: vec![Value::Null],
        },
        IndexSearch::PrefixRange {
            prefix: vec![Value::Null],
            lower: Bound::Unbounded,
            upper: Bound::Unbounded,
        },
        IndexSearch::PrefixRange {
            prefix: vec![],
            lower: Bound::Included(Value::Null),
            upper: Bound::Unbounded,
        },
        IndexSearch::PrefixRange {
            prefix: vec![],
            lower: Bound::Unbounded,
            upper: Bound::Excluded(Value::Null),
        },
    ];
    for search in searches {
        assert!(matches!(
            search.validate(
                IndexAccess::Ordered,
                if matches!(search, IndexSearch::Exact { .. }) {
                    1
                } else {
                    2
                }
            ),
            Err(StorageError::UnsupportedOperation(_))
        ));
    }
}

#[test]
fn test_nonfinite_lookup_values_are_invalid() {
    use crate::storage::schema::IndexAccess;
    for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let search = IndexSearch::Exact {
            key: vec![Value::Float(value)],
        };
        assert!(matches!(
            search.validate(IndexAccess::Exact, 1),
            Err(StorageError::InvalidInput(_))
        ));
    }
}

// Construct the aborted state directly to test completion independently of SQL.
fn abort(handle: &mut LocalConnectionHandle<'_, MockStorage>) {
    let TransactionState::Active(tx) =
        std::mem::replace(&mut handle.current_transaction, TransactionState::Unusable)
    else {
        panic!("expected active transaction")
    };
    handle.current_transaction = TransactionState::Aborted(tx);
}

#[test]
fn test_aborted_transaction_rejects_begin_and_commit_rolls_back() {
    let engine = engine(MockStorage::default());
    let mut handle = LocalConnectionHandle::new(&engine);
    ready(handle.begin_transaction()).unwrap();
    abort(&mut handle);
    assert!(matches!(
        ready(handle.begin_transaction()),
        Err(TransactionError::InvalidState(_))
    ));
    assert!(matches!(
        ready(handle.commit_transaction()),
        Err(TransactionError::InvalidState(_))
    ));
    assert_eq!(engine.storage_manager.begins.load(Ordering::SeqCst), 1);
    assert_eq!(engine.storage_manager.commits.load(Ordering::SeqCst), 0);
    assert!(matches!(handle.current_transaction, TransactionState::Idle));
    assert_eq!(engine.storage_manager.rollbacks.load(Ordering::SeqCst), 1);
    ready(handle.begin_transaction()).unwrap();
    ready(handle.rollback_transaction()).unwrap();
}

#[test]
fn test_failed_aborted_rollback_preserves_error_and_prevents_reuse() {
    let engine = engine(MockStorage {
        rollback: Outcome::Error,
        ..Default::default()
    });
    let mut handle = LocalConnectionHandle::new(&engine);
    ready(handle.begin_transaction()).unwrap();
    abort(&mut handle);
    assert_eq!(ready(handle.rollback_transaction()), Err(failure()));
    assert_unusable(&mut handle);
    assert_eq!(engine.storage_manager.rollbacks.load(Ordering::SeqCst), 1);
}

#[test]
fn test_storage_errors_define_recovery_and_preserve_diagnostics() {
    let cases = [
        (
            StorageError::UnsupportedOperation("details".into()),
            false,
            "Unsupported storage operation",
        ),
        (
            StorageError::InvalidInput("details".into()),
            false,
            "Invalid storage input",
        ),
        (
            StorageError::NotFound("details".into()),
            false,
            "Object not found",
        ),
        (
            StorageError::AlreadyExists("details".into()),
            false,
            "Object already exists",
        ),
        (
            StorageError::ConstraintViolation("details".into()),
            false,
            "Constraint violation",
        ),
        (
            StorageError::DependencyExists("details".into()),
            false,
            "Dependent objects exist",
        ),
        (
            StorageError::Conflict("details".into()),
            true,
            "Storage conflict",
        ),
        (
            StorageError::Unusable("details".into()),
            true,
            "Storage transaction unusable",
        ),
    ];
    for (error, aborts, label) in cases {
        assert_eq!(error.aborts_transaction(), aborts);
        let source: &dyn std::error::Error = &error;
        assert_eq!(source.to_string(), format!("{label}: details"));
        assert!(source.source().is_none());
    }
}

#[test]
fn test_range_lookup_validates_both_bounds_and_nonfinite_prefix_values() {
    use crate::storage::schema::IndexAccess;
    use std::ops::Bound;
    for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        for search in [
            IndexSearch::PrefixRange {
                prefix: vec![Value::Float(value)],
                lower: Bound::Unbounded,
                upper: Bound::Unbounded,
            },
            IndexSearch::PrefixRange {
                prefix: vec![],
                lower: Bound::Excluded(Value::Float(value)),
                upper: Bound::Unbounded,
            },
            IndexSearch::PrefixRange {
                prefix: vec![],
                lower: Bound::Unbounded,
                upper: Bound::Included(Value::Float(value)),
            },
        ] {
            assert!(matches!(
                search.validate(IndexAccess::Ordered, 2),
                Err(StorageError::InvalidInput(_))
            ));
        }
    }
    for lower in [
        Bound::Included(Value::Int(1)),
        Bound::Excluded(Value::Int(1)),
        Bound::Unbounded,
    ] {
        let search = IndexSearch::PrefixRange {
            prefix: vec![],
            lower,
            upper: Bound::Excluded(Value::Int(9)),
        };
        assert_eq!(search.validate(IndexAccess::Ordered, 1), Ok(()));
    }
    let search = IndexSearch::PrefixRange {
        prefix: vec![Value::Int(1), Value::Int(2)],
        lower: Bound::Unbounded,
        upper: Bound::Unbounded,
    };
    assert!(matches!(
        search.validate(IndexAccess::Ordered, 1),
        Err(StorageError::InvalidInput(_))
    ));
    assert!(matches!(
        search.validate(IndexAccess::Ordered, 0),
        Err(StorageError::InvalidInput(_))
    ));
    assert!(matches!(
        IndexSearch::Exact { key: vec![] }.validate(IndexAccess::Exact, 1),
        Err(StorageError::InvalidInput(_))
    ));
}
