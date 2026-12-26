# Local Engine SQL DB

The internal storage API is drafted in [`src/storage.rs`](src/storage.rs).
See the [design document](../docs/design/local_sql_db.md) for current signatures,
transaction failure policy, and remaining catalog contracts.

Storage managers expose a concrete transaction type. Connections can retain it
across statements; commit and rollback consume it. Any statement failure leaves
an explicit transaction aborted and requiring rollback. Autocommit failures roll
back before the session can be reused.
See the [#29 design](../docs/design/transactions_recovery.md) for the selected
serial isolation, cancellation/cleanup rules and remaining verification. The
[shared lifecycle tests](../file-storage/tests/transaction_lifecycle.rs) exercise
real memory/file providers; local execution tests cover delivery failures before
and after commit ownership transfer without duplicate cleanup.

Both bundled providers serialize entire transactions, including reads and catalog
preparation. The [#32 isolation suite](../file-storage/tests/isolation.rs) verifies
controlled multi-session anomalies, transactional schema/index visibility,
snapshots, waiter progress and cross-thread ordering. Waiting has no built-in
timeout, fairness or automatic-retry guarantee.

SQL preparation uses `sqlparser` and returns engine-owned statements through
`query::prepare_query`. `query::prepare_query_with_catalog` additionally validates
DQL/DML relation and column names through the active storage transaction. Call
`PreparedQuery::validate_parameters` before execution to check supplied values.
See [supported SQL and preparation contracts](../docs/design/sql_preparation.md).

`Client::new(LocalEngine::new(storage))` now executes the supported single-table
SQL subset through connections and explicit transaction guards. Execution checks
expression types, applies SQL NULL logic, assembles complete rows, and performs
batched storage writes. SELECT results expose ordered metadata through
`RowSet::columns()`, even when empty. Rows are spooled to private temporary files
and delivered one at a time after successful execution (and autocommit).
ORDER BY uses bounded batches and external merging. Closing/dropping a result
releases its file immediately; no runtime or blocked producer is retained.

See [execution behavior and limits](../docs/design/sql_preparation.md#execution)
and the [end-to-end in-memory tests](../in-memory-storage/tests/sql_execution.rs).
The [result delivery design](../docs/design/result_delivery.md) specifies memory
bounds, session reuse, cancellation, and delivery failures for #17 and #18.
CREATE TABLE supports PRIMARY KEY and UNIQUE, including named/composite keys.
CREATE [UNIQUE] INDEX and DROP INDEX resolve database-wide index names. SELECT can
use exact, equality-prefix and range lookups and rechecks the full predicate.
Both backends publish row and index snapshots together. Joins, aggregates,
cost-based optimization and view expansion remain deferred.
