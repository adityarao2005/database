# Local Engine SQL DB

The internal storage API is drafted in [`src/storage.rs`](src/storage.rs).
See the [design document](../docs/design/local_sql_db.md) for current signatures,
transaction failure policy, and remaining catalog contracts.

Storage managers expose a concrete transaction type. Connections can retain it
across statements; commit and rollback consume it. Any statement failure leaves
an explicit transaction aborted and requiring rollback. Autocommit failures roll
back before the session can be reused.

SQL preparation uses `sqlparser` and returns engine-owned statements through
`query::prepare_query`. `query::prepare_query_with_catalog` additionally validates
DQL/DML relation and column names through the active storage transaction. Call
`PreparedQuery::validate_parameters` before execution to check supplied values.
See [supported SQL and preparation contracts](../docs/design/sql_preparation.md).

`Client::new(LocalEngine::new(storage))` now executes the supported single-table
SQL subset through connections and explicit transaction guards. Execution checks
expression types, applies SQL NULL logic, assembles complete rows, and performs
batched storage writes. SELECT results are materialized and returned through the
public row receiver after successful execution (and commit in autocommit mode).

See [execution behavior and limits](../docs/design/sql_preparation.md#execution)
and the [end-to-end in-memory tests](../in-memory-storage/tests/sql_execution.rs).
Joins, aggregates, index lookup by SQL name, and view expansion remain deferred.
