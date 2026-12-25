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

Query execution, type checking, optimization, DDL coordination, and view expansion
remain future work; the connection's `execute` method is still a scaffold.
