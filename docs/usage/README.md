# Database usage

The local engine executes a single-table SQL subset over serial memory or paged
file storage. The shared client, transaction and result APIs are implemented.
See [supported SQL](../design/sql_preparation.md) for syntax and limitations.

## Embedded application

Configure storage when constructing the engine. `create` requires a new file;
use `open` for an existing database. The default file cache holds 64 pages.
For volatile storage, replace the file provider with
`in_memory_storage::serial::SerialStorageManager::new()`.

The following operations run inside an async function with a fallible return:

```rust,ignore
use engine::{Client, connection::Executable, helpers::{ResultSet, Value}};
use file_storage::FileStorageManager;
use futures::StreamExt;
use local_engine::LocalEngine;

let client = Client::new(LocalEngine::new(FileStorageManager::create("my.db")?));
let mut conn = client.connect().await?;
conn.execute(
    "CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(80) UNIQUE)",
    &[],
).await?;
conn.execute("CREATE INDEX users_id ON users(id)", &[]).await?;
conn.execute(
    "INSERT INTO users VALUES (?, ?)",
    &[Value::Int(42), Value::String("Ada".into())],
).await?;

if let ResultSet::Rows(mut rows) = conn.execute(
    "SELECT name FROM users WHERE id = $1", &[Value::Int(42)],
).await? {
    // Metadata is available even for an empty result.
    for column in rows.columns() {
        println!("{}: {:?}", column.name, column.data_type);
    }
    while let Some(row) = rows.next().await {
        println!("{:?}", row?);
    }
}

let mut tx = conn.begin_transaction().await?;
tx.execute("UPDATE users SET name = ? WHERE id = ?",
    &[Value::String("Ada Lovelace".into()), Value::Int(42)],
).await?;
tx.commit().await?; // rollback().await also consumes the guard.
drop(conn);
drop(client); // Releases the file lock after all storage handles/cursors drop.
```

Execution returns `ResultSet::Rows(RowSet)`,
`ResultSet::DMLSuccess { affected_rows }`, or `ResultSet::DDLSuccess`.
Rows are owned snapshots spooled to temporary files. They do not borrow their
session, and may outlive their connection or originating transaction. Autocommit
finishes before returning a result. `RowSet::close()` or dropping it releases its
temporary file; a delivery failure cannot undo a completed commit.

A transaction exclusively borrows its connection. Any SQL statement error leaves
an explicit transaction aborted and requiring rollback; dropping an unfinished
guard requests rollback. Autocommit failures roll back before session reuse.
Connections release resources on drop; there is no explicit fallible close API.

Both bundled local providers use serializable execution by holding one database
lock for the entire transaction, including reads. Other sessions wait for its
commit, rollback or drop; long-lived/read-only transactions block writers too.
Drive the owning transaction to completion before awaiting another session's
blocked acquisition on the same task. There is no FIFO, built-in timeout,
deadlock detection or automatic retry. After cancelled startup, open a fresh
session; reconcile an uncertain commit before retrying a write. See the
[isolation and retry policy](../design/transactions_recovery.md#verified-schedules-and-retry-policy-32)
for the tested schedules and limits. Independent databases have independent locks;
file-manager clones share one database's lock.

Parameters remain separate from SQL. Use either `?` in source order or contiguous
numbered `$1`, `$2`, ... parameters, which may repeat. Styles cannot mix. Scalar
values use `Value`, including `Value::Null`. Values cannot stand in for identifiers.

For a runnable create/write/read/rollback/reopen example, use a new path:

```sh
cargo run -p file-storage --example embedded -- /tmp/my-new-database.db
```

See [file storage](../../file-storage/README.md) for locking, recovery and memory
limits. The example leaves the database file at the supplied path.

## Standalone and remote execution

Start `cargo run -p database-server -- --memory` and wait for the server's
`LISTENING` line. In a second terminal, run
`cargo run -p database-server --example client`. The example creates its own
table in a transaction and rolls back after the query. See the
[server guide](../../server/README.md) for file storage, TLS and tokens.
The [gRPC bindings](../../grpc/README.md) and [protocol library](../../protocol/README.md)
build with a bundled Protobuf compiler.

The [remote engine](../../remote-engine/README.md) accepts a connector.
With a compatible service already running, use a Tokio runtime with timers
enabled and provide a configured channel. This example assumes a plaintext
loopback service and an existing `users` table.

```rust,ignore
use database_grpc::GrpcConnector;
use engine::{Client, connection::Executable, helpers::Value};
use remote_engine::RemoteEngine;
use tonic::transport::Endpoint;

let channel = Endpoint::from_static("http://127.0.0.1:50051").connect().await?;
let client = Client::new(RemoteEngine::new(GrpcConnector::new(channel)));
let mut connection = client.connect().await?;
let mut tx = connection.begin_transaction().await?;
tx.execute("DELETE FROM users WHERE id = ?", &[Value::Int(42)]).await?;
tx.rollback().await?;
```

An explicit rollback waits for confirmation. Dropping the guard queues
rollback and later operations wait for that cleanup. A lost commit confirmation
leaves the outcome uncertain. Reconcile it before retrying a write.

Run `cargo test -p remote-engine -p database-grpc -p database-server` for a
JSON Lines connector, gRPC bindings and end-to-end tests. The tests start
their own services on OS-assigned loopback ports.

## Implementing a storage provider

The provider interface is `local_engine::storage`, split into catalog reads,
schema writes, row reads/writes and transactions. See the
[storage API](../design/storage_api.md). Creation inputs receive stable IDs from
storage; catalog lookups return `Result<Option<_>, StorageError>`.
`CatalogRead::resolve_index` resolves the database-wide index namespace, while
`get_index` reads its metadata. Physical lookups validate `IndexSearch` against
`IndexAccess`, returning explicit errors for unsupported requests.

Recoverable storage errors leave prior transaction work intact. Fatal `Conflict`
and `Unusable` errors require transaction cleanup. A SQL statement spanning
multiple storage operations relies on transaction rollback on failure. Providers
must maintain indexes during every row mutation and preserve key enforcement
when an independent user-visible index is dropped. Defaults, checks, foreign keys
and executable view definitions remain deferred in both bundled providers.
