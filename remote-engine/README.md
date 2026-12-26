# Remote engine

`RemoteEngine<C>` implements `engine::engine::Engine`. Construct a client with
`Client::new(RemoteEngine::new(connector))`. Each `connect().await` opens a
distinct logical session. Application code uses the same connections,
transaction guards, parameters and owned results as an embedded client.

The [gRPC connector](../grpc/README.md) lives in a separate crate. This library
depends only on `engine` and `async-trait`. The [JSON Lines test](tests/json_lines.rs)
implements a second protocol over an in-memory pipe. Run it with
`cargo test -p remote-engine`.

## Implementing a connector

Implement `Connector::open` and return an owned `RemoteSession`. Keep SQL and
parameters separate. Return engine values, errors and results. A row source
must retain its own resources so that it can outlive the connection.

The adapter closes the session if a pending begin or execute is cancelled.
Statement errors and delivery failures flag the originating transaction.
Trying to commit an aborted transaction waits for rollback and returns
`TransactionError::InvalidState` on successful cleanup.

The session owns commit and rollback from their first poll. Keep cleanup alive
if the caller stops waiting. `request_rollback` and `request_close` must return
without waiting for network I/O. Serialize later work behind cleanup and reject
reuse if confirmation fails. Never replay an uncertain write. See the
[lifecycle contract](../docs/design/remote_sql_db.md#connector-and-confirmed-rollback).
