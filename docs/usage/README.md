# Planned Database Usage

These examples illustrate the proposed API; the engine crate is currently a
scaffold and does not implement it yet. Types, constructors, and stream methods
below are illustrative. See the [design](../design/README.md) for ownership and
execution semantics.

## Embedded into Application

`Client<E: Engine>` is the application-facing interface. The engine is configured
at construction and creates backend-specific connection handles through its
argument-free `connect()` method. The client wraps each handle in a public
`Connection<'engine, H>`. For a local engine, `H` is `LocalConnectionHandle`, not
`LocalEngine`. Backend selection uses compile-time dispatch. Connections borrow their creating
engine and cannot outlive the client that owns it. `Engine::connect` returns the
connection wrapper directly; a backend implements `Handle<'engine>` and constructs
the wrapper with `Connection::new(handle, self)`.

See `engine/tests/api.rs` for a runnable mock backend using the current API. The
examples below still illustrate planned streaming and explicit-close refinements.

```rust,ignore
let client = Client::new(LocalEngine::open("./db").await?);
let mut conn = client.connect().await?;

// Execute parameterized SQL in autocommit mode; preparation is internal.
{
    let result = conn.execute(
        "SELECT name FROM users WHERE id = ?",
        &[Value::from(42)],
    ).await?;

    if let ExecutionResult::Rows(mut rows) = result {
        // Column names and SQL types are available even if no rows are returned.
        for column in rows.columns() {
            println!("{}: {:?}", column.name, column.sql_type);
        }
        // Each item is fallible; no total row count is promised upfront.
        while let Some(row) = rows.next().await {
            let tuple = row?;
            println!("{tuple:?}");
        }
    }
} // Release the result's borrow before using conn again.

async fn do_work<H: ConnectionHandle>(
    tx: &mut Transaction<'_, H>,
) -> Result<(), Error> {
    let result = tx.execute(
        "UPDATE users SET name = ? WHERE id = ?",
        &[Value::from("Aditya Rao"), Value::from(42)],
    ).await?;
    if let ExecutionResult::Command(CommandResult::RowsAffected(count)) = result {
        println!("Updated {count} rows");
    }
    Ok(())
}

let mut tx = conn.begin_transaction().await?;
match do_work(&mut tx).await {
    Ok(()) => tx.commit().await?,
    Err(error) => {
        tx.rollback().await?;
        return Err(error);
    }
}

// Commit/rollback consumes the transaction and releases the connection borrow.
{
    let result = conn.execute("CREATE TABLE notes (id INT)", &[]).await?;
    if let ExecutionResult::Command(CommandResult::DdlSuccess) = result {
        println!("Table created");
    }
}
conn.close().await?;
```

`ConnectionHandle` is the internal backend abstraction; the generic helper above
illustrates the type relationship rather than a finalized public trait bound.
A helper specialized to the local backend can instead accept
`&mut Transaction<'_, LocalConnectionHandle>`.

`execute` accepts `&str` and `&[Value]`. `Value` represents supported SQL scalar
types, including NULL. Each `?` binds one value in source order; values are never
interpolated into SQL. An explicit `prepare` method is omitted initially; reusable
statement handles or internal caching can be added later.

A transaction exclusively borrows its connection. Its row streams also borrow the
transaction, so consume or drop each stream before committing or rolling back.
Dropping an unfinished transaction arranges rollback before session reuse; async
cleanup is the backend's responsibility. Autocommit row streams commit on
successful completion; abandoned streams require backend cleanup before reuse.
Execution and streaming errors are propagated as Rust `Result` errors.

Explicit `close(self)` consumes a connection and allows cleanup errors to be
reported. Dropping a connection also releases resources and arranges cleanup;
it does not implicitly commit an unfinished explicit transaction.

## Standalone

The planned standalone server embeds the local engine and exposes it over a
network protocol. It creates a local connection for each connected client session.
A future command might look like:

```bash
database start
```

There is currently no application binary implementing this command.

## External Client

```rust,ignore
let client = Client::new(RemoteEngine::new("grpc://localhost:8080"));
let mut conn = client.connect().await?; // Connection<RemoteConnectionHandle>
{
    let result = conn.execute(
        "SELECT * FROM users WHERE id = ?",
        &[Value::from(42)],
    ).await?;
    if let ExecutionResult::Rows(mut rows) = result {
        while let Some(row) = rows.next().await {
            println!("{:?}", row?);
        }
    }
}
conn.close().await?;
```

The remote handle owns a network session. SQL and separately encoded parameters
are sent to the server, whose local connection performs preparation and execution.
Transaction state belongs to that session. Local and remote connections expose
the same wrapper API; the URL and transport API are illustrative.

## Implementing a storage provider

The current provider interface lives in `local_engine::storage`. See the
[current storage API](../design/storage_api.md) for its capability traits and
creation sequence. Inputs use `schema::{CreateTable, CreateIndex, CreateView}`;
assigned IDs appear in returned metadata. Renames use `TableAlteration`.
Catalog lookups return `Result<Option<_>, StorageError>` and row streams yield
storage errors independently of public query execution errors. Providers validate
`rows::IndexSearch` against `schema::IndexAccess` and return explicit unsupported
errors rather than silently changing a lookup into a scan. Both serial memory
and paged file providers implement these interfaces. For working file-backed SQL,
see the [embedded example](../../file-storage/examples/embedded.rs) and
[file storage usage](../../file-storage/README.md).

Recoverable operation errors must leave a provider transaction unchanged and
usable. Fatal errors require aborted-transaction cleanup or connection invalidation;
`StorageError::aborts_transaction()` identifies fatal errors (`Conflict` and
`Unusable`). Local execution applies transaction-abort/cleanup transitions. SQL statements spanning
multiple operations need transaction rollback on failure until statement recovery
exists. See the [transaction and expression decisions](../design/storage_api.md)
for intended guarantees and known implementation gaps. Defaults/check expressions
are deferred, and view SQL fields currently describe stored definitions only.
