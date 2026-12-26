# Design of the Database

## Implementation status

The `engine` crate now provides the generic `Client<E>`, `Engine`,
`Connection<H>`, `ConnectionHandle`, `Executable`, and `Transaction` API.
`local-engine` prepares and executes a single-table SQL subset over pluggable
storage; `in-memory-storage` provides a serial implementation and `file-storage`
provides paged persistence with a bounded buffer pool. See the
[file storage design](./file_storage.md) for publication, locking and durability
limits. Interrupted commits recover through alternating commit roots; remote execution remains deferred. The diagrams below describe the intended
architecture; backend-specific classes may still be design targets.

The [#35 remote design](./remote_sql_db.md) proposes a gRPC/Protobuf exporter around
the embedded engine and a generic `RemoteEngine<Connector>`, with a
[candidate schema](./proto/database_v1.proto). It remains a design draft; the
codec, connector, exporter and server are the next implementation tasks.

Current execution returns `ResultSet` values with owned row cursors and column
metadata. Local results use bounded temporary-file spooling. Operation-specific
errors live in `helpers::errors`. Borrowing row streams
from their executing session and a fallible explicit connection-close API remain
future work. Generate the Rust API reference with `cargo doc --workspace --no-deps`.

The [transaction, recovery and concurrent-session design](./transactions_recovery.md)
records the #29 review baseline, current implementation evidence and remaining
#30–#33 verification. It takes precedence over older concurrency sketches.

## Interaction between User and Database

The user can interact with the database as shown below:

```mermaid
flowchart LR
    User[User] --> |client| Access{Access Database}
    Access --> Embed[Embedded into Program]
    Access --> Standalone[Standalone Program]
    Access --> NetworkClient[Network Client]
    NetworkClient --> |connects to| Standalone
```

## Database Client

`Client<E: Engine>` is the application-facing database handle. It owns a
configured engine and opens independent connections. Backend configuration such as
a database path or server address is supplied when constructing the engine;
`Engine::connect(&self)` takes no additional arguments.

```mermaid
classDiagram
    class Client {
        +connect() async Connection
    }
    class Engine {
        <<trait>>
        +connect() async ConnectionHandle
    }
    class ConnectionHandle {
        <<backend trait>>
    }
    class Connection {
        +execute(sql, parameters) async ExecutionResult
        +begin_transaction() async Transaction
        +drop()
    }
    class Transaction {
        +execute(sql, parameters) async ExecutionResult
        +commit() async
        +rollback() async
    }
    Client *-- Engine
    Client --> Connection : opens
    Engine --> ConnectionHandle : creates
    Connection *-- ConnectionHandle
    Connection --> Transaction : lends mutable borrow
```

`Connection<'engine, H: ConnectionHandle>` is a public struct wrapping a backend-specific
session handle. `H` is the connection handle created by the engine, not the engine
type. For example, `Client<LocalEngine>` opens a
`Connection<LocalConnectionHandle>`, while `Client<RemoteEngine>` opens a
`Connection<RemoteConnectionHandle>`. Rust infers these types at call sites.
Dispatch is at compile time; boxed trait objects are not required.

`Engine::connect` returns the connection wrapper directly. Its lifetime borrows
`&self`, so connections cannot outlive the engine, including when its session
handle owns all its state. `Client::connect` forwards this borrow through the
engine it owns, preventing the client from being dropped first. The engine does
not store a collection of connections or forcibly close them on shutdown.
`Engine::Handle<'engine>` is a generic associated type: local and remote backend
handles may borrow engine state, or own their session state. Backends construct a
wrapper with `Connection::new(handle, self)`.

A connection is one logical session. An embedded handle references shared database
state and owns session state; a remote handle owns a network session.
`Transaction<'conn, H>` borrows `&mut Connection<H>` so other operations on that
connection are unavailable until the transaction ends. Execution through the
connection uses autocommit; execution through the transaction uses its explicit
transaction context.

## SQL String Parser

The local engine uses the upstream [`sqlparser` crate](https://docs.rs/sqlparser/),
also known as [sqlparser-rs](https://github.com/apache/datafusion-sqlparser-rs).
Preparation lowers its syntax AST into database-owned statements and expressions,
rejecting unsupported features explicitly. Storage does not depend on syntax AST
nodes. See [supported SQL](./sql_preparation.md) for the implemented subset.

`Connection::execute(sql, parameters)` delegates preparation and execution to its
backend/session. With an embedded
local engine, parsing happens in the application process. With a remote engine,
the client sends SQL to the server and the server's local engine parses it. The
server validates names and types against its catalog and may create an execution
plan. The parser itself performs syntax analysis only.

The AST remains internal to the local engine. The network protocol carries SQL
and separately encoded parameter values, rather than serialized Rust AST types.
This lets the AST evolve without making each parser change a protocol change.

```mermaid
flowchart LR
    Connection["Connection.execute(sql, parameters)"] --> Backend{"Backend"}
    Backend --> |embedded| Local["Local engine"]
    Backend --> |remote: send SQL| Server["Server session / local engine"]
    Local --> Parse["Lexer and parser: SQL to AST"]
    Server --> Parse
    Parse --> Prepare["Catalog validation and preparation"]
    Prepare --> Bind["Bind typed parameters"]
    Bind --> Execute["Execute within transaction context"]
```

### Prepared statements and parameters

Preparation accepts positional `?` placeholders or numbered `$1`, `$2`, ...
parameters. Each `?` has its own position in source order. Numbered parameters may
repeat or appear out of order, but their distinct indices must be contiguous from
one. Styles cannot mix. `SELECT name FROM users WHERE id = ? AND active = ?`
binds `[Value::Int(42), Value::Boolean(true)]`.

The public entry point is `execute(&mut self, query: &str, values: &[Value])`.
The local backend prepares SQL internally and binds values separately; it never
interpolates values into SQL. Parameter arity and context-specific types are
checked before execution. Named parameters remain unsupported.

There is no public reusable prepared-statement handle or plan cache. A future
cache would need session scoping and schema-change invalidation or revalidation.

Placeholders represent values, not identifiers, keywords, or SQL fragments.
See the [preparation design](./sql_preparation.md) for the parameter contract.

## Database Engines

The `Engine` trait creates backend-specific connection handles. Operational
methods belong to the public backend connection-handle abstraction and its transaction
support, rather than taking session and transaction IDs on `Engine`.
The public wrappers provide a consistent API over those handles.

The following simplified sketch illustrates the implemented type relationship:

```rust,ignore
#[async_trait]
trait Engine {
    type Handle<'engine>: ConnectionHandle where Self: 'engine;

    async fn connect<'engine>(
        &'engine self,
    ) -> Result<Connection<'engine, Self::Handle<'engine>>, ConnectionError>;
}

struct Connection<'engine, H: ConnectionHandle> {
    handle: H,
    // Carries the engine borrow even if H owns all its state.
    _engine: PhantomData<&'engine ()>,
}

impl<E: Engine> Client<E> {
    async fn connect(&self) -> Result<Connection<'_, E::Handle<'_>>, ConnectionError> {
        self.engine.connect().await
    }
}
```

`Transaction<'conn, H>` exclusively borrows the connection's handle; the backend
handle owns transaction state. The returned guard keeps the connection borrowed. `commit(self)` and `rollback(self)` consume the transaction;
after completion the connection can be used again. Pass a mutable transaction
reference explicitly to helpers. Dropping an unfinished transaction must arrange
rollback before session reuse. Ordinary Rust `Drop` cannot await, so cleanup must
be managed by the backend; a session whose cleanup fails must not be reused.

### Completion and cleanup

`ConnectionHandle::commit_transaction` is async and returns
`Result<(), TransactionError>`; `rollback_transaction` is synchronous and returns
the same result type. Public consuming `Transaction::commit` and `rollback` are
both async. There is no separate `Completion` return type in the current API.

An unpolled public completion future owns an unfinished transaction guard;
dropping that future invokes rollback. Once commit is polled, the guard sets its
`finished` flag before awaiting the backend so it cannot trigger duplicate cleanup.
The local backend removes its provider transaction and marks the session unusable
before awaiting commit. Success restores idle; a failed or cancelled provider
commit leaves the session unusable, with the outcome potentially uncertain.

The two local providers currently finish commit in a single synchronous poll.
A future provider that suspends must arrange safe completion or discard
unpublished work and release resources when cancelled. The generic wrapper does
not create independent work or a background scheduler. A backend may use
completion channels internally; loss of confirmation must not be interpreted as
a known rollback. See the [#29 design](./transactions_recovery.md) for the state,
cancellation and provider contracts and remaining verification.

`Connection::drop` drops the owned backend handle; the current
`ConnectionHandle` trait has no separate close hook. A live public transaction
guard exclusively borrows the connection, so it must be dropped first. Dropping
an unfinished guard synchronously requests rollback. Backend-handle destruction
then drops any storage transaction it still owns, and each provider must ensure
that dropping an unfinished transaction discards unpublished changes and releases
resources. A consuming, fallible async `Connection::close(self)` could be added
later if callers need to await closure or observe cleanup errors.

These are backend contracts; the generic wrappers alone do not enforce database
atomicity, operation ordering, or cleanup progress.

### Current execution results

`Executable::execute` returns `Result<ResultSet, ExecutionError>`:

- `Rows(RowSet)` is an owned `Stream` yielding `Result<Vec<Value>, RowStreamError>`
  in output-column order. `columns()` exposes ordered names/types before polling,
  including empty results. RowSet enforces row widths, ends delivery and releases
  its source on the first error, and supports explicit close or cancellation by
  drop. The local backend uses bounded temporary result spooling rather than a
  result-sized channel; see [result delivery](./result_delivery.md).
- `DMLSuccess { affected_rows: Option<u64> }` reports successful data modification.
- `DDLSuccess` reports successful schema modification.

### Errors by operation

The inline `helpers::errors` module defines independent public error enums, each
implementing `Display` and `std::error::Error`:

- `ConnectionError`: authentication, configuration, availability, or backend errors
  when opening a session.
- `ExecutionError`: invalid SQL, unsupported features, parameter errors, constraint
  violations, connection loss, or other execution failures.
- `TransactionError`: invalid transaction state, conflicts, connection loss, lost
  completion confirmation, or other transaction failures. Used by transaction
  startup and commit/rollback completions.
- `RowStreamError`: an execution failure during streaming, preserving its source,
  or a row-width mismatch with expected and actual counts.
- `RowAccessError`: a missing or ambiguous column name. Positional lookup continues
  to return `Option<&Value>` for an out-of-range index.

Variants are non-exhaustive so new failure categories can be added. Backend
messages supply context; callers should match variants rather than parse text.
Connection loss can occur after session establishment, so execution and transaction
errors include it too. `TransactionError::CompletionLost` means confirmation was
lost, not that commit or rollback definitely failed. Backends must preserve
session safety when a started commit future is dropped.


Borrowed live streams remain a possible future API. The implemented local RowSet
owns a temporary snapshot result and permits another operation, transaction
completion, or connection closure while rows remain unread. Outside an explicit
transaction, execution commits after producing the spool and before returning
rows. Production errors roll back; later delivery errors cannot undo a commit.
Explicit transactions commit only through `commit`; delivery failures observed
while the originating transaction is active mark it aborted. The
[result delivery design](./result_delivery.md) defines the current contract.

The same execution entry point handles the supported DML and DDL: table
creation/drop/renames and index creation/drop. `CREATE TABLE` accepts column and
table PRIMARY KEY/UNIQUE declarations. Storage assigns stable IDs and maintains
independent user-visible indexes during row writes. SELECT can use full-key,
equality-prefix, and range lookups, while rechecking the complete WHERE predicate.
Views, joins, aggregates, ALTER INDEX and general ALTER TABLE remain deferred.


### Local Storage

Local storage means that the storage of the database data is bound to the current process/program. The type of storage can be arbritary but we can represent the rest of the database logic through a `LocalEngine` which accepts an instance of a `LocalStorage`. For more details of the design of the local storage see [here](./local_sql_db.md).

### Remote Storage

The proposed standalone server exports one configured embedded engine over a
port. `RemoteEngine<Connector>` forwards the same client/session API through a
protocol-specific receiver; the first connector/exporter uses gRPC and Protobuf.
The [remote design](./remote_sql_db.md) specifies ownership, paging, cancellation,
unknown outcomes and the planned confirmed-rollback/drop-cleanup amendment.

## API template tests

`engine/tests/api.rs` contains a mock engine whose session handle borrows engine
state. It demonstrates client and direct-engine connection creation, independent
sessions, parameterized execution, row consumption, DDL/DML results, explicit and
automatic rollback, consuming commit, connection closure, and operation-specific
errors. Deferred completions exercise cancellation and lost confirmation without
requiring an async runtime. The mock is not a SQL parser or a storage/isolation test.

Helper unit tests cover value delivery, ordered metadata, duplicate and missing
column names, row-width errors, terminal stream failures, empty results, bounded
channel behavior and cancelled row waits. The API mock covers completion
confirmation separately. Compile-fail
Rustdoc examples check engine/client lifetimes, exclusive transaction borrowing,
and transaction consumption. Run all of them with `cargo test --workspace`.

Row sets own their sources without borrowing their executing session. Tests check
metadata for empty results, terminal source/width errors, cancelled waits, and
immediate cleanup on close/drop. Backend transaction and delivery contracts remain
necessary; local tests additionally cover spooling, bounded sort batches, early
LIMIT, producer cancellation, and generation-scoped transaction failure signals.
