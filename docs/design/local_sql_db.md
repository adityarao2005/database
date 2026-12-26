# Local Engine SQL DB

The [current storage API decisions](storage_api.md) take precedence over this
broader design for creation inputs, supported alterations, error recovery,
constraint/index independence, and deferred expressions/views. Diagrams and
unimplemented features below remain architectural targets.

The [transaction and recovery design](transactions_recovery.md) records the #29
baseline and takes precedence for isolation, lock ordering and cancellation.
The following class diagram describes the domain model for the local SQL engine.

```mermaid
classDiagram
    class LocalEngine {
        async connect() Connection or Error
    }

    class LocalConnectionHandle {
        async begin_transaction()
        async commit_transaction()
        async rollback_transaction()
        request_rollback()
        async execute_query(string, values)
    }

    ConnectionHandle <|-- LocalConnectionHandle
    LocalEngine *--> "0.." LocalConnectionHandle
    Engine <|-- LocalEngine

    class Catalog {
        resolve_relation(transaction, name)
        create_table(transaction, definition)
        alter_table(transaction, table, alteration)
        drop_table(transaction, table)
        create_index(transaction, definition)
        drop_index(transaction, index)
        create_view(transaction, definition)
        replace_view(transaction, view, definition)
        drop_view(transaction, view)
    }

    class TableDefinition {
        +String name
    }

    TableDefinition --> "1" type TableId
    TableDefinition --> Column: columns
    IndexDefinition --> "1" type IndexId
    IndexDefinition --> Column: searchKey

    class IndexDefinition {
        +String name
    }

    TableDefinition --> "0.." IndexDefinition

    Catalog --> TableDefinition : retrieves
    Catalog --> Transaction : reads and changes metadata

    QueryExecutor --> StorageManager

    class StorageManager {
        <<trait>>

        async begin_transaction() Transaction
    }

    StorageManager *--> Transaction

    class Transaction {
        <<trait>>
        async resolve_relation(name) RelationId or Error
        async get_table(TableId) TableDefinition or Error
        async get_index(IndexId) IndexDefinition or Error
        async get_view(ViewId) ViewDefinition or Error
        async dependents(CatalogObjectId) CatalogObjectIds or Error
        async create_table(definition) TableId or Error
        async alter_table(TableId, alteration) Result
        async drop_table(TableId) Result
        async create_index(definition) IndexId or Error
        async drop_index(IndexId) Result
        async create_view(definition) ViewId or Error
        async replace_view(ViewId, definition) Result
        async drop_view(ViewId) Result
        async scan(TableId) RowSet or Error
        async lookup(IndexId, IndexRange) RowSet or Error
        async insert(TableId, Tuple) RowId or Error
        async delete(TableId, RowId) Result
        async update(TableId, RowId, Tuple) Result
        async commit()
        rollback()
    }

    QueryManager <--* LocalEngine
    Catalog <--* LocalEngine
    QueryExecutor <--* LocalEngine
    StorageManager <--* LocalEngine
```

The diagram shows the internal workings of the database, notice how the `StorageManager` and `Transaction` are traits, this is because we've designed it for people to drop in their own concurrency and storage implementation while we work on the abstractions for managing the table data. Implementations for these different local storage backends can be found here: [in memory](../../in-memory-storage/) and [file based storage](../../file-storage/).

## Local connection and transaction lifecycle

The local connection handle owns at most one storage transaction. The public
`Transaction<'conn, H>` guard holds an exclusive mutable borrow of its connection
handle, so callers cannot execute through the connection, begin another
transaction, or drop the connection while the guard is alive. Dropping an
unfinished public guard calls the handle's synchronous `request_rollback` hook.
The local handle uses the same synchronous storage rollback for this hook and
for the first poll of explicit `rollback_transaction`.

The following state machine shows the lifecycle boundary for a general local
connection handle. It includes provider responsibilities when the handle or its
stored transaction is dropped:

```mermaid
stateDiagram-v2
    [*] --> Idle: connect succeeds

    Idle --> Active: begin succeeds and stores a storage transaction
    Idle --> Idle: begin rejected with no transaction stored

    Active --> Idle: commit completes successfully
    Active --> Idle: explicit rollback succeeds
    Active --> Idle: unfinished public guard drops and rollback succeeds
    Active --> Unusable: commit fails or its polled future is cancelled
    Active --> Unusable: rollback fails, including rollback from guard drop

    Active --> Aborted: statement failure requires transaction rollback
    Aborted --> Idle: rollback succeeds
    Aborted --> Unusable: rollback fails

    Idle --> Dropped: connection drops its backend handle
    Active --> Dropped: backend handle drops stored transaction
    Aborted --> Dropped: backend handle drops stored transaction
    Unusable --> Dropped: connection drops unusable backend handle
```

`Aborted` is implemented: any SQL statement failure inside an explicit transaction
requires rollback. Local commit and rollback failures conservatively leave the handle
`Unusable`. A polled commit future can be cancelled; the handle has already moved
its transaction out and marked itself unusable, while dropping the future drops
the transaction value. The provider must make that cancellation safe and must not
let the connection be reused with uncertain state.

The `Active --> Dropped` edge describes destruction of a backend handle that
still owns a storage transaction. The provider's `Transaction::drop` contract
requires it to discard uncommitted changes and release resources without
publishing them. In ordinary safe use through `Connection::begin_transaction`,
the public guard borrows the connection, so dropping the guard first invokes
rollback; dropping the connection then drops an idle handle. Storage providers
must still honor rollback-on-drop because local handles own their transaction
values and internal paths may destroy a handle directly. The serial in-memory
provider stages changes until `commit` applies them, so dropping its transaction
discards the staged changes and releases its lock.

This separates three operations: `Transaction::drop` requests rollback through
the connection handle; dropping a backend handle drops any transaction value it
still owns; and the provider defines how dropping its transaction aborts staged
work and releases provider resources. There is no separate asynchronous
connection-close hook in the current `ConnectionHandle` API.

The broader SQL interaction can be modeled as a series of actions:
```mermaid
stateDiagram-v2

    [*] --> Engine.connect()

    Engine.connect() --> connection_event
    connection_event --> Connection.execute_query()
    connection_event --> Connection.begin_transaction()

    Connection.execute_query() --> execute_query
    execute_query --> connection_event
    connection_event --> drop_connection

    state execute_query {
        [*] --> sql_handling
        sql_handling --> error
        error --> rollback
        rollback --> [*]
        sql_handling --> commit
        commit --> [*]
    }

    Connection.begin_transaction() --> LocalConnectionHandle.begin_transaction()

    LocalConnectionHandle.begin_transaction() --> connection_event

    state LocalConnectionHandle.begin_transaction() {
        [*] --> new_event
        new_event --> input_sql
        new_event --> commit_changes
        new_event --> rollback_changes
        new_event --> transaction_timeout
        transaction_timeout --> rollback_changes

        commit_changes --> [*]
        rollback_changes --> [*]

        input_sql --> sql_handling
        sql_handling --> new_event : success
        sql_handling --> rollback_required : statement failure
        rollback_required --> rollback_changes : explicit rollback or cleanup
    }

    state sql_handling {
        [*] --> generate_sql_query_AST
        
        generate_sql_query_AST --> DDL
        DDL --> manage_tables
        manage_tables --> [*]

        DDL --> manage_indexes
        manage_indexes --> [*]

        DDL --> manage_views
        manage_views --> [*]

        generate_sql_query_AST --> DML
        DML --> manage_table_records
        manage_table_records --> [*]
        
        generate_sql_query_AST --> DQL
        DQL --> generate_relational_algebra
        generate_relational_algebra --> optimize_relational_algebra
        optimize_relational_algebra --> execute_relational_algebra
        execute_relational_algebra --> post_process_query

        post_process_query --> [*]
    }

    drop_connection --> [*]
```

Dropping a connection drops its backend handle. An unfinished public transaction
guard must be dropped first and requests rollback before connection destruction.
Concurrent reads and writes and version control is based on the storage provider.

## Transactional catalog and storage interface

The storage provider owns persistent catalog definitions and the physical
representations of tables and indexes. `StorageManager` opens transactions;
metadata reads, DDL, and row operations use the active storage `Transaction`.
The transaction trait in this document is the internal storage interface, distinct
from the application-facing transaction guard in the `engine` crate. Signatures
in the diagram are conceptual; `Result` denotes a fallible operation.

`Catalog` resolves names, validates database-owned definitions and expressions,
checks dependencies, and coordinates DDL through that transaction. It does not
maintain an independently authoritative copy of metadata. A catalog cache is not
required initially. The engine evaluates SQL expressions; providers need not
interpret parser AST nodes or SQL text.

Metadata changes, row changes, and supporting index changes commit or roll back
together. A transaction observes its own DDL changes. The provider must coordinate
concurrent metadata changes and protect validation reads against conflicting
writes, or report a transaction conflict. Validation followed by an unprotected
metadata write is insufficient. The provider chooses locking, versioning, and
physical allocation strategies while preserving these guarantees.

### Current Rust interface

The first draft lives in [`local-engine/src/storage.rs`](../../local-engine/src/storage.rs).
The diagrams describe the intended domain contracts; the following details describe
the current Rust API and its remaining gaps.

- `StorageManager: Sized + Send + Sync` provides associated `TableId`, `ColumnId`,
  `ConstraintId`, `IndexId`, `ViewId`, and `RowId` types, plus a concrete
  `Tx: Transaction<Self> + Send + Sync`. IDs are cloneable, Send and Sync.
  `begin_transaction(&self)` returns `Result<Self::Tx, TransactionError>`.
- The connection retains its storage transaction as idle, active, aborted, or
  unusable. Errors abort explicit transactions; autocommit failures roll back.
  Commit/rollback consume the storage transaction. Completion errors or cancelled
  startup/commit make the session unusable. A known failed startup without a live
  transaction restores idle. Providers own cancellation-safe resource cleanup.
- `Row<SM>` contains shared ordered column definitions, a `Vec<Value>`, and the
  provider's `RowId`. `RowStream<SM>` is a pinned, owned Send stream yielding
  `Result<Row<SM>, StorageError>`. The executor validates rows. SELECT consumes
  scans incrementally and spools output; public RowSet delivery owns no storage
  cursor or transaction. See [result delivery](./result_delivery.md).
- Row writes are batched: insert returns assigned row IDs, update accepts row
  ID/complete-tuple pairs, and delete accepts row IDs. All return StorageError
  on failure. A SQL mutation matching zero rows succeeds without a write call.
- Metadata reads return `Result<Option<_>, StorageError>` or a fallible dependency
  vector. Creation and view replacement are fallible. `get_column` includes the
  owning table ID.
- Definition structs are preliminary: tables currently embed index definitions,
  columns omit defaults, constraints have IDs and key/check definitions, and views
  store SQL text. The richer definitions below remain intended catalog contracts.
  Creation inputs, rename alterations, index searches, and fallible view
  replacement preserving identity have concrete Rust types; broader SQL support
  remains deferred.

The query module provides syntax lowering and transaction-visible DQL/DML name
validation. The connection executes the supported single-table subset using
typed expressions, incremental scans, batched mutations, and disk-spooled SELECT results;
see [SQL preparation and execution](./sql_preparation.md) for its APIs and limits.
Catalog lookup and basic DDL use the active storage transaction. Logical
optimization, index planning, joins, aggregates, and view expansion remain deferred.

### Definitions and lookup

The initial catalog has one namespace, without named SQL schemas. Tables and
ordinary views share relation names. `resolve_relation(name)` returns a tagged
`RelationId` identifying a table or view. Definitions use stable table, column,
constraint, index, and view IDs internally so renames do not break references.
Create inputs omit provider-assigned object IDs; successful creation returns the
new ID. Missing objects, name conflicts, invalid definitions, and unsupported
operations return errors.

The ID types identify catalog objects, not their physical storage locations.
`TableId`, `IndexId`, and `ViewId` are distinct opaque identifiers unique within
their respective kinds in one database. `ColumnId` and `ConstraintId` are scoped
to their owning table. IDs remain stable across renames; dropping and recreating
an object creates a new identity. Their numeric representation and allocation
strategy are provider details.

The following conceptual enums make the lookup types explicit:

```rust,ignore
enum RelationId {
    Table(TableId),
    View(ViewId),
}

enum CatalogObjectId {
    Table(TableId),
    Column(TableId, ColumnId),
    Constraint(TableId, ConstraintId),
    Index(IndexId),
    View(ViewId),
}
```

`CatalogObjectId` is a tagged reference to any supported kind of catalog object.
It is not an additional allocated ID. Including the owning table disambiguates
table-scoped column and constraint IDs. `CatalogObjectIds` in the diagram means a
collection of these references. `RelationId` is the narrower type used where only
a table or view is valid. Neither type identifies a data row.

- `TableDefinition` contains its ID, name, ordered column definitions, constraint
  definitions, and associated index IDs.
- `ColumnDefinition` contains its ID, name, SQL type, nullability, and optional
  default expression. Defaults supply values; constraints validate the result.
- `ConstraintDefinition` describes a row-local check, primary key, unique key,
  or foreign key. Keys use ordered column IDs. Foreign keys identify the target
  table and key constraint, with explicit update and delete policies.
- `IndexDefinition` contains its ID, name, table ID, ordered key columns,
  uniqueness, and supported access capabilities. Key constraints and user-visible
  indexes are independent; there is no owning constraint ID.
- `ViewDefinition` contains its ID, name, output columns, a database-owned logical
  query definition, and dependencies on other objects. Original SQL may be kept
  for display. Physical execution plans and upstream parser AST nodes are not
  persisted as the view definition.

`get_table`, `get_index`, and `get_view` return definitions visible to the active
transaction. Definitions are read-only snapshots; callers change them through DDL
operations rather than mutating a returned object. `dependents(CatalogObjectId)` exposes
incoming dependencies, including foreign keys referencing a table, so deletes and
DDL can discover objects not listed among the target's outgoing references.
Providers may derive this lookup from definitions or maintain a transactional map.

Dependencies point from the object that uses another object to the object it
requires: a view depends on its source tables and columns; a foreign-key constraint
depends on its referenced table and key constraint. `dependents` returns direct
incoming dependencies, not a recursive closure. For example,
`dependents(CatalogObjectId::Table(customers_id))` can return views and foreign-key
constraints that reference `customers`. Column-level uses must also record their
table dependency so this lookup discovers them. Ownership is tracked separately:
an index belonging to a table is removed with that table rather than treated as
an external dependency that blocks the drop.

`IndexRange` describes exact composite-key lookup or lower and upper composite-key
bounds, including inclusive, exclusive, and unbounded endpoints. An exact lookup
uses the complete ordered index key. Index IDs identify their owning table.
Internal `RowId` values are separate from SQL primary keys.

`Tuple` means a complete ordered row matching the transaction-visible column
definition. `update` replaces the complete row while preserving its `RowId`;
the engine computes assignments and defaults before calling it. A missing target
row is an error for both `update` and `delete`.
Storage scans and index lookups must expose row IDs alongside tuples for mutations.
Their internal row cursor need not use the application-facing `RowSet` type;
`RowSet` in the diagram is shorthand for a fallible sequence of stored rows.

### Creating and altering tables

`create_table` creates both the logical definition and the provider's table
representation. Constraints and ordinary indexes are added through separate
operations in the same transaction; see the current storage API for failure handling. An empty table does not require a physical
allocation if the provider can represent it lazily.

`alter_table(TableId, TableAlteration)` describes an explicit supported change,
rather than replacing arbitrary metadata. Initial alteration variants are:

| Alteration | Required effect |
| --- | --- |
| Rename table | Update name resolution while preserving the table ID. |
| Rename column | Update its name while preserving the column ID. |
| Add column | Define values for existing rows and validate resulting constraints. |
| Drop column | Reject dependent objects under the initial restricted-drop policy. |
| Add constraint | Validate existing data and install provider-owned enforcement. |
| Drop constraint | Check dependencies and remove the constraint enforcement. |

The engine coordinates semantic validation and expression evaluation through the
active transaction. The provider applies the corresponding metadata, row-layout,
and index changes. An added column may rewrite rows or use a logical default for
older rows; both must expose the same SQL behavior. Unsupported alterations,
including type changes initially, return errors before applying the alteration.
No unrestricted `update_table_metadata` setter is exposed.

### Indexes, views, and dependencies

`create_index` builds entries for existing transaction-visible rows and registers
the definition. The storage provider automatically maintains registered indexes
on insert, update, and delete within the same transaction as
their row changes. Commit publishes a complete, consistent index; rollback
discards its creation. The provider coordinates index construction with concurrent
writes and may initially block conflicting writes during the build.

Primary, unique, and foreign-key guarantees are independent of user-visible
indexes. Providers may use private enforcement structures, but the API has no
supporting-index ownership relation. Dropping an ordinary index must preserve
constraints. `drop_index` removes its definition and transactional representation.

An ordinary view stores a logical query definition without allocating row storage.
`create_view` validates its query and dependencies. `replace_view` preserves the
view ID, checks compatibility with dependent objects, and updates its definition
and dependencies together. Incompatible replacements are rejected. Materialized
views are outside the initial interface.

All drops initially use `RESTRICT`: external dependent objects prevent the drop.
Dropping a table removes its columns, its own constraints, and indexes as part of
the operation, but is rejected if another table's foreign key or a view depends on
it. Dropping a view removes its definition and outgoing dependencies, but is
rejected if other objects depend on it. `CASCADE` is not initially supported.
Catalog coordinates dependency checks and storage applies the changes under the
same transaction's concurrency protection. Physical reclamation may be deferred
until no reader needs the removed objects.

### Statement failures and rollback

Any error while preparing or executing a SQL statement marks its active
transaction as requiring rollback. This includes syntax, parameter, name-resolution,
type-validation, unsupported-operation, constraint, storage, and dependency errors,
as well as errors delivered after row streaming begins. The policy applies to
DDL, reads, and mutations alike; malformed statements need not be classified first.
A successful query or mutation producing zero rows is not an error.

In an explicit transaction, the original statement error is returned and the
transaction remains open but aborted until rollback or cleanup completes. Returning
an error does not itself complete rollback. Earlier successful statements and any
partial work from the failed statement remain uncommitted and cannot be published.

After a statement failure, subsequent SQL execution is rejected until rollback.
Attempting `commit` on an aborted transaction performs rollback and returns an
invalid-state error, because the public guard is consumed by that call. A rejected
commit must not publish changes; the connection is reusable only after rollback
succeeds. Partial statement work is discarded together with earlier work in the
transaction. Statement savepoints and recovery within that transaction are not
initially supported.

In an explicit transaction, the caller must roll back, or dropping the transaction
guard must arrange rollback. Since the public guard's `commit` consumes it, the
backend must also arrange rollback if commit is attempted on an aborted
transaction. Dropping or closing the connection likewise arranges cleanup.
Session reuse waits for cleanup; failed cleanup makes the session unusable.

In autocommit mode, the engine rolls back the failed statement's implicit
transaction before allowing another operation. The original statement error is returned;
cleanup failure must also be recorded and prevent unsafe session reuse. The
storage provider owns completion and cancellation handling, following the
connection cleanup contract in [the engine design](./README.md#completion-and-cleanup).

The DQL planning path in the interaction diagram is also reused by mutations
such as `UPDATE ... WHERE`, `DELETE ... WHERE`, and `INSERT ... SELECT`; it is
shown once to avoid repeating that pipeline.

### Current contracts and deferred decisions

The [storage API](storage_api.md) and [transaction design](transactions_recovery.md)
record the implemented decisions below. Deferred features still need an explicit
contract before being implemented by a provider.

- **Isolation and constraint protection:** both bundled providers use exclusive
  transaction-wide database exclusion, including reads, catalog validation and
  writes. The [#32 suite](../../file-storage/tests/isolation.rs) verifies serial
  schedules and absent-key uniqueness. Foreign keys remain unsupported.
- **Identifier rules:** SQL preparation folds unquoted identifiers to lowercase
  and preserves double-quoted names. Index names have a separate database-wide
  namespace; constraint names are scoped to a table.
- **Index comparison:** `IndexSearch` supports full keys and ordered prefix/range
  bounds with the types, comparison and NULL restrictions in the storage API.
  Primary/unique keys and independent user-visible indexes enforce their own
  guarantees; dropping an index does not remove a table key.
- **Creation inputs:** storage assigns table/column IDs through `create_table`;
  the engine reads those IDs and creates constraints in the same transaction.
  Parser AST nodes never enter storage. A failed SQL statement aborts its explicit
  transaction or rolls back autocommit.
- **DDL coordination:** supported table/index changes share the same protected
  catalog/row snapshot and commit boundary. Backfill/default evaluation still
  needs a contract before expanding ALTER TABLE.
- **View replacement:** output compatibility, column identities and dependencies
  remain to be designed before implementing executable views.
- **Internal cursors:** raw scans/lookups own snapshots and can outlive the
  transaction, including subsequent writes or table drop. They do not retain
  transaction exclusion; file cursors do retain the pool/file lock until dropped.
  Public results follow the [result delivery](result_delivery.md) contract.

`QueryManager` in the diagram currently denotes the preparation/planning component;
its concrete API and the division between catalog validation and plan construction
are not yet specified. The diagram's engine-to-connection relationship denotes
lifetime dependence: callers own connections, and multiple connections can share
an immutable engine borrow. It does not require the engine to store connection
values. Transaction timeouts in the interaction diagram are optional policy;
no timeout configuration or deadline behavior is specified yet.
