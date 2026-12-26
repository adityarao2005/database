# Transactions, recovery and concurrent sessions

Review draft for [#29](https://github.com/adityarao2005/database/issues/29), under
[#28](https://github.com/adityarao2005/database/issues/28). This records the chosen
local reliability baseline and the remaining work for #30–#33. Much of the
implementation predates this design review; existing code and passing tests do
not constitute approval of the design gate. Review this document before closing
#29 or declaring its dependent issues complete.

This document governs local transaction ownership, isolation, cancellation and
publication. The [storage API](storage_api.md) defines provider capabilities;
[file storage](file_storage.md) specifies page encoding and recovery details;
[result delivery](result_delivery.md) specifies owned query snapshots. The
[remote design](remote_sql_db.md) covers gRPC sessions and their workers.
MVCC, row locks, savepoints and WAL remain deferred.
The baseline retains the existing public method signatures.

## Decisions and alternatives

| Area | Chosen baseline | Alternatives and tradeoff |
| --- | --- | --- |
| Isolation | One exclusive database mutex per storage manager, held for the entire transaction, including reads and preparation. | Reader/writer locks or MVCC permit overlap but need snapshot, conflict and catalog-dependency rules. Serial execution keeps those rules small at the cost of throughput and long waits. |
| File recovery | Append immutable copy-on-write pages, sync them, then publish and sync an alternate commit root. | In-place updates require WAL/undo before dirty eviction. Atomic file replacement rewrites all rows. Shadow paging fits the existing buffer pool; orphan-page reclamation is deferred. |
| Completion | The connection awaits commit and rollback. Local storage rollback is synchronous. | Remote sessions can transfer cleanup to a worker while local sessions can complete rollback in one poll. |
| SQL statement failure | Roll back autocommit; abort an explicit transaction until rollback. | Savepoints could undo only the failed statement but require another storage boundary. Earlier successful explicit statements are discarded on rollback. |
| Indexes | Persist definitions; derive ordered in-memory entries and publish them with rows. | Persisted B-tree pages and incremental updates reduce rebuild costs but expand recovery and page-lifetime work. |
| Results | Owned statement snapshots, spooled before autocommit completes. | Live borrowed streams hold transactions open and change API lifetimes; background producers require cancellation and scheduling machinery. |

The selected isolation guarantee is serializable execution within one manager.
The mechanism and shared #32 schedule suite are implemented for both bundled
providers. The tests exercise the cases below; they do not establish concurrent
readers, fairness, bounded waits or a formal proof for every possible workload.

## Ownership and API boundaries

The engine owns SQL preparation, expression evaluation and session state. One
local session retains at most one `SM::Tx`. The provider owns database exclusion,
private row/catalog/index state, commit publication and cleanup. Parser ASTs do
not cross that boundary. Metadata used for validation and subsequent writes comes
from the same active transaction; no catalog cache or prepared plan may bypass
that protection.

| Boundary | Actual signature and responsibility |
| --- | --- |
| `StorageManager::begin_transaction(&self)` | Async, returns an owned `SM::Tx` after acquiring database exclusion. |
| `Transaction::commit(self)` in storage | Async, consumes provider state; success confirms publication. |
| `Transaction::rollback(self)` in storage | Synchronous, consumes private state without publication. |
| `ConnectionHandle::begin_transaction(&mut self)` | Async, installs the provider transaction or reports startup failure. |
| `ConnectionHandle::commit_transaction(&mut self)` | Async, moves the provider transaction out before awaiting commit. |
| `ConnectionHandle::rollback_transaction(&mut self)` | Async, awaits confirmation. Local rollback completes in one poll. |
| `ConnectionHandle::request_rollback(&mut self)` | Synchronous hook for guard drop. Takes responsibility for cleanup without waiting for a network response. |
| Public `Transaction::commit(self)` / `rollback(self)` | Both async, consume the guard and transfer cleanup to the backend on first poll. |

The [#37 connector](remote_sql_db.md#connector-and-confirmed-rollback) uses
these separate rollback paths to wait for an explicit remote acknowledgement
and keep guard drop nonblocking.

The older design's separate `Completion` return type is absent from the current
API. A backend may use a completion channel internally, as the API mock does.
The wrapper does not enqueue work or guarantee that dropping an awaited future
leaves independently executing work. `TransactionError::CompletionLost`, where a
backend uses it, means lost confirmation rather than a known rollback.

The public guard borrows its connection exclusively. A connection borrows its
creating engine. Dropping an unfinished guard invokes `request_rollback`.
Dropping a handle drops any provider transaction still owned by it.
A provider must discard unpublished changes and release transaction exclusion
on drop. An independently owned storage cursor may retain immutable snapshot
resources after the transaction ends. There is no fallible connection-close API.

## Invariants

1. A transaction obtains exclusion before reading its base catalog or rows.
   No other transaction using that manager performs reads or writes until it ends.
2. Pending DDL, rows, constraints and index entries belong to the same transaction.
   Another session never observes a partially installed table or index.
3. A recoverable storage-operation error preserves earlier pending logical state.
   Unreachable file pages are permitted; partial logical publication is not.
4. Every SQL statement error aborts an explicit transaction, even if its underlying
   storage error is recoverable. There is no implicit switch to autocommit.
5. An aborted transaction cannot commit partial work. Rollback/drop discards all
   its statements; the consuming public commit path also rolls it back and errs.
6. A successful file commit has synced new data/catalog pages and its root before
   exposing the new catalog to the next transaction. Memory commit has no durable
   storage promise.
7. A failed or cancelled started provider commit leaves the session unusable. Its
   outcome cannot be inferred from lack of success confirmation. A poisoned file
   manager rejects all later transactions until every handle is dropped and the
   database is reopened.
8. Catalog, row and index snapshots remain mutually consistent. Renames preserve
   stable bindings; dropping a table removes its owned indexes. Independent key
   guarantees survive dropping a user-visible index.
9. A returned public row set owns its statement snapshot. Later rollback, writes
   or session destruction do not change its values or undo already delivered data.

Storage errors classify operation effects through `aborts_transaction()`:
`Conflict` and `Unusable` forbid further provider work except cleanup. Other
variants preserve the previous pending state. SQL applies the stricter whole-
transaction abort policy above. The current serial providers do not detect
logical write/write conflicts; a buffer-pool pin exhaustion can still report a
physical busy `Conflict`. File transactions now latch fatal errors in a shared
transaction-local flag, including errors delivered through raw scan/index
cursors. Subsequent operations reject work; consuming commit discards the aborted
transaction and returns `InvalidState`, while rollback/drop release its resources.
A busy-pool failure does not poison the manager: a fresh transaction can proceed
after cleanup. I/O failures additionally poison the manager and require reopening.
An old cursor's transaction flag cannot abort a later transaction; a physical I/O
failure still poisons their shared pool. A returned SQL error alone is not a retry
protocol.

## Session state, failures and cancellation

`Idle`, `Active(T)`, `Aborted(T)` and `Unusable` are implemented local states.
`Unusable` is also a temporary sentinel while an operation owns `T` outside the
handle. It becomes permanent if that operation cannot safely restore the state.

| Event | Local outcome |
| --- | --- |
| Begin succeeds | `Idle` to `Active(T)`. |
| Begin returns an error | Restore `Idle`; the provider must leave no active transaction. A poisoned file manager still requires reopening. |
| Begin is polled, waits, then is cancelled | Leave `Unusable`; the provider must release any acquisition/resources. |
| Explicit statement succeeds | Restore `Active(T)` with its pending changes. |
| Explicit statement errors or is cancelled | Keep `Aborted(T)` for rollback; reject later execution and begin. |
| Autocommit statement errors or is cancelled before commit | Roll back; restore `Idle` on successful cleanup, otherwise `Unusable`. Preserve the original execution error when cleanup also fails. |
| Commit succeeds | Restore `Idle`; guard/provider transaction consumed. |
| Started commit errors or is cancelled | Leave `Unusable`; no second rollback is triggered by the consumed public guard. |
| Rollback succeeds, including guard drop | Restore `Idle` and release exclusion. |
| Rollback fails | Leave `Unusable`; guard drop cannot return that failure to the caller. |
| Commit is requested on an aborted transaction | Roll back first, then return `InvalidState`; cleanup failure leaves `Unusable`. |
| Begin/commit/rollback is invalid in the current state | Return `InvalidState` without replacing retained transaction state, except the aborted-commit cleanup above. |

Constructing an async future does not start it. Dropping an unpolled public
`tx.commit()` or `tx.rollback()` future drops the guard it owns and requests
rollback. Dropping an unpolled direct `handle.commit_transaction()` future leaves
the still-handle-owned transaction active. Once public commit is polled, its
`finished` flag prevents duplicate cleanup; local commit moves `T` into the
provider future and marks the handle unusable before the await.

Both bundled providers currently execute commit synchronously once polled, with
no internal `.await`: memory applies its private state while holding the mutex;
file storage performs append/flush/root publication while holding exclusion.
Task cancellation cannot interrupt that single poll, though process termination
and I/O errors can interrupt publication. Blocking file I/O also blocks the
executor thread; an `async` signature does not make it nonblocking.

A future provider that suspends during commit must own enough state to either
finish safely independently or drop/discard unpublished work and release its
resources. After publication might have started, it must preserve a recoverable
committed state and treat confirmation as uncertain. Making the session unusable
alone is insufficient if the provider leaks database exclusion. The lifecycle
suites now exercise acquisition/statement cancellation with both real providers
and pending/error commit ownership with injected providers. Bundled commits have
no pending phase inside a poll.

A public row set has no transaction lock. Cancelling one pending row poll retains
its source; closing/dropping it releases the source. A delivery error flags its
originating explicit transaction and is observed on the next operation, including
commit. The generation-specific flag cannot abort a later transaction. The final
flag observation in `commit_transaction`, before it transfers provider ownership,
is the cutoff: an observed failure aborts and rolls back; a signal arriving after
that observation cannot veto the started commit, even if confirmation is pending.
This resolves concurrent result-poll/commit ordering without a background owner
or live result borrow. Local execution tests cover both sides of the cutoff,
including successful, failed and cancelled pending commit confirmation. An error
after commit cannot retroactively roll back that commit.

## Isolation, lock order and progress

Memory transactions own the manager's `futures::lock::Mutex<SerialSchema>` guard.
File transactions own the state mutex guard and a private catalog copy. Multiple
connections share that manager; file-manager clones share both state and pool.
Opening the same file through another manager/process fails its exclusive OS
file lock rather than establishing a second concurrent transaction domain.
Independent memory managers represent independent databases.

The file lock hierarchy is:

1. Acquire the OS file lock when creating/opening the manager. It lives with the
   file/pool, not with individual SQL transactions.
2. Acquire the database state mutex when beginning a transaction.
3. Acquire the synchronous page-pool mutex only for bounded-in-scope page/I/O
   operations, then release it before any async suspension.

Code holding the page-pool mutex must never await/acquire the database state
mutex. Raw snapshot cursors and cache statistics may acquire the pool alone;
provider operations holding the database guard may acquire the pool. Index
rebuilds use private candidates and introduce no extra lock tier. There are no
row, table or predicate locks and no lock upgrades in this baseline.

Read and write transactions are both exclusive. The interval from successful
begin through commit/rollback determines the serial schedule. A waiting begin
reads its base only after acquiring the mutex, so it sees the preceding committed
state rather than a snapshot from when its future was constructed. This prevents
dirty reads/writes, nonrepeatable reads, phantoms and lost updates between
transactions on that manager. The #32 suite in
`file-storage/tests/isolation.rs` verifies controlled read/write, predicate and
constraint schedules against both real providers, including sessions driven on
different threads.

No FIFO acquisition, deadlock detector, timeout or automatic retry is promised.
An application that awaits session B's begin while retaining session A's
transaction can wait forever if it never drives A to completion. Transactions
across different databases can also create caller-level lock cycles; multi-
database atomicity is unsupported. Release/finish the owner and poll waiters
concurrently. Cancelling a waiting begin must not prevent a later waiter from
acquiring the released database. The lifecycle and isolation suites check this
using explicit polls and registered wakers, without timing sleeps or an assumed
order among surviving waiters.

Public `RowSet` snapshots do not extend the transaction interval. Raw file storage
cursors can keep the OS file lock alive after transaction/manager destruction,
but cannot retain the transaction mutex. Those cursors continue to read their
captured row directory and immutable pages, not a new transaction's mutable state.

### Verified schedules and retry policy (#32)

`file-storage/tests/isolation.rs` runs the same logical contracts on memory and
file storage with a two-frame file cache. All assertions follow controlled
acquisition/release steps; cross-thread tests use channel handshakes. The tests
do not use timing delays or assume FIFO acquisition.

| Schedule | Verified observation |
| --- | --- |
| A updates/inserts/deletes while B reads | B remains pending until A ends; commit exposes all changes, rollback/drop exposes none. |
| A repeatedly reads a row, absent key and indexed/scanned predicate while writers wait | Reads stay unchanged and no phantom appears; later transactions see the committed updates and insert. |
| A changes a balance while B queues a relative update | B uses the committed balance after acquisition, preserving both updates; rollback/drop discard A's change. |
| Two predicate-based decisions would permit write skew with stale snapshots | The second transaction sees the first decision's committed predicate and preserves the application invariant. |
| Two sessions compete for an absent unique key | The waiter succeeds after owner rollback, or receives a constraint violation after owner commit; no duplicate key or implicit retry appears. |
| Create/rename/replace/drop catalog objects with another transaction waiting | Rows, constraints, names, stable column/row IDs and index entries become visible together or roll back together; table drop removes owned indexes. |
| Old raw scan/index cursors and public row sets survive later writes | Captured values/metadata remain stable without holding transaction exclusion, including after table drop. |
| One queued begin is cancelled with two survivors | The cancelled session stays unusable; a surviving waiter is notified and both progress under a valid serial order. |
| Independent databases, cloned file managers and cross-thread sessions | Independent databases do not block or share names/data; clones share exclusion; competing opens fail the file lock; threaded updates see the preceding commit. |

Waiting for the database mutex is normal backpressure: it returns `Pending`, not
an optimistic serialization conflict, and has no built-in timeout. There is no
logical row-lock deadlock or upgrade cycle inside this single-lock model. Caller
wait cycles and multi-database cycles remain possible as described above; there
is no automatic deadlock detection, victim selection or transaction retry.

A uniqueness violation is a constraint error, not permission to retry blindly.
Autocommit has rolled the failed statement back before allowing session reuse.
An explicit SQL transaction must roll back before starting a new transaction and
re-evaluating its reads/decisions. Direct storage-operation recoverability follows
`StorageError::aborts_transaction()`, as distinct from the SQL abort policy.
After cancelled startup, retry on a fresh session; after an uncertain commit,
reconcile its outcome before retrying a write. Physical busy/I/O failures follow
the transaction/manager rules above. Neither the engine nor storage transparently
replays a mutation.

## File commit, recovery and format policy

The file transaction publishes one catalog covering rows, schema and index
metadata. Its sequence is:

1. Validate/install private operation candidates; append immutable row fragments.
2. Append the complete new catalog, flush dirty pages and call `sync_all`.
3. Write root slot `new_generation % 2`, with its generation, catalog reference
   and checksum; call `sync_all` again.
4. Install the new committed catalog/generation in manager memory, then release
   transaction exclusion. Report success only after all these steps.

Read-only commit publishes no new root. Rollback drops the private catalog and
index entries; it need not delete orphan pages to establish logical rollback.
Memory commit publishes rows/catalog/indexes together under its mutex; it cannot
preserve data across process restart.

Opening selects the greatest valid root generation and validates all reachable
catalog/row data before rebuilding index entries. A torn/short root can be ignored
when the other root validates; two valid roots must agree with generation rules.
A checksum-valid unsupported version or corrupt data referenced by the selected
root is an error, not permission to fall back to older data. Opening never rewrites
the file. A partial orphan tail is skipped by allocating after its next page
boundary. Initial creation with no valid root is rejected, never silently reset.

| Interruption point | Permitted recovered state |
| --- | --- |
| Private append or before root publication | Previous committed catalog; private pages remain unreachable. |
| Torn alternate root | Other valid committed generation. |
| Complete new root written, confirmation/sync not completed | Previous or new committed state, depending on persistence; never a partial transaction. |
| Commit returned success | New state, assuming the documented sync/storage guarantees. |

This assumes previously synced immutable pages survive and storage honors sync
ordering. Creation syncs the parent directory on Unix; newly created directory
entry durability is not promised on other platforms. Tests inject process exits
and torn writes, not physical power failures. Random corruption of one root can
look like a torn publication and select an older generation; arbitrary corruption
of published data or both roots is not repaired. See file storage for exact checks.

Version 1 accepts the original catalog or the tagged index-definition extension.
Writing a legacy catalog adds the extension; older binaries reject the extended
catalog. There is no downgrade, in-place migration to another file version or
automatic repair. Preserve a quiescent backup before upgrading writers. A backup
procedure must respect all file-handle/cursor lifetimes; a live copy or a lone
unsynced root is not an endorsed backup mechanism. Online backup and compaction
remain separate work.

## Worked schedules and error cases

Transaction control in these examples uses the Rust API, not SQL BEGIN/COMMIT,
which the supported SQL subset does not accept. Assume a committed table
`accounts(id INT PRIMARY KEY, balance INT)` with row `(1, 100)`.

**Two sessions and read visibility.** A begins and updates balance to 90. Poll B's
begin and observe it pending. A reads 90 through its transaction. After A commits,
B's begin completes and B reads 90; if A rolls back instead, B reads 100. Do not
await B's acquisition to completion on the same task before finishing A.

**A failed multi-operation statement.** A creates a table and adds constraints
inside one SQL statement. If a later provider step fails, the engine leaves an
explicit transaction aborted or rolls back autocommit. A cannot commit the partial
table. For a direct storage API caller, a recoverable failure preserves earlier
successful operations; the caller must explicitly roll back the whole sequence.
Savepoints and SQL statement-only rollback are not implemented.

**Unique keys and indexes.** A inserts a key and creates an index, then rolls back.
B subsequently sees neither change. If A commits, B sees both. A failed duplicate
batch leaves the previous provider rows and index entries intact. Dropping a
separate index cannot disable a table's PRIMARY KEY or UNIQUE constraint.

**Lost file-commit confirmation.** The alternate root may already reference A's
update even if commit returns an I/O error. Discard the unusable session, drop all
file handles/cursors, reopen and inspect committed state. Retrying the mutation
without reconciling its outcome can apply it twice; no transparent write retry
or request-id deduplication is provided.

**Waiting begin is cancelled.** While A owns exclusion, poll B's begin then drop
that future. B's local session becomes unusable. Finish A, then prove session C
can acquire a fresh transaction and read A's committed state. B's cancellation
must not leave an acquisition or guard that blocks C.

## Evidence and required follow-up

These are coverage pointers, not claims that mock tests establish real isolation
or that process-exit tests establish all power-loss behavior.

| Area | Existing evidence | Remaining verification |
| --- | --- | --- |
| Session state/guard ownership | `engine/tests/api.rs` and `local-engine/src/tests.rs` cover consumed guards, unpolled/pending commit and failures. `file-storage/tests/transaction_lifecycle.rs` runs real-provider guard/drop, unpolled completion and cancelled begin contracts, checks waiter wake/progress and verifies the file lock is released. | Future providers that suspend during commit need equivalent cleanup tests; current local commits finish synchronously once polled. |
| Statement errors/cancellation | `local-engine/src/execution_tests.rs` covers both delivery-error/commit orderings and counts provider destruction to detect duplicate cleanup. `transaction_lifecycle.rs` cancels real scans/sorts in autocommit and explicit transactions. File unit tests cover fatal write/scan/index/validation errors, old cursor flags, manager poisoning and public failed-commit cleanup/reopen. | Full disk-exhaustion and device-failure coverage remain separate reliability work; tests inject representative errors rather than simulate every filesystem. |
| Recovery | `file-storage/src/tests.rs` exits a child during private writes and before/during/after root publication, reopens and commits again; file contracts check corrupt/unsupported files and cross-process locking. | #30: review every publication fault boundary and legacy-format policy against this design; retain explicit limits on physical failure coverage. |
| Indexes | `file-storage/tests/contracts.rs` shares key/index, scalar, bound and snapshot tests across providers. `file-storage/src/recovery_tests.rs` runs 26 combined mutation/publication/cleanup cases with tiny caches, then checks complete catalog versions, physical and SQL lookup/scan equivalence, key enforcement and a second cold open after further writes. | On-disk B-tree pages, incremental maintenance and new recovery formats require their own crash/rollback evidence. Existing tests simulate interruption/torn writes, not physical power loss. |
| Isolation | `file-storage/tests/isolation.rs` verifies dirty reads/writes, repeated/predicate reads, write skew, absent-key uniqueness, atomic catalog/index visibility, stable cursors, multiple waiters, separate databases, cloned managers and cross-thread ordering on real providers. | New providers or concurrency models must supply equivalent evidence; these schedules are not a formal proof or a fairness/latency guarantee. |

[#31](https://github.com/adityarao2005/database/issues/31) retains awaited commit
and synchronous storage rollback. Its implementation now enforces file-provider
fatal-error state and tests cancelled acquisition/production, consumed and dropped
guards, unpolled completion, failed commit, both delivery-error/commit orderings,
and resource release. Shared lifecycle tests use explicit polls and wake counters
rather than timing sleeps and run on both real providers. Failure tests distinguish
session usability, transaction abort and manager poisoning; reopened file contents
also demonstrate that lost confirmation does not imply rollback. Future detached
workers still need a separate ownership/shutdown/ordering design.

[#32](https://github.com/adityarao2005/database/issues/32) verifies the implemented
serial model through the shared schedules above. Its tests use explicit polls,
registered-waker notifications and cross-thread handshakes, rather than sleeps or
an assumed waiter order. Pending acquisition, constraint failure, cancelled
startup and uncertain completion have distinct retry/cleanup rules. The tests
extend #31 cleanup coverage to anomaly and catalog/index consistency checks; they
do not introduce MVCC, concurrent readers or a background scheduler.

[#33](https://github.com/adityarao2005/database/issues/33) has combined recovery
regression coverage in `file-storage/src/recovery_tests.rs`. A child changes rows,
keys, table/column names, index definitions and an auxiliary table in one storage
transaction. Interruptions during private writes and around root publication must
recover the old or new complete catalog according to the commit boundary. One-
and two-frame caches force eviction; row payloads and the catalog span pages.
After a cold open, exact/composite/prefix-range lookups agree with independently
filtered scans and SQL indexed queries agree with forced scans. Tests also check
NULL uniqueness, failed inserts/updates/index builds, key enforcement after
independent index removal, and continued mutation/commit/reopen. Neither index
entries nor a surviving manager cache can supply the recovered state: the child
exits and the new manager rebuilds entries from persisted definitions and rows.

[#30](https://github.com/adityarao2005/database/issues/30) still requires the
publication-boundary and format-policy review above. Current implementation is
not a reason to skip listed design prerequisites. This document records code and
test evidence; it does not change GitHub issue state or approve dependency gates.

For delivery, check documentation links and agreement with the concrete trait
signatures, run workspace build/tests/fmt/clippy, and explain existing diagnostics.
Review the selected isolation, cancellation, sync and migration policies before
closing #29. Incremental indexes, page reclamation, concurrent readers and better
scheduling can be proposed later with explicit compatibility and recovery plans.
