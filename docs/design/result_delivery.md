# SELECT metadata and bounded result delivery

This design implements the remaining requirements of GitHub #17 and #18 and
records the execution/result-lifecycle choices requested by #15. It covers the
current single-table SELECT subset; no ordering is promised without ORDER BY.

## Decision and alternatives

Return an owned `RowSet` with immutable ordered `Column` metadata and a pull-based
`Stream<Item = Result<Vec<Value>, RowStreamError>>`. Metadata is bound before
scanning, so zero rows and LIMIT 0 have the same schema as nonempty results.
Aliases override output names, wildcard columns follow catalog order, bare
columns retain their names, and unnamed expressions use deterministic `exprN`
names in output order. Duplicate output names are preserved. `DataType::Null`
describes a null-only expression when no concrete type can be inferred.

`ResultSet::Rows` keeps its enum shape and row item type. Backends that previously
returned a channel receiver directly now wrap it with
`RowSet::new(columns.into(), receiver)`. Consumers continue using `Stream` or
`StreamExt::next` and can call `columns()` before reading any rows. `close()`
releases a cursor explicitly; ordinary drop has the same cleanup effect.

SELECT execution writes rows into a private temporary spool, then commits an
implicit transaction before returning the result. Delivery reads one record at a
time. There is no result-sized channel, background producer, or required async
runtime. Dropping the cursor closes and removes the file. Cancellation or failure
while producing a spool drops all temporary files and follows normal statement
rollback/abort policy. I/O failures are explicit errors, never silent truncation.

A borrowed live cursor would prevent the existing API's session reuse and require
lifetime changes throughout `Executable`. A background bounded-channel producer
would require a runtime/spawner and shared transaction ownership. Retaining the
old materialized vector behind a small channel would not bound memory. The spool
keeps the current owned result and session behavior while bounding working memory;
the cost is temporary disk space, eager execution, and blocking local file I/O.

## Memory and ordering

Unordered SELECT scans one row at a time and applies WHERE/OFFSET/LIMIT without
collecting input or output tuples. LIMIT stops the scan once enough rows have
qualified. Providers must deliver incrementally; the serial provider reads rows
by ID from its immutable transaction snapshot rather than cloning all scan rows.
Snapshot/database storage itself is not result buffering.

ORDER BY buffers at most a fixed batch of records and a fixed target byte budget
(one oversized row may exceed that budget), sorts each batch, and merges sorted
runs with two input records and one output buffer at a time. Binary run merging
retains at most logarithmically many run handles; tuple buffering does not grow
with result cardinality. Explicit NULL ordering and mixed numeric comparisons
are preserved. Sorting can require disk proportional to result size. Row size,
metadata, SQL/parameter size, and the provider's database snapshot are outside the
fixed tuple-buffer bound. No query returns an accidental order guarantee merely
because an implementation currently traverses row IDs in order.

`LocalEngine::with_limits` reserves encoded temporary bytes before writing
output and sort runs. The per-statement total includes overlapping merge
inputs and outputs. Unread spools retain their share of the engine-wide
budget until the source closes. Exhaustion returns
`ExecutionError::ResourceExhausted`. The [server](../../server/README.md)
uses this profile by default. `LocalEngine::new` leaves these quotas disabled.

## Transactions and delivery failures

All expression and storage errors occur during execute, before commit/row
delivery. Result metadata and values describe the statement snapshot and survive
later writes, commit, rollback, or connection destruction. Abandoning a result
does not undo a successfully completed statement and cannot hold a transaction
lock. No producer remains blocked waiting for a consumer.

The public RowSet validates row widths, yields a terminal error once, releases
its source on error/EOF, and never polls after termination. A cancelled pending
poll leaves the source owned by RowSet. Explicit close/drop cancels the source
immediately. Delivery I/O errors propagate as RowStreamError and mark the
originating explicit transaction for abort on the next session operation. A
transaction generation marker prevents old results from aborting a later
transaction. As selected in the [#29 design](transactions_recovery.md), commit's
final failure-flag observation before provider ownership transfer is the cutoff:
a failure observed there aborts and rolls back; a later signal cannot veto that
commit, even while confirmation is pending. Local execution tests cover both sides
of this cutoff, including pending success, failure and cancellation without
repeated cleanup. Shared real-provider lifecycle tests additionally cancel scan
and sort production in both autocommit and explicit transactions. Delivery
failures after commit cannot retroactively undo committed work.

## Validation

Test empty-result metadata, aliases, wildcards, duplicate names, expression/NULL
types, LIMIT/OFFSET, and order-independent comparisons without ORDER BY. Test
terminal errors and width checks, cancelled polls, source-drop cleanup,
transaction-generation failure signals, cursor abandonment, session reuse,
snapshot results after writes/connection drop, and early LIMIT scan termination.
Exercise large unordered and ordered results beyond the batch size; instrument
sort buffer bounds and temporary-file cleanup. Inject spool read/write failures
and storage-stream errors. Run workspace build/tests/clippy and formatting checks.
