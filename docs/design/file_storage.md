# Paged file storage: local MVP

This design covers #24 and the implementation/tests in #25 and #26. The file
provider implements the existing storage traits directly; it does not wrap the
in-memory provider or retain unindexed row payloads in memory. SQL parsing remains in the
local engine. The first version supports tables, renames, batched row CRUD,
NOT NULL, primary keys, unique constraints and user-visible indexes. Views,
foreign keys and checks return explicit unsupported-operation errors.

The [#29 transaction and recovery design](transactions_recovery.md) defines the
shared isolation, cancellation and lock-order baseline and tracks remaining
#30–#33 verification. This document owns the file format and crash model.

## Pages, catalog and cache

Files contain fixed 4096-byte pages, little-endian fields, explicit magic/version
and page-size fields, and a noncryptographic FNV-1a checksum on every page. Pages
0 and 1 hold alternating commit roots. Other pages contain immutable row or
catalog fragments: page ID, next-fragment ID, payload length, kind, data, checksum.
Rows and catalogs can span pages. Version 1 limits each encoded blob to 64 MiB;
decoders validate lengths/counts before allocation and reject trailing bytes,
bad tags, broken chains, inconsistent IDs and unsupported versions.

Version 1 keeps the original text encoding (tag 6) for ordinary `TIME` values
and leap seconds following second 59. Chrono also allows a leap at a different
second through its raw nanosecond API. Text formatting loses that distinction,
so those values alone use tag 7 with two little-endian `u32` fields, seconds
since midnight and raw nanoseconds. Older readers reject rows containing tag 7.
Existing tag 6 values remain readable.

The catalog persists stable IDs, names, ordered column types/nullability, key
constraints, index definitions, allocation counters and row-ID-to-blob references.
An optional tagged index extension follows the original version-1 catalog;
existing files without it open with no indexes and receive it on their next
write commit. Older readers reject extended catalogs rather than ignore indexes.
Catalog metadata and the row directory reside in memory; row payloads are fetched through the page
cache. This is not a bounded-memory B-tree catalog. Dropping/recreating an object
does not reuse its logical ID. Row IDs remain stable during updates and renames.
Key validation uses workspace proportional to the number of keys/rows; mutation
batches are also materialized. The bounded-frame promise applies to cached page
contents, not the catalog, key-validation workspace or caller-owned rows.

The buffer pool has a configurable hard number of resident frames. Pin guards
keep a page resident; eviction chooses the least-recently-used unpinned frame.
If every frame is pinned, acquisition returns an explicit busy error. Dirty
private pages are written before eviction. Counters expose hits, misses, reads,
writes, evictions, resident, dirty and pinned pages. Multi-page blobs release
each pin before fetching the next, so a one-frame cache remains usable.

## Transactions and publication

One async mutex serializes transactions from a manager. A transaction owns a
private catalog copy; mutations append immutable row pages and update only that
copy. Each storage operation validates a candidate and rebuilds affected index
entries before installing its metadata, so recoverable errors leave earlier
pending work intact. Constraints validate
the resulting table, including duplicates within a batch.

Commit appends a new catalog chain, flushes dirty pages, calls sync_all, writes
the alternate root with an incremented generation, then sync_all again. Only
then does it replace the manager's committed catalog. Read-only commits do not
publish a new root. A transaction-local flag latches fatal operation/cursor errors.
After a busy-pool `Conflict`, reads/writes reject further work and commit discards
the transaction with `InvalidState`; rollback/drop remain available. This does
not poison the manager. Disk errors additionally poison the manager; callers
must drop/reopen it rather than continue from an uncertain state. The commit body uses synchronous
I/O and has no cancellation point after publication starts.

Rollback/drop discards the private catalog without publishing. Orphan private
pages may remain cached or on disk, including pages spilled by eviction. They
are never reachable from committed roots. Pages are append-only; reclamation,
compaction and free lists are deferred. Owned scan snapshots retain their page
pool and immutable directory, and may outlive a transaction; they keep the file
lock alive until dropped.

## Open, locks and durability limits

The [#32 isolation suite](../../file-storage/tests/isolation.rs) verifies the
transaction-wide serial model against both memory and file providers. Queued
sessions observe committed catalog/row/index state only after acquiring exclusion;
read-only transactions also block writers. File-manager clones share that
exclusion even through different engines, while separate files are independent.
The tests include rollback/drop, multiple waiter cancellation, cross-thread
updates and old cursors across later writes/table drop. There is no FIFO, timeout,
concurrent-reader or automatic-retry promise; see the
[retry policy](transactions_recovery.md#verified-schedules-and-retry-policy-32).

`create` uses create_new and never overwrites a file. `open` requires an existing,
valid database and validates catalog and referenced row chains. Both acquire an
exclusive OS file lock for the lifetime of the manager/transactions/cursors.
On Unix the final buffer pool owner explicitly unlocks the file so a temporary
descriptor inherited by a child during process startup cannot delay reopening.
Separate processes and separate managers cannot open the same file concurrently;
connections share one manager. Aliases to the same underlying file are protected
by the OS lock rather than a path-string registry.

Opening validates both roots independently and selects the highest valid
generation. Adjacent valid roots must have consistent generations; generation
parity must match its slot (except the two initial generation-zero roots). A root
with a torn header/checksum or short read may be ignored when the other root is
valid. A checksum-valid unsupported version is rejected. If neither root is
valid, opening fails without modifying the file. After selecting a valid root,
all referenced catalog and row chains must validate: corrupt published data is
an error, not a reason to silently roll back to an older catalog.

This provides crash recovery through shadow paging rather than WAL replay.
Before publication, the prior root still references immutable, previously synced
pages. New data/catalog pages are synced before the alternate root is written;
the root is synced before commit reports success. An interrupted root write can
therefore recover the prior commit; a complete root can expose the new commit.
A commit with lost confirmation may have persisted and must not be blindly
retried. Failed I/O poisons the live manager even if reopening can recover it.

A crash during append can leave a partial orphan tail. Opening does not rewrite
or truncate it: future allocation starts at the next page boundary, while a
partial page referenced by the selected root still fails validation. Subsequent
commits overwrite the alternate root and continue normal generation allocation.
Successful creation syncs the parent directory on Unix so the directory entry is
durable too; directory-entry durability on other platforms is not guaranteed.
A crash before initial creation publishes any valid root leaves an invalid file
that must be handled explicitly, never silently reinitialized by `open`.

The recovery model assumes immutable previously synced pages survive and the
filesystem honors `sync_all` ordering. Checksums detect damage; recovery does not
repair arbitrary corruption of both roots or published data. Random corruption
of one root is indistinguishable from a torn publication and may select the
other generation. There is no cross-process reader concurrency, encryption or
tamper-protection claim.

An atomic-rename snapshot format would be simpler, but rewrites every row and
does not exercise a real page cache. In-place dirty-page updates require WAL or
undo before eviction. Append-only copy-on-write pages give this MVP safe logical
rollback and a real bounded cache with recovery confined to the stated crash model.

## Validation and release

The #31 lifecycle suite in `file-storage/tests/transaction_lifecycle.rs` runs on
both providers and checks guard cleanup, cancelled queued acquisition, unpolled
completion and cancelled scan/sort production. It verifies blocked waiters wake
and can proceed and that file handles release their lock after cleanup. File
unit tests additionally cover fatal busy operations and raw cursors, preservation
of the `Conflict` category through validation, generation-specific abort flags,
I/O poisoning and public commit failure with safe reopen.

Test cache bounds, LRU hits/eviction, pinned exhaustion, dirty writeback and
multi-page records. Exercise SQL through Client/LocalEngine on memory and file
providers with the same contract suite. Verify rollback/drop, constraint failure,
schema/row identity and all scalar types. Use subprocesses for clean reopen and
conflicting-open tests. Reject bad versions, headers, payload checksums, truncated
files and bad catalog references without changing the source file. Inject commit
failures before/after root publication; verify poisoning and no false success.
Run workspace build/test/fmt/clippy, explain existing diagnostics, and ship an
embedded create/write/read/reopen example.

Subprocess tests exit without destructors before publication, during partial
page/root writes, after the root write and after its sync, then reopen and commit
again. These test process interruption and injected torn writes, not physical
power loss or every filesystem/device failure.

## Secondary indexes

Index definitions persist with the catalog. Ordered B-tree entries live in
memory and are rebuilt from validated rows on open; they are not persisted as
B-tree pages. The same utility serves the memory backend. Creation validates
existing rows and unique keys before installing the index. Row operations build
replacement entries privately and install them with the candidate row directory.
A failed mutation keeps previous pending rows and entries intact. Dropping a
table removes its indexes; renames preserve bindings through stable IDs.

Exact and ordered prefix/range lookups fetch only matching row blobs. Both SQL
and physical lookup tests cover composite keys, bounds, snapshot cursors and
rollback. A page-read comparison verifies that SQL index selection avoids a
full row scan. Index entries, matching row-ID lists, mutation/rebuild workspace
and catalog metadata scale with database/query size; only page-cache frames and
local result/sort batches have hard bounds. Incremental index maintenance,
on-disk B-tree pages and compaction/reclamation remain future work.

### Combined row, key and index recovery (#33)

The test-only [recovery suite](../../file-storage/src/recovery_tests.rs) runs 13
interruption/cleanup cases with both one- and two-frame caches (26 child-process
runs). Each candidate transaction renames the main table/column, updates/deletes/
inserts rows, replaces a composite index and unique constraint, and replaces an
auxiliary table with its own key/index. A retained exact index makes the catalog
span pages; large row payloads exercise fragmented row chains and eviction.

Cases cover a partial row write, exit with fully staged private work, a partial
private catalog write, pre-publication exit, a torn root, complete root write
before sync, root sync before in-memory publication, confirmed commit, rollback,
drop and commit errors before/after publication. Unpublished/rolled-back work
must recover the complete old catalog; synced work must recover the complete
new one. A complete unsynced root or lost confirmation permits either complete
version, rather than any mixture of names, keys, index definitions and rows.

Reopening must not rewrite the file, and index rebuilding must perform no database
writes. Tests check stable IDs and exact catalog membership, compare exact and
prefix/range lookup results with filtered physical scans, and compare indexed
SQL predicates with forced scans. Recovered keys and independent unique indexes
reject duplicates while allowing multiple NULLs. Failed mutation/index-build
candidates preserve rows, entries and allocation counters. Removing an ordinary
index cannot disable a separate table key.

Finally, each recovered manager updates/deletes/inserts again and creates another
index, commits and is dropped. A second cold open verifies the newly persisted
row/index state and further lookups, including absent old keys. This exercises
continued root publication after torn writes and orphan tails. The suite reuses
test-only fault hooks; it does not introduce a production recovery mode or claim
physical power-loss/device-failure coverage.
