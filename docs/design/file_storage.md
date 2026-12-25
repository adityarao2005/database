# Paged file storage: local MVP

This design covers #24 and the implementation/tests in #25 and #26. The file
provider implements the existing storage traits directly; it does not wrap the
in-memory provider or load all row values on open. SQL parsing remains in the
local engine. The first version supports tables, renames, batched row CRUD,
NOT NULL, primary keys and unique constraints. Indexes, views, foreign keys and
checks return explicit unsupported-operation errors, matching the memory MVP.

## Pages, catalog and cache

Files contain fixed 4096-byte pages, little-endian fields, explicit magic/version
and page-size fields, and a noncryptographic FNV-1a checksum on every page. Pages
0 and 1 hold alternating commit roots. Other pages contain immutable row or
catalog fragments: page ID, next-fragment ID, payload length, kind, data, checksum.
Rows and catalogs can span pages. Version 1 limits each encoded blob to 64 MiB;
decoders validate lengths/counts before allocation and reject trailing bytes,
bad tags, broken chains, inconsistent IDs and unsupported versions.

The catalog persists stable IDs, names, ordered column types/nullability, key
constraints, allocation counters and row-ID-to-blob references. Catalog metadata
and the row directory reside in memory; row payloads are fetched through the page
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
copy. Each storage operation validates a candidate before installing its metadata,
so recoverable errors leave earlier pending work intact. Constraints validate
the resulting table, including duplicates within a batch.

Commit appends a new catalog chain, flushes dirty pages, calls sync_all, writes
the alternate root with an incremented generation, then sync_all again. Only
then does it replace the manager's committed catalog. Read-only commits do not
publish a new root. Disk errors poison the manager; callers must drop/reopen it
rather than continue from an uncertain state. The commit body uses synchronous
I/O and has no cancellation point after publication starts.

Rollback/drop discards the private catalog without publishing. Orphan private
pages may remain cached or on disk, including pages spilled by eviction. They
are never reachable from committed roots. Pages are append-only; reclamation,
compaction and free lists are deferred. Owned scan snapshots retain their page
pool and immutable directory, and may outlive a transaction; they keep the file
lock alive until dropped.

## Open, locks and durability limits

`create` uses create_new and never overwrites a file. `open` requires an existing,
valid database and validates catalog and referenced row chains. Both acquire an
exclusive OS file lock for the lifetime of the manager/transactions/cursors.
Separate processes and separate managers cannot open the same file concurrently;
connections share one manager. Aliases to the same underlying file are protected
by the OS lock rather than a path-string registry.

Both root pages must validate; the greatest generation selects the current
catalog. Corruption is rejected rather than silently falling back to an older
commit. Clean successful commit/reopen preserves data, assuming sync_all and the
filesystem honor their contracts. Directory-entry durability on newly created
files is not promised. A crash or I/O failure during publication may require
recovery or cause open to reject the file. There is no WAL, recovery replay,
cross-process reader concurrency, encryption or tamper-protection claim.

An atomic-rename snapshot format would be simpler, but rewrites every row and
does not exercise a real page cache. In-place dirty-page updates require WAL or
undo before eviction. Append-only copy-on-write pages give this MVP safe logical
rollback and a real bounded cache without pretending to implement full recovery.

## Validation and release

Test cache bounds, LRU hits/eviction, pinned exhaustion, dirty writeback and
multi-page records. Exercise SQL through Client/LocalEngine on memory and file
providers with the same contract suite. Verify rollback/drop, constraint failure,
schema/row identity and all scalar types. Use subprocesses for clean reopen and
conflicting-open tests. Reject bad versions, headers, payload checksums, truncated
files and bad catalog references without changing the source file. Inject commit
failures before/after root publication; verify poisoning and no false success.
Run workspace build/test/fmt/clippy, explain existing diagnostics, and ship an
embedded create/write/read/reopen example. Full crash recovery remains #30.
