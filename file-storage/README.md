# File storage

`FileStorageManager` implements the local engine's storage traits with a versioned
paged file and its own bounded LRU buffer pool. It persists schema, stable object
IDs, row locations, values, NOT NULL, primary/unique keys and index definitions. It has no dependency
on the in-memory backend outside tests.

```rust,ignore
use engine::Client;
use file_storage::{FileStorageManager, FileStorageOptions};
use local_engine::LocalEngine;

let storage = FileStorageManager::create_with_options(
    "my.db", FileStorageOptions { buffer_pages: 64 },
)?;
let client = Client::new(LocalEngine::new(storage));
let mut connection = client.connect().await?;
```

Use `open`/`open_with_options` for existing databases. `create` never overwrites
an existing path; `open` never silently initializes an empty or invalid file.
The default cache is 64 frames, each 4096 bytes; configure 1..16384 frames.
`buffer_pool_stats()` reports cache hits/misses, disk reads/writes, dirty/pinned
pages and evictions. Read counters cover cached data/catalog pages; write
counters also include commit-root publication.

Run the embedded example with a new path:

```sh
cargo run -p file-storage --example embedded -- /tmp/my-new-database.db
```

It creates a keyed table and index, inserts, selects, updates, deletes, rolls back, closes/reopens and
verifies persisted values. The resulting file remains at the supplied path.

Transactions are serial. Connections should share one manager/LocalEngine;
separate managers/processes opening the same file receive a locking error until
all managers, transactions and storage scan cursors have dropped. Public SQL
results are independently spooled by the local engine and do not hold this lock.
Dropping an unfinished transaction discards its unpublished catalog and rows.

Fatal operation or raw-cursor errors abort the originating storage transaction;
further work is rejected and commit discards pending changes. Rollback/drop still
release its resources. A busy cache aborts only that transaction; an I/O error
also poisons the manager and requires reopening.

Successful commits flush page data and sync before publishing/syncing the new
catalog root. An I/O failure makes the manager unusable. Drop all handles and
reopen; an uncertain commit may have published. Opening recovers a valid commit root after an interrupted or torn publication,
ignoring partial orphan tails. It validates all data reachable from the selected
root and rebuilds in-memory index entries. Opening never rewrites the file;
unsupported formats, two invalid roots and corrupt published data are rejected.
A lost commit confirmation still means an uncertain outcome. Recovery assumes
previously synced pages survive and the filesystem honors sync ordering; it does
not repair arbitrary data corruption. Creation also syncs the parent directory
on Unix; other platforms do not promise directory-entry durability.

This MVP uses blocking file I/O, append-only copy-on-write pages, an in-memory
catalog/row directory and full key validation. Rollback, update and deletion may
leave unreachable pages; compaction/reclamation are deferred. Crash recovery uses shadow paging rather
than a WAL.
Cache frames are bounded, while catalog metadata, index entries, matching row-ID
lists, mutation batches and validation/rebuild workspace scale with database or
statement size. Index definitions persist, but their B-tree entries are rebuilt
on open and after affected-table mutations; on-disk indexes and incremental
maintenance remain future work. Individual row/catalog
blobs are limited to 64 MiB and tables to 4096 columns. Views, foreign
keys and checks are explicitly unsupported.

See the [format, cache and durability design](../docs/design/file_storage.md).
Run `cargo test -p file-storage`; tests cover a shared memory/file SQL contract,
one/two-frame caches, multi-page values, process locking/reopen, corruption
rejection, constraint/index atomicity, index access page reads, commit fault
injection and subprocess interruption/recovery. The shared
[transaction lifecycle suite](tests/transaction_lifecycle.rs) verifies cancellation,
guard cleanup, waiter progress and file-lock release with both real providers.
The [isolation suite](tests/isolation.rs) verifies serial read/write schedules,
uniqueness races, atomic schema/index changes, stable cursors, cancelled waiters,
independent databases, cloned managers and cross-thread session ordering.

The [combined recovery tests](src/recovery_tests.rs) interrupt transactions that
change rows, keys, indexes and table definitions together. They run 26 scenarios
with one/two-frame caches, validate complete recovered catalog versions and
lookup/scan equivalence, check uniqueness and failed-write atomicity, then commit
more changes and verify a second cold open. These simulate process interruption
and torn writes within the documented recovery model.
