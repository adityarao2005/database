# File storage

`FileStorageManager` implements the local engine's storage traits with a versioned
paged file and its own bounded LRU buffer pool. It persists schema, stable object
IDs, row locations, values, NOT NULL and primary/unique keys. It has no dependency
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

It creates, inserts, selects, updates, deletes, rolls back, closes/reopens and
verifies persisted values. The resulting file remains at the supplied path.

Transactions are serial. Connections should share one manager/LocalEngine;
separate managers/processes opening the same file receive a locking error until
all managers, transactions and storage scan cursors have dropped. Public SQL
results are independently spooled by the local engine and do not hold this lock.
Dropping an unfinished transaction discards its unpublished catalog and rows.

Successful commits flush page data and sync before publishing/syncing the new
catalog root. An I/O failure makes the manager unusable. Drop all handles and
reopen; an uncertain commit may have published. Invalid/corrupt/unsupported files
are rejected without rewriting them. Full recovery after crashes/torn writes and
directory-entry durability for newly created files are not promised.

This MVP uses blocking file I/O, append-only copy-on-write pages, an in-memory
catalog/row directory and full key validation. Rollback, update and deletion may
leave unreachable pages; compaction/reclamation and WAL recovery are deferred.
Cache frames are bounded, while catalog metadata, mutation batches and constraint
validation workspace scale with database/statement size. Individual row/catalog
blobs are limited to 64 MiB and tables to 4096 columns. Indexes, views, foreign
keys and checks are explicitly unsupported.

See the [format, cache and durability design](../docs/design/file_storage.md).
Run `cargo test -p file-storage`; tests cover a shared memory/file SQL contract,
one/two-frame caches, multi-page values, process locking/reopen, corruption
rejection, constraint atomicity, and commit fault injection.
