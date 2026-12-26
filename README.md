# PoC SQL Database in Rust

Motivation behind this is to apply concepts learned in SFWRENG 3DB3 Databases course into building a real database. I've chosen Rust as its super fast and memory safe and Databases need to be fast and memory safe.

NOT MEANT FOR PRODUCTION USE

## Current features

The local engine supports single-table SELECT/INSERT/UPDATE/DELETE, transactional
table DDL, primary/unique keys and user-visible indexes over memory or paged file
storage. SELECT results use bounded temporary-file spooling; file storage recovers
interrupted commits through copy-on-write pages and alternating commit roots.
See the [SQL subset](./docs/design/sql_preparation.md) and
[storage limits](./docs/design/file_storage.md).

The [remote engine](./remote-engine/README.md) uses the same client API over
a replaceable connector. The [standalone server](./server/README.md) exports
one embedded engine over gRPC. It runs the same SQL and index tests over both
storage providers through the [v1 protocol](./protocol/README.md).

## Design Docs

You may find design docs in [here](./docs/design/README.md)

## Usage

Start a disposable server on `127.0.0.1:50051` from the workspace root.

```sh
cargo run -p database-server -- --memory
```

In a second terminal, run a transaction through the remote client.

```sh
cargo run -p database-server --example client
```

See the [usage guide](./docs/usage/README.md) for embedded execution and
[server configuration](./server/README.md) for persistence, TLS and credentials.

Contains AI generated code.
