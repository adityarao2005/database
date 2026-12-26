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

The [v1 protocol library](./protocol/README.md) and [gRPC bindings](./grpc/README.md)
support message validation and in-process RPC tests. Remote SQL execution and
the standalone server are still planned.

## Design Docs

You may find design docs in [here](./docs/design/README.md)

## Usage

You may find usage docs in [here](./docs/usage/README.md)

Contains AI generated code.
