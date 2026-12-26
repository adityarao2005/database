# Remote engine

This crate currently contains a scaffold. The [#35 design](../docs/design/remote_sql_db.md)
and [candidate Protobuf schema](../docs/design/proto/database_v1.proto) specify the
next implementation.

The target is `Client<RemoteEngine<C>>`: a generic connection/session adapter over
a protocol connector `C`. The first connector uses gRPC/Protobuf through a separate
`database-grpc` library. That library also provides a reusable exporter around an
embedded engine; the standalone binary configures the engine, storage and port.
The generic remote crate will use engine-owned values/results and remain free
of Tonic, Protobuf and SQL-parser dependencies.

The design preserves application-facing async transaction methods and owned
`RowSet` results. It proposes an async confirmed backend rollback plus a separate
synchronous drop-cleanup hook; that trait amendment, session actor, leases and
paged result source are implementation work under #36–#40.
