# database-grpc

This crate generates both sides of the `database.v1.Database` service from the
[protocol library](../protocol/README.md) descriptor. The generated Tonic
methods use the same `database_protocol::v1` types as the standalone codec.

## Connecting through the engine API

Pass a configured Tonic `Channel` or a compatible service to `GrpcConnector::new`.
Use `Client::new(RemoteEngine::new(connector))` on a Tokio runtime with timers
enabled. Keep the runtime running while connections or row sets exist, including
while polling pages. See the [usage example](../docs/usage/README.md#standalone-and-remote-execution).

Each connection has a worker that orders commands, renews its lease and waits
for commit or rollback even if the caller drops the wait. Dropping an unfinished
transaction requests rollback. Dropping the connection requests close. Once a
commit acknowledgement is missing or invalid, the connector reports
`CompletionLost` and abandons the session. A fresh connection is required to
reconcile the outcome. Commands are never automatically replayed.

Each result owns a separate lease and fetches one page at a time. Cancelling
a row wait retains that fetch. EOF, terminal error or early close releases the
result. Requests have a 30 second deadline. Cleanup after transport or runtime
loss also depends on the server expiring abandoned handles.

Use `GrpcConnector::with_bearer_token(channel, token)?` on a TLS channel for
authenticated deployments. See the [runnable client](../server/examples/client.rs).

## Exporting an engine

`GrpcExporter::new(engine)` serves an engine with the loopback development
defaults. Use `GrpcExporter::with_config(engine, config)?` for tokens,
leases and limits. Pass `exporter.service()` to Tonic so customized request
limits apply before Protobuf decoding. The exporter owns the engine and
creates one bounded worker per session. Call `exporter.shutdown().await` while
the runtime is still running to finish cleanup. The application supplies
the listener and TLS configuration.

See the [embedding example](../server/examples/exporter.rs) and
[standalone binary](../server/README.md). The [exporter tests](tests/exporter.rs)
drive sequence, lease, cancellation and paging edge cases directly. The
[session tests](tests/session.rs) and [loopback test](tests/connector.rs)
exercise the connector against scripted services.

## Low-level bindings

Implement `database_grpc::database_server::Database` and pass the implementation
to `database_grpc::server`. Pass a compatible transport or the in-process service
to `database_grpc::client`. Both helpers set 8 MiB send and receive limits.
The [binding tests](tests/bindings.rs) exercise this setup without a listener.

The generated encoder and decoder check the default v1 limits. Incoming
malformed payloads fail before handler dispatch. Tonic can wrap outgoing
encoding failures in an `Internal` status. Validate outbound messages first
with the session's `Codec` to retain specific errors and enforce tighter limits.
Use the reply checks documented in the protocol library before accepting a
response. `GrpcConnector` applies negotiated limits during reply decoding
and tracks session sequences and transaction generations for you.

Run `cargo test -p database-grpc` from the workspace root.
