# database-grpc

This crate generates both sides of the `database.v1.Database` service from the
[protocol library](../protocol/README.md) descriptor. The generated Tonic
methods use the same `database_protocol::v1` types as the standalone codec.

Implement `database_grpc::database_server::Database` and pass the implementation
to `database_grpc::server`. Pass a compatible transport or the in-process service
to `database_grpc::client`. Both helpers set 8 MiB send and receive limits.
The [binding tests](tests/bindings.rs) exercise this setup without a listener.

The generated encoder and decoder check the default v1 limits. Incoming
malformed payloads fail before handler dispatch. Tonic can wrap outgoing
encoding failures in an `Internal` status. Validate outbound messages first
with the session's `Codec` to retain specific errors and enforce tighter limits.
Use the reply checks documented in the protocol library before accepting a
response. The future connector and exporter must also enforce the negotiated
limits on incoming data and own session state.

These bindings supply RPC dispatch. They do not start a runtime, listen on a
port or execute SQL. Run `cargo test -p database-grpc` from the workspace root.
