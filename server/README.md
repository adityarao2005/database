# Running database-server

The binary exports one `LocalEngine` over gRPC. Connections share the database
and each has its own transaction state. Both storage providers serialize
transactions, so a long-running transaction also delays other readers.

## Local development

From the workspace root, start the server in one terminal.

```sh
cargo run -p database-server -- --memory
```

After `LISTENING 127.0.0.1:50051`, run this in a second terminal.

```sh
cargo run -p database-server --example client -- http://127.0.0.1:50051
```

The [client](examples/client.rs) creates a table inside a transaction, binds
an integer and text, selects a row, then rolls back. It reads the saved result
after rollback and prints `[String("O'Reilly")]`. The example can run again.
Use `--listen 127.0.0.1:0` on the server to choose a free port and pass the
printed address to the client.

The [exporter example](examples/exporter.rs) shows how an application can
serve its own engine. Run `cargo run -p database-server --example exporter`
in place of the standalone process to try it with the same client.

## Persistent storage

Use a new path for initial creation. This fails if the file already exists.

```sh
cargo run -p database-server -- --file ./example.db --create-new
```

Stop with Ctrl+C or, on Unix, SIGTERM. Reopen the existing database without
the creation flag.

```sh
cargo run -p database-server -- --file ./example.db
```

One process holds the database file lock. Shutdown stops admission, cancels
waiting work, rolls back unfinished transactions, waits for commits already
handed to the engine, and releases snapshots. Blocking file operations can
delay shutdown. If the connection breaks during commit, reconcile the outcome
from a fresh session before retrying any write. The client reports
`TransactionError::CompletionLost` when it loses confirmation.

## Credentials and TLS

The development default allows plaintext and anonymous access on loopback.
Anyone who can reach that listener can use the database. For a non-loopback
bind, supply a PEM certificate chain, private key and token file. Supply each
token as a separate line of visible ASCII without spaces or blank lines.
Use distinct tokens for different clients. Keep these files private.

```sh
cargo run -p database-server -- --memory --listen 0.0.0.0:50051 \
  --tls-cert server.pem --tls-key server.key --token-file allowed-tokens
```

Use the certificate's DNS name in the endpoint. Pass a trusted CA certificate
and a file containing only this client's token.

```sh
cargo run -p database-server --example client -- \
  https://db.example.test:50051 ca.pem client-token
```

`GrpcConnector::with_bearer_token` sends the credential on every RPC. A token
owns its sessions and results. All authenticated clients can execute the
supported SQL against the same database. There are no table-level roles.
Restart to reload credentials. This is a proof of concept.

## Limits and tests

Run `cargo run -p database-server -- --help` for all flags. Examples include
`--max-sessions 8`, `--page-rows 32`, `--timeout-ms 5000` and
`--max-output-bytes 1048576`. Default limits include 32 sessions, 256 rows per
page, 64 MiB per result spool, 128 MiB of temporary files per statement and
1 GiB of live temporary files per engine. These limits exclude the database
file and catalog. See [all defaults](../docs/design/remote_sql_db.md#initial-limits-and-deployment-profile).

The client renews session and result leases while its Tokio runtime is running.
Without renewal, idle sessions expire after 60 seconds and results after 120
seconds. Absolute limits are 120 seconds per explicit transaction and 10 minutes
per result. Read or drop results promptly to release their storage.

```sh
cargo test --locked -p database-server
cargo test --locked -p database-grpc --test exporter
```

The [process tests](tests/) use temporary paths and OS-assigned loopback ports.
They run the shared SQL contracts, exercise TLS and handle ownership, and
restart a file server after shutdown and a lost commit acknowledgement.
