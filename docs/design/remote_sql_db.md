# gRPC exporter, standalone server and remote engine

Design for [#35](https://github.com/adityarao2005/database/issues/35), under
[#34](https://github.com/adityarao2005/database/issues/34). The chosen first
transport is actual gRPC with Protobuf messages over HTTP/2. The standalone
application configures the embedded `LocalEngine` and attaches a server exporter;
the client uses `Client<RemoteEngine<C>>`, with a replaceable connector `C`.
SQL preparation/execution/storage remain in the embedded implementation.

The [v1 schema](../../protocol/proto/database_v1.proto),
[Prost codec](../../protocol/README.md) and [generated gRPC bindings](../../grpc/README.md)
are implemented under #36. The [generic remote engine](../../remote-engine/README.md)
and [gRPC connector](../../grpc/README.md) are implemented under #37. The
[exporter](../../grpc/src/exporter.rs) and [standalone binary](../../server/README.md)
run the embedded engine behind the same interface. Tests use scripted peers,
in-process transports and real server processes on loopback.
The [local transaction](transactions_recovery.md) and
[result delivery](result_delivery.md) contracts remain the behavior to preserve.

## Architecture and crate boundaries

```mermaid
flowchart LR
    subgraph Application["Application"]
        Client["Client with RemoteEngine"] --> Remote["Remote connection handle"]
        Remote --> Connector["Protocol connector"]
    end
    Connector <--> Wire["gRPC and Protobuf over HTTP/2"]
    subgraph Standalone["Standalone server"]
        Wire <--> Exporter["GrpcExporter"]
        Exporter --> Worker["Worker for each logical session"]
        Worker --> Local["Embedded LocalEngine"]
        Local --> Storage["Shared memory or file storage manager"]
        Worker --> Results["Owned result registry"]
        Exporter <--> Results
    end
```

The exporter adapts sessions, parameters, results and errors; it does not parse
SQL or access storage pages. One configured engine/storage manager is shared by
all sessions. Opening a connection creates a logical session, not another file
manager. Connections can share an HTTP/2 channel without sharing transaction state.
Database paths are server configuration, never client-supplied filesystem paths.

| Crate/package | Responsibility and permitted dependencies |
| --- | --- |
| `engine` | Existing application-facing traits, values, results and guards; no gRPC dependency. |
| `local-engine` and providers | Existing embedded behavior and serial isolation. Server execution budgets are explicit local options, not protocol parsing in storage. |
| `remote-engine` | Generic `RemoteEngine<C>`, connection wrapper and connector/session traits using engine-owned types. No Tonic, Protobuf or SQL AST dependency. |
| `protocol` / `database-protocol` | Versioned schema, generated message types, validation and golden tests using Prost. Independent of the runtime, transport and engine. |
| `grpc` / `database-grpc` | Generated Tonic RPC stubs, validated codec, wire/value adapters, `GrpcConnector`, `GrpcExporter<E>` and paged delivery. |
| `server` / `database-server` | Configures one LocalEngine with memory/file storage, runtime, exporter, listen address, credentials and shutdown. |

The [JSON Lines test connector](../../remote-engine/tests/json_lines.rs) exercises
the same client API over an in-memory pipe. The generic engine has no Protobuf
dependency. Only SQL and separately typed parameters describe the query on
the wire. The server owns the parser AST, storage IDs and physical plan.

Use Tokio for the gRPC client/server runtime, Tonic for HTTP/2 RPC service/client
integration, and Prost for messages. The lockfile records the compatible versions
used to build and test the bindings.
Tonic documents its Tokio-based transport and separately configurable message
limits; configure both send and receive limits explicitly rather than relying
on defaults. See [Tonic](https://docs.rs/tonic/latest/tonic/).

## Connector and confirmed rollback

The [connector traits](../../remote-engine/src/lib.rs) have the following shape.

```rust,ignore
#[async_trait]
trait Connector: Send + Sync {
    type Session: RemoteSession;
    async fn open(&self) -> Result<Self::Session, ConnectionError>;
}
#[async_trait]
trait RemoteSession: Send {
    async fn execute(&mut self, sql: &str, values: &[Value])
        -> Result<ResultSet, ExecutionError>;
    async fn begin(&mut self) -> Result<(), TransactionError>;
    async fn commit(&mut self) -> Result<(), TransactionError>;
    async fn rollback(&mut self) -> Result<(), TransactionError>;
    fn request_rollback(&mut self);
    fn request_close(&mut self);
}
```

`RemoteEngine<C>` implements `Engine`; its handle owns `C::Session` and the public
connection still borrows the engine through the existing lifetime witness.
A result source owns the connector/channel resources it needs without borrowing
that connection. SQL is not interpolated or parsed on the remote client.

Explicit rollback must report the server's confirmation. Guard drop must hand
off cleanup without waiting on the network. The backend API separates these
operations.

```rust,ignore
#[async_trait]
trait ConnectionHandle: Executable {
    async fn begin_transaction(&mut self) -> Result<(), TransactionError>;
    async fn commit_transaction(&mut self) -> Result<(), TransactionError>;
    async fn rollback_transaction(&mut self) -> Result<(), TransactionError>;
    fn request_rollback(&mut self); // Synchronous transfer of cleanup responsibility.
}
```

Public `Transaction::rollback(self).await` remains unchanged at application call
sites, but now awaits the acknowledgement. It sets `finished` before awaiting;
`Drop` calls `request_rollback` instead. Local rollback still completes in one
poll. Remote rollback transfers work to its session actor before the first
await; cancellation of its observer cannot cancel cleanup. Dropping an unpolled
completion future still drops its unfinished guard and requests rollback.

An active transaction has exclusive access to its connection. The gRPC session
uses that guarantee to hand off completion immediately through a one-slot queue.
If the handoff fails, the sender closes and the connection becomes unusable.
The worker finishes transferred completions before reading another command.
It cancels the session on loss of confirmation. Dropping the connection closes
the sender, and the worker sends an ordered close after any pending completion.
Closing the runtime can prevent delivery of cleanup requests, so the server
must expire abandoned sessions.

Backend implementors must provide both rollback methods. Local storage still
rolls back synchronously. The generic engine is runtime independent.
`GrpcConnector` requires a running Tokio runtime with timers enabled and
reports invalid configuration when opened outside Tokio.

The opening task retains an outstanding handshake so it can close a late
session after the caller cancels. Session and result renewals run independently.
Cleanup can interrupt a pending renewal. The connector checks negotiated limits
while decoding unary replies, before Protobuf can discard unknown fields.

## Service and ownership

The schema defines these unary RPCs; Protobuf/gRPC provide encoding and transport
framing. Do not add a second custom TCP frame format. Service path
`database.v1.Database` fixes the major version. Minor version/capabilities and
actual limits are exchanged before any SQL is admitted.

| RPC | Semantics |
| --- | --- |
| `OpenSession` | Validate version, required capabilities and authentication; start a worker and return an opaque session handle. |
| `Apply` | Execute one ordered session command: SQL, begin, commit, confirmed rollback or confirmed close. Return command success, rows descriptor or typed failure. |
| `FetchRows` | Pull a bounded page from an independent owned result handle. |
| `ReleaseResult` | Idempotently close/delete a result; dropping a client row set signals this asynchronously. |
| `Renew` | Renew live session/result leases; cannot resurrect expired handles. |
| `CancelSession` | Signal closure/cancellation, optionally guarded by the in-flight sequence. Its acknowledgement is receipt of interest withdrawal, not rollback confirmation. |

Session and result handles are 32 random opaque bytes generated by an established
OS-backed random facility. Bind each to its authenticated principal and check that
binding on every RPC. Handles are not storage object IDs. Restart forgets sessions,
operation sequence state and results; they never silently reconnect to a different
transaction. Existing database data remains governed by file recovery.

Each session has one ordinary command in flight. Sequences start at one and are
consumed on admission, including a command that ends in a SQL error. Duplicate,
out-of-order or concurrent commands are protocol violations: never re-execute a
previous sequence or infer success from it. Reject and close that logical session,
preserving an already-started commit's outcome as potentially unknown. This is
live-session duplicate suppression, not durable exactly-once execution.

A successful reply must match the requested sequence/outcome and describe the
resulting session phase. Explicit begin increments a session-local transaction
generation; zero means outside an explicit transaction. Rows retain their origin
generation even after commit/rollback. Unknown outcomes, invalid sequences or
malformed replies invalidate the client session; the connector never guesses a
new sequence or silently replays SQL to recover it.

## Results, paging and backpressure

Select unary execute plus pull pages for v1. `Apply(Execute)` completes embedded
execution first and returns either a command result or `RowsOpened` with ordered
column metadata. An autocommit transaction has finished before this reply. The
server transfers its owned `RowSet` to the result registry, so unread rows cannot
block the session's next operation or commit. Result handles are independently
leased and remain readable after session close while their own lease survives.

The Rust client returns the same `RowSet` shape with a source that fetches pages
on demand. Keep at most one fetch in flight and one decoded page. A cancelled
`poll_next` retains that future/source rather than starting a second fetch;
close/drop releases the source and requests `ReleaseResult`. Fetch failure or
expiry yields one terminal `RowStreamError`, never a fabricated successful EOF.
Metadata remains available for empty results and before any row is polled.

Page sequence starts at zero. The result worker generates one page and caches its
encoded response before completing the RPC. Repeating the current sequence
replays that exact cached page; requesting the next sequence acknowledges the
previous page and advances once. Reject gaps and older acknowledged sequences.
Keep the terminal EOF page/failure cached until release or expiry. EOF is explicit,
can accompany rows and must never be inferred from a lost RPC. A nonterminal
empty page is invalid. Concurrent fetches are serialized per result; changing
page size on retries is impossible because page sizing is server-controlled.

A result worker owns page generation even if the waiting RPC disappears. It must
finish and cache that bounded page or retain a terminal failure; it cannot advance
the cursor and discard unacknowledged rows. Thus a lost fetch response can safely
be requested again at the same sequence. This exception applies only to pages,
renewal and release, not SQL or transaction commands.

Long-lived server streaming was considered, but its cancel/reconnect and replay
semantics would need the same cursor accounting. One bidirectional stream per
session also couples connection lifetime to unread results. Pull pages directly
fit current owned spools and allow explicit application backpressure. gRPC also
supports streaming RPCs and transport flow control, but those do not themselves
bound application queues or database snapshots. See
[gRPC concepts](https://grpc.io/docs/what-is-grpc/core-concepts/) and
[flow control](https://grpc.io/docs/guides/flow-control/).

## Transactions, cancellation and uncertain outcomes

The server worker uses the existing connection and transaction guard. Any SQL
statement failure aborts an explicit transaction; autocommit failures roll back.
The exporter must retain that policy for local validation/budget failures as
well. Invalid sequences and commands that fail validation after the exporter
authenticates the session close that session. The transport rejects malformed
frames before dispatch, without authenticating a handle or consuming a sequence.

Each client session actor owns ordinary RPC ordering and cleanup independently
of a dropped caller future. Before handing off execution or commit, the generic
remote handle checks the delivery-failure flag for the current transaction.
A failure observed while the transaction
is active prevents another statement and makes commit perform confirmed rollback
then return `InvalidState`. Once commit ownership transfers, a later row-delivery
signal cannot veto it. Server-side spool errors also trigger the embedded result's
existing generation-specific handler. The result adapter must also signal the
origin generation for encoding/limit failures that occur after the embedded row
source yielded a valid row. That control flag is observed before the server's
next execute/commit transfer, even if a raw wire client ignores its fetch error.
Old results cannot abort a later transaction.

| Event | Required behavior |
| --- | --- |
| Cancellation before a future is polled | No RPC starts; owning unfinished guards follow normal drop rollback. |
| Begin waits for the serial database lock and its RPC is cancelled | Supervisor signals cancellation, worker drops the pending local begin future, closes the unusable connection and releases any acquisition. |
| Execute is cancelled during production | Drop execution at a cooperative boundary; discard/abort its transaction using the embedded policy, then close the remote session. |
| Autocommit finished but its reply is lost | The write may already be committed; report connection loss, never automatically retry it. |
| Commit accepted but not yet transferred to the embedded guard | Cancellation may still discard the active transaction; lost acknowledgement remains uncertain to the client. |
| Commit ownership has transferred | Finish the owned commit even if the caller, lease or RPC disappears. Mark close-pending, admit no later work and close after completion. |
| Explicit rollback observer is cancelled | Actor-owned rollback continues; next work is held behind cleanup acknowledgement or rejected as unusable. |
| Connection disappears with an active transaction | Drop/close signal or server expiry rolls it back; neither is a commit request. |
| Result fetch fails after autocommit | Terminate delivery; committed work cannot be undone. |

A gRPC deadline/cancellation is not evidence of rollback. Cancellation requires
application cooperation and cannot interrupt the current synchronous local commit
poll. Explicitly propagate cancellation to begin/execution; never select it to
drop an owned commit after transfer. See
[gRPC cancellation](https://grpc.io/docs/guides/cancellation/) and
[deadlines](https://grpc.io/docs/guides/deadlines/).

Disable configured command retries/hedging in client, proxy and service config;
sequence admission still protects against duplicate delivery. No reconnect-and-
replay, durable request deduplication, transaction resumption or exactly-once claim
is part of v1. `CompletionLost` represents missing commit confirmation; execution
transport loss maps conservatively to `ExecutionError::ConnectionLost`, which
cannot establish whether a mutation happened. A new session may inspect database
state to reconcile an uncertain write. Transport error codes alone cannot turn
that into a known rollback. See [gRPC retry behavior](https://grpc.io/docs/guides/retry/).

## Worker/runtime integration

The local providers currently perform blocking file I/O, sorting and synchronous
commit work. Do not run that work on Tokio's network executor threads. Use a
bounded set of dedicated session workers (one per admitted session), plus a
separate bounded pool for short result-page jobs. A session waiting for the
single database mutex must not occupy the only worker capable of processing the
owning session's commit. Result delivery must not monopolize its session worker.

Capture `Arc<E>` in each worker closure, create the connection inside that closure
and run idle/active transaction loops there. An active inner loop owns the public
transaction guard until commit/rollback/drop. This keeps engine/connection borrows
on the worker stack; do not construct a self-referential struct holding both an
engine and its borrowed connection. Returned row sets are owned, `Send` sources
and can move to a result worker. No unsafe lifetime extension or AST serialization
is needed.

A supervisor on the network runtime owns leases and cancellation signals outside
the ordinary command queue. It can wake/cancel pending acquisition even when its
worker is busy. Workers enter the supplied runtime as needed to drive async local
operations, while their blocking computation stays on dedicated threads. A commit
in its current poll cannot be preempted; disconnect/expiry becomes close-pending.
Shutdown stops admission, cancels waiting begins/production, rolls back remaining
active guards, finishes owned commits, releases results and joins workers before
dropping the engine. A cooperative grace period is not a hard deadline capable of
safely killing an arbitrary blocking commit; process termination can still leave
an unknown outcome under the documented file recovery model.

## Values, compatibility and diagnostics

Use the [schema](../../protocol/proto/database_v1.proto) as the v1 field/tag contract.
All request/reply oneofs must be set. Explicit SQL NULL differs from missing
value; absent affected-row count differs from zero. Preserve signed 64-bit ints,
finite doubles including signed zero, UTF-8 strings and Boolean values. Columns
are ordered and may have duplicate names; every row's width must match metadata.
CHAR and VARCHAR lengths count characters and must fit the platform `usize`.
Table declarations require positive lengths. Output metadata can include
`VARCHAR(0)` because the embedded engine infers that type for an empty string
expression. All other kinds have length zero.

DATE is proleptic Gregorian with year -262143..262142 and valid month/day,
including year zero. TIME carries raw seconds from midnight (0..86399) and
nanoseconds (0..1999999999), with the upper half representing a leap second.
Do not convert through a timestamp, timezone or a lossy formatted string. The
adapter must preserve Chrono's raw time representation, including unusual leap
positions, and reject invalid components. The codec tests cover component
conversion and wire round trips. #40 must verify the full execution path,
including temporary spools and file storage, before claiming parity. See
[Chrono date](https://docs.rs/chrono/latest/chrono/struct.NaiveDate.html) and
[time representation](https://docs.rs/chrono/latest/chrono/struct.NaiveTime.html).

Unknown additive Protobuf fields follow standard decoding rules; do not claim
byte-preserving proxy round trips. Unknown required features, enum values,
critical actions/types or unset oneofs are rejected. Zero enum values are invalid
sentinels. Follow standard Protobuf oneof decoding semantics; generated decoding
is not a detector for every repeated/overwritten wire field. Never reuse removed
field numbers/names; reserve them. Breaking changes get another major service
package; v1 minor changes must remain additive and negotiate required features.
A missing major service is incompatible configuration, not a reason to try another
protocol silently. See the [Protobuf language guide](https://protobuf.dev/programming-guides/proto3/).

Application failures carry stable codes and execution knowledge plus the completed
session phase/generation. Map query/parameter/constraint failures to corresponding
`ExecutionError` variants and transaction failures to `TransactionError` variants.
Unknown backend codes remain errors and invalidate inconsistent session state;
never parse diagnostic strings for control flow. `FINISHED` means the request
ended, not that its transaction committed. Authentication, malformed transport,
pre-admission exhaustion and RPC loss may use gRPC statuses; the connector treats
an uncertain stateful exchange as unusable. SQL errors are typed replies rather
than vendor message strings stuffed into transport status. Redact SQL, parameter
values, tokens and paths from routine logs; correlate using safe request metadata.

## Initial limits and deployment profile

The codec implements the v1 payload limits. The exporter bounds workers and
leases. The local engine tracks temporary bytes. `OpenSession` advertises the applicable
limits. A client can accept stricter server limits, never relax them.
Measure complete encoded envelope sizes, including row/page overhead.

| Limit | Initial default |
| --- | --- |
| gRPC encoded/decoded message; compression | 8 MiB in both directions; compression disabled in v1 |
| Encoded request; SQL UTF-8; parameter count | 4 MiB; 1 MiB; 1024 |
| Text value or column name, columns, encoded row | 1 MiB text, 4096 columns, 3 MiB row |
| Session reply including metadata, fetch reply including page, diagnostic | 3 MiB, 4 MiB, 16 KiB |
| Page target | Up to 256 rows / 256 KiB; one larger row may exceed target, within hard caps |
| Sessions; command queue; active ordinary RPC handlers | 32; one ordinary request per session plus reserved cleanup signal; 64 handlers |
| Result handles | 8 per origin session, 32 per principal, 128 globally, including results whose origin session closed |
| Result-page workers; global cached encoded page budget | 8; 64 MiB; reject before consuming a page if reservation fails |
| Statement output spool; per-query temporary files; global temporary files | 64 MiB; 128 MiB including sort work; 1 GiB |
| Operation deadline; session idle lease; renewal interval | 30 s; 60 s; 20 s |
| Result idle lease; absolute result lifetime; absolute explicit transaction lifetime | 120 s; 10 min; 120 s |

The exporter reserves capacity before executing SQL and returns it for a
command or error. Commit, rollback, close and lease controls bypass the ordinary
handler limit so queued work cannot block cleanup. `GrpcExporter::service()`
applies the configured request cap to the gRPC payload before Protobuf decoding.
Custom profiles reserve at least 256 bytes for messages and 64 bytes each for
requests and pages so control messages and terminal errors fit.

The binary uses `LocalEngine::with_limits` to enforce temporary-file quotas during
production. Embedded `LocalEngine::new` leaves those quotas disabled. Expiry/limits never
produce a successful EOF or silently truncate a result. Metadata can be available
while a later oversized row still fails delivery; that error does not undo an
already completed autocommit.

Renew idle leases while client handles/results remain alive, up to absolute
limits; renewed expired IDs never resurrect. Enforce ownership and budget checks
atomically before admission/page advancement. Request/page caps do not constitute
a hard bound on all process memory: decoded representations, database catalogs,
index entries and mutation batches have additional costs. Retain the existing
storage/workspace limits and test allocation behavior with malformed messages.
The first server exposes one configured database, without SQL roles or a query
optimizer/cost-based resource isolation layer.

Default bind is `127.0.0.1:50051`, with plaintext development mode on loopback.
Non-loopback binding requires TLS and configured authentication. Use Tonic's
Rustls integration and verified server names/trust roots; no custom TLS or crypto.
Each line in the configured token file identifies a principal. The exporter
checks the bearer token for every RPC. Never put credentials in command-line URLs
or logs. A shared token grants the configured database's supported operations;
per-table authorization, multi-tenant hosting, public anonymous service, gRPC-Web
and hot credential rotation are deferred. TLS identity and SQL authorization are
separate boundaries.

The binary chooses memory or file storage and opens it once before accepting
sessions. Startup reports configuration/bind/open errors before readiness. Graceful
shutdown must respect worker/result lifetimes before releasing the file lock.
Configuration covers address, storage/path, credentials/TLS, deadlines, leases,
worker counts and budgets. `GrpcExporter<E>` is reusable independently of the
binary so an embedding application can export its existing configured engine.
The generic exporter enforces transport/session/result limits; the concrete local
engine supplies spool budgets. File mode opens an existing database by default;
creation is an explicit `--create-new` action, never silent initialization of a bad
or missing file. Memory mode is explicitly ephemeral.

## Worked cases and implementation sequence

1. **Parameter and rows:** connect, open session, execute `SELECT name FROM users
   WHERE id = ?` with `[Value::Int(42)]`. Server prepares/binds/executes locally;
   client receives columns plus a result handle, then pulls page zero onward.
2. **Guard drop then reuse:** client drops an unfinished transaction; its actor
   queues rollback and blocks the next execute until acknowledgement. If cleanup
   cannot be confirmed, reuse fails and server expiry remains responsible for
   abandoned state. No synchronous network wait runs in `Drop`.
3. **Lost page:** server cached page zero but reply was lost. Fetch zero again
   returns that cached page; fetch one acknowledges it. No rows are skipped or
   counted twice by restarting iteration at the wrong position.
4. **Lost commit:** server committed, reply disappeared. Return `CompletionLost`
   or connection loss without replay. Closing the old session cannot undo it;
   reconcile using a fresh session and application data.
5. **Queued begin expires:** supervisor cancels the worker's pending local begin
   future and closes that session, so it cannot later acquire and hold the database
   after the caller gave up. A separate owning worker can still commit.
6. **Unread rows after close:** connection/session cleanup releases its transaction,
   while the result keeps its own connector reference and principal-bound lease.
   It remains readable until release, expiry or server loss; never silently resumes
   a lost result against a new query or server process.

### Verification plan

| Boundary | Required evidence before release |
| --- | --- |
| Codec/compatibility | Golden tags and semantic round trips; unset oneofs, unknown required features/enums, zero sentinels, bad UTF-8, row widths, integer limits, non-finite floats, signed zero, optional affected-row zero/absence, date boundaries and raw leap-time values; additive minor fields and incompatible major services. |
| Connector replacement | Run generic client/guard/result tests through the gRPC connector and a different-encoding test connector; the generic remote crate compiles without Protobuf/Tonic. |
| Session ownership | Multiple sessions share one engine without sharing transactions; cancelled/expired queued begin releases acquisition; slow pages cannot block their owning session's commit; dropped guards queue cleanup exactly once and reuse waits for acknowledgement. |
| Commit/cancellation | Inject loss before admission, during begin/execute and before/after commit transfer; reject duplicate sequences without re-execution; lose a successful commit reply, reopen a file-backed server and observe one applied mutation with no retry. Test stale cancellation cannot close a later operation. |
| Paging | Empty-result metadata, duplicate column names, bounded pages, explicit EOF, duplicate current fetch replay, next-page acknowledgement, invalid/gapped/old sequences, cancelled row polls, terminal failures, lease expiry and result survival after connection close. |
| Error/transaction boundary | Source/encoding/row-limit failures flag the correct origin generation; raw clients cannot ignore that failure then commit; old results cannot abort a later transaction. Cover both sides of commit's observation cutoff. |
| Resource/deployment | Input/page/cache/spool budget exhaustion, many queued begins and rejected opens, result expiry/release, shutdown with active transactions/results, and complete worker/file-lock cleanup. Verify limits during production rather than only after results materialize. |
| Authentication/TLS | Wrong/missing credentials before SQL, principal B denied access to A's session/results including renew/release/cancel, expired handles, non-loopback plaintext startup rejection and normal TLS trust/name validation. |
| SQL parity | Run the shared SQL contract through an exporter/server/client over memory and file storage, including typed parameters, errors, constraints, NULLs, transaction abort/drop and result snapshots; test scalar transport and full execution separately. |

Tests use controlled clocks, cancellation gates and response-drop hooks.
Network tests bind an OS-assigned loopback port. The
[compatibility test](../../server/tests/compatibility.rs) runs the same
[SQL and key/index contracts](../../engine/tests/common/sql.rs) through both
server backends and compares their results with embedded execution.

| Issue | Concrete delivery under this design |
| --- | --- |
| #36 | Implemented the schema, runtime-independent Prost codec, validation and generated Tonic stubs. Tests cover compatibility, malformed inputs, limits, scalar round trips, session checks and in-process RPC framing. |
| #37 | Implemented generic connector/session adapters, confirmed rollback, guard cleanup, JSON Lines tests and the default gRPC client. [Session tests](../../grpc/tests/session.rs) and the [loopback test](../../grpc/tests/connector.rs) cover the connector against scripted peers. |
| #38 | [Standalone server](../../server/README.md), reusable session and result workers, execution budgets, cancellation, leases, authentication, TLS and graceful shutdown. |
| #39 | The client uses the real exporter. [Exporter tests](../../grpc/tests/exporter.rs) cover paging, admission, expiry and cancellation. [Process tests](../../server/tests/standalone.rs) cover SQL sessions, authentication, TLS and restart. |
| #40 | [Examples](../../server/examples/), shared SQL contracts over both providers, [framing tests](../../grpc/tests/bindings.rs) and [lost commit confirmation](../../server/tests/commit_loss.rs) across a file restart. |

Run the wire contract tests from the repository root. The protocol build script
uses a bundled compiler. The transport build script reads the resulting descriptor
and imports the protocol crate's message types directly.

```sh
cargo test --locked -p database-protocol -p remote-engine -p database-grpc -p database-server
```
