# database-protocol

The [v1 schema](proto/database_v1.proto) defines the six unary RPCs of
`database.v1.Database`. This library supplies their generated Rust messages
and the checks required by the database. It has no dependency on a SQL engine,
transport, or async runtime. Cargo runs a bundled `protoc` and Prost at build
time. The exported `FILE_DESCRIPTOR_SET` lets a transport generate bindings
from that same schema.

## Using the codec

Each buffer contains one Protobuf message. gRPC supplies the compression flag
and length prefix. Pass only the payload to the codec. The RPC method and
direction identify the message type.

```rust
use database_protocol::{Codec, PROTOCOL_MAJOR, PROTOCOL_MINOR, v1::*};

fn main() -> Result<(), database_protocol::ProtocolError> {
    let codec = Codec::default();
    let offer = OpenSessionRequest {
        protocol_major: PROTOCOL_MAJOR,
        protocol_minor: PROTOCOL_MINOR,
        required_features: vec![Feature::TypedParameters.into()],
    };
    let bytes = codec.encode(&offer)?;
    assert_eq!(codec.decode::<OpenSessionRequest>(&bytes)?, offer);
    Ok(())
}
```

Call `Codec::negotiated(&offer, &opened)` after a successful open. It checks the
selected version, features and limits and returns the codec for the session and
its results. Use `validate` for a message you already have in memory. Use
`decode` for incoming bytes so the original encoded length counts even when
Prost discards unknown fields. Calling Prost directly skips database validation.

After decoding, correlate replies with the original validated messages.

| Check | Information supplied by the caller |
| --- | --- |
| `SessionReply::check_request` | The command whose sequence and outcome must match |
| `FetchRowsReply::check_request` | The fetch and original `RowsOpened` for result ID, page sequence and column count |
| `RenewReply::check_request` | The set of session and result handles requested for renewal |

Session ownership, authorization, cancellation, replay and lease expiry require
state in the caller. A valid message alone cannot prove that a command ran or
that a commit succeeded.

## Wire contract

- The major version is 1. A client may offer a higher minor. This implementation
  selects minor 0. Required and advertised features are sets of distinct known
  nonzero IDs. An open fails if a required feature is missing.
- Session and result handles are opaque 32-byte strings. Commands start at
  sequence 1. Fetches start at 0. A cancellation guard must name a nonzero
  command. An absent guard requests unconditional closure.
- `Execute` keeps SQL separate from ordered parameters. The SQL engine checks
  syntax and binding. Every value must select a kind, including SQL NULL. Integers
  are signed 64-bit values. Doubles must be finite and retain the sign of zero.
  UTF-8 strings, booleans, calendar dates and times use their own fields.
- DATE uses the proleptic Gregorian calendar from year -262143 through 262142,
  including zero. TIME stores seconds since midnight (0 through 86399) and raw
  nanoseconds (0 through 1999999999). Conversion to and from Chrono preserves
  leap seconds without formatting or time zone conversion.
- Columns preserve order and duplicate names. CHAR length is positive. VARCHAR
  can have length zero for an inferred empty string. Other kinds have length
  zero. DML distinguishes an absent affected count from zero. Row pages must
  have consistent width. An empty page must carry EOF.
- A typed failure reports a code and execution knowledge. A finished command
  can still have failed. Treat a lost commit confirmation as uncertain.

## Limits and compatibility

`DEFAULT_LIMITS` is the v1 ceiling. A peer can reduce each limit to a positive
value. All applicable caps apply together. The default message limit is 8 MiB,
requests and fetch replies are capped at 4 MiB, and session replies and
individual rows at 3 MiB. SQL, text values and column names each have a 1 MiB
limit. Diagnostics have a 16 KiB limit. A command can bind 1024 parameters,
a row can have 4096 columns, a page can contain 256 rows, and a renewal can
list 32 results. The 256 KiB page target guides the producer. The codec enforces
the hard page limit even for a single larger row.

Size checks include the complete Protobuf envelope. Decoding counts repeated
fields across wire fragments before allocating vectors. Decoded objects and
transport buffers need additional memory.

Additive fields can be skipped and may disappear on re-encoding. Unknown enum
values, zero sentinels, unset oneofs and incompatible versions fail validation.
Protobuf merge and oneof rules still apply within the resource limits. Reserve
the names and numbers of removed fields. Breaking changes require a new major
service package. Use `cargo test -p database-protocol` to check v1 byte fixtures,
round trips, bounds and malformed inputs.
