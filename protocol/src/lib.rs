#![doc = include_str!("../README.md")]

use std::{error::Error, fmt};

use prost::Message;
use v1::Limits;

mod preflight;
mod results;
mod session;
mod values;

/// Generated Protobuf messages. The codec checks the v1 contract at the boundary.
pub mod v1 {
    include!(concat!(env!("OUT_DIR"), "/database.v1.rs"));
}

/// Compiled schema for generating service bindings without recompiling the .proto.
pub const FILE_DESCRIPTOR_SET: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/database.v1.bin"));

pub const PROTOCOL_MAJOR: u32 = 1;
pub const PROTOCOL_MINOR: u32 = 0;
pub const FEATURES: [v1::Feature; 3] = [
    v1::Feature::TypedParameters,
    v1::Feature::ExplicitTransactions,
    v1::Feature::OwnedPagedResults,
];
pub const HANDLE_BYTES: usize = 32;
pub const MAX_RENEW_RESULTS: usize = 32;
pub const MAX_DIAGNOSTIC_BYTES: u64 = 16 * 1024;
pub const MAX_METADATA_BYTES: u64 = 3 * 1024 * 1024;

/// Initial v1 profile. A peer may negotiate smaller payloads and shorter leases.
pub const DEFAULT_LIMITS: Limits = Limits {
    max_message_bytes: 8 * 1024 * 1024,
    max_request_bytes: 4 * 1024 * 1024,
    max_sql_bytes: 1024 * 1024,
    max_parameters: 1024,
    max_columns: 4096,
    max_text_bytes: 1024 * 1024,
    max_encoded_row_bytes: 3 * 1024 * 1024,
    max_encoded_page_bytes: 4 * 1024 * 1024,
    max_page_rows: 256,
    target_page_bytes: 256 * 1024,
    session_idle_ms: 60_000,
    result_idle_ms: 120_000,
    max_transaction_ms: 120_000,
    max_result_ms: 600_000,
};

/// A transport or application can distinguish negotiation, resource and
/// malformed payload errors without inspecting text or logging user data.
#[derive(Debug)]
#[non_exhaustive]
pub enum ProtocolError {
    Malformed(prost::DecodeError),
    Missing(&'static str),
    Invalid(&'static str),
    UnsupportedVersion {
        major: u32,
        minor: u32,
    },
    UnsupportedFeature(i32),
    LimitExceeded {
        field: &'static str,
        actual: usize,
        limit: u64,
    },
    RowWidth {
        expected: usize,
        actual: usize,
    },
}

impl fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Malformed(e) => write!(f, "malformed Protobuf payload: {e}"),
            Self::Missing(field) => write!(f, "missing {field}"),
            Self::Invalid(field) => write!(f, "invalid {field}"),
            Self::UnsupportedVersion { major, minor } => {
                write!(f, "unsupported protocol {major}.{minor}")
            }
            Self::UnsupportedFeature(id) => write!(f, "unsupported feature {id}"),
            Self::LimitExceeded {
                field,
                actual,
                limit,
            } => write!(f, "{field} exceeds limit ({actual} > {limit})"),
            Self::RowWidth { expected, actual } => {
                write!(f, "expected {expected} columns, received {actual}")
            }
        }
    }
}

impl Error for ProtocolError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Malformed(e) => Some(e),
            _ => None,
        }
    }
}

type Result<T> = std::result::Result<T, ProtocolError>;

/// The message-specific portion of [`Codec`] validation.
pub trait WireMessage: Message + Default {
    fn max_bytes(limits: &Limits) -> u64 {
        limits.max_message_bytes
    }

    /// Reject excessive repeated fields before allocating their vectors.
    fn preflight(_bytes: &[u8], _limits: &Limits) -> Result<()> {
        Ok(())
    }

    fn check(&self, limits: &Limits) -> Result<()>;
}

/// Stateless encoder/decoder using a validated, immutable limit profile.
#[derive(Debug, Clone)]
pub struct Codec {
    limits: Limits,
}

impl Default for Codec {
    fn default() -> Self {
        Self {
            limits: DEFAULT_LIMITS,
        }
    }
}

impl Codec {
    pub fn new(limits: Limits) -> Result<Self> {
        limits.check(&DEFAULT_LIMITS)?;
        Ok(Self { limits })
    }

    pub fn limits(&self) -> &Limits {
        &self.limits
    }

    fn check_size<M: WireMessage>(&self, bytes: usize) -> Result<()> {
        bounded(
            "payload bytes",
            bytes,
            M::max_bytes(&self.limits).min(self.limits.max_message_bytes),
        )
    }

    /// Check an already constructed message, including its encoded envelope.
    pub fn validate<M: WireMessage>(&self, message: &M) -> Result<()> {
        message.check(&self.limits)?;
        self.check_size::<M>(message.encoded_len())
    }

    /// Encode a single unframed payload after checking all applicable limits.
    pub fn encode<M: WireMessage>(&self, message: &M) -> Result<Vec<u8>> {
        self.validate(message)?;
        Ok(message.encode_to_vec())
    }

    /// Check the original payload size before Prost can discard unknown fields
    /// or allocate decoded values. Also enforce limits on the normalized form.
    pub fn decode<M: WireMessage>(&self, bytes: &[u8]) -> Result<M> {
        self.check_size::<M>(bytes.len())?;
        M::preflight(bytes, &self.limits)?;
        let message = M::decode(bytes).map_err(ProtocolError::Malformed)?;
        self.validate(&message)?;
        Ok(message)
    }
}

fn bounded(field: &'static str, actual: usize, limit: u64) -> Result<()> {
    if actual as u64 > limit {
        return Err(ProtocolError::LimitExceeded {
            field,
            actual,
            limit,
        });
    }
    Ok(())
}

fn required<'a, T>(field: &'static str, value: &'a Option<T>) -> Result<&'a T> {
    value.as_ref().ok_or(ProtocolError::Missing(field))
}

fn handle(id: &[u8]) -> Result<()> {
    if id.len() != HANDLE_BYTES {
        return Err(ProtocolError::Invalid("handle length"));
    }
    Ok(())
}
