//! Client connector and gRPC bindings for database.v1.
//!
//! [`client`] and [`server`] configure the transport limits on the generated
//! stubs. Callers supply a Tonic transport and a service implementation.

use tonic::codegen::{Body, Bytes, StdError};

mod codec;
mod connector;
mod exporter;
mod values;

pub use connector::{GrpcConnector, GrpcSession};
pub use exporter::{ExporterConfig, GrpcExporter};

tonic::include_proto!("database.v1");

const MAX_MESSAGE_BYTES: usize = database_protocol::DEFAULT_LIMITS.max_message_bytes as usize;

/// Wrap a channel or in-process service with the database.v1 client.
pub fn client<T>(transport: T) -> database_client::DatabaseClient<T>
where
    T: tonic::client::GrpcService<tonic::body::Body>,
    T::Error: Into<StdError>,
    T::ResponseBody: Body<Data = Bytes> + Send + 'static,
    <T::ResponseBody as Body>::Error: Into<StdError> + Send,
{
    database_client::DatabaseClient::new(transport)
        .max_decoding_message_size(MAX_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_MESSAGE_BYTES)
}

/// Wrap the supplied RPC implementation without binding a listener.
pub fn server<T: database_server::Database>(service: T) -> database_server::DatabaseServer<T> {
    database_server::DatabaseServer::new(service)
        .max_decoding_message_size(MAX_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_MESSAGE_BYTES)
}
