//! Export an application's engine over loopback. Use database-server for
//! file storage, authentication, TLS and operator-configured limits.

use database_grpc::GrpcExporter;
use in_memory_storage::serial::SerialStorageManager;
use local_engine::{ExecutionLimits, LocalEngine};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let engine = LocalEngine::with_limits(SerialStorageManager::new(), ExecutionLimits::default());
    let exporter = GrpcExporter::new(engine);
    let listener = TcpListener::bind("127.0.0.1:50051").await?;
    println!("LISTENING {}", listener.local_addr()?);
    Server::builder()
        .serve_with_incoming_shutdown(
            exporter.service(),
            TcpListenerStream::new(listener),
            async {
                let _ = tokio::signal::ctrl_c().await;
                exporter.shutdown().await;
            },
        )
        .await?;
    Ok(())
}
