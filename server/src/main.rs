//! Serve one embedded database over gRPC.

mod config;

use std::{
    env, fs,
    io::{self, Write},
    process::ExitCode,
};

use database_grpc::{ExporterConfig, GrpcExporter};
use file_storage::FileStorageManager;
use in_memory_storage::serial::SerialStorageManager;
use local_engine::{ExecutionLimits, LocalEngine, storage::StorageManager};
use tokio::{net::TcpListener, sync::oneshot};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Identity, Server, ServerTlsConfig};

use config::{Config, Storage};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("database-server: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<()> {
    let mut args = env::args_os().skip(1).peekable();
    if args.peek().is_some_and(|s| s == "--help" || s == "-h") {
        println!("{}", config::HELP);
        return Ok(());
    }
    let config = Config::parse(args)?;
    let timeout = config.exporter.operation_timeout;
    let mut transport = Server::builder().timeout(timeout);
    if let Some((cert, key)) = config.tls {
        let cert = fs::read(cert).map_err(|e| format!("cannot read TLS certificate: {e}"))?;
        let key = fs::read(key).map_err(|e| format!("cannot read TLS key: {e}"))?;
        let tls = ServerTlsConfig::new()
            .identity(Identity::from_pem(cert, key))
            .timeout(timeout);
        transport = transport
            .tls_config(tls)
            .map_err(|_| "invalid TLS certificate or key")?;
    }
    // A bind or credential error must not leave a newly created database behind.
    let listener = TcpListener::bind(config.listen)
        .await
        .map_err(|e| format!("cannot bind listener: {e}"))?;
    match config.storage {
        Storage::Memory => {
            serve(
                SerialStorageManager::new(),
                config.execution,
                config.exporter,
                transport,
                listener,
            )
            .await
        }
        Storage::File { path, create_new } => {
            let storage = if create_new {
                FileStorageManager::create(path)
                    .map_err(|e| format!("cannot create database: {e}"))?
            } else {
                FileStorageManager::open(path).map_err(|e| format!("cannot open database: {e}"))?
            };
            serve(
                storage,
                config.execution,
                config.exporter,
                transport,
                listener,
            )
            .await
        }
    }
}

async fn serve<S: StorageManager + 'static>(
    storage: S,
    execution: ExecutionLimits,
    config: ExporterConfig,
    transport: Server,
    listener: TcpListener,
) -> Result<()> {
    let signal = shutdown_signal()?;
    let engine = LocalEngine::with_limits(storage, execution);
    let exporter = GrpcExporter::with_config(engine, config)?;
    let addr = listener.local_addr()?;
    let (stop, stopped) = oneshot::channel();
    let serving = transport.serve_with_incoming_shutdown(
        exporter.service(),
        TcpListenerStream::new(listener),
        async {
            let _ = stopped.await;
        },
    );
    tokio::pin!(serving);
    writeln!(io::stdout(), "LISTENING {addr}")?;
    io::stdout().flush()?;
    tokio::select! {
        result = &mut serving => {
            exporter.shutdown().await;
            result?;
        }
        _ = signal => {
            // Cancel queued database work before waiting for Tonic to drain
            // handlers. Both waits must finish before releasing the file lock.
            let _ = stop.send(());
            let (_, result) = tokio::join!(biased; exporter.shutdown(), serving);
            result?;
        }
    }
    Ok(())
}

#[cfg(unix)]
fn shutdown_signal() -> io::Result<impl Future<Output = ()>> {
    use tokio::signal::unix::{SignalKind, signal};
    // Register both handlers before publishing readiness.
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    Ok(async move {
        tokio::select! {
            _ = interrupt.recv() => {}
            _ = terminate.recv() => {}
        }
    })
}

#[cfg(not(unix))]
fn shutdown_signal() -> io::Result<impl Future<Output = ()>> {
    Ok(async {
        let _ = tokio::signal::ctrl_c().await;
    })
}
