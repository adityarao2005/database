//! Run an isolated server for each test. A failed assertion or timeout drops
//! the child with kill_on_drop enabled, including during startup.

use std::{net::SocketAddr, process::Stdio, time::Duration};

use database_grpc::GrpcConnector;
use engine::Client;
use remote_engine::RemoteEngine;
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::{Child, Command},
    time::timeout,
};
use tonic::transport::Channel;

const WAIT: Duration = Duration::from_secs(10);

pub struct Server {
    pub address: SocketAddr,
    child: Child,
}

impl Server {
    pub fn command() -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_database-server"));
        command.args(["--listen", "127.0.0.1:0"]);
        command
    }

    pub async fn start(command: &mut Command) -> Self {
        let mut child = command
            .kill_on_drop(true)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdout = BufReader::new(child.stdout.take().unwrap());
        let mut line = String::new();
        timeout(WAIT, stdout.read_line(&mut line))
            .await
            .expect("server readiness timed out")
            .unwrap();
        let address = line
            .trim()
            .strip_prefix("LISTENING ")
            .unwrap_or_else(|| panic!("expected server readiness, got {line:?}"))
            .parse::<SocketAddr>()
            .unwrap();
        assert!(address.ip().is_loopback() && address.port() != 0);
        Self { address, child }
    }

    pub async fn client(&self) -> Client<RemoteEngine<GrpcConnector>> {
        let channel = Channel::from_shared(format!("http://{}", self.address))
            .unwrap()
            .connect_timeout(WAIT)
            .connect()
            .await
            .unwrap();
        Client::new(RemoteEngine::new(GrpcConnector::new(channel)))
    }

    pub async fn stop(mut self) {
        #[cfg(unix)]
        timeout(WAIT, async {
            let status = Command::new("kill")
                .args(["-TERM", &self.child.id().unwrap().to_string()])
                .status()
                .await
                .unwrap();
            assert!(status.success(), "could not signal server: {status}");
            let status = self.child.wait().await.unwrap();
            assert!(status.success(), "server shutdown failed: {status}");
        })
        .await
        .expect("server shutdown timed out");
        #[cfg(not(unix))]
        self.child.kill().await.unwrap();
    }
}
