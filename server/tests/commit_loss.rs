//! Lose an acknowledgement after a real server has successfully committed.

mod common;

use std::{
    future::poll_fn,
    io,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::Duration,
};

use common::Server;
use database_grpc::GrpcConnector;
use database_protocol::{
    Codec,
    v1::{SessionReply, session_reply::Outcome},
};
use engine::{
    Client,
    connection::Executable,
    helpers::{
        ResultSet, Value,
        errors::{ExecutionError, TransactionError},
    },
};
use futures_util::TryStreamExt;
use remote_engine::RemoteEngine;
use tokio::time::timeout;
use tonic::{
    Code, Status,
    body::Body,
    codegen::{Body as _, BoxFuture, Service, StdError, http},
    transport::Channel,
};

#[derive(Default)]
struct Probe {
    armed: bool,
    commands: usize,
    lost_reply: Option<SessionReply>,
}

#[derive(Clone)]
struct LoseReply {
    channel: Channel,
    probe: Arc<Mutex<Probe>>,
}

impl Service<http::Request<Body>> for LoseReply {
    type Response = http::Response<Body>;
    type Error = StdError;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.channel.poll_ready(cx).map_err(Into::into)
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let probe = self.probe.clone();
        let intercept = request.uri().path() == "/database.v1.Database/Apply" && {
            let mut state = probe.lock().unwrap();
            state.commands += 1;
            std::mem::take(&mut state.armed)
        };
        let response = self.channel.call(request);
        Box::pin(async move {
            let response = response.await?;
            if !intercept {
                return Ok(response);
            }
            // HTTP headers alone cannot establish success. Wait for the
            // entire unary message and its gRPC status before losing it.
            let mut body = response.into_body();
            let mut bytes = Vec::new();
            let mut code = None;
            while let Some(frame) = poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await {
                let frame = frame?;
                if let Some(data) = frame.data_ref() {
                    bytes.extend_from_slice(data);
                }
                if let Some(trailers) = frame.trailers_ref() {
                    code = Status::from_header_map(trailers).map(|s| s.code());
                }
            }
            if code != Some(Code::Ok) {
                return Err("expected successful gRPC trailers".into());
            }
            let (header, payload) = bytes.split_at_checked(5).ok_or("missing gRPC header")?;
            if header[0] != 0 || header[1..] != (payload.len() as u32).to_be_bytes() {
                return Err("expected one uncompressed gRPC reply".into());
            }
            let reply = Codec::default().decode(payload)?;
            probe.lock().unwrap().lost_reply = Some(reply);
            Err(io::Error::new(io::ErrorKind::ConnectionReset, "injected reply loss").into())
        })
    }
}

#[tokio::test]
async fn lost_commit_reply_never_replays_the_mutation() {
    timeout(Duration::from_secs(30), async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("commit.db");
        let server = Server::start(
            Server::command()
                .arg("--file")
                .arg(&path)
                .arg("--create-new"),
        )
        .await;
        let channel = Channel::from_shared(format!("http://{}", server.address))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let probe = Arc::new(Mutex::new(Probe::default()));
        let transport = LoseReply {
            channel,
            probe: probe.clone(),
        };
        let client = Client::new(RemoteEngine::new(GrpcConnector::new(transport)));
        let mut session = client.connect().await.unwrap();
        // No key constraint can hide a duplicate write.
        session
            .execute("CREATE TABLE ledger (amount INT)", &[])
            .await
            .unwrap();
        let mut tx = session.begin_transaction().await.unwrap();
        tx.execute("INSERT INTO ledger VALUES (?)", &[Value::Int(42)])
            .await
            .unwrap();
        probe.lock().unwrap().armed = true;
        assert_eq!(tx.commit().await, Err(TransactionError::CompletionLost));
        let select = "SELECT amount FROM ledger";
        assert!(matches!(
            session.execute(select, &[]).await,
            Err(ExecutionError::ConnectionLost(_))
        ));
        drop(session);
        drop(client);
        server.stop().await;
        {
            let state = probe.lock().unwrap();
            assert_eq!(state.commands, 4, "expected CREATE, begin, INSERT, commit");
            let reply = state.lost_reply.as_ref().expect("commit acknowledgement");
            assert_eq!(reply.sequence, 4);
            assert!(matches!(reply.outcome, Some(Outcome::Committed(_))));
        }

        let server = Server::start(Server::command().arg("--file").arg(&path)).await;
        let client = server.client().await;
        let mut session = client.connect().await.unwrap();
        let ResultSet::Rows(rows) = session.execute(select, &[]).await.unwrap() else {
            panic!("expected persisted rows")
        };
        assert_eq!(
            rows.try_collect::<Vec<_>>().await.unwrap(),
            [[Value::Int(42)]]
        );
        server.stop().await;
    })
    .await
    .expect("commit loss and file restart timed out");
}
