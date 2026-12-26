use std::time::Duration;

use database_grpc::{GrpcConnector, database_server::Database, server};
use database_protocol::{
    DEFAULT_LIMITS, FEATURES, HANDLE_BYTES, PROTOCOL_MAJOR, PROTOCOL_MINOR, v1::*,
};
use engine::{
    Client,
    connection::Executable,
    helpers::{ResultSet, Value as Scalar},
};
use futures_util::StreamExt;
use remote_engine::RemoteEngine;
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
    time::timeout,
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Request, Response, Status,
    transport::{Channel, Server},
};

const SESSION: [u8; HANDLE_BYTES] = [7; HANDLE_BYTES];
const RESULT: [u8; HANDLE_BYTES] = [9; HANDLE_BYTES];
const INSERT: &str = "INSERT INTO people VALUES (?, ?)";
const SELECT: &str = "SELECT name FROM people ORDER BY id";
const NAME: &str = "O'Reilly\nλ";

#[derive(Debug, PartialEq)]
enum Event {
    Apply(u64),
    Fetch(u64),
    Release,
}

struct Peer(mpsc::UnboundedSender<Event>);

fn text(s: &str) -> Value {
    Value {
        kind: Some(value::Kind::Text(s.into())),
    }
}

#[tonic::async_trait]
impl Database for Peer {
    async fn open_session(
        &self,
        _: Request<OpenSessionRequest>,
    ) -> Result<Response<OpenSessionReply>, Status> {
        Ok(Response::new(OpenSessionReply {
            outcome: Some(open_session_reply::Outcome::Opened(SessionOpened {
                session_id: SESSION.to_vec(),
                protocol_major: PROTOCOL_MAJOR,
                protocol_minor: PROTOCOL_MINOR,
                features: FEATURES.map(i32::from).into(),
                limits: Some(DEFAULT_LIMITS),
            })),
        }))
    }

    async fn apply(
        &self,
        request: Request<SessionRequest>,
    ) -> Result<Response<SessionReply>, Status> {
        use session_reply::Outcome;
        use session_request::Action;
        let request = request.into_inner();
        assert_eq!(request.session_id, SESSION);
        let outcome = match (request.sequence, request.action.unwrap()) {
            (1, Action::Begin(_)) => Outcome::Begun(Empty {}),
            (2, Action::Execute(execute)) => {
                assert_eq!(execute.sql, INSERT);
                assert_eq!(
                    execute.parameters,
                    [
                        Value {
                            kind: Some(value::Kind::Integer(-42))
                        },
                        text(NAME)
                    ]
                );
                Outcome::Command(Command {
                    kind: Some(command::Kind::Dml(Dml {
                        affected_rows: Some(1),
                    })),
                })
            }
            (3, Action::Execute(execute)) => {
                assert_eq!(execute.sql, SELECT);
                assert!(execute.parameters.is_empty());
                Outcome::Rows(RowsOpened {
                    result_id: RESULT.to_vec(),
                    columns: vec![Column {
                        name: "name".into(),
                        r#type: Some(SqlType {
                            kind: SqlTypeKind::SqlTypeVarchar.into(),
                            length: 32,
                        }),
                    }],
                    origin_transaction_generation: 1,
                })
            }
            (4, Action::Commit(_)) => Outcome::Committed(Empty {}),
            (5, Action::Close(_)) => Outcome::Closed(Empty {}),
            other => panic!("unexpected command {other:?}"),
        };
        self.0.send(Event::Apply(request.sequence)).unwrap();
        let phase = match request.sequence {
            4 => SessionPhase::Idle,
            5 => SessionPhase::Closed,
            _ => SessionPhase::Active,
        };
        Ok(Response::new(SessionReply {
            sequence: request.sequence,
            phase: phase.into(),
            transaction_generation: u64::from(phase == SessionPhase::Active),
            outcome: Some(outcome),
        }))
    }

    async fn fetch_rows(
        &self,
        request: Request<FetchRowsRequest>,
    ) -> Result<Response<FetchRowsReply>, Status> {
        let request = request.into_inner();
        assert_eq!(request.result_id, RESULT);
        let sequence = request.sequence;
        self.0.send(Event::Fetch(sequence)).unwrap();
        let name = [NAME, "Bea"][sequence as usize];
        Ok(Response::new(FetchRowsReply {
            sequence,
            outcome: Some(fetch_rows_reply::Outcome::Page(RowPage {
                rows: vec![Row {
                    values: vec![text(name)],
                }],
                eof: sequence == 1,
            })),
        }))
    }

    async fn release_result(
        &self,
        request: Request<ResultRequest>,
    ) -> Result<Response<Empty>, Status> {
        assert_eq!(request.into_inner().result_id, RESULT);
        self.0.send(Event::Release).unwrap();
        Ok(Response::new(Empty {}))
    }

    async fn renew(&self, request: Request<RenewRequest>) -> Result<Response<RenewReply>, Status> {
        let request = request.into_inner();
        Ok(Response::new(RenewReply {
            session_alive: request.session_id.is_some(),
            live_result_ids: request.result_ids,
        }))
    }

    async fn cancel_session(
        &self,
        _: Request<CancelSessionRequest>,
    ) -> Result<Response<Empty>, Status> {
        panic!("normal close should not cancel the session")
    }
}

#[tokio::test]
async fn typed_commands_and_owned_pages_across_a_loopback_channel() {
    timeout(Duration::from_secs(10), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let (events, mut received) = mpsc::unbounded_channel();
        let (shutdown, stop) = oneshot::channel();
        let task = tokio::spawn(Server::builder().serve_with_incoming_shutdown(
            server(Peer(events)),
            TcpListenerStream::new(listener),
            async {
                let _ = stop.await;
            },
        ));

        let channel = Channel::from_shared(endpoint)
            .unwrap()
            .connect()
            .await
            .unwrap();
        let client = Client::new(RemoteEngine::new(GrpcConnector::new(channel)));
        let mut connection = client.connect().await.unwrap();
        let mut tx = connection.begin_transaction().await.unwrap();
        let dml = tx
            .execute(INSERT, &[Scalar::Int(-42), Scalar::String(NAME.into())])
            .await
            .unwrap();
        assert!(matches!(
            dml,
            ResultSet::DMLSuccess {
                affected_rows: Some(1)
            }
        ));
        let ResultSet::Rows(mut rows) = tx.execute(SELECT, &[]).await.unwrap() else {
            panic!("expected rows")
        };
        assert_eq!(rows.columns()[0].name, "name");
        tx.commit().await.unwrap();
        drop(connection);
        drop(client);
        for sequence in 1..=5 {
            assert_eq!(received.recv().await, Some(Event::Apply(sequence)));
        }

        for (sequence, name) in [(0, NAME), (1, "Bea")] {
            let row = rows.next().await.unwrap().unwrap();
            assert_eq!(row.as_slice(), &[Scalar::String(name.into())]);
            assert_eq!(received.recv().await, Some(Event::Fetch(sequence)));
        }
        assert!(rows.next().await.is_none());
        assert_eq!(received.recv().await, Some(Event::Release));
        shutdown.send(()).unwrap();
        task.await.unwrap().unwrap();
    })
    .await
    .expect("loopback RPCs and cleanup should complete");
}
