//! Control the other end of in-process RPCs with explicit acknowledgement gates.

use std::time::Duration;

use database_grpc::{
    GrpcConnector,
    database_server::{Database, DatabaseServer},
    server,
};
use database_protocol::{DEFAULT_LIMITS, HANDLE_BYTES, v1::*};
use engine::{
    Client,
    connection::Executable,
    helpers::{
        ResultSet, Value as Scalar,
        errors::{ConnectionError, ExecutionError, TransactionError},
    },
};
use futures_util::{StreamExt, poll};
use remote_engine::RemoteEngine;
use session_reply::Outcome;
use session_request::Action;
use tokio::{
    sync::{mpsc, oneshot},
    time::timeout,
};
use tonic::{Request, Response, Status};

type Reply = oneshot::Sender<Result<SessionReply, Status>>;
enum Event {
    Apply(SessionRequest, Reply),
    Fetch(u64, oneshot::Sender<FetchRowsReply>),
    Cancel,
    Release,
    Renew(RenewRequest, oneshot::Sender<()>),
}
struct Peer(
    mpsc::UnboundedSender<Event>,
    Option<mpsc::UnboundedSender<oneshot::Sender<()>>>,
);

#[tonic::async_trait]
impl Database for Peer {
    async fn open_session(
        &self,
        req: Request<OpenSessionRequest>,
    ) -> Result<Response<OpenSessionReply>, Status> {
        if let Some(gate) = &self.1 {
            let (reply, wait) = oneshot::channel();
            gate.send(reply).unwrap();
            wait.await.unwrap();
        }
        Ok(Response::new(OpenSessionReply {
            outcome: Some(open_session_reply::Outcome::Opened(SessionOpened {
                session_id: vec![1; HANDLE_BYTES],
                protocol_major: 1,
                protocol_minor: 0,
                features: req.into_inner().required_features,
                limits: Some(Limits {
                    max_sql_bytes: 20,
                    max_encoded_row_bytes: 4,
                    ..DEFAULT_LIMITS
                }),
            })),
        }))
    }

    async fn apply(&self, req: Request<SessionRequest>) -> Result<Response<SessionReply>, Status> {
        let (tx, rx) = oneshot::channel();
        self.0.send(Event::Apply(req.into_inner(), tx)).unwrap();
        rx.await.unwrap().map(Response::new)
    }

    async fn fetch_rows(
        &self,
        req: Request<FetchRowsRequest>,
    ) -> Result<Response<FetchRowsReply>, Status> {
        let (tx, rx) = oneshot::channel();
        self.0
            .send(Event::Fetch(req.into_inner().sequence, tx))
            .unwrap();
        Ok(Response::new(rx.await.unwrap()))
    }

    async fn cancel_session(
        &self,
        _: Request<CancelSessionRequest>,
    ) -> Result<Response<Empty>, Status> {
        self.0.send(Event::Cancel).unwrap();
        Ok(Response::new(Empty {}))
    }

    async fn release_result(&self, _: Request<ResultRequest>) -> Result<Response<Empty>, Status> {
        self.0.send(Event::Release).unwrap();
        Ok(Response::new(Empty {}))
    }

    async fn renew(&self, req: Request<RenewRequest>) -> Result<Response<RenewReply>, Status> {
        let req = req.into_inner();
        let (resume, wait) = oneshot::channel();
        self.0.send(Event::Renew(req.clone(), resume)).unwrap();
        wait.await.unwrap();
        Ok(Response::new(RenewReply {
            session_alive: req.session_id.is_some(),
            live_result_ids: req.result_ids,
        }))
    }
}

type TestClient = Client<RemoteEngine<GrpcConnector<DatabaseServer<Peer>>>>;
struct Events(mpsc::UnboundedReceiver<Event>);

fn setup() -> (TestClient, Events) {
    let (send, receive) = mpsc::unbounded_channel();
    (
        Client::new(RemoteEngine::new(GrpcConnector::new(server(Peer(
            send, None,
        ))))),
        Events(receive),
    )
}

impl Events {
    async fn next(&mut self) -> Event {
        timeout(Duration::from_secs(2), self.0.recv())
            .await
            .unwrap()
            .unwrap()
    }

    async fn apply(&mut self, sequence: u64) -> (Action, Reply) {
        let Event::Apply(req, reply) = self.next().await else {
            panic!("expected Apply")
        };
        assert_eq!(req.sequence, sequence);
        (req.action.unwrap(), reply)
    }

    async fn begin(&mut self, sequence: u64, generation: u64) {
        let (action, reply) = self.apply(sequence).await;
        assert!(matches!(action, Action::Begin(_)));
        reply
            .send(Ok(response(sequence, generation, Outcome::Begun(Empty {}))))
            .unwrap();
    }

    async fn rows(&mut self, sequence: u64, generation: u64) {
        let (action, reply) = self.apply(sequence).await;
        assert!(matches!(action, Action::Execute(_)));
        reply
            .send(Ok(response(
                sequence,
                generation,
                Outcome::Rows(RowsOpened {
                    result_id: vec![2; HANDLE_BYTES],
                    columns: vec![Column {
                        name: "id".into(),
                        r#type: Some(SqlType {
                            kind: SqlTypeKind::SqlTypeInt.into(),
                            length: 0,
                        }),
                    }],
                    origin_transaction_generation: generation,
                }),
            )))
            .unwrap();
    }
}

fn response(sequence: u64, generation: u64, outcome: Outcome) -> SessionReply {
    let phase = match outcome {
        Outcome::Closed(_) => SessionPhase::Closed,
        _ if generation == 0 => SessionPhase::Idle,
        Outcome::Failure(_) => SessionPhase::Aborted,
        _ => SessionPhase::Active,
    };
    SessionReply {
        sequence,
        phase: phase.into(),
        transaction_generation: generation,
        outcome: Some(outcome),
    }
}

#[test]
fn missing_runtime_fails_before_open() {
    let (client, _) = setup();
    let mut connect = Box::pin(client.connect());
    assert!(matches!(
        connect
            .as_mut()
            .poll(&mut std::task::Context::from_waker(std::task::Waker::noop())),
        std::task::Poll::Ready(Err(ConnectionError::InvalidConfiguration(_)))
    ));
}

#[tokio::test]
async fn cancelled_rollback_observer_and_guard_drop_order_cleanup_before_reuse() {
    let (client, mut peer) = setup();
    let mut conn = client.connect().await.unwrap();
    for generation in 1..=2 {
        let seq = generation * 2 - 1;
        let (tx, ()) = tokio::join!(conn.begin_transaction(), peer.begin(seq, generation));
        let tx = tx.unwrap();
        if generation == 1 {
            let mut rollback = Box::pin(tx.rollback());
            assert!(poll!(&mut rollback).is_pending());
            drop(rollback);
        } else {
            drop(tx);
        }
        let (action, reply) = peer.apply(seq + 1).await;
        assert!(matches!(action, Action::Rollback(_)));
        reply
            .send(Ok(response(seq + 1, 0, Outcome::RolledBack(Empty {}))))
            .unwrap();
    }
    drop(conn);
    let (action, reply) = peer.apply(5).await;
    assert!(matches!(action, Action::Close(_)));
    reply
        .send(Ok(response(5, 0, Outcome::Closed(Empty {}))))
        .unwrap();
}

#[tokio::test]
async fn failed_drop_cleanup_prevents_queued_work_from_reaching_the_peer() {
    let (client, mut peer) = setup();
    let mut conn = client.connect().await.unwrap();
    let (tx, ()) = tokio::join!(conn.begin_transaction(), peer.begin(1, 1));
    drop(tx.unwrap());
    let (_, reply) = peer.apply(2).await;
    let mut next = Box::pin(conn.execute("INSERT", &[]));
    assert!(poll!(&mut next).is_pending());
    reply
        .send(Err(Status::unavailable("lost rollback")))
        .unwrap();
    assert!(matches!(next.await, Err(ExecutionError::ConnectionLost(_))));
    assert!(matches!(peer.next().await, Event::Cancel));
}

#[tokio::test]
async fn lost_or_mismatched_commit_confirmation_never_replays() {
    for mismatch in [false, true] {
        let (client, mut peer) = setup();
        let mut conn = client.connect().await.unwrap();
        let (tx, ()) = tokio::join!(conn.begin_transaction(), peer.begin(1, 1));
        let mut commit = Box::pin(tx.unwrap().commit());
        assert!(poll!(&mut commit).is_pending());
        let (action, reply) = peer.apply(2).await;
        assert!(matches!(action, Action::Commit(_)));
        reply
            .send(if mismatch {
                Ok(response(3, 0, Outcome::Committed(Empty {})))
            } else {
                Err(Status::unavailable("ack lost"))
            })
            .unwrap();
        assert_eq!(commit.await, Err(TransactionError::CompletionLost));
        assert!(matches!(
            conn.execute("SELECT", &[]).await,
            Err(ExecutionError::ConnectionLost(_))
        ));
        assert!(matches!(peer.next().await, Event::Cancel));
    }
}

#[tokio::test]
async fn abandoning_a_pending_open_still_closes_a_late_session() {
    let (send, receive) = mpsc::unbounded_channel();
    let (gate, mut opened) = mpsc::unbounded_channel();
    let client = Client::new(RemoteEngine::new(GrpcConnector::new(server(Peer(
        send,
        Some(gate),
    )))));
    let mut connect = Box::pin(client.connect());
    assert!(poll!(&mut connect).is_pending());
    let finish = opened.recv().await.unwrap();
    drop(connect);
    drop(client);
    finish.send(()).unwrap();
    let (action, reply) = Events(receive).apply(1).await;
    assert!(matches!(action, Action::Close(_)));
    reply
        .send(Ok(response(1, 0, Outcome::Closed(Empty {}))))
        .unwrap();
}

#[tokio::test]
async fn negotiated_limits_reject_large_sql_locally_and_large_rows_during_delivery() {
    let (client, mut peer) = setup();
    let mut conn = client.connect().await.unwrap();
    assert!(matches!(
        conn.execute("SELECT too_long FROM t", &[]).await,
        Err(ExecutionError::InvalidQuery(_))
    ));
    let (result, ()) = tokio::join!(conn.execute("SELECT", &[]), peer.rows(1, 0));
    let ResultSet::Rows(mut rows) = result.unwrap() else {
        panic!()
    };
    let (row, ()) = tokio::join!(rows.next(), async {
        let Event::Fetch(0, page) = peer.next().await else {
            panic!()
        };
        // Fits the default profile but exceeds this session's four-byte row cap.
        page.send(FetchRowsReply {
            sequence: 0,
            outcome: Some(fetch_rows_reply::Outcome::Page(RowPage {
                rows: vec![Row {
                    values: vec![Value {
                        kind: Some(value::Kind::Integer(i64::MAX)),
                    }],
                }],
                eof: true,
            })),
        })
        .unwrap();
    });
    assert!(row.unwrap().is_err());
    assert!(rows.next().await.is_none());
    assert!(matches!(peer.next().await, Event::Release));
}

#[tokio::test]
async fn cancelling_commit_wait_still_finishes_commit_before_closing() {
    let (client, mut peer) = setup();
    let mut conn = client.connect().await.unwrap();
    let (tx, ()) = tokio::join!(conn.begin_transaction(), peer.begin(1, 1));
    let mut commit = Box::pin(tx.unwrap().commit());
    assert!(poll!(&mut commit).is_pending());
    drop(commit);
    drop(conn);
    let (action, reply) = peer.apply(2).await;
    assert!(matches!(action, Action::Commit(_)));
    reply
        .send(Ok(response(2, 0, Outcome::Committed(Empty {}))))
        .unwrap();
    let (action, reply) = peer.apply(3).await;
    assert!(matches!(action, Action::Close(_)));
    reply
        .send(Ok(response(3, 0, Outcome::Closed(Empty {}))))
        .unwrap();
}

#[tokio::test]
async fn cancelled_begin_abandons_the_session() {
    let (client, mut peer) = setup();
    let mut conn = client.connect().await.unwrap();
    let mut begin = Box::pin(conn.begin_transaction());
    assert!(poll!(&mut begin).is_pending());
    let (_, reply) = peer.apply(1).await;
    drop(begin);
    assert!(matches!(peer.next().await, Event::Cancel));
    assert!(reply.is_closed());
    assert!(matches!(
        conn.begin_transaction().await,
        Err(TransactionError::ConnectionLost(_))
    ));
}

#[tokio::test]
async fn rejected_parameters_and_server_statement_errors_abort_the_guard() {
    let (client, mut peer) = setup();
    let mut conn = client.connect().await.unwrap();
    let (tx, ()) = tokio::join!(conn.begin_transaction(), peer.begin(1, 1));
    let mut tx = tx.unwrap();
    assert!(matches!(
        tx.execute("SELECT ?", &[Scalar::Float(f64::NAN)]).await,
        Err(ExecutionError::InvalidParameters(_))
    ));
    assert!(matches!(
        tx.execute("SELECT", &[]).await,
        Err(ExecutionError::InvalidQuery(_))
    ));
    let (outcome, ()) = tokio::join!(tx.commit(), async {
        let (action, reply) = peer.apply(2).await;
        assert!(matches!(action, Action::Rollback(_)));
        reply
            .send(Ok(response(2, 0, Outcome::RolledBack(Empty {}))))
            .unwrap();
    });
    assert!(matches!(outcome, Err(TransactionError::InvalidState(_))));
    let (tx, ()) = tokio::join!(conn.begin_transaction(), peer.begin(3, 2));
    let mut tx = tx.unwrap();
    let (result, ()) = tokio::join!(tx.execute("INSERT", &[]), async {
        let (_, reply) = peer.apply(4).await;
        reply
            .send(Ok(response(
                4,
                2,
                Outcome::Failure(Failure {
                    code: FailureCode::FailureConstraintViolation.into(),
                    message: "duplicate key".into(),
                    knowledge: ExecutionKnowledge::Finished.into(),
                }),
            )))
            .unwrap();
    });
    assert!(matches!(
        result,
        Err(ExecutionError::ConstraintViolation(_))
    ));
    drop(tx);
    let (action, reply) = peer.apply(5).await;
    assert!(matches!(action, Action::Rollback(_)));
    reply
        .send(Ok(response(5, 0, Outcome::RolledBack(Empty {}))))
        .unwrap();
}

#[tokio::test]
async fn cancelled_row_wait_retains_one_fetch_and_failures_only_abort_the_origin() {
    for still_active in [true, false] {
        let (client, mut peer) = setup();
        let mut conn = client.connect().await.unwrap();
        let (tx, ()) = tokio::join!(conn.begin_transaction(), peer.begin(1, 1));
        let mut tx = tx.unwrap();
        let (result, ()) = tokio::join!(tx.execute("SELECT", &[]), peer.rows(2, 1));
        let ResultSet::Rows(mut rows) = result.unwrap() else {
            panic!()
        };
        assert!(poll!(rows.next()).is_pending());
        let Event::Fetch(0, page) = peer.next().await else {
            panic!("expected first fetch")
        };
        let (tx, sequence) = if still_active {
            (tx, 3)
        } else {
            let (commit, ()) = tokio::join!(tx.commit(), async {
                let (action, reply) = peer.apply(3).await;
                assert!(matches!(action, Action::Commit(_)));
                reply
                    .send(Ok(response(3, 0, Outcome::Committed(Empty {}))))
                    .unwrap();
            });
            commit.unwrap();
            let (next, ()) = tokio::join!(conn.begin_transaction(), peer.begin(4, 2));
            (next.unwrap(), 5)
        };
        // The shape is valid in isolation, but disagrees with RowsOpened.
        page.send(FetchRowsReply {
            sequence: 0,
            outcome: Some(fetch_rows_reply::Outcome::Page(RowPage {
                rows: vec![Row::default()],
                eof: true,
            })),
        })
        .unwrap();
        assert!(rows.next().await.unwrap().is_err());
        assert!(rows.next().await.is_none());
        assert!(matches!(peer.next().await, Event::Release));
        let (result, ()) = tokio::join!(tx.commit(), async {
            let (action, reply) = peer.apply(sequence).await;
            let outcome = match (still_active, action) {
                (true, Action::Rollback(_)) => Outcome::RolledBack(Empty {}),
                (false, Action::Commit(_)) => Outcome::Committed(Empty {}),
                _ => panic!("delivery error affected wrong transaction"),
            };
            reply.send(Ok(response(sequence, 0, outcome))).unwrap();
        });
        assert_eq!(
            matches!(result, Err(TransactionError::InvalidState(_))),
            still_active
        );
        if !still_active {
            result.unwrap();
        }
    }
}

#[tokio::test(start_paused = true)]
async fn session_and_result_cleanup_preempt_stalled_renewals() {
    let (client, mut peer) = setup();
    let mut conn = client.connect().await.unwrap();
    let (tx, ()) = tokio::join!(conn.begin_transaction(), peer.begin(1, 1));
    let mut tx = tx.unwrap();
    let (result, ()) = tokio::join!(tx.execute("SELECT", &[]), peer.rows(2, 1));
    let ResultSet::Rows(rows) = result.unwrap() else {
        panic!()
    };
    tokio::time::advance(Duration::from_secs(21)).await;
    let Event::Renew(first, wait) = peer.next().await else {
        panic!()
    };
    let Event::Renew(second, other) = peer.next().await else {
        panic!()
    };
    assert_ne!(first.session_id, second.session_id);
    drop(tx);
    let (action, reply) = peer.apply(3).await;
    assert!(matches!(action, Action::Rollback(_)));
    reply
        .send(Ok(response(3, 0, Outcome::RolledBack(Empty {}))))
        .unwrap();
    drop(rows);
    assert!(matches!(peer.next().await, Event::Release));
    assert!(wait.is_closed() && other.is_closed());
}
