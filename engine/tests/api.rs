//! Executable backend template. This mock tests API contracts, not SQL or isolation.
use std::{
    future::Future,
    sync::{Arc, Mutex},
    task::{Context, Poll, Wake, Waker},
    thread,
};

use async_trait::async_trait;
use engine::{
    Client,
    connection::{Connection, ConnectionHandle, Executable},
    engine::Engine,
    helpers::{
        ResultSet, Value,
        errors::{ConnectionError, ExecutionError, TransactionError},
    },
};
use futures_channel::{mpsc, oneshot};
use futures_core::Stream;

// A tiny test executor: wakeups unpark the test thread, without a runtime dependency.
struct ThreadWake(thread::Thread);
impl Wake for ThreadWake {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}
fn run<F: Future>(future: F) -> F::Output {
    let waker = Waker::from(Arc::new(ThreadWake(thread::current())));
    let mut cx = Context::from_waker(&waker);
    let mut future = std::pin::pin!(future);
    loop {
        match future.as_mut().poll(&mut cx) {
            Poll::Ready(output) => return output,
            Poll::Pending => thread::park(),
        }
    }
}

#[derive(Default)]
struct State {
    values: Vec<i64>,
    events: Vec<&'static str>,
    connect_error: Option<ConnectionError>,
    begin_error: Option<TransactionError>,
    commit_error: Option<TransactionError>,
    rollback_error: Option<TransactionError>,
    defer_completion: bool,
    completions: Vec<oneshot::Sender<Result<(), TransactionError>>>,
}
#[derive(Default)]
struct MockEngine {
    state: Mutex<State>,
}

// This handle actually borrows the engine, exercising the associated lifetime.
struct MockHandle<'engine> {
    engine: &'engine MockEngine,
    pending: Option<Vec<i64>>,
    unusable: bool,
}

#[async_trait]
impl Engine for MockEngine {
    type Handle<'engine> = MockHandle<'engine>;

    async fn connect<'engine>(
        &'engine self,
    ) -> Result<Connection<'engine, Self::Handle<'engine>>, ConnectionError> {
        let mut state = self.state.lock().unwrap();
        if let Some(error) = state.connect_error.clone() {
            return Err(error);
        }
        state.events.push("connect");
        Ok(Connection::new(
            MockHandle {
                engine: self,
                pending: None,
                unusable: false,
            },
            self,
        ))
    }
}

#[async_trait]
impl Executable for MockHandle<'_> {
    async fn execute(
        &mut self,
        query: &str,
        params: &[Value],
    ) -> Result<ResultSet, ExecutionError> {
        if self.unusable {
            return Err(ExecutionError::ConnectionLost("cleanup failed".into()));
        }
        let mut state = self.engine.state.lock().unwrap();
        state.events.push(if self.pending.is_some() {
            "execute_tx"
        } else {
            "execute_auto"
        });
        match query {
            "INSERT ?" => {
                let [Value::Int(value)] = params else {
                    return Err(ExecutionError::InvalidParameters(
                        "expected one integer".into(),
                    ));
                };
                if let Some(pending) = &mut self.pending {
                    pending.push(*value);
                } else {
                    state.values.push(*value);
                }
                Ok(ResultSet::DMLSuccess {
                    affected_rows: Some(1),
                })
            }
            "SELECT" if params.is_empty() => {
                let values = self.pending.as_ref().unwrap_or(&state.values);
                let (mut sender, rows) = mpsc::channel(values.len());
                for value in values {
                    sender.try_send(Ok(vec![Value::Int(*value)])).unwrap();
                }
                Ok(ResultSet::Rows(engine::helpers::RowSet::new(
                    vec![engine::helpers::Column {
                        name: "value".into(),
                        data_type: engine::helpers::DataType::Int,
                    }]
                    .into(),
                    rows,
                )))
            }
            "CREATE" if params.is_empty() => Ok(ResultSet::DDLSuccess),
            _ => Err(ExecutionError::InvalidQuery(query.into())),
        }
    }
}
impl MockHandle<'_> {
    fn finish(&mut self, commit: bool) -> Result<(), TransactionError> {
        let mut state = self.engine.state.lock().unwrap();
        state
            .events
            .push(if commit { "commit" } else { "rollback" });
        let error = if commit {
            state.commit_error.clone()
        } else {
            state.rollback_error.clone()
        };
        match self.pending.take() {
            None => Err(TransactionError::InvalidState(
                "no active transaction".into(),
            )),
            Some(values) => match error {
                Some(error) => {
                    self.unusable = true;
                    Err(error)
                }
                None => {
                    if commit {
                        state.values = values;
                    }
                    Ok(())
                }
            },
        }
    }
    async fn finish_confirmed(&mut self, commit: bool) -> Result<(), TransactionError> {
        self.finish(commit)?;
        let confirmation = {
            let mut state = self.engine.state.lock().unwrap();
            if !state.defer_completion {
                return Ok(());
            }
            // The mock has already applied the work. Only its acknowledgement waits.
            let (sender, receiver) = oneshot::channel();
            state.completions.push(sender);
            receiver
        };
        confirmation
            .await
            .unwrap_or(Err(TransactionError::CompletionLost))
    }
}
#[async_trait]
impl ConnectionHandle for MockHandle<'_> {
    async fn begin_transaction(&mut self) -> Result<(), TransactionError> {
        let mut state = self.engine.state.lock().unwrap();
        state.events.push("begin");
        if self.unusable {
            return Err(TransactionError::ConnectionLost("session unusable".into()));
        }
        if let Some(error) = state.begin_error.clone() {
            return Err(error);
        }
        if self.pending.is_some() {
            return Err(TransactionError::InvalidState("already active".into()));
        }
        self.pending = Some(state.values.clone());
        Ok(())
    }
    async fn commit_transaction(&mut self) -> Result<(), TransactionError> {
        self.finish_confirmed(true).await
    }
    async fn rollback_transaction(&mut self) -> Result<(), TransactionError> {
        self.finish_confirmed(false).await
    }
    fn request_rollback(&mut self) {
        self.engine
            .state
            .lock()
            .unwrap()
            .events
            .push("request_rollback");
        if self.pending.is_some() {
            let _ = self.finish(false);
        }
    }
}
fn count(engine: &MockEngine, event: &str) -> usize {
    engine
        .state
        .lock()
        .unwrap()
        .events
        .iter()
        .filter(|&&item| item == event)
        .count()
}
async fn ids(connection: &mut Connection<'_, MockHandle<'_>>) -> Vec<i64> {
    let ResultSet::Rows(mut rows) = connection.execute("SELECT", &[]).await.unwrap() else {
        panic!("expected rows")
    };
    let mut values = vec![];
    while let Some(row) =
        std::future::poll_fn(|cx| std::pin::Pin::new(&mut rows).poll_next(cx)).await
    {
        let row = row.unwrap();
        let Value::Int(id) = row.first().unwrap() else {
            panic!("expected integer")
        };
        values.push(*id);
    }
    values
}

#[test]
fn client_autocommit_rows_and_ddl() {
    run(async {
        let client = Client::new(MockEngine::default());
        let mut conn = client.connect().await.unwrap();
        assert!(matches!(
            conn.execute("INSERT ?", &[Value::Int(42)]).await.unwrap(),
            ResultSet::DMLSuccess {
                affected_rows: Some(1)
            }
        ));
        assert_eq!(ids(&mut conn).await, vec![42]);
        assert!(matches!(
            conn.execute("CREATE", &[]).await.unwrap(),
            ResultSet::DDLSuccess
        ));
    });
}

#[test]
fn independent_connections_share_engine_state_and_close_once() {
    run(async {
        let engine = MockEngine::default();
        let mut first = engine.connect().await.unwrap();
        let mut second = engine.connect().await.unwrap();
        first.execute("INSERT ?", &[Value::Int(7)]).await.unwrap();
        assert_eq!(ids(&mut second).await, vec![7]);
        drop(first);
        drop(second);
        assert_eq!(count(&engine, "connect"), 2);
    });
}

#[test]
fn commit_persists_and_does_not_trigger_rollback() {
    run(async {
        let engine = MockEngine::default();
        let mut conn = engine.connect().await.unwrap();
        let mut tx = conn.begin_transaction().await.unwrap();
        tx.execute("INSERT ?", &[Value::Int(9)]).await.unwrap();
        tx.commit().await.unwrap();
        assert_eq!(ids(&mut conn).await, vec![9]);
        assert_eq!(count(&engine, "commit"), 1);
        assert_eq!(count(&engine, "rollback"), 0);
        assert_eq!(count(&engine, "execute_tx"), 1);
    });
}

#[test]
fn explicit_and_dropped_rollback_discard_work_and_allow_reuse() {
    run(async {
        let engine = MockEngine::default();
        let mut conn = engine.connect().await.unwrap();
        for explicit in [true, false] {
            let mut tx = conn.begin_transaction().await.unwrap();
            tx.execute("INSERT ?", &[Value::Int(9)]).await.unwrap();
            if explicit {
                tx.rollback().await.unwrap();
            } else {
                drop(tx);
            }
            assert!(ids(&mut conn).await.is_empty());
        }
        assert_eq!(count(&engine, "rollback"), 2);
    });
}

#[test]
fn errors_are_reported_by_the_corresponding_action() {
    run(async {
        let engine = MockEngine::default();
        engine.state.lock().unwrap().connect_error =
            Some(ConnectionError::AuthenticationFailed("denied".into()));
        assert!(matches!(
            engine.connect().await,
            Err(ConnectionError::AuthenticationFailed(_))
        ));
        engine.state.lock().unwrap().connect_error = None;
        let mut conn = engine.connect().await.unwrap();
        assert!(matches!(
            conn.execute("bad SQL", &[]).await,
            Err(ExecutionError::InvalidQuery(_))
        ));
        assert!(matches!(
            conn.execute("INSERT ?", &[]).await,
            Err(ExecutionError::InvalidParameters(_))
        ));
        engine.state.lock().unwrap().begin_error = Some(TransactionError::Conflict("busy".into()));
        assert!(matches!(
            conn.begin_transaction().await,
            Err(TransactionError::Conflict(_))
        ));
        assert_eq!(count(&engine, "rollback"), 0);
        engine.state.lock().unwrap().begin_error = None;
        conn.begin_transaction()
            .await
            .unwrap()
            .rollback()
            .await
            .unwrap();
    });
}

#[test]
fn completion_failures_do_not_trigger_duplicate_cleanup() {
    run(async {
        for commit in [true, false] {
            let engine = MockEngine::default();
            {
                let mut state = engine.state.lock().unwrap();
                if commit {
                    state.commit_error = Some(TransactionError::Conflict("conflict".into()));
                } else {
                    state.rollback_error =
                        Some(TransactionError::Backend("rollback failed".into()));
                }
            }
            let mut conn = engine.connect().await.unwrap();
            let tx = conn.begin_transaction().await.unwrap();
            let result = if commit {
                tx.commit().await
            } else {
                tx.rollback().await
            };
            assert!(result.is_err());
            assert_eq!(count(&engine, "commit"), usize::from(commit));
            assert_eq!(count(&engine, "rollback"), usize::from(!commit));
            assert_eq!(count(&engine, "request_rollback"), 0);
            assert!(matches!(
                conn.execute("SELECT", &[]).await,
                Err(ExecutionError::ConnectionLost(_))
            ));
        }
    });
}

#[test]
fn cancelling_completion_wait_does_not_cancel_work_or_repeat_cleanup() {
    run(async {
        let engine = MockEngine::default();
        engine.state.lock().unwrap().defer_completion = true;
        let mut conn = engine.connect().await.unwrap();
        let mut tx = conn.begin_transaction().await.unwrap();
        tx.execute("INSERT ?", &[Value::Int(5)]).await.unwrap();
        let mut future = Box::pin(tx.commit());
        assert!(
            future
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        drop(future);
        let sender = engine.state.lock().unwrap().completions.pop().unwrap();
        assert!(sender.send(Ok(())).is_err()); // Confirmation observer was dropped.
        assert_eq!(count(&engine, "commit"), 1);
        assert_eq!(count(&engine, "rollback"), 0);
        assert_eq!(ids(&mut conn).await, vec![5]);
    });
}

#[test]
fn dropping_an_unpolled_completion_requests_rollback_once() {
    run(async {
        for commit in [true, false] {
            let engine = MockEngine::default();
            engine.state.lock().unwrap().defer_completion = true;
            let mut conn = engine.connect().await.unwrap();
            let tx = conn.begin_transaction().await.unwrap();
            if commit {
                drop(tx.commit());
            } else {
                drop(tx.rollback());
            }
            assert_eq!(count(&engine, "commit"), 0);
            assert_eq!(count(&engine, "request_rollback"), 1);
            assert_eq!(count(&engine, "rollback"), 1);
            assert!(engine.state.lock().unwrap().completions.is_empty());
        }
    });
}

#[test]
fn explicit_rollback_awaits_confirmation_and_cancellation_never_repeats_it() {
    run(async {
        for cancel in [true, false] {
            let engine = MockEngine::default();
            engine.state.lock().unwrap().defer_completion = true;
            let mut conn = engine.connect().await.unwrap();
            let mut tx = conn.begin_transaction().await.unwrap();
            tx.execute("INSERT ?", &[Value::Int(8)]).await.unwrap();
            let mut rollback = Box::pin(tx.rollback());
            assert!(
                rollback
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            let sender = engine.state.lock().unwrap().completions.pop().unwrap();
            if cancel {
                drop(rollback);
                assert!(sender.send(Ok(())).is_err());
            } else {
                sender.send(Ok(())).unwrap();
                rollback.await.unwrap();
            }
            assert_eq!(count(&engine, "request_rollback"), 0);
            assert_eq!(count(&engine, "rollback"), 1);
            assert!(ids(&mut conn).await.is_empty());
        }
    });
}

#[test]
fn dropped_transaction_schedules_rollback_before_connection_close() {
    run(async {
        let engine = MockEngine::default();
        let mut conn = engine.connect().await.unwrap();
        let tx = conn.begin_transaction().await.unwrap();
        drop(tx);
        drop(conn);
        assert_eq!(
            engine.state.lock().unwrap().events,
            vec!["connect", "begin", "request_rollback", "rollback"]
        );
    });
}

#[test]
fn lost_commit_confirmation_is_not_reported_as_known_rollback() {
    run(async {
        let engine = MockEngine::default();
        engine.state.lock().unwrap().defer_completion = true;
        let mut conn = engine.connect().await.unwrap();
        let mut tx = conn.begin_transaction().await.unwrap();
        tx.execute("INSERT ?", &[Value::Int(8)]).await.unwrap();
        let mut future = Box::pin(tx.commit());
        assert!(
            future
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        engine.state.lock().unwrap().completions.clear();
        assert_eq!(future.await, Err(TransactionError::CompletionLost));
        assert_eq!(count(&engine, "commit"), 1);
        assert_eq!(count(&engine, "rollback"), 0);
        assert_eq!(ids(&mut conn).await, vec![8]);
    });
}
