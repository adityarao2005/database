//! A second wire protocol over an in-memory pipe with a scripted peer.

use async_trait::async_trait;
use engine::{
    Client,
    connection::Executable,
    helpers::{
        Column, DataType, ResultSet, RowSet, Value,
        errors::{ConnectionError, ExecutionError, TransactionError},
    },
};
use futures::{
    StreamExt,
    channel::{mpsc, oneshot},
    executor::block_on,
    future::join,
    stream,
};
use remote_engine::{Connector, RemoteEngine, RemoteSession};
use serde_json::{Value as Json, json};

struct JsonLines(mpsc::UnboundedSender<(String, oneshot::Sender<String>)>);
struct Session {
    pipe: JsonLines,
    id: u64,
    pending: Option<oneshot::Receiver<String>>,
}

impl JsonLines {
    fn send(&self, request: Json) -> oneshot::Receiver<String> {
        let (send, recv) = oneshot::channel();
        // A closed pipe cancels the receiver, including during drop cleanup.
        let _ = self.0.unbounded_send((format!("{request}\n"), send));
        recv
    }
}

fn decode(line: String) -> Json {
    assert_eq!(line.lines().count(), 1);
    serde_json::from_str(line.strip_suffix('\n').unwrap()).unwrap()
}

#[async_trait]
impl Connector for JsonLines {
    type Session = Session;

    async fn open(&self) -> Result<Session, ConnectionError> {
        let reply = decode(self.send(json!(["open"])).await.unwrap());
        Ok(Session {
            id: reply.as_u64().unwrap(),
            pipe: JsonLines(self.0.clone()),
            pending: None,
        })
    }
}

impl Session {
    async fn wait_ack(&mut self) {
        if let Some(reply) = &mut self.pending {
            assert_eq!(decode(reply.await.unwrap()), "ok");
            self.pending = None;
        }
    }

    async fn control(&mut self, operation: &str) -> Result<(), TransactionError> {
        self.wait_ack().await;
        self.pending = Some(self.pipe.send(json!([operation, self.id])));
        self.wait_ack().await;
        Ok(())
    }
}

#[async_trait]
impl RemoteSession for Session {
    async fn execute(&mut self, sql: &str, values: &[Value]) -> Result<ResultSet, ExecutionError> {
        self.wait_ack().await;
        let [Value::String(text), Value::Int(number)] = values else {
            return Err(ExecutionError::InvalidParameters(
                "expected text and integer".into(),
            ));
        };
        let request = json!(["execute", self.id, sql, [text, number]]);
        let reply = decode(self.pipe.send(request).await.unwrap());
        let columns = vec![Column {
            name: reply["name"].as_str().unwrap().into(),
            data_type: DataType::Varchar { max_length: 80 },
        }];
        let row = vec![Value::String(reply["text"].as_str().unwrap().into())];
        Ok(ResultSet::Rows(RowSet::new(
            columns.into(),
            stream::iter([Ok(row)]),
        )))
    }

    async fn begin(&mut self) -> Result<(), TransactionError> {
        self.control("begin").await
    }

    async fn commit(&mut self) -> Result<(), TransactionError> {
        self.control("commit").await
    }

    async fn rollback(&mut self) -> Result<(), TransactionError> {
        self.control("rollback").await
    }

    fn request_rollback(&mut self) {
        self.pending = Some(self.pipe.send(json!(["rollback", self.id])));
    }

    fn request_close(&mut self) {
        drop(self.pipe.send(json!(["close", self.id])));
    }
}

fn run(script: Vec<(Json, Json)>, test: impl AsyncFnOnce(Client<RemoteEngine<JsonLines>>)) {
    let (tx, mut rx) = mpsc::unbounded();
    let client = Client::new(RemoteEngine::new(JsonLines(tx)));
    let peer = async move {
        for (expected, response) in script {
            let (line, reply) = rx.next().await.expect("missing request");
            assert_eq!(decode(line), expected);
            // A dropped session has no observer left for the reply.
            let _ = reply.send(format!("{response}\n"));
        }
        assert!(rx.next().await.is_none(), "unexpected extra request");
    };
    block_on(join(peer, test(client)));
}

#[test]
fn sessions_keep_separate_ids_and_owned_rows_survive_close() {
    let sql = "SELECT ? FROM t\nWHERE id = ?";
    let text = "λ\n\"quoted\"\\?";
    run(
        vec![
            (json!(["open"]), json!(8)),
            (json!(["open"]), json!(23)),
            (json!(["begin", 8]), json!("ok")),
            (json!(["begin", 23]), json!("ok")),
            (
                json!(["execute", 8, sql, [text, -7]]),
                json!({"name": "answer", "text": text}),
            ),
            (json!(["rollback", 23]), json!("ok")),
            (json!(["commit", 8]), json!("ok")),
            (json!(["close", 8]), json!("ok")),
            (json!(["close", 23]), json!("ok")),
        ],
        async move |client| {
            let mut first = client.connect().await.unwrap();
            let mut second = client.connect().await.unwrap();
            let mut left = first.begin_transaction().await.unwrap();
            let right = second.begin_transaction().await.unwrap();
            let params = [Value::String(text.into()), Value::Int(-7)];
            let ResultSet::Rows(mut rows) = left.execute(sql, &params).await.unwrap() else {
                panic!("expected rows");
            };
            right.rollback().await.unwrap();
            left.commit().await.unwrap();
            drop(first);
            drop(second);
            drop(client);
            assert_eq!(rows.columns()[0].name, "answer");
            assert_eq!(rows.next().await.unwrap().unwrap(), params[..1]);
            assert!(rows.next().await.is_none());
        },
    );
}

#[test]
fn guard_drop_requests_one_rollback_before_reuse_or_close() {
    run(
        vec![
            (json!(["open"]), json!(12)),
            (json!(["begin", 12]), json!("ok")),
            (json!(["rollback", 12]), json!("ok")),
            (json!(["begin", 12]), json!("ok")),
            (json!(["rollback", 12]), json!("ok")),
            (json!(["close", 12]), json!("ok")),
        ],
        async |client| {
            let mut connection = client.connect().await.unwrap();
            drop(connection.begin_transaction().await.unwrap());
            drop(connection.begin_transaction().await.unwrap().commit());
            drop(connection);
        },
    );
}
