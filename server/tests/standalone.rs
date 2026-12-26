//! End-to-end checks through a real database-server process and HTTP/2 channel.

mod common;

use std::{fs, io, time::Duration};

use chrono::{NaiveDate, NaiveTime, Timelike};
use common::Server;
use database_grpc::GrpcConnector;
use engine::{
    Client,
    connection::Executable,
    helpers::{
        ResultSet, Value,
        errors::{ConnectionError, ExecutionError, TransactionError},
    },
};
use file_storage::FileStorageManager;
use futures_util::TryStreamExt;
use remote_engine::RemoteEngine;
use tokio::time::timeout;
use tonic::transport::{Certificate, Channel, ClientTlsConfig};

const WAIT: Duration = Duration::from_secs(30);
const FIRST: &str = "SELECT * FROM records WHERE id = $1 AND id = $1";
const AMOUNT: &str = "SELECT amount FROM records WHERE id = 1";

async fn query(session: &mut impl Executable, sql: &str, params: &[Value]) -> Vec<Vec<Value>> {
    let ResultSet::Rows(rows) = session.execute(sql, params).await.unwrap() else {
        panic!("expected rows for {sql}")
    };
    rows.try_collect().await.unwrap()
}

fn record(amount: i64) -> Vec<Value> {
    vec![
        Value::Int(1),
        Value::String("O'Reilly\nλ ? $1".into()),
        Value::Int(amount),
        Value::Float(-0.0),
        Value::Boolean(true),
        Value::Date(NaiveDate::from_ymd_opt(2024, 2, 29).unwrap()),
        // This leap position cannot survive conversion through formatted text.
        Value::Time(NaiveTime::MIN.with_nanosecond(1_123_456_789).unwrap()),
        Value::String("é日".into()),
        Value::Null,
    ]
}

async fn contract(server: &Server) {
    let client = server.client().await;
    let mut session = client.connect().await.unwrap();
    let mut reader = client.connect().await.unwrap();
    let ddl = session.execute(
        "CREATE TABLE records (id INT PRIMARY KEY, name VARCHAR(80) UNIQUE, amount INT NOT NULL,
            f FLOAT, b BOOLEAN, d DATE, t TIME, code CHAR(2), n INT)",
        &[],
    ).await.unwrap();
    assert!(matches!(ddl, ResultSet::DDLSuccess));
    let input = record(10);
    let insert = session
        .execute(
            "INSERT INTO records VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            &input,
        )
        .await
        .unwrap();
    assert!(matches!(
        insert,
        ResultSet::DMLSuccess {
            affected_rows: Some(1)
        }
    ));
    let rows = query(&mut reader, FIRST, &[Value::Int(1)]).await;
    assert_eq!(rows, [input]);
    assert!(matches!(rows[0][3], Value::Float(f) if f.is_sign_negative()));
    assert!(matches!(
        session.execute(FIRST, &[]).await,
        Err(ExecutionError::InvalidParameters(_))
    ));

    session
        .execute(
            "INSERT INTO records (id, name, amount) VALUES
            (2, 'two', 2), (3, 'three', 3), (4, 'four', 4), (5, 'five', 5)",
            &[],
        )
        .await
        .unwrap();
    let mut tx = session.begin_transaction().await.unwrap();
    tx.execute("UPDATE records SET amount = 99 WHERE id = 1", &[])
        .await
        .unwrap();
    assert!(matches!(
        tx.execute("UPDATE records SET name = 'two' WHERE id = 1", &[])
            .await,
        Err(ExecutionError::ConstraintViolation(_))
    ));
    assert!(tx.execute(AMOUNT, &[]).await.is_err());
    assert!(matches!(
        tx.commit().await,
        Err(TransactionError::InvalidState(_))
    ));
    for explicit in [true, false] {
        let mut tx = session.begin_transaction().await.unwrap();
        tx.execute("DELETE FROM records WHERE id = 1", &[])
            .await
            .unwrap();
        if explicit {
            tx.rollback().await.unwrap();
        } else {
            drop(tx);
        }
        assert_eq!(query(&mut session, AMOUNT, &[]).await, [[Value::Int(10)]]);
    }

    let mut owner = session.begin_transaction().await.unwrap();
    owner
        .execute("UPDATE records SET amount = 30 WHERE id = 1", &[])
        .await
        .unwrap();
    let snapshot = {
        let mut waiting = std::pin::pin!(query(&mut reader, AMOUNT, &[]));
        // Drive both sessions while the writer holds the serial transaction.
        // Its SELECT must finish while the competing read stays pending.
        let result = tokio::select! {
            biased;
            _ = &mut waiting => panic!("reader bypassed an active transaction"),
            result = owner.execute("SELECT id, amount FROM records ORDER BY id", &[]) => result.unwrap(),
        };
        let ResultSet::Rows(snapshot) = result else {
            panic!("expected snapshot")
        };
        owner.commit().await.unwrap();
        assert_eq!(waiting.await, [[Value::Int(30)]]);
        snapshot
    };
    drop(session);

    // Two rows per page. Change the last page before fetching any of them.
    reader
        .execute("DELETE FROM records WHERE id = 5", &[])
        .await
        .unwrap();
    assert_eq!(snapshot.columns()[1].name, "amount");
    let rows = snapshot.try_collect::<Vec<_>>().await.unwrap();
    let expected: Vec<_> = (1..=5)
        .map(|id| vec![Value::Int(id), Value::Int(if id == 1 { 30 } else { id })])
        .collect();
    assert_eq!(rows, expected);
}

#[tokio::test]
async fn memory_database_runs_the_remote_sql_contract() {
    timeout(WAIT, async {
        let server = Server::start(Server::command().args(["--memory", "--page-rows", "2"])).await;
        contract(&server).await;
        server.stop().await;
    })
    .await
    .expect("memory SQL contract timed out");
}

#[tokio::test]
async fn file_database_restarts_with_only_committed_changes() {
    timeout(WAIT, async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("records.db");
        let server = Server::start(Server::command().arg("--file").arg(&path).args([
            "--create-new",
            "--page-rows",
            "2",
        ]))
        .await;
        assert!(matches!(
            FileStorageManager::open(&path),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock
        ));
        contract(&server).await;

        let client = server.client().await;
        let mut session = client.connect().await.unwrap();
        let mut unfinished = session.begin_transaction().await.unwrap();
        unfinished
            .execute("DELETE FROM records", &[])
            .await
            .unwrap();
        assert!(query(&mut unfinished, AMOUNT, &[]).await.is_empty());
        // Keep the guard and client alive until the process has exited.
        server.stop().await;
        drop(unfinished);
        drop(session);
        drop(client);

        let reopened = Server::start(Server::command().arg("--file").arg(&path)).await;
        let client = reopened.client().await;
        let mut session = client.connect().await.unwrap();
        assert_eq!(
            query(&mut session, FIRST, &[Value::Int(1)]).await,
            [record(30)]
        );
        assert!(
            query(&mut session, FIRST, &[Value::Int(5)])
                .await
                .is_empty()
        );
        reopened.stop().await;
        drop(FileStorageManager::open(&path).unwrap());
    })
    .await
    .expect("file SQL contract and restart timed out");
}

#[tokio::test]
async fn disconnected_client_with_no_cleanup_releases_the_database_on_expiry() {
    use database_protocol::{PROTOCOL_MAJOR, v1::*};
    use session_request::Action;

    timeout(Duration::from_secs(10), async {
        let server =
            Server::start(Server::command().args(["--memory", "--session-idle-ms", "1000"])).await;
        let client = server.client().await;
        let mut reader = client.connect().await.unwrap();
        reader
            .execute("CREATE TABLE orphan (id INT)", &[])
            .await
            .unwrap();

        // Use a separate channel without the Rust client's renewal/cleanup
        // worker. Disconnect with a live transaction and no final RPC.
        let channel = Channel::from_shared(format!("http://{}", server.address))
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut raw = database_grpc::client(channel);
        let reply = raw
            .open_session(OpenSessionRequest {
                protocol_major: PROTOCOL_MAJOR,
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        let Some(open_session_reply::Outcome::Opened(opened)) = reply.outcome else {
            panic!("session expected")
        };
        let action = |sequence, action| SessionRequest {
            session_id: opened.session_id.clone(),
            sequence,
            action: Some(action),
        };
        let reply = raw
            .apply(action(1, Action::Begin(Empty {})))
            .await
            .unwrap()
            .into_inner();
        assert!(matches!(
            reply.outcome,
            Some(session_reply::Outcome::Begun(_))
        ));
        let insert = Action::Execute(Execute {
            sql: "INSERT INTO orphan VALUES (1)".into(),
            parameters: vec![],
        });
        let reply = raw.apply(action(2, insert)).await.unwrap().into_inner();
        assert!(matches!(
            reply.outcome,
            Some(session_reply::Outcome::Command(_))
        ));
        drop(raw);

        // The serial provider cannot answer this read until the supervisor
        // drops the expired guard. An accidental commit would expose the row.
        assert!(
            query(&mut reader, "SELECT id FROM orphan", &[])
                .await
                .is_empty()
        );
        server.stop().await;
    })
    .await
    .expect("abandoned transaction kept the database locked");
}

#[tokio::test]
async fn output_budget_aborts_the_transaction_and_allows_reuse() {
    timeout(WAIT, async {
        let server =
            Server::start(Server::command().args(["--memory", "--max-output-bytes", "64"])).await;
        let client = server.client().await;
        let mut session = client.connect().await.unwrap();
        let mut tx = session.begin_transaction().await.unwrap();
        tx.execute("CREATE TABLE oversized (id INT)", &[])
            .await
            .unwrap();
        assert!(matches!(
            tx.execute("SELECT ?", &[Value::String("x".repeat(128))])
                .await,
            Err(ExecutionError::ResourceExhausted(_))
        ));
        assert!(matches!(
            tx.commit().await,
            Err(TransactionError::InvalidState(_))
        ));
        assert!(matches!(
            session.execute("SELECT * FROM oversized", &[]).await,
            Err(ExecutionError::InvalidQuery(_))
        ));
        assert_eq!(
            query(&mut session, "SELECT 42", &[]).await,
            [[Value::Int(42)]]
        );
        server.stop().await;
    })
    .await
    .expect("output budget test timed out");
}

#[tokio::test]
async fn tls_checks_the_server_name_and_requires_a_bearer_token() {
    timeout(WAIT, async {
        let dir = tempfile::tempdir().unwrap();
        let cert = dir.path().join("localhost.pem");
        let key = dir.path().join("localhost.key");
        let tokens = dir.path().join("tokens");
        let identity = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let pem = identity.cert.pem();
        fs::write(&cert, &pem).unwrap();
        fs::write(&key, identity.signing_key.serialize_pem()).unwrap();
        fs::write(&tokens, "test-client\nother-client\n").unwrap();
        let server = Server::start(
            Server::command()
                .arg("--memory")
                .arg("--tls-cert")
                .arg(cert)
                .arg("--tls-key")
                .arg(key)
                .arg("--token-file")
                .arg(tokens),
        )
        .await;
        let endpoint = |domain: &str| {
            let tls = ClientTlsConfig::new()
                .ca_certificate(Certificate::from_pem(&pem))
                .domain_name(domain);
            Channel::from_shared(format!("https://{}", server.address))
                .unwrap()
                .tls_config(tls)
                .unwrap()
        };
        assert!(endpoint("wrong.invalid").connect().await.is_err());
        let channel = endpoint("localhost").connect().await.unwrap();
        for connector in [
            GrpcConnector::new(channel.clone()),
            GrpcConnector::with_bearer_token(channel.clone(), "wrong").unwrap(),
        ] {
            let client = Client::new(RemoteEngine::new(connector));
            assert!(matches!(
                client.connect().await,
                Err(ConnectionError::AuthenticationFailed(_))
            ));
        }
        check_handle_ownership(channel.clone()).await;
        let connector = GrpcConnector::with_bearer_token(channel, "test-client").unwrap();
        let client = Client::new(RemoteEngine::new(connector));
        let mut session = client.connect().await.unwrap();
        let mut tx = session.begin_transaction().await.unwrap();
        assert_eq!(
            query(&mut tx, "SELECT ?", &[Value::Int(42)]).await,
            [[Value::Int(42)]]
        );
        tx.rollback().await.unwrap();
        server.stop().await;
    })
    .await
    .expect("TLS session timed out");
}

// The public engine keeps IDs private, so use the RPC bindings to deliberately
// present one principal's handles under a second valid credential.
async fn check_handle_ownership(channel: Channel) {
    use database_protocol::{FEATURES, PROTOCOL_MAJOR, PROTOCOL_MINOR, v1::*};
    use session_request::Action;
    use tonic::Code;

    let peer = |token| {
        database_grpc::client(GrpcConnector::with_bearer_token(channel.clone(), token).unwrap())
    };
    let mut owner = peer("test-client");
    let mut other = peer("other-client");
    let opened = owner
        .open_session(OpenSessionRequest {
            protocol_major: PROTOCOL_MAJOR,
            protocol_minor: PROTOCOL_MINOR,
            required_features: FEATURES.map(i32::from).into(),
        })
        .await
        .unwrap()
        .into_inner();
    let Some(open_session_reply::Outcome::Opened(session)) = opened.outcome else {
        panic!("expected an authenticated session")
    };
    let request = |sequence, action| SessionRequest {
        session_id: session.session_id.clone(),
        sequence,
        action: Some(action),
    };
    let execute = Execute {
        sql: "SELECT 7".into(),
        parameters: vec![],
    };
    let reply = owner
        .apply(request(1, Action::Execute(execute)))
        .await
        .unwrap()
        .into_inner();
    let Some(session_reply::Outcome::Rows(rows)) = reply.outcome else {
        panic!("expected a live result")
    };
    let fetch = FetchRowsRequest {
        result_id: rows.result_id.clone(),
        sequence: 0,
    };
    let release = ResultRequest {
        result_id: rows.result_id.clone(),
    };
    let close = request(2, Action::Close(Empty {}));
    let cancel = CancelSessionRequest {
        session_id: session.session_id.clone(),
        only_if_inflight_sequence: None,
    };
    let renew = RenewRequest {
        session_id: Some(session.session_id),
        result_ids: vec![rows.result_id],
    };
    let denied = other.renew(renew.clone()).await.unwrap().into_inner();
    assert!(!denied.session_alive && denied.live_result_ids.is_empty());
    assert_eq!(
        other.fetch_rows(fetch.clone()).await.unwrap_err().code(),
        Code::NotFound
    );
    assert_eq!(
        other
            .release_result(release.clone())
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    assert_eq!(
        other.apply(close.clone()).await.unwrap_err().code(),
        Code::NotFound
    );
    assert_eq!(
        other.cancel_session(cancel).await.unwrap_err().code(),
        Code::NotFound
    );

    let live = owner.renew(renew.clone()).await.unwrap().into_inner();
    assert!(live.session_alive);
    assert_eq!(live.live_result_ids, renew.result_ids);
    let reply = owner.fetch_rows(fetch).await.unwrap().into_inner();
    let Some(fetch_rows_reply::Outcome::Page(page)) = reply.outcome else {
        panic!("another principal invalidated the result")
    };
    assert_eq!(page.rows[0].values[0].kind, Some(value::Kind::Integer(7)));
    owner.release_result(release).await.unwrap();
    let closed = owner.apply(close).await.unwrap().into_inner();
    assert!(matches!(
        closed.outcome,
        Some(session_reply::Outcome::Closed(_))
    ));
}
