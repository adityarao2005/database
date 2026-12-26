//! Drive the exporter directly so tests can replay old sequence numbers,
//! abandon an admitted request and deliberately ignore a failed row stream.

use std::time::Duration;

use database_grpc::{ExporterConfig, GrpcExporter, database_server::Database};
use database_protocol::{
    DEFAULT_LIMITS, PROTOCOL_MAJOR,
    v1::{
        FailureCode::*, fetch_rows_reply::Outcome as Fetch, session_reply::Outcome,
        session_request::Action, *,
    },
};
use in_memory_storage::serial::SerialStorageManager;
use local_engine::LocalEngine;
use tokio::time::{advance, pause, resume, timeout};
use tonic::{Code, Request, Status};

type Service = GrpcExporter<LocalEngine<SerialStorageManager>>;

fn service(config: ExporterConfig) -> Service {
    GrpcExporter::with_config(LocalEngine::new(SerialStorageManager::new()), config).unwrap()
}

async fn open(db: &Service) -> Result<Vec<u8>, Status> {
    let reply = db
        .open_session(Request::new(OpenSessionRequest {
            protocol_major: PROTOCOL_MAJOR,
            ..Default::default()
        }))
        .await?
        .into_inner();
    let Some(open_session_reply::Outcome::Opened(opened)) = reply.outcome else {
        panic!("unexpected handshake failure")
    };
    Ok(opened.session_id)
}

fn request(id: &[u8], sequence: u64, action: Action) -> Request<SessionRequest> {
    Request::new(SessionRequest {
        session_id: id.to_vec(),
        sequence,
        action: Some(action),
    })
}

async fn apply(db: &Service, id: &[u8], sequence: u64, action: Action) -> Outcome {
    let reply = db
        .apply(request(id, sequence, action))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(reply.sequence, sequence);
    reply.outcome.unwrap()
}

fn sql(query: &str) -> Action {
    Action::Execute(Execute {
        sql: query.into(),
        parameters: vec![],
    })
}

async fn query(db: &Service, id: &[u8], sequence: u64, query: &str) -> Vec<u8> {
    let result = apply(db, id, sequence, sql(query)).await;
    let Outcome::Rows(opened) = result else {
        panic!("{result:?}")
    };
    opened.result_id
}

async fn fetch(db: &Service, id: &[u8], sequence: u64) -> Result<Fetch, Status> {
    let reply = db
        .fetch_rows(Request::new(FetchRowsRequest {
            result_id: id.to_vec(),
            sequence,
        }))
        .await?
        .into_inner();
    assert_eq!(reply.sequence, sequence);
    Ok(reply.outcome.unwrap())
}

async fn release(db: &Service, result_id: Vec<u8>) {
    db.release_result(Request::new(ResultRequest { result_id }))
        .await
        .unwrap();
}

fn integer(page: &Fetch) -> i64 {
    let Fetch::Page(page) = page else {
        panic!("{page:?}")
    };
    assert_eq!(page.rows.len(), 1);
    let Some(value::Kind::Integer(n)) = page.rows[0].values[0].kind else {
        panic!()
    };
    n
}

#[tokio::test]
async fn cancelled_fetch_replays_only_the_unacknowledged_page_even_after_close() {
    let db = service(ExporterConfig {
        limits: Limits {
            max_page_rows: 1,
            ..DEFAULT_LIMITS
        },
        ..Default::default()
    });
    let id = open(&db).await.unwrap();
    apply(&db, &id, 1, sql("CREATE TABLE items (n INT)")).await;
    apply(&db, &id, 2, sql("INSERT INTO items VALUES (1), (2)")).await;
    let result = query(&db, &id, 3, "SELECT n FROM items ORDER BY n").await;
    apply(&db, &id, 4, Action::Close(Empty {})).await;
    {
        let mut first = std::pin::pin!(fetch(&db, &result, 0));
        // Discard the RPC after dispatch, whether the worker won the race or not.
        let _ = futures_util::poll!(&mut first);
    }
    let first = fetch(&db, &result, 0).await.unwrap();
    assert_eq!(integer(&first), 1);
    assert_eq!(fetch(&db, &result, 0).await.unwrap(), first);
    assert!(
        matches!(fetch(&db, &result, 2).await.unwrap(), Fetch::Failure(f) if f.code() == FailureResultSequence)
    );
    let (a, b) = tokio::join!(fetch(&db, &result, 1), fetch(&db, &result, 1));
    let second = a.unwrap();
    assert_eq!(integer(&second), 2);
    assert_eq!(b.unwrap(), second);
    assert!(
        matches!(fetch(&db, &result, 0).await.unwrap(), Fetch::Failure(f) if f.code() == FailureResultSequence)
    );
    let eof = fetch(&db, &result, 2).await.unwrap();
    assert_eq!(
        eof,
        Fetch::Page(RowPage {
            rows: vec![],
            eof: true
        })
    );
    assert_eq!(fetch(&db, &result, 2).await.unwrap(), eof);
    assert!(matches!(
        fetch(&db, &result, 3).await.unwrap(),
        Fetch::Failure(_)
    ));
    release(&db, result.clone()).await;
    release(&db, result.clone()).await;
    assert_eq!(
        fetch(&db, &result, 2).await.unwrap_err().code(),
        Code::NotFound
    );
    db.shutdown().await;
}

#[tokio::test]
async fn exhausted_slots_reject_before_sql_and_cache_pressure_never_skips_rows() {
    let db = service(ExporterConfig {
        max_cached_bytes: DEFAULT_LIMITS.max_encoded_page_bytes as usize,
        max_results_per_session: 2,
        ..Default::default()
    });
    let id = open(&db).await.unwrap();
    let one = query(&db, &id, 1, "SELECT 1").await;
    let two = query(&db, &id, 2, "SELECT 2").await;
    let create = sql("CREATE TABLE capacity (id INT)");
    assert!(
        matches!(apply(&db, &id, 3, create.clone()).await, Outcome::Failure(f) if f.code() == FailureResourceExhausted)
    );
    assert_eq!(integer(&fetch(&db, &one, 0).await.unwrap()), 1);
    assert_eq!(
        fetch(&db, &two, 0).await.unwrap_err().code(),
        Code::ResourceExhausted
    );
    release(&db, one).await;
    assert_eq!(integer(&fetch(&db, &two, 0).await.unwrap()), 2);
    assert!(matches!(
        apply(&db, &id, 4, create).await,
        Outcome::Command(_)
    ));
    db.shutdown().await;
}

#[tokio::test]
async fn page_failures_abort_only_their_origin_generation() {
    let db = service(ExporterConfig {
        limits: Limits {
            max_encoded_row_bytes: 12,
            ..DEFAULT_LIMITS
        },
        ..Default::default()
    });
    let id = open(&db).await.unwrap();
    let wide = "SELECT 'this row is too wide' AS value";
    apply(&db, &id, 1, Action::Begin(Empty {})).await;
    let old = query(&db, &id, 2, wide).await;
    assert!(matches!(
        apply(&db, &id, 3, Action::Commit(Empty {})).await,
        Outcome::Committed(_)
    ));
    apply(&db, &id, 4, Action::Begin(Empty {})).await;
    let error = fetch(&db, &old, 0).await.unwrap();
    assert_eq!(fetch(&db, &old, 0).await.unwrap(), error);
    assert!(matches!(error, Fetch::Failure(f) if f.code() == FailureResourceExhausted));
    assert!(matches!(
        apply(&db, &id, 5, Action::Commit(Empty {})).await,
        Outcome::Committed(_)
    ));

    apply(&db, &id, 6, Action::Begin(Empty {})).await;
    let create = sql("CREATE TABLE discarded (id INT)");
    assert!(matches!(
        apply(&db, &id, 7, create.clone()).await,
        Outcome::Command(_)
    ));
    let current = query(&db, &id, 8, wide).await;
    assert!(matches!(
        fetch(&db, &current, 0).await.unwrap(),
        Fetch::Failure(_)
    ));
    assert!(
        matches!(apply(&db, &id, 9, Action::Commit(Empty {})).await, Outcome::Failure(f) if f.code() == FailureInvalidTransactionState)
    );
    assert!(matches!(
        apply(&db, &id, 10, create).await,
        Outcome::Command(_)
    ));
    db.shutdown().await;
}

#[tokio::test]
async fn duplicate_command_closes_session_without_replaying_the_mutation() {
    let db = service(Default::default());
    let id = open(&db).await.unwrap();
    apply(&db, &id, 1, sql("CREATE TABLE numbers (n INT)")).await;
    let insert = sql("INSERT INTO numbers VALUES (7)");
    assert!(matches!(
        apply(&db, &id, 2, insert.clone()).await,
        Outcome::Command(_)
    ));
    assert_eq!(
        db.apply(request(&id, 2, insert.clone()))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    assert_eq!(
        db.apply(request(&id, 3, insert)).await.unwrap_err().code(),
        Code::NotFound
    );
    let other = open(&db).await.unwrap();
    let rows = query(&db, &other, 1, "SELECT n FROM numbers").await;
    let page = fetch(&db, &rows, 0).await.unwrap();
    assert_eq!(integer(&page), 7);
    assert!(matches!(page, Fetch::Page(p) if p.eof));
    db.shutdown().await;
}

#[tokio::test]
async fn waiting_begin_cannot_starve_its_owners_commit() {
    let db = service(ExporterConfig {
        max_handlers: 1,
        ..Default::default()
    });
    let owner = open(&db).await.unwrap();
    let waiter = open(&db).await.unwrap();
    apply(&db, &owner, 1, Action::Begin(Empty {})).await;
    let mut waiting = db.apply(request(&waiter, 1, Action::Begin(Empty {})));
    assert!(futures_util::poll!(&mut waiting).is_pending());
    assert!(matches!(
        apply(&db, &owner, 2, Action::Commit(Empty {})).await,
        Outcome::Committed(_)
    ));
    let reply = timeout(Duration::from_secs(2), waiting)
        .await
        .unwrap()
        .unwrap()
        .into_inner();
    assert!(matches!(reply.outcome, Some(Outcome::Begun(_))));
    db.shutdown().await;
}

#[tokio::test]
async fn configured_limits_cover_diagnostics_and_original_wire_bytes() {
    use tonic::codegen::{Service as _, http};
    let mut config = ExporterConfig::default();
    config.limits.max_encoded_page_bytes = 8;
    assert!(config.validate().is_err());
    config.limits.max_encoded_page_bytes = 64;
    config.limits.max_request_bytes = 64;
    let db = service(config);
    // A valid OpenSession offer followed by a 64-byte unknown field. Prost
    // would discard the field and leave a two-byte request.
    let mut bytes = vec![0, 0, 0, 0, 68, 8, 1, 0x7a, 64];
    bytes.extend([0; 64]);
    let wire = http::Request::post("/database.v1.Database/OpenSession")
        .header("content-type", "application/grpc")
        .body(http_body_util::Full::new(bytes::Bytes::from(bytes)))
        .unwrap();
    let response = db.service().call(wire).await.unwrap();
    assert_eq!(
        Status::from_header_map(response.headers()).unwrap().code(),
        Code::OutOfRange
    );
    let id = open(&db).await.unwrap();
    let result = query(&db, &id, 1, "SELECT 'x' AS x").await;
    assert!(matches!(fetch(&db, &result, 0).await.unwrap(), Fetch::Page(p) if p.eof));
    db.shutdown().await;
}

#[tokio::test]
async fn cancellation_can_reach_a_waiting_begin_with_all_handlers_busy() {
    let db = service(ExporterConfig {
        max_sessions: 2,
        max_handlers: 1,
        ..Default::default()
    });
    let owner = open(&db).await.unwrap();
    let waiter = open(&db).await.unwrap();
    assert_eq!(open(&db).await.unwrap_err().code(), Code::ResourceExhausted);
    apply(&db, &owner, 1, Action::Begin(Empty {})).await;
    let mut waiting = db.apply(request(&waiter, 1, Action::Begin(Empty {})));
    assert!(futures_util::poll!(&mut waiting).is_pending());
    let cancel = |sequence| {
        db.cancel_session(Request::new(CancelSessionRequest {
            session_id: waiter.clone(),
            only_if_inflight_sequence: Some(sequence),
        }))
    };
    cancel(2).await.unwrap();
    assert!(futures_util::poll!(&mut waiting).is_pending());
    cancel(1).await.unwrap();
    let status = timeout(Duration::from_secs(2), waiting)
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(status.code(), Code::Cancelled);
    assert!(matches!(
        apply(&db, &owner, 2, Action::Commit(Empty {})).await,
        Outcome::Committed(_)
    ));
    db.shutdown().await;
    assert_eq!(open(&db).await.unwrap_err().code(), Code::Unavailable);
}

#[tokio::test]
async fn timed_out_begin_cannot_acquire_the_database_after_its_caller_leaves() {
    let db = service(ExporterConfig {
        operation_timeout: Duration::from_secs(5),
        ..Default::default()
    });
    let owner = open(&db).await.unwrap();
    let waiter = open(&db).await.unwrap();
    apply(&db, &owner, 1, Action::Begin(Empty {})).await;
    pause();
    let mut waiting = db.apply(request(&waiter, 1, Action::Begin(Empty {})));
    assert!(futures_util::poll!(&mut waiting).is_pending());
    advance(Duration::from_secs(6)).await;
    assert_eq!(waiting.await.unwrap_err().code(), Code::DeadlineExceeded);
    resume();
    assert_eq!(
        db.apply(request(&waiter, 2, Action::Commit(Empty {})))
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    apply(&db, &owner, 2, Action::Rollback(Empty {})).await;
    let rows = query(&db, &owner, 3, "SELECT 42").await;
    assert_eq!(integer(&fetch(&db, &rows, 0).await.unwrap()), 42);
    db.shutdown().await;
}

#[tokio::test]
async fn renewals_cannot_extend_absolute_deadlines_or_revive_expired_handles() {
    let db = service(ExporterConfig {
        limits: Limits {
            max_transaction_ms: 10_000,
            max_result_ms: 20_000,
            ..DEFAULT_LIMITS
        },
        ..Default::default()
    });
    let id = open(&db).await.unwrap();
    apply(&db, &id, 1, Action::Begin(Empty {})).await;
    let rows = query(&db, &id, 2, "SELECT 1").await;
    let renew = || {
        db.renew(Request::new(RenewRequest {
            session_id: Some(id.clone()),
            result_ids: vec![rows.clone()],
        }))
    };
    pause();
    advance(Duration::from_secs(6)).await;
    assert!(renew().await.unwrap().into_inner().session_alive);
    advance(Duration::from_secs(6)).await;
    let live = renew().await.unwrap().into_inner();
    assert!(!live.session_alive);
    assert_eq!(live.live_result_ids, std::slice::from_ref(&rows));
    advance(Duration::from_secs(10)).await;
    assert!(
        renew()
            .await
            .unwrap()
            .into_inner()
            .live_result_ids
            .is_empty()
    );
    resume();
    assert_eq!(
        fetch(&db, &rows, 0).await.unwrap_err().code(),
        Code::NotFound
    );
    let other = open(&db).await.unwrap();
    assert!(matches!(
        apply(&db, &other, 1, Action::Begin(Empty {})).await,
        Outcome::Begun(_)
    ));
    db.shutdown().await;
}
