//! Result handles own their snapshot and page sequence independently of sessions.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use database_protocol::{
    Codec,
    v1::{FailureCode::*, fetch_rows_reply::Outcome, *},
};
use engine::helpers::RowSet;
use futures_util::StreamExt;
use prost::Message;
use tokio::{
    runtime::Handle,
    sync::{Mutex, OwnedSemaphorePermit, Semaphore},
    time::{Instant, timeout},
};
use tokio_util::sync::CancellationToken;
use tonic::Status;

use super::{
    Shared, exhausted, id,
    responses::{self, failure},
    unavailable,
};

/// Claim capacity before executing SQL, including for autocommit. Command
/// results and errors immediately return these permits to their owners.
pub(super) struct Reservation([OwnedSemaphorePermit; 3]);

impl Reservation {
    pub fn new(shared: &Shared, owner: usize, session: &Arc<Semaphore>) -> Result<Self, Failure> {
        let take = |pool: &Arc<Semaphore>| {
            pool.clone()
                .try_acquire_owned()
                .map_err(|_| failure(FailureResourceExhausted, "too many live results"))
        };
        Ok(Self([
            take(&shared.result_slots)?,
            take(&shared.principal_slots[owner])?,
            take(session)?,
        ]))
    }

    pub fn register(
        self,
        shared: &Shared,
        owner: usize,
        rows: RowSet,
        generation: u64,
        aborted: Option<Arc<AtomicBool>>,
        sequence: u64,
    ) -> Result<session_reply::Outcome, Failure> {
        let limits = shared.codec.limits();
        let oversized = || failure(FailureResourceExhausted, "result metadata exceeds limit");
        if rows.columns().len() > limits.max_columns as usize {
            return Err(oversized());
        }
        let mut bytes = 0;
        let mut columns = Vec::with_capacity(rows.columns().len());
        for column in rows.columns() {
            bytes += column.name.len();
            if bytes as u64 > database_protocol::MAX_METADATA_BYTES {
                return Err(oversized());
            }
            columns.push(responses::column(column));
        }
        let key = id().map_err(|_| failure(FailureBackend, "result allocation failed"))?;
        let opened = RowsOpened {
            result_id: key.clone(),
            columns,
            origin_transaction_generation: generation,
        };
        let reply = SessionReply {
            sequence,
            phase: if generation == 0 {
                SessionPhase::Idle
            } else {
                SessionPhase::Active
            }
            .into(),
            transaction_generation: generation,
            outcome: Some(session_reply::Outcome::Rows(opened)),
        };
        shared.codec.validate(&reply).map_err(|_| oversized())?;
        let now = Instant::now();
        let idle = Duration::from_millis(limits.result_idle_ms);
        let mut registry = shared.registry();
        if shared.stop.is_cancelled() || registry.results.contains_key(&key) {
            return Err(failure(FailureBackend, "result allocation failed"));
        }
        registry.results.insert(
            key,
            Entry {
                owner,
                idle,
                expires: now + idle,
                absolute: now + Duration::from_millis(limits.max_result_ms),
                cancel: shared.stop.child_token(),
                cursor: Arc::new(Mutex::new(Cursor {
                    rows,
                    pending: None,
                    cached: None,
                    aborted,
                    _permits: self.0,
                })),
            },
        );
        Ok(reply.outcome.expect("constructed rows outcome"))
    }
}

pub(super) struct Entry {
    pub owner: usize,
    idle: Duration,
    expires: Instant,
    absolute: Instant,
    cancel: CancellationToken,
    cursor: Arc<Mutex<Cursor>>,
}

impl Entry {
    pub fn live(&self, now: Instant) -> bool {
        now < self.expires && now < self.absolute
    }

    pub fn renew(&mut self, owner: usize, now: Instant) -> bool {
        if self.owner != owner || !self.live(now) {
            return false;
        }
        self.expires = now + self.idle;
        true
    }
}

impl Drop for Entry {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

struct Cached {
    sequence: u64,
    terminal: bool,
    bytes: Vec<u8>,
    permit: OwnedSemaphorePermit,
}

struct Cursor {
    rows: RowSet,
    pending: Option<Row>,
    cached: Option<Cached>,
    aborted: Option<Arc<AtomicBool>>,
    _permits: [OwnedSemaphorePermit; 3],
}

pub(super) async fn fetch(
    shared: &Arc<Shared>,
    owner: usize,
    request: FetchRowsRequest,
) -> Result<FetchRowsReply, Status> {
    let (cursor, cancel, ticket) = {
        let mut registry = shared.registry();
        let entry = registry
            .results
            .get_mut(&request.result_id)
            .filter(|entry| entry.owner == owner)
            .ok_or_else(|| Status::not_found("unknown result"))?;
        if !entry.renew(owner, Instant::now()) {
            return Err(Status::not_found("expired result"));
        }
        (
            entry.cursor.clone(),
            entry.cancel.clone(),
            shared.tasks.token(),
        )
    };
    let mut cursor = tokio::select! {
        _ = cancel.cancelled() => return Err(unavailable()),
        cursor = cursor.lock_owned() => cursor,
    };
    let sequence = request.sequence;
    if let Some(cache) = &cursor.cached
        && cache.sequence == sequence
    {
        return shared
            .codec
            .decode(&cache.bytes)
            .map_err(|_| Status::internal("invalid cached page"));
    }
    if !cursor.cached.as_ref().map_or(sequence == 0, |c| {
        !c.terminal && c.sequence.checked_add(1) == Some(sequence)
    }) {
        return Ok(FetchRowsReply {
            sequence,
            outcome: Some(Outcome::Failure(failure(
                FailureResultSequence,
                "invalid page sequence",
            ))),
        });
    }
    let slot = shared
        .page_workers
        .clone()
        .try_acquire_owned()
        .map_err(|_| exhausted())?;
    // Reserve before advancing the source. If admission fails, the previous
    // page remains replayable. Reuse its permit when acknowledging it.
    let capacity = shared.config.limits.max_encoded_page_bytes as usize;
    let used = cursor.cached.as_ref().map_or(0, |c| c.bytes.len());
    let mut permit = shared
        .cache
        .clone()
        .try_acquire_many_owned((capacity - used) as u32)
        .map_err(|_| exhausted())?;
    if let Some(previous) = cursor.cached.take() {
        permit.merge(previous.permit);
    }
    let runtime = Handle::current();
    let codec = shared.codec.clone();
    let deadline = shared.config.operation_timeout;
    // Dropping the RPC detaches the job. Its cursor lock protects both the
    // consumed rows and the cached reply until a retry can observe them.
    tokio::task::spawn_blocking(move || {
        let _ticket = ticket;
        let _slot = slot;
        runtime.block_on(async move {
            let page = tokio::select! {
                _ = cancel.cancelled() => return Err(unavailable()),
                page = timeout(deadline, cursor.page(sequence, &codec)) =>
                    page.unwrap_or_else(|_| Err(failure(FailureBackend, "page deadline expired"))),
            };
            let (outcome, terminal) = match page {
                Ok(page) => {
                    let eof = page.eof;
                    (Outcome::Page(page), eof)
                }
                Err(error) => {
                    if let Some(flag) = &cursor.aborted {
                        flag.store(true, Ordering::Release);
                    }
                    cursor.rows.close();
                    cursor.pending = None;
                    (Outcome::Failure(error), true)
                }
            };
            let reply = FetchRowsReply {
                sequence,
                outcome: Some(outcome),
            };
            let bytes = codec.encode(&reply).map_err(|_| exhausted())?;
            drop(permit.split(capacity - bytes.len()));
            cursor.cached = Some(Cached {
                sequence,
                terminal,
                bytes,
                permit,
            });
            Ok(reply)
        })
    })
    .await
    .map_err(|_| Status::internal("result worker stopped"))?
}

impl Cursor {
    async fn page(&mut self, sequence: u64, codec: &Codec) -> Result<RowPage, Failure> {
        let limits = codec.limits();
        let mut page = RowPage::default();
        let mut size = 0;
        let header = if sequence == 0 {
            0
        } else {
            1 + prost::encoding::encoded_len_varint(sequence)
        };
        let envelope = |n| (header + 1 + prost::length_delimiter_len(n) + n) as u64;
        let cap = limits.max_encoded_page_bytes.min(limits.max_message_bytes);
        let oversized = || failure(FailureResourceExhausted, "row exceeds result limits");
        while page.rows.len() < limits.max_page_rows as usize {
            let row = if let Some(row) = self.pending.take() {
                row
            } else {
                match self.rows.next().await {
                    None => {
                        // The EOF field itself costs two bytes. If necessary,
                        // return the marker on a final empty page.
                        page.eof = envelope(size + 2) <= cap;
                        if !page.eof && page.rows.is_empty() {
                            return Err(oversized());
                        }
                        break;
                    }
                    Some(Err(_)) => return Err(failure(FailureBackend, "result source failed")),
                    Some(Ok(row)) => responses::row(row)?,
                }
            };
            codec.validate(&row).map_err(|_| oversized())?;
            let bytes = row.encoded_len();
            let next = size + 1 + prost::length_delimiter_len(bytes) + bytes;
            if !page.rows.is_empty() && envelope(next) > cap.min(limits.target_page_bytes) {
                self.pending = Some(row);
                break;
            }
            if envelope(next) > cap {
                return Err(oversized());
            }
            size = next;
            page.rows.push(row);
            if envelope(size) >= limits.target_page_bytes {
                break;
            }
        }
        Ok(page)
    }
}
