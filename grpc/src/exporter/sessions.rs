//! A worker owns the connection and keeps the borrowed guard on its stack.
//! Cancellation and lease checks never have to wait for the command queue.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use database_protocol::{
    FEATURES, PROTOCOL_MAJOR, PROTOCOL_MINOR,
    v1::{
        FailureCode::*, SessionPhase::*, command::Kind, session_reply::Outcome,
        session_request::Action, *,
    },
};
use engine::{
    connection::{ConnectionHandle, Executable, Transaction},
    engine::Engine,
    helpers::ResultSet,
};
use tokio::{
    runtime::Handle,
    sync::{Semaphore, mpsc, oneshot},
    time::{Instant, timeout},
};
use tokio_util::sync::CancellationToken;
use tonic::Status;

use super::{
    Shared, exhausted, id,
    responses::{self, failure},
    results::Reservation,
    unavailable,
};

pub(super) struct Entry {
    owner: usize,
    sender: mpsc::Sender<Work>,
    cancel: CancellationToken,
    idle: Duration,
    expires: Instant,
    transaction_deadline: Option<Instant>,
    next: u64,
    inflight: Option<u64>,
}

impl Entry {
    pub fn expire(&self, now: Instant) {
        if (self.inflight.is_none() && now >= self.expires)
            || self
                .transaction_deadline
                .is_some_and(|deadline| now >= deadline)
        {
            self.cancel.cancel();
        }
    }

    pub fn renew(&mut self, owner: usize, now: Instant) -> bool {
        self.expire(now);
        if self.owner != owner || self.cancel.is_cancelled() {
            return false;
        }
        self.expires = now + self.idle;
        true
    }

    pub fn cancel(&self, owner: usize, sequence: Option<u64>) -> Result<(), Status> {
        if self.owner != owner {
            return Err(unknown());
        }
        if sequence.is_none() || sequence == self.inflight {
            self.cancel.cancel();
        }
        Ok(())
    }
}

fn unknown() -> Status {
    Status::not_found("unknown session")
}

struct Work {
    sequence: u64,
    action: Action,
    reply: oneshot::Sender<SessionReply>,
}

struct Worker {
    shared: Arc<Shared>,
    key: Vec<u8>,
    owner: usize,
    cancel: CancellationToken,
    commands: mpsc::Receiver<Work>,
    result_slots: Arc<Semaphore>,
    generation: u64,
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.shared.registry().sessions.remove(&self.key);
    }
}

pub(super) async fn open<E: Engine + Send + Sync + 'static>(
    engine: Arc<E>,
    shared: Arc<Shared>,
    owner: usize,
) -> Result<SessionOpened, Status> {
    let key = id()?;
    let (sender, commands) = mpsc::channel(1);
    let cancel = shared.stop.child_token();
    let limits = shared.config.limits;
    let idle = Duration::from_millis(limits.session_idle_ms);
    let ticket = {
        let mut registry = shared.registry();
        if shared.stop.is_cancelled() {
            return Err(unavailable());
        }
        if registry.sessions.len() >= shared.config.max_sessions
            || registry.sessions.contains_key(&key)
        {
            return Err(exhausted());
        }
        shared.start_reaper();
        registry.sessions.insert(
            key.clone(),
            Entry {
                owner,
                sender,
                cancel: cancel.clone(),
                idle,
                expires: Instant::now() + idle,
                transaction_deadline: None,
                next: 1,
                inflight: None,
            },
        );
        shared.tasks.token()
    };
    let mut worker = Worker {
        shared: shared.clone(),
        key: key.clone(),
        owner,
        cancel: cancel.clone(),
        commands,
        result_slots: Arc::new(Semaphore::new(shared.config.max_results_per_session)),
        generation: 0,
    };
    let guard = cancel.drop_guard();
    let (ready, receive) = oneshot::channel();
    let runtime = Handle::current();
    std::thread::Builder::new()
        .name("database-session".into())
        .spawn(move || {
            let _ticket = ticket;
            runtime.block_on(worker.run(engine.as_ref(), ready));
            drop(worker);
            drop(engine);
        })
        .map_err(|_| exhausted())?;
    timeout(shared.config.operation_timeout, receive)
        .await
        .map_err(|_| Status::deadline_exceeded("session startup timed out"))?
        .map_err(|_| Status::unavailable("session startup failed"))?;
    guard.disarm();
    Ok(SessionOpened {
        session_id: key,
        protocol_major: PROTOCOL_MAJOR,
        protocol_minor: PROTOCOL_MINOR,
        features: FEATURES.map(i32::from).into(),
        limits: Some(limits),
    })
}

pub(super) async fn apply(
    shared: &Shared,
    owner: usize,
    request: SessionRequest,
) -> Result<SessionReply, Status> {
    let (reply, receive) = oneshot::channel();
    // Validate potentially large parameters outside the registry lock.
    let validation = shared.validate(&request);
    let guard = {
        let mut registry = shared.registry();
        let entry = registry
            .sessions
            .get_mut(&request.session_id)
            .ok_or_else(unknown)?;
        if !entry.renew(owner, Instant::now()) {
            return Err(unknown());
        }
        // Any failure after authenticating the handle invalidates this session.
        // In particular, never reconstruct a reply by replaying a command.
        let guard = entry.cancel.clone().drop_guard();
        validation?;
        let sequence = request.sequence;
        if entry.inflight.is_some() || sequence != entry.next {
            return Err(Status::failed_precondition("invalid session sequence"));
        }
        entry.next = sequence.checked_add(1).ok_or_else(exhausted)?;
        entry.inflight = Some(sequence);
        entry
            .sender
            .try_send(Work {
                sequence,
                action: request.action.expect("validated action"),
                reply,
            })
            .map_err(|_| unknown())?;
        guard
    };
    let reply = timeout(shared.config.operation_timeout, receive)
        .await
        .map_err(|_| Status::deadline_exceeded("operation timed out"))?
        .map_err(|_| Status::cancelled("session stopped"))?;
    shared.validate(&reply)?;
    guard.disarm();
    Ok(reply)
}

fn invalid_state() -> Failure {
    failure(FailureInvalidTransactionState, "invalid transaction state")
}

impl Worker {
    async fn next(&mut self) -> Option<Work> {
        tokio::select! {
            biased;
            _ = self.cancel.cancelled() => None,
            work = self.commands.recv() => work,
        }
    }

    fn reply(&self, work: Work, mut phase: SessionPhase, mut outcome: Outcome) {
        if let Outcome::Failure(error) = &mut outcome {
            if matches!(error.code(), FailureUnusableSession | FailureCompletionLost) {
                phase = Unusable;
            }
            // Keep room for the reply envelope with a custom message cap.
            let cap = self.shared.config.limits.max_message_bytes as usize - 64;
            error
                .message
                .truncate(error.message.floor_char_boundary(cap));
        }
        let now = Instant::now();
        let mut registry = self.shared.registry();
        let entry = registry
            .sessions
            .get_mut(&self.key)
            .expect("registered worker");
        entry.inflight = None;
        entry.expires = now + entry.idle;
        let transaction_generation = if matches!(phase, Active | Aborted) {
            let limit = self.shared.config.limits.max_transaction_ms;
            entry
                .transaction_deadline
                .get_or_insert(now + Duration::from_millis(limit));
            self.generation
        } else {
            entry.transaction_deadline = None;
            0
        };
        if matches!(phase, Closed | Unusable) {
            self.cancel.cancel();
        }
        let reply = SessionReply {
            sequence: work.sequence,
            phase: phase.into(),
            transaction_generation,
            outcome: Some(outcome),
        };
        // No caller could have learned this handle if the RPC disappeared
        // before handoff. Release its spool and permits immediately.
        if let Err(SessionReply {
            outcome: Some(Outcome::Rows(rows)),
            ..
        }) = work.reply.send(reply)
        {
            registry.results.remove(&rows.result_id);
        }
    }

    async fn run<E: Engine>(&mut self, engine: &E, ready: oneshot::Sender<()>) {
        let Ok(mut connection) = (tokio::select! {
            _ = self.cancel.cancelled() => return,
            result = engine.connect() => result,
        }) else {
            return;
        };
        if ready.send(()).is_err() {
            return;
        }
        while let Some(mut work) = self.next().await {
            let outcome = match &mut work.action {
                Action::Execute(sql) => {
                    self.execute(&mut connection, std::mem::take(sql), work.sequence, None)
                        .await
                }
                Action::Begin(_) => {
                    let begin = tokio::select! {
                        biased;
                        _ = self.cancel.cancelled() => return,
                        result = connection.begin_transaction() => result,
                    };
                    match begin {
                        Ok(tx) => {
                            self.generation += 1;
                            self.reply(work, Active, Outcome::Begun(Empty {}));
                            if !self.active(tx).await {
                                return;
                            }
                            continue;
                        }
                        Err(error) => Err(responses::transaction(error)),
                    }
                }
                Action::Commit(_) | Action::Rollback(_) => Err(invalid_state()),
                Action::Close(_) => {
                    self.reply(work, Closed, Outcome::Closed(Empty {}));
                    return;
                }
            };
            self.reply(work, Idle, outcome.unwrap_or_else(Outcome::Failure));
        }
    }

    async fn active<H: ConnectionHandle>(&mut self, mut tx: Transaction<'_, H>) -> bool {
        // Each transaction gets a fresh flag. Reading an older snapshot must
        // never abort a later transaction on the same connection.
        let aborted = Arc::new(AtomicBool::new(false));
        while let Some(mut work) = self.next().await {
            let outcome = match &mut work.action {
                Action::Execute(sql) if !aborted.load(Ordering::Acquire) => {
                    self.execute(
                        &mut tx,
                        std::mem::take(sql),
                        work.sequence,
                        Some(aborted.clone()),
                    )
                    .await
                }
                Action::Begin(_) | Action::Execute(_) => Err(invalid_state()),
                Action::Commit(_) | Action::Rollback(_) => {
                    let commit = matches!(work.action, Action::Commit(_));
                    // This load is the observation cutoff. Once transferred
                    // the engine owns completion, even if the RPC disappears.
                    let reject = commit && aborted.load(Ordering::Acquire);
                    let result = if commit && !reject {
                        tx.commit().await.map(|_| Outcome::Committed(Empty {}))
                    } else {
                        tx.rollback().await.map(|_| {
                            if reject {
                                Outcome::Failure(invalid_state())
                            } else {
                                Outcome::RolledBack(Empty {})
                            }
                        })
                    };
                    match result {
                        Ok(outcome) => self.reply(work, Idle, outcome),
                        Err(error) => {
                            self.reply(
                                work,
                                Unusable,
                                Outcome::Failure(responses::transaction(error)),
                            );
                            return false;
                        }
                    }
                    return true;
                }
                Action::Close(_) => {
                    match tx.rollback().await {
                        Ok(()) => self.reply(work, Closed, Outcome::Closed(Empty {})),
                        Err(error) => self.reply(
                            work,
                            Unusable,
                            Outcome::Failure(responses::transaction(error)),
                        ),
                    }
                    return false;
                }
            };
            let phase = if outcome.is_err() {
                aborted.store(true, Ordering::Release);
                Aborted
            } else {
                Active
            };
            self.reply(work, phase, outcome.unwrap_or_else(Outcome::Failure));
        }
        false
    }

    async fn execute(
        &self,
        executor: &mut impl Executable,
        sql: Execute,
        sequence: u64,
        aborted: Option<Arc<AtomicBool>>,
    ) -> Result<Outcome, Failure> {
        let reservation = Reservation::new(&self.shared, self.owner, &self.result_slots)?;
        let parameters = responses::parameters(sql.parameters)?;
        let result = tokio::select! {
            biased;
            _ = self.cancel.cancelled() => return Err(failure(FailureUnusableSession, "session cancelled")),
            result = executor.execute(&sql.sql, &parameters) => result.map_err(responses::execution)?,
        };
        let kind = match result {
            ResultSet::DDLSuccess => Kind::Ddl(Empty {}),
            ResultSet::DMLSuccess { affected_rows } => Kind::Dml(Dml { affected_rows }),
            ResultSet::Rows(rows) => {
                let generation = if aborted.is_some() {
                    self.generation
                } else {
                    0
                };
                return reservation.register(
                    &self.shared,
                    self.owner,
                    rows,
                    generation,
                    aborted,
                    sequence,
                );
            }
        };
        Ok(Outcome::Command(Command { kind: Some(kind) }))
    }
}
