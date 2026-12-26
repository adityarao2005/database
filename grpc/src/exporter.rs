//! Expose one configured engine to independent, ordered database.v1 sessions.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, MutexGuard, Once},
    time::Duration,
};

use database_protocol::{Codec, DEFAULT_LIMITS, HANDLE_BYTES, v1::*};
use engine::engine::Engine;
use subtle::ConstantTimeEq;
use tokio::{
    sync::{Semaphore, SemaphorePermit},
    time::Instant,
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use tonic::{Request, Response, Status, async_trait};

use crate::database_server::{Database, DatabaseServer};

mod responses;
mod results;
mod sessions;

/// Server-wide limits for one database. Each configured token identifies a
/// different principal. With no tokens all callers share a single principal.
pub struct ExporterConfig {
    pub limits: Limits,
    pub max_sessions: usize,
    pub max_results: usize,
    pub max_results_per_session: usize,
    pub max_results_per_principal: usize,
    pub max_handlers: usize,
    pub page_workers: usize,
    pub max_cached_bytes: usize,
    pub operation_timeout: Duration,
    pub tokens: Vec<String>,
}

impl Default for ExporterConfig {
    fn default() -> Self {
        Self {
            limits: DEFAULT_LIMITS,
            max_sessions: 32,
            max_results: 128,
            max_results_per_session: 8,
            max_results_per_principal: 32,
            max_handlers: 64,
            page_workers: 8,
            max_cached_bytes: 64 * 1024 * 1024,
            operation_timeout: Duration::from_secs(30),
            tokens: vec![],
        }
    }
}

impl ExporterConfig {
    pub fn validate(&self) -> Result<(), Status> {
        self.codec().map(|_| ())
    }

    fn codec(&self) -> Result<Codec, Status> {
        let codec = Codec::new(self.limits).map_err(|e| Status::invalid_argument(e.to_string()))?;
        let counts = [
            self.max_sessions,
            self.max_results,
            self.max_results_per_session,
            self.max_results_per_principal,
            self.max_handlers,
            self.page_workers,
            self.max_cached_bytes,
        ];
        if counts
            .into_iter()
            .any(|n| n == 0 || n > Semaphore::MAX_PERMITS)
            || self.operation_timeout.is_zero()
            || Instant::now().checked_add(self.operation_timeout).is_none()
            || self.max_cached_bytes < self.limits.max_encoded_page_bytes as usize
            // Leave room for a full handshake, a sequenced control request,
            // and a terminal failure even at the largest page sequence.
            || self.limits.max_message_bytes < 256
            || self.limits.max_request_bytes < 64
            || self.limits.max_encoded_page_bytes < 64
        {
            return Err(Status::invalid_argument("invalid server limits"));
        }
        for (index, token) in self.tokens.iter().enumerate() {
            if token.is_empty()
                || !token.bytes().all(|b| b.is_ascii_graphic())
                || self.tokens[..index].contains(token)
            {
                return Err(Status::invalid_argument(
                    "invalid or duplicate bearer token",
                ));
            }
        }
        Ok(codec)
    }
}

/// Cloneable service sharing one engine, session table and result registry.
/// Use [`Self::service`] to apply the configured byte limits before decoding.
pub struct GrpcExporter<E> {
    inner: Arc<Inner<E>>,
}

impl<E> Clone for GrpcExporter<E> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

struct Inner<E> {
    engine: Arc<E>,
    shared: Arc<Shared>,
}

impl<E> Drop for Inner<E> {
    fn drop(&mut self) {
        self.shared.stop();
    }
}

struct Shared {
    config: ExporterConfig,
    codec: Codec,
    registry: Mutex<Registry>,
    stop: CancellationToken,
    tasks: TaskTracker,
    reaper: Once,
    handlers: Semaphore,
    page_workers: Arc<Semaphore>,
    cache: Arc<Semaphore>,
    result_slots: Arc<Semaphore>,
    principal_slots: Vec<Arc<Semaphore>>,
}

#[derive(Default)]
struct Registry {
    sessions: HashMap<Vec<u8>, sessions::Entry>,
    results: HashMap<Vec<u8>, results::Entry>,
}

fn id() -> Result<Vec<u8>, Status> {
    let mut bytes = vec![0; HANDLE_BYTES];
    getrandom::fill(&mut bytes).map_err(|_| Status::internal("cannot allocate handle"))?;
    Ok(bytes)
}

fn unavailable() -> Status {
    Status::unavailable("database service stopping")
}

fn exhausted() -> Status {
    Status::resource_exhausted("database capacity exhausted")
}

impl<E: Engine + Send + Sync + 'static> GrpcExporter<E> {
    /// Create a service with the loopback development profile, without authentication.
    pub fn new(engine: E) -> Self {
        Self::with_config(engine, ExporterConfig::default()).expect("valid default profile")
    }

    pub fn with_config(engine: E, config: ExporterConfig) -> Result<Self, Status> {
        let codec = config.codec()?;
        let shared = Shared {
            handlers: Semaphore::new(config.max_handlers),
            page_workers: Arc::new(Semaphore::new(config.page_workers)),
            cache: Arc::new(Semaphore::new(config.max_cached_bytes)),
            result_slots: Arc::new(Semaphore::new(config.max_results)),
            principal_slots: (0..config.tokens.len().max(1))
                .map(|_| Arc::new(Semaphore::new(config.max_results_per_principal)))
                .collect(),
            config,
            codec,
            registry: Mutex::new(Registry::default()),
            stop: CancellationToken::new(),
            tasks: TaskTracker::new(),
            reaper: Once::new(),
        };
        Ok(Self {
            inner: Arc::new(Inner {
                engine: Arc::new(engine),
                shared: Arc::new(shared),
            }),
        })
    }

    /// Build the Tonic service without binding a port. Enforce the request
    /// envelope on the original bytes, before Prost skips unknown fields.
    pub fn service(&self) -> DatabaseServer<Self> {
        let limits = self.inner.shared.config.limits;
        crate::server(self.clone())
            .max_decoding_message_size(
                limits.max_request_bytes.min(limits.max_message_bytes) as usize
            )
            .max_encoding_message_size(limits.max_message_bytes as usize)
    }

    /// Stop admission, cancel pending operations, and wait for workers to
    /// release their resources. Commits already handed to the engine finish.
    pub async fn shutdown(&self) {
        self.inner.shared.stop();
        self.inner.shared.tasks.wait().await;
    }
}

impl Shared {
    fn registry(&self) -> MutexGuard<'_, Registry> {
        self.registry.lock().expect("registry lock poisoned")
    }

    fn stop(&self) {
        // Registration and shutdown share the same lock, so no worker can
        // appear after the tracker reports completion.
        let mut registry = self.registry();
        self.stop.cancel();
        self.tasks.close();
        registry.results.clear();
    }

    fn start_reaper(self: &Arc<Self>) {
        self.reaper.call_once(|| {
            let shared = self.clone();
            self.tasks.spawn(async move {
                let mut ticks = tokio::time::interval(Duration::from_millis(50));
                ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    tokio::select! {
                        _ = shared.stop.cancelled() => return,
                        _ = ticks.tick() => {
                            let now = Instant::now();
                            let mut registry = shared.registry();
                            for session in registry.sessions.values() {
                                session.expire(now);
                            }
                            registry.results.retain(|_, result| result.live(now));
                        }
                    }
                }
            });
        });
    }

    fn principal<M>(&self, request: &Request<M>) -> Result<usize, Status> {
        if self.stop.is_cancelled() {
            return Err(unavailable());
        }
        if self.config.tokens.is_empty() {
            return Ok(0);
        }
        let token = request
            .metadata()
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix("Bearer "))
            .ok_or_else(|| Status::unauthenticated("bearer token required"))?;
        self.config
            .tokens
            .iter()
            .position(|t| bool::from(t.as_bytes().ct_eq(token.as_bytes())))
            .ok_or_else(|| Status::unauthenticated("invalid credentials"))
    }

    fn handler(&self) -> Result<SemaphorePermit<'_>, Status> {
        self.handlers.try_acquire().map_err(|_| exhausted())
    }

    fn validate<M: database_protocol::WireMessage>(&self, message: &M) -> Result<(), Status> {
        self.codec.validate(message).map_err(|error| match error {
            database_protocol::ProtocolError::LimitExceeded { .. } => exhausted(),
            _ => Status::invalid_argument(error.to_string()),
        })
    }
}

#[async_trait]
impl<E: Engine + Send + Sync + 'static> Database for GrpcExporter<E> {
    async fn open_session(
        &self,
        request: Request<OpenSessionRequest>,
    ) -> Result<Response<OpenSessionReply>, Status> {
        let shared = &self.inner.shared;
        let owner = shared.principal(&request)?;
        let _permit = shared.handler()?;
        shared.validate(request.get_ref())?;
        let opened = sessions::open(self.inner.engine.clone(), shared.clone(), owner).await?;
        Ok(Response::new(OpenSessionReply {
            outcome: Some(open_session_reply::Outcome::Opened(opened)),
        }))
    }

    async fn apply(
        &self,
        request: Request<SessionRequest>,
    ) -> Result<Response<SessionReply>, Status> {
        let shared = &self.inner.shared;
        let owner = shared.principal(&request)?;
        // A pending begin may hold the last ordinary permit while it waits
        // for another session's transaction. Let the owner release it.
        use session_request::Action;
        let _permit = match request.get_ref().action {
            Some(Action::Commit(_) | Action::Rollback(_) | Action::Close(_)) => None,
            _ => Some(shared.handler()?),
        };
        sessions::apply(shared, owner, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn fetch_rows(
        &self,
        request: Request<FetchRowsRequest>,
    ) -> Result<Response<FetchRowsReply>, Status> {
        let shared = &self.inner.shared;
        let owner = shared.principal(&request)?;
        let _permit = shared.handler()?;
        shared.validate(request.get_ref())?;
        results::fetch(shared, owner, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn release_result(
        &self,
        request: Request<ResultRequest>,
    ) -> Result<Response<Empty>, Status> {
        let shared = &self.inner.shared;
        let owner = shared.principal(&request)?;
        shared.validate(request.get_ref())?;
        let id = request.into_inner().result_id;
        let mut registry = shared.registry();
        if let Some(result) = registry.results.get(&id) {
            if result.owner != owner {
                return Err(Status::not_found("unknown result"));
            }
            registry.results.remove(&id);
        }
        Ok(Response::new(Empty {}))
    }

    async fn renew(&self, request: Request<RenewRequest>) -> Result<Response<RenewReply>, Status> {
        let shared = &self.inner.shared;
        let owner = shared.principal(&request)?;
        shared.validate(request.get_ref())?;
        let request = request.into_inner();
        let mut registry = shared.registry();
        let now = Instant::now();
        let session_alive = request
            .session_id
            .and_then(|id| registry.sessions.get_mut(&id))
            .is_some_and(|entry| entry.renew(owner, now));
        let live_result_ids = request
            .result_ids
            .into_iter()
            .filter(|id| {
                registry
                    .results
                    .get_mut(id)
                    .is_some_and(|entry| entry.renew(owner, now))
            })
            .collect();
        Ok(Response::new(RenewReply {
            session_alive,
            live_result_ids,
        }))
    }

    async fn cancel_session(
        &self,
        request: Request<CancelSessionRequest>,
    ) -> Result<Response<Empty>, Status> {
        let shared = &self.inner.shared;
        let owner = shared.principal(&request)?;
        shared.validate(request.get_ref())?;
        let request = request.into_inner();
        if let Some(entry) = shared.registry().sessions.get(&request.session_id) {
            entry.cancel(owner, request.only_if_inflight_sequence)?;
        }
        Ok(Response::new(Empty {}))
    }
}
