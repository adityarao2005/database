//! One worker per logical session, independent of the caller observing its reply.

use std::time::Duration;

use database_protocol::{
    Codec, FEATURES, PROTOCOL_MAJOR, PROTOCOL_MINOR,
    v1::{self, FailureCode::*, session_request::Action},
};
use engine::helpers::{
    ResultSet, Value,
    errors::{ConnectionError, ExecutionError, TransactionError},
};
use remote_engine::{Connector, RemoteSession};
use tokio::{
    runtime::Handle,
    sync::{mpsc, oneshot},
    time::timeout,
};
use tonic::{
    Code, Response, Status, async_trait,
    body::Body,
    client::GrpcService,
    codegen::{Service, http},
    transport::Channel,
};

use crate::{client, values};

mod rows;
mod worker;

// Both a Tonic channel and the generated service (for in-process calls)
// implement these bounds. A clone shares transport, never session state.
trait Transport:
    GrpcService<Body, ResponseBody = Body, Future: Send, Error: Send> + Clone + Send + Sync + 'static
{
}
impl<T> Transport for T where
    T: GrpcService<Body, ResponseBody = Body, Future: Send, Error: Send>
        + Clone
        + Send
        + Sync
        + 'static
{
}

/// Opens database.v1 sessions over a caller-configured Tonic channel or service.
/// Drive the client on a Tokio runtime with time enabled.
///
/// ```no_run
/// use database_grpc::GrpcConnector;
/// use engine::{Client, connection::Executable, helpers::Value};
/// use remote_engine::RemoteEngine;
/// use tonic::transport::Endpoint;
///
/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
/// let channel = Endpoint::from_static("http://127.0.0.1:50051").connect().await?;
/// let client = Client::new(RemoteEngine::new(GrpcConnector::new(channel)));
/// let mut connection = client.connect().await?;
/// let mut tx = connection.begin_transaction().await?;
/// tx.execute("DELETE FROM users WHERE id = ?", &[Value::Int(42)]).await?;
/// tx.rollback().await?;
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct GrpcConnector<T = Channel> {
    transport: T,
    authorization: Option<http::HeaderValue>,
}

impl<T> GrpcConnector<T> {
    pub fn new(transport: T) -> Self {
        Self {
            transport,
            authorization: None,
        }
    }

    /// Attach a bearer credential to every RPC, including renewals and cleanup.
    pub fn with_bearer_token(transport: T, token: &str) -> Result<Self, ConnectionError> {
        let invalid = || ConnectionError::InvalidConfiguration("invalid bearer token".into());
        if token.is_empty() || !token.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(invalid());
        }
        let mut value =
            http::HeaderValue::from_str(&format!("Bearer {token}")).map_err(|_| invalid())?;
        value.set_sensitive(true);
        Ok(Self {
            transport,
            authorization: Some(value),
        })
    }
}

impl<T: Transport> Service<http::Request<Body>> for GrpcConnector<T> {
    type Response = http::Response<Body>;
    type Error = T::Error;
    type Future = T::Future;

    fn poll_ready(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        self.transport.poll_ready(cx)
    }

    fn call(&mut self, mut req: http::Request<Body>) -> Self::Future {
        if let Some(value) = &self.authorization {
            req.headers_mut()
                .insert(http::header::AUTHORIZATION, value.clone());
        }
        self.transport.call(req)
    }
}

async fn rpc<T>(call: impl Future<Output = Result<Response<T>, Status>>) -> Result<T, Status> {
    timeout(Duration::from_secs(30), call)
        .await
        .map_err(|_| Status::deadline_exceeded("database RPC deadline expired"))?
        .map(Response::into_inner)
}

fn open_error(status: Status) -> ConnectionError {
    match status.code() {
        Code::Unauthenticated | Code::PermissionDenied => {
            ConnectionError::AuthenticationFailed(status.message().into())
        }
        Code::Unimplemented | Code::InvalidArgument | Code::FailedPrecondition => {
            ConnectionError::InvalidConfiguration(status.message().into())
        }
        _ => ConnectionError::Unavailable(status.message().into()),
    }
}

#[async_trait]
impl<T: Transport> Connector for GrpcConnector<T> {
    type Session = GrpcSession;

    async fn open(&self) -> Result<GrpcSession, ConnectionError> {
        let runtime = Handle::try_current().map_err(|_| {
            ConnectionError::InvalidConfiguration("gRPC sessions require a Tokio runtime".into())
        })?;
        // A cancelled connect may already have allocated a server session.
        // Retain the reply so a late successful open can still send Close.
        runtime
            .spawn(open(self.clone()))
            .await
            .map_err(|_| ConnectionError::Unavailable("gRPC runtime stopped".into()))?
    }
}

async fn open<T: Transport>(transport: T) -> Result<GrpcSession, ConnectionError> {
    use v1::open_session_reply::Outcome;
    let mut client = client(transport);
    let offer = v1::OpenSessionRequest {
        protocol_major: PROTOCOL_MAJOR,
        protocol_minor: PROTOCOL_MINOR,
        required_features: FEATURES.into_iter().map(i32::from).collect(),
    };
    let reply = rpc(client.open_session(offer.clone()))
        .await
        .map_err(open_error)?;
    let opened = match reply.outcome {
        Some(Outcome::Opened(session)) => session,
        Some(Outcome::Failure(error)) => {
            return Err(match error.code() {
                FailureUnsupportedVersion | FailureUnsupportedFeature | FailureProtocol => {
                    ConnectionError::InvalidConfiguration(error.message)
                }
                FailureResourceExhausted => ConnectionError::Unavailable(error.message),
                _ => ConnectionError::Backend(error.message),
            });
        }
        None => return Err(ConnectionError::Backend("missing open outcome".into())),
    };
    let codec = match Codec::default().negotiated(&offer, &opened) {
        Ok(codec) => codec,
        Err(error) => {
            tokio::spawn(async move {
                let _ = rpc(client.cancel_session(v1::CancelSessionRequest {
                    session_id: opened.session_id,
                    only_if_inflight_sequence: None,
                }))
                .await;
            });
            return Err(ConnectionError::InvalidConfiguration(error.to_string()));
        }
    };
    let limits = *codec.limits();
    let client = client
        .max_encoding_message_size(limits.max_message_bytes as usize)
        .max_decoding_message_size(limits.max_message_bytes as usize);
    let (send, receive) = mpsc::channel(1);
    tokio::spawn(worker::run(client, codec, opened.session_id, receive));
    Ok(GrpcSession {
        commands: Some(send),
        limits,
    })
}

/// The worker owns the RPCs. Dropping this sender requests close once the
/// worker finishes any transferred commit or rollback.
pub struct GrpcSession {
    commands: Option<mpsc::Sender<Work>>,
    limits: v1::Limits,
}

struct Work {
    action: Action,
    reply: oneshot::Sender<Result<Option<ResultSet>, CallError>>,
}

enum CallError {
    Lost,
    Rejected(String),
    Peer(v1::Failure),
}

impl CallError {
    fn execution(self) -> ExecutionError {
        match self {
            Self::Lost => ExecutionError::ConnectionLost("gRPC session lost".into()),
            Self::Rejected(message) => ExecutionError::InvalidParameters(message),
            Self::Peer(failure) => match failure.code() {
                FailureInvalidQuery => ExecutionError::InvalidQuery(failure.message),
                FailureUnsupportedFeature => ExecutionError::UnsupportedFeature(failure.message),
                FailureInvalidParameters => ExecutionError::InvalidParameters(failure.message),
                FailureConstraintViolation => ExecutionError::ConstraintViolation(failure.message),
                FailureResourceExhausted => ExecutionError::ResourceExhausted(failure.message),
                FailureUnusableSession | FailureCompletionLost | FailureProtocol => {
                    ExecutionError::ConnectionLost(failure.message)
                }
                _ => ExecutionError::Backend(failure.message),
            },
        }
    }

    fn transaction(self, commit: bool) -> TransactionError {
        match self {
            Self::Lost if commit => TransactionError::CompletionLost,
            Self::Lost => TransactionError::ConnectionLost("gRPC session lost".into()),
            Self::Rejected(message) => TransactionError::Backend(message),
            Self::Peer(failure) => match failure.code() {
                FailureInvalidTransactionState => TransactionError::InvalidState(failure.message),
                FailureConflict => TransactionError::Conflict(failure.message),
                FailureCompletionLost => TransactionError::CompletionLost,
                FailureUnusableSession | FailureProtocol => {
                    TransactionError::ConnectionLost(failure.message)
                }
                _ => TransactionError::Backend(failure.message),
            },
        }
    }
}

impl GrpcSession {
    async fn call(&mut self, action: Action) -> Result<Option<ResultSet>, CallError> {
        let (reply, wait) = oneshot::channel();
        let commands = self.commands.as_ref().ok_or(CallError::Lost)?;
        let work = Work { action, reply };
        if matches!(work.action, Action::Commit(_) | Action::Rollback(_)) {
            // Transfer before the first suspension point. An active transaction
            // has exclusive access, so no other command can be queued here.
            if commands.try_send(work).is_err() {
                self.request_close();
                return Err(CallError::Lost);
            }
        } else {
            commands.send(work).await.map_err(|_| CallError::Lost)?;
        }
        wait.await.map_err(|_| CallError::Lost)?
    }

    async fn transaction(&mut self, action: Action) -> Result<(), TransactionError> {
        let commit = matches!(action, Action::Commit(_));
        self.call(action)
            .await
            .map(|_| ())
            .map_err(|error| error.transaction(commit))
    }
}

#[async_trait]
impl RemoteSession for GrpcSession {
    async fn execute(&mut self, sql: &str, values: &[Value]) -> Result<ResultSet, ExecutionError> {
        if sql.len() as u64 > self.limits.max_sql_bytes {
            return Err(ExecutionError::InvalidQuery(
                "SQL byte limit exceeded".into(),
            ));
        }
        let execute = v1::Execute {
            sql: sql.into(),
            parameters: values::parameters(values, &self.limits)?,
        };
        self.call(Action::Execute(execute))
            .await
            .map_err(CallError::execution)?
            .ok_or_else(|| ExecutionError::ConnectionLost("missing execution outcome".into()))
    }

    async fn begin(&mut self) -> Result<(), TransactionError> {
        self.transaction(Action::Begin(v1::Empty {})).await
    }

    async fn commit(&mut self) -> Result<(), TransactionError> {
        self.transaction(Action::Commit(v1::Empty {})).await
    }

    async fn rollback(&mut self) -> Result<(), TransactionError> {
        self.transaction(Action::Rollback(v1::Empty {})).await
    }

    fn request_rollback(&mut self) {
        if let Some(commands) = &self.commands {
            let (reply, _) = oneshot::channel();
            let work = Work {
                action: Action::Rollback(v1::Empty {}),
                reply,
            };
            if commands.try_send(work).is_err() {
                self.request_close();
            }
        }
    }

    fn request_close(&mut self) {
        self.commands = None;
    }
}
