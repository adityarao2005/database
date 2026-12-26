use std::time::Duration;

use database_protocol::{
    Codec,
    v1::{
        self, ExecutionKnowledge, FailureCode, SessionPhase, session_reply::Outcome,
        session_request::Action,
    },
};
use engine::helpers::ResultSet;
use tokio::{sync::mpsc, time::sleep};

use super::{CallError, Transport, Work, rows, rpc, values};
use crate::{codec::with_limits, database_client::DatabaseClient};

struct Session<T> {
    client: DatabaseClient<T>,
    codec: Codec,
    id: Vec<u8>,
    next: u64,
    generation: u64,
    active: bool,
}

pub(super) async fn run<T: Transport>(
    client: DatabaseClient<T>,
    codec: Codec,
    id: Vec<u8>,
    mut commands: mpsc::Receiver<Work>,
) {
    let idle = renewal_delay(codec.limits().session_idle_ms);
    let mut session = Session {
        client,
        codec,
        id,
        next: 1,
        generation: 0,
        active: false,
    };
    loop {
        let work = tokio::select! {
            biased;
            work = commands.recv() => work,
            // A stalled renewal must not block rollback, close or a new command.
            alive = async { sleep(idle).await; session.renew().await } => {
                if alive {
                    continue;
                }
                break;
            }
        };
        let Some(Work { action, mut reply }) = work else {
            if session.apply(Action::Close(v1::Empty {})).await.is_ok() {
                return;
            }
            break;
        };
        let completion = matches!(action, Action::Commit(_) | Action::Rollback(_));
        // Only a waiting begin/execute can be withdrawn. A dropped completion
        // observer (including a guard drop) has no effect on the RPC.
        let result = tokio::select! {
            biased;
            _ = reply.closed(), if !completion => break,
            result = session.apply(action) => result,
        };
        let fatal = matches!(result, Err(CallError::Lost)) || (completion && result.is_err());
        let abandoned = reply.send(result).is_err();
        if fatal || (abandoned && !completion) {
            break;
        }
    }
    // No subsequent work can use this session. Wake queued observers before
    // attempting best-effort cleanup, even if the peer is unreachable.
    drop(commands);
    let _ = rpc(session.client.cancel_session(v1::CancelSessionRequest {
        session_id: session.id,
        only_if_inflight_sequence: None,
    }))
    .await;
}

pub(super) fn renewal_delay(idle_ms: u64) -> Duration {
    (Duration::from_millis(idle_ms) / 3).min(Duration::from_secs(20))
}

impl<T: Transport> Session<T> {
    async fn renew(&mut self) -> bool {
        let request = v1::RenewRequest {
            session_id: Some(self.id.clone()),
            result_ids: vec![],
        };
        if self.codec.validate(&request).is_err() {
            return false;
        }
        let Ok(reply) = with_limits(&self.codec, rpc(self.client.renew(request.clone()))).await
        else {
            return false;
        };
        reply.session_alive && reply.check_request(&request).is_ok()
    }

    async fn apply(&mut self, action: Action) -> Result<Option<ResultSet>, CallError> {
        let outgoing = v1::SessionRequest {
            session_id: self.id.clone(),
            sequence: self.next,
            action: Some(action),
        };
        // Local rejection does not consume a sequence number.
        self.codec
            .validate(&outgoing)
            .map_err(|e| CallError::Rejected(e.to_string()))?;
        self.next = self.next.checked_add(1).ok_or(CallError::Lost)?;
        // Keep only the discriminant and sequence for correlation. Move the
        // potentially large SQL and parameters straight into the transport.
        let request = v1::SessionRequest {
            sequence: outgoing.sequence,
            action: match &outgoing.action {
                Some(Action::Execute(_)) => Some(Action::Execute(v1::Execute::default())),
                other => other.clone(),
            },
            ..Default::default()
        };
        let reply = with_limits(&self.codec, rpc(self.client.apply(outgoing)))
            .await
            .map_err(|_| CallError::Lost)?;
        reply.check_request(&request).map_err(|_| CallError::Lost)?;
        self.accept(&request, reply)
    }

    fn accept(
        &mut self,
        request: &v1::SessionRequest,
        reply: v1::SessionReply,
    ) -> Result<Option<ResultSet>, CallError> {
        use SessionPhase::*;
        let phase = reply.phase();
        let generation = reply.transaction_generation;
        let current = if self.active { self.generation } else { 0 };
        // The codec has checked the phase allowed by each outcome. Check the
        // transition from the previous exchange as well.
        match reply.outcome.ok_or(CallError::Lost)? {
            Outcome::Begun(_)
                if !self.active && self.generation.checked_add(1) == Some(generation) =>
            {
                self.active = true;
                self.generation = generation;
                Ok(None)
            }
            Outcome::Committed(_) | Outcome::RolledBack(_) if self.active => {
                self.active = false;
                Ok(None)
            }
            Outcome::Closed(_) => Ok(None),
            Outcome::Command(command) if generation == current => values::command(command)
                .map(Some)
                .map_err(|_| CallError::Lost),
            Outcome::Rows(opened) if generation == current => {
                rows::open(self.client.clone(), self.codec.clone(), opened).map(Some)
            }
            Outcome::Failure(error) => {
                let expected = match request.action {
                    Some(Action::Execute(_)) if self.active => {
                        phase == Aborted && generation == current
                    }
                    Some(Action::Commit(_) | Action::Rollback(_)) => {
                        matches!(phase, Idle | Unusable)
                    }
                    _ => phase == Idle,
                };
                if !expected
                    || error.knowledge() != ExecutionKnowledge::Finished
                    || matches!(
                        error.code(),
                        FailureCode::FailureCompletionLost
                            | FailureCode::FailureProtocol
                            | FailureCode::FailureUnusableSession
                    )
                {
                    return Err(CallError::Lost);
                }
                Err(CallError::Peer(error))
            }
            _ => Err(CallError::Lost),
        }
    }
}
