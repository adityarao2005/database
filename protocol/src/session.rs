use crate::{
    Codec, MAX_DIAGNOSTIC_BYTES, MAX_METADATA_BYTES, MAX_RENEW_RESULTS, PROTOCOL_MAJOR,
    PROTOCOL_MINOR, ProtocolError, Result, WireMessage, bounded, handle, preflight, required,
    v1::*,
};

impl WireMessage for Limits {
    fn check(&self, ceiling: &Limits) -> Result<()> {
        // Every advertised value is explicit. Zero never means unlimited.
        macro_rules! check_limits {
            ($($field:ident),* $(,)?) => {
                $(if self.$field == 0 || self.$field > ceiling.$field {
                    return Err(ProtocolError::Invalid(stringify!($field)));
                })*
            };
        }
        check_limits!(
            max_message_bytes,
            max_request_bytes,
            max_sql_bytes,
            max_parameters,
            max_columns,
            max_text_bytes,
            max_encoded_row_bytes,
            max_encoded_page_bytes,
            max_page_rows,
            target_page_bytes,
            session_idle_ms,
            result_idle_ms,
            max_transaction_ms,
            max_result_ms,
        );
        Ok(())
    }
}

fn features(ids: &[i32]) -> Result<()> {
    for (index, &id) in ids.iter().enumerate() {
        match Feature::try_from(id) {
            Ok(Feature::Unspecified) => return Err(ProtocolError::Invalid("feature")),
            Err(_) => return Err(ProtocolError::UnsupportedFeature(id)),
            Ok(_) if ids[..index].contains(&id) => {
                return Err(ProtocolError::Invalid("duplicate feature"));
            }
            Ok(_) => {}
        }
    }
    Ok(())
}

impl WireMessage for OpenSessionRequest {
    fn preflight(bytes: &[u8], _: &Limits) -> Result<()> {
        preflight::features(bytes, &[3])
    }

    fn max_bytes(limits: &Limits) -> u64 {
        limits.max_request_bytes
    }

    fn check(&self, _: &Limits) -> Result<()> {
        // A newer client may offer a higher minor and accept our lower one.
        if self.protocol_major != PROTOCOL_MAJOR {
            return Err(ProtocolError::UnsupportedVersion {
                major: self.protocol_major,
                minor: self.protocol_minor,
            });
        }
        features(&self.required_features)
    }
}

impl WireMessage for OpenSessionReply {
    fn preflight(bytes: &[u8], _: &Limits) -> Result<()> {
        preflight::features(bytes, &[1, 4])
    }

    fn check(&self, limits: &Limits) -> Result<()> {
        use open_session_reply::Outcome;
        match required("open outcome", &self.outcome)? {
            Outcome::Opened(opened) => opened.check(limits),
            Outcome::Failure(failure) => failure.check(limits),
        }
    }
}

impl WireMessage for SessionOpened {
    fn preflight(bytes: &[u8], _: &Limits) -> Result<()> {
        preflight::features(bytes, &[4])
    }

    fn check(&self, limits: &Limits) -> Result<()> {
        if self.protocol_major != PROTOCOL_MAJOR || self.protocol_minor > PROTOCOL_MINOR {
            return Err(ProtocolError::UnsupportedVersion {
                major: self.protocol_major,
                minor: self.protocol_minor,
            });
        }
        handle(&self.session_id)?;
        features(&self.features)?;
        required("session limits", &self.limits)?.check(limits)
    }
}

impl Codec {
    /// Check a successful handshake against the offer and local ceilings, then
    /// use the advertised limits for this session and its independent results.
    pub fn negotiated(&self, offer: &OpenSessionRequest, opened: &SessionOpened) -> Result<Self> {
        self.validate(offer)?;
        self.validate(opened)?;
        if opened.protocol_minor > offer.protocol_minor {
            return Err(ProtocolError::Invalid("negotiated minor version"));
        }
        for &id in &offer.required_features {
            if !opened.features.contains(&id) {
                return Err(ProtocolError::UnsupportedFeature(id));
            }
        }
        Ok(Self {
            limits: *required("session limits", &opened.limits)?,
        })
    }
}

impl WireMessage for SessionRequest {
    fn preflight(bytes: &[u8], limits: &Limits) -> Result<()> {
        preflight::count(bytes, &[10, 2], "parameter count", limits.max_parameters)
    }

    fn max_bytes(limits: &Limits) -> u64 {
        limits.max_request_bytes
    }

    fn check(&self, limits: &Limits) -> Result<()> {
        handle(&self.session_id)?;
        if self.sequence == 0 {
            return Err(ProtocolError::Invalid("session sequence"));
        }
        if let session_request::Action::Execute(execute) = required("session action", &self.action)?
        {
            execute.check(limits)?;
        }
        Ok(())
    }
}

impl WireMessage for Execute {
    fn preflight(bytes: &[u8], limits: &Limits) -> Result<()> {
        preflight::count(bytes, &[2], "parameter count", limits.max_parameters)
    }

    fn max_bytes(limits: &Limits) -> u64 {
        limits.max_request_bytes
    }

    fn check(&self, limits: &Limits) -> Result<()> {
        bounded("SQL bytes", self.sql.len(), limits.max_sql_bytes)?;
        bounded(
            "parameter count",
            self.parameters.len(),
            limits.max_parameters.into(),
        )?;
        for value in &self.parameters {
            value.check(limits)?;
        }
        Ok(())
    }
}

impl WireMessage for SessionReply {
    fn preflight(bytes: &[u8], limits: &Limits) -> Result<()> {
        preflight::count(bytes, &[15, 2], "columns", limits.max_columns)
    }

    fn max_bytes(_: &Limits) -> u64 {
        MAX_METADATA_BYTES
    }

    fn check(&self, limits: &Limits) -> Result<()> {
        use SessionPhase::*;
        use session_reply::Outcome;
        let phase = self.phase();
        if self.sequence == 0 || phase == Unspecified {
            return Err(ProtocolError::Invalid("session sequence or phase"));
        }
        if matches!(phase, Active | Aborted) != (self.transaction_generation != 0) {
            return Err(ProtocolError::Invalid("transaction generation"));
        }
        match required("session outcome", &self.outcome)? {
            Outcome::Begun(_) if phase == Active => Ok(()),
            Outcome::Committed(_) | Outcome::RolledBack(_) if phase == Idle => Ok(()),
            Outcome::Closed(_) if phase == Closed => Ok(()),
            Outcome::Command(command) if matches!(phase, Idle | Active) => command.check(limits),
            Outcome::Rows(rows) if matches!(phase, Idle | Active) => {
                if rows.origin_transaction_generation != self.transaction_generation {
                    return Err(ProtocolError::Invalid("result transaction generation"));
                }
                rows.check(limits)
            }
            Outcome::Failure(failure) => failure.check(limits),
            _ => Err(ProtocolError::Invalid("outcome for session phase")),
        }
    }
}

impl SessionReply {
    /// Correlate two validated messages. The session owner still tracks admission,
    /// monotonic sequences and transaction generations across exchanges.
    pub fn check_request(&self, request: &SessionRequest) -> Result<()> {
        use session_reply::Outcome;
        use session_request::Action;
        if self.sequence != request.sequence {
            return Err(ProtocolError::Invalid("reply sequence"));
        }
        match (
            required("session action", &request.action)?,
            required("session outcome", &self.outcome)?,
        ) {
            (Action::Begin(_), Outcome::Begun(_))
            | (Action::Commit(_), Outcome::Committed(_))
            | (Action::Rollback(_), Outcome::RolledBack(_))
            | (Action::Close(_), Outcome::Closed(_))
            | (Action::Execute(_), Outcome::Command(_) | Outcome::Rows(_))
            | (_, Outcome::Failure(_)) => Ok(()),
            _ => Err(ProtocolError::Invalid("reply for action")),
        }
    }
}

impl WireMessage for Failure {
    fn check(&self, _: &Limits) -> Result<()> {
        if self.code() == FailureCode::FailureUnspecified
            || self.knowledge() == ExecutionKnowledge::Unspecified
        {
            return Err(ProtocolError::Invalid(
                "failure code or execution knowledge",
            ));
        }
        bounded("diagnostic bytes", self.message.len(), MAX_DIAGNOSTIC_BYTES)
    }
}

impl WireMessage for CancelSessionRequest {
    fn max_bytes(limits: &Limits) -> u64 {
        limits.max_request_bytes
    }

    fn check(&self, _: &Limits) -> Result<()> {
        if self.only_if_inflight_sequence == Some(0) {
            return Err(ProtocolError::Invalid("cancellation sequence"));
        }
        handle(&self.session_id)
    }
}

fn result_handles(ids: &[Vec<u8>]) -> Result<()> {
    bounded("renewal count", ids.len(), MAX_RENEW_RESULTS as u64)?;
    for id in ids {
        handle(id)?;
    }
    Ok(())
}

impl WireMessage for RenewRequest {
    fn preflight(bytes: &[u8], _: &Limits) -> Result<()> {
        preflight::count(bytes, &[2], "renewal count", MAX_RENEW_RESULTS as u32)
    }

    fn max_bytes(limits: &Limits) -> u64 {
        limits.max_request_bytes
    }

    fn check(&self, _: &Limits) -> Result<()> {
        if let Some(id) = &self.session_id {
            handle(id)?;
        } else if self.result_ids.is_empty() {
            return Err(ProtocolError::Missing("renewal handles"));
        }
        result_handles(&self.result_ids)
    }
}

impl WireMessage for RenewReply {
    fn preflight(bytes: &[u8], _: &Limits) -> Result<()> {
        preflight::count(bytes, &[2], "renewal count", MAX_RENEW_RESULTS as u32)
    }

    fn check(&self, _: &Limits) -> Result<()> {
        result_handles(&self.live_result_ids)
    }
}

impl RenewReply {
    /// Only requested handles can be reported alive.
    pub fn check_request(&self, request: &RenewRequest) -> Result<()> {
        if (self.session_alive && request.session_id.is_none())
            || self
                .live_result_ids
                .iter()
                .any(|id| !request.result_ids.contains(id))
        {
            return Err(ProtocolError::Invalid("renewal reply"));
        }
        Ok(())
    }
}

impl WireMessage for Empty {
    fn check(&self, _: &Limits) -> Result<()> {
        Ok(())
    }
}
