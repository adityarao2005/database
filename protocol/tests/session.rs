use database_protocol::{
    Codec, DEFAULT_LIMITS, HANDLE_BYTES, MAX_RENEW_RESULTS, ProtocolError, WireMessage, v1::*,
};
use session_reply::Outcome;
use session_request::Action;

fn id(byte: u8) -> Vec<u8> {
    vec![byte; HANDLE_BYTES]
}

#[track_caller]
fn round_trip<M: WireMessage + PartialEq + std::fmt::Debug>(message: &M) {
    let codec = Codec::default();
    let wire = codec.encode(message).unwrap();
    assert_eq!(codec.decode::<M>(&wire).unwrap(), *message);
}

#[track_caller]
fn rejected<M: WireMessage>(message: &M) {
    let codec = Codec::default();
    assert!(codec.encode(message).is_err());
    // Raw Prost encoding simulates an unvalidated peer.
    assert!(codec.decode::<M>(&message.encode_to_vec()).is_err());
}

#[test]
fn handshake_can_lower_minor_and_limits_but_must_keep_required_features() {
    let offer = OpenSessionRequest {
        protocol_major: 1,
        protocol_minor: 2,
        required_features: vec![Feature::ExplicitTransactions.into()],
    };
    let mut opened = SessionOpened {
        session_id: id(1),
        protocol_major: 1,
        protocol_minor: 0,
        features: vec![
            Feature::TypedParameters.into(),
            Feature::ExplicitTransactions.into(),
        ],
        limits: Some(Limits {
            max_sql_bytes: 4,
            ..DEFAULT_LIMITS
        }),
    };
    round_trip(&offer);
    round_trip(&OpenSessionReply {
        outcome: Some(open_session_reply::Outcome::Opened(opened.clone())),
    });
    let codec = Codec::default();
    let session = codec.negotiated(&offer, &opened).unwrap();
    let query = Execute {
        sql: "SELECT 1".into(),
        parameters: vec![],
    };
    codec.validate(&query).unwrap();
    assert!(matches!(
        session.validate(&query),
        Err(ProtocolError::LimitExceeded { .. })
    ));

    opened.limits = Some(DEFAULT_LIMITS);
    assert!(session.negotiated(&offer, &opened).is_err());
    opened.features.pop();
    assert!(matches!(
        codec.negotiated(&offer, &opened),
        Err(ProtocolError::UnsupportedFeature(2))
    ));
    opened.limits = None;
    rejected(&opened);
}

#[test]
fn incompatible_versions_and_invalid_capabilities_fail_at_open() {
    let codec = Codec::default();
    assert!(matches!(
        codec.decode::<OpenSessionRequest>(&[8, 2]),
        Err(ProtocolError::UnsupportedVersion { major: 2, .. })
    ));
    assert!(matches!(
        codec.decode::<OpenSessionRequest>(&[8, 1, 26, 1, 99]),
        Err(ProtocolError::UnsupportedFeature(99))
    ));
    for required_features in [vec![0], vec![1, 2, 1]] {
        rejected(&OpenSessionRequest {
            protocol_major: 1,
            protocol_minor: 0,
            required_features,
        });
    }
    rejected(&OpenSessionReply::default());
}

fn request(action: Action) -> SessionRequest {
    SessionRequest {
        session_id: id(1),
        sequence: 7,
        action: Some(action),
    }
}

#[test]
fn transaction_acknowledgement_matches_both_sequence_and_action() {
    let mut req = request(Action::Commit(Empty {}));
    let reply = SessionReply {
        sequence: 7,
        phase: SessionPhase::Idle.into(),
        transaction_generation: 0,
        outcome: Some(Outcome::Committed(Empty {})),
    };
    round_trip(&req);
    round_trip(&reply);
    reply.check_request(&req).unwrap();
    assert!(
        reply
            .check_request(&request(Action::Rollback(Empty {})))
            .is_err()
    );
    req.sequence += 1;
    assert!(reply.check_request(&req).is_err());
    req.sequence = 0;
    rejected(&req);
    req.sequence = 1;
    req.action = None;
    rejected(&req);
}

#[test]
fn transaction_generation_and_phase_must_agree_with_the_outcome() {
    let mut reply = SessionReply {
        sequence: 7,
        phase: SessionPhase::Active.into(),
        transaction_generation: 3,
        outcome: Some(Outcome::Begun(Empty {})),
    };
    round_trip(&reply);
    reply
        .check_request(&request(Action::Begin(Empty {})))
        .unwrap();
    reply.transaction_generation = 0;
    rejected(&reply);
    reply.transaction_generation = 3;
    reply.phase = SessionPhase::Aborted.into();
    rejected(&reply);
    reply.outcome = Some(Outcome::Failure(Failure {
        code: FailureCode::FailureConstraintViolation.into(),
        message: "duplicate key".into(),
        knowledge: ExecutionKnowledge::Finished.into(),
    }));
    round_trip(&reply);
    reply.phase = SessionPhase::Idle.into();
    rejected(&reply);
    reply.transaction_generation = 0;
    for phase in [0, 99] {
        reply.phase = phase;
        rejected(&reply);
    }
}

#[test]
fn uncertain_commit_is_a_typed_failure_and_unknown_discriminants_are_rejected() {
    let codec = Codec::default();
    let failure = codec.decode::<Failure>(&[8, 14, 24, 3]).unwrap();
    assert_eq!(failure.code(), FailureCode::FailureCompletionLost);
    assert_eq!(failure.knowledge(), ExecutionKnowledge::Unknown);
    let reply = SessionReply {
        sequence: 7,
        phase: SessionPhase::Unusable.into(),
        transaction_generation: 0,
        outcome: Some(Outcome::Failure(failure)),
    };
    round_trip(&reply);
    reply
        .check_request(&request(Action::Commit(Empty {})))
        .unwrap();
    for bad in [0, 99] {
        assert!(codec.decode::<Failure>(&[8, bad, 24, 3]).is_err());
        assert!(codec.decode::<Failure>(&[8, 14, 24, bad]).is_err());
    }
}

#[test]
fn result_only_renewal_allows_expired_handles_but_no_unrequested_ones() {
    let mut req = RenewRequest {
        session_id: None,
        result_ids: (0..MAX_RENEW_RESULTS).map(|n| id(n as u8)).collect(),
    };
    let mut reply = RenewReply {
        session_alive: false,
        live_result_ids: vec![id(1)],
    };
    round_trip(&req);
    round_trip(&reply);
    reply.check_request(&req).unwrap();
    reply.session_alive = true;
    assert!(reply.check_request(&req).is_err());
    req.session_id = Some(id(70));
    reply.check_request(&req).unwrap();
    reply.live_result_ids.push(id(88));
    assert!(reply.check_request(&req).is_err());
    req.result_ids.push(id(88));
    rejected(&req);
    rejected(&RenewRequest::default());
}

#[test]
fn cancellation_distinguishes_close_from_an_inflight_sequence() {
    let mut req = CancelSessionRequest {
        session_id: id(1),
        only_if_inflight_sequence: None,
    };
    round_trip(&req);
    req.only_if_inflight_sequence = Some(u64::MAX);
    round_trip(&req);
    req.only_if_inflight_sequence = Some(0);
    rejected(&req);
    req.only_if_inflight_sequence = None;
    req.session_id.pop();
    rejected(&req);
}
