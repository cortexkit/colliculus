use super::super::*;
use super::{binding::binding, front::*, token::*};
use crate::{budget::tests::Fake as BudgetFake, service::Handler};
use colliculus_core::realtime::{call_record_id, GeminiEnd, GeminiPendingEnd, GeminiSetup};
use colliculus_engines::gemini_live::{
    CancelOutcome, CreateError, CreateRequest, GeminiLiveEngine, InteractionRequest, LiveModel,
    MintedPass, PassLifetime, RevokeId,
};
use subc_client_rs::HandlerOutcome;

const OTHER: &str = "fixture-other-principal";

#[derive(Default)]
struct Gate {
    entered: Notify,
    release: Notify,
}

impl Gate {
    async fn wait_until_entered(&self) {
        tokio::time::timeout(Duration::from_secs(3), self.entered.notified())
            .await
            .unwrap();
    }
}

struct PendingVendor {
    vendor: Arc<Vendor>,
    create_gate: Option<Gate>,
    revoke_ids: Mutex<Vec<RevokeId>>,
    cancel_windows: Mutex<Vec<u64>>,
}

impl PendingVendor {
    fn install(f: &mut TokenFixture, held_create: bool) -> Arc<Self> {
        let vendor = Arc::new(Self {
            vendor: f.vendor.clone(),
            create_gate: held_create.then(Gate::default),
            revoke_ids: Mutex::default(),
            cancel_windows: Mutex::default(),
        });
        *Arc::get_mut(&mut f.f.calls)
            .unwrap()
            .gemini_adapter
            .get_mut()
            .unwrap() = Some(vendor.clone());
        vendor
    }

    fn assert_only_revoked(&self, pass: &TokenAnswer) {
        let ids = self.revoke_ids.lock().unwrap();
        assert_eq!(ids.len(), 1);
        assert!(pass.token.strip_prefix("auth_tokens/") == Some(ids[0].expose()));
    }
}

#[async_trait]
impl GeminiLiveEngine for PendingVendor {
    async fn create(&self, request: CreateRequest<'_>) -> Result<String, CreateError> {
        let reply = self.vendor.create(request).await;
        if let Some(gate) = &self.create_gate {
            gate.entered.notify_one();
            gate.release.notified().await;
        }
        reply
    }

    async fn mint(
        &self,
        request: InteractionRequest<'_>,
        lifetime: PassLifetime,
    ) -> Result<MintedPass, EngineFailure> {
        self.vendor.mint(request, lifetime).await
    }

    async fn revoke(
        &self,
        request: InteractionRequest<'_>,
        id: &RevokeId,
    ) -> Result<(), EngineFailure> {
        self.revoke_ids
            .lock()
            .unwrap()
            .push(RevokeId::from_suffix(id.expose()).unwrap());
        self.vendor.revoke(request, id).await
    }

    async fn cancel(
        &self,
        request: InteractionRequest<'_>,
    ) -> Result<CancelOutcome, EngineFailure> {
        let anchor = binding(&self.vendor.row()).cancel.unwrap().window_start_ms;
        self.cancel_windows.lock().unwrap().push(anchor);
        self.vendor.cancel(request).await
    }
}

async fn route(
    handler: &Handler,
    principal: &str,
    method: &str,
    params: Value,
) -> Result<Value, String> {
    let bytes = serde_json::to_vec(&json!({"method":method, "params":params})).unwrap();
    match handler.request_as(principal, &bytes).await {
        HandlerOutcome::Response(bytes) => {
            Ok(cortexkit_role_media::wire::read_reply(&bytes).unwrap())
        }
        HandlerOutcome::ErrorWithDetail { code, .. } => Err(code),
        _ => panic!("expected a relay answer or structured refusal"),
    }
}

async fn end(handler: &Handler) {
    assert_eq!(
        route(
            handler,
            PRINCIPAL,
            "realtime.call_ended",
            json!({"call_id":CALL})
        )
        .await,
        Ok(json!({"call_id":CALL,"status":"ended"}))
    );
}

async fn pending_cleaned(f: &TokenFixture, reason: GeminiPendingEnd) {
    until(|| !f.vendor.row().cleanup_pending).await;
    let row = f.vendor.row();
    assert!(row.terminal);
    assert!(!row.admission_served);
    assert!(row.admission_released);
    assert_eq!(binding(&row).end_reason, Some(reason));
    assert!(binding(&row).passes.is_empty());
    assert_eq!(f.lane.in_use(), 0);
    assert!(!binding(&row).slot_pending);
    assert_eq!(count_route(&f.f.routing, "run_finished"), 1);
    // The fixture's runner requires durable release before it accepts the fork end.
    assert_eq!(f.forks("session.fork_end"), 1);
    assert_eq!(*f.budget.releases.lock().unwrap(), [HOLD]);
    assert_eq!(f.usage_count(), 0);
}

#[tokio::test(start_paused = true)]
async fn pending_bound_ends_once_in_either_timer_order() {
    // At a whole-second admission bound, Google's pass has also expired. A
    // fractional bound can still leave a connectable grant on Google's clock.
    for (bound, timer_first, expected_revokes) in
        [(2_000, true, 0), (2_000, false, 0), (1_500, true, 1)]
    {
        let mut f = TokenFixture::new(1, BudgetFake::new([allow()]));
        let vendor = PendingVendor::install(&mut f, false);
        f.f.routing.set_admission_ttl_ms(bound - NOW);
        let handler = f.handler(60_000).await;
        let answer = routed_token(&handler, request()).await.unwrap();
        assert_eq!(answer.expires_at_ms, bound);
        assert_eq!(binding(&f.vendor.row()).passes.len(), 1);

        f.f.clock.0.store(bound, Ordering::SeqCst);
        assert!(!f.vendor.row().terminal);
        if timer_first {
            until(|| f.vendor.row().terminal).await;
        }
        assert_eq!(
            routed_token(&handler, request()).await.unwrap_err().code,
            "admission_lapsed"
        );
        pending_cleaned(&f, GeminiPendingEnd::AdmissionLapsed).await;
        assert_eq!(
            routed_token(&handler, request()).await.unwrap_err().code,
            "admission_lapsed"
        );
        assert_eq!(*vendor.cancel_windows.lock().unwrap(), [bound]);
        if expected_revokes == 1 {
            vendor.assert_only_revoked(&answer);
        } else {
            assert!(vendor.revoke_ids.lock().unwrap().is_empty());
        }
        assert_eq!(f.vendor.mint_lifetimes.lock().unwrap().len(), 1);
        f.f.calls.shutdown().await;
    }
}

#[tokio::test]
async fn pending_end_respects_vendor_expiry_and_ignores_final_reports() {
    let mut f = TokenFixture::new(1, BudgetFake::new([allow()]));
    let vendor = PendingVendor::install(&mut f, false);
    let handler = f.handler(1_997).await;
    let a = routed_token(&handler, request()).await.unwrap();
    f.f.clock.0.store(2_000, Ordering::SeqCst);
    let b = routed_token(&handler, request()).await.unwrap();
    assert_eq!(a.expires_at_ms, 3_000);
    assert_eq!(binding(&f.vendor.row()).passes.len(), 2);

    f.f.clock.0.store(a.expires_at_ms, Ordering::SeqCst);
    let final_params = json!({"call_id":CALL,"final":{"reports":[report(4, 115, "pending line")]}});
    assert_eq!(
        route(&handler, PRINCIPAL, "realtime.call_ended", final_params).await,
        Ok(json!({"call_id":CALL,"status":"ended"}))
    );
    let permit = f
        .lane
        .acquire()
        .expect("ending a pending call frees its slot");
    drop(permit);
    pending_cleaned(&f, GeminiPendingEnd::CallEnded).await;
    vendor.assert_only_revoked(&b);
    assert_eq!(*vendor.cancel_windows.lock().unwrap(), [3_000]);
    assert!(binding(&f.vendor.row()).reports.is_empty());

    f.f.clock.0.store(3_000 + 3_599_999, Ordering::SeqCst);
    assert!(f
        .f
        .calls
        .store
        .call_ended_answer(PRINCIPAL, CALL)
        .unwrap()
        .is_some());
    end(&handler).await;
    assert_eq!(
        routed_token(&handler, request()).await.unwrap_err().code,
        "call_id_reuse"
    );
    assert_eq!(f.vendor.creates.load(Ordering::SeqCst), 1);
    assert_eq!(f.vendor.mint_lifetimes.lock().unwrap().len(), 2);
    pending_cleaned(&f, GeminiPendingEnd::CallEnded).await;
    f.f.calls.shutdown().await;
}

#[tokio::test]
async fn pending_end_wins_over_a_create_and_its_waiter() {
    for model in LiveModel::ALL {
        pending_end_wins_over_a_create_and_its_waiter_on(model).await;
    }
}

async fn pending_end_wins_over_a_create_and_its_waiter_on(model: LiveModel) {
    let mut f = TokenFixture::for_model(model, 1, BudgetFake::new([allow()]));
    let vendor = PendingVendor::install(&mut f, true);
    let gate = vendor.create_gate.as_ref().unwrap();
    let handler = f.handler(60_000).await;
    let first = routed_token(&handler, request_for(model));
    tokio::pin!(first);
    assert!(futures_util::poll!(&mut first).is_pending());
    gate.wait_until_entered().await;
    let waiter = routed_token(&handler, request_for(model));
    tokio::pin!(waiter);
    assert!(futures_util::poll!(&mut waiter).is_pending());

    let end_at = NOW + 100;
    f.f.clock.0.store(end_at, Ordering::SeqCst);
    end(&handler).await;
    pending_cleaned(&f, GeminiPendingEnd::CallEnded).await;
    assert!(binding(&f.vendor.row()).interaction_id.is_none());
    assert!(vendor.cancel_windows.lock().unwrap().is_empty());

    f.f.clock.0.store(end_at + 100, Ordering::SeqCst);
    gate.release.notify_one();
    let (first, waiter) = tokio::join!(first, waiter);
    assert_eq!(first.unwrap_err().code, "call_id_reuse");
    assert_eq!(waiter.unwrap_err().code, "call_id_reuse");
    until(|| !vendor.cancel_windows.lock().unwrap().is_empty()).await;
    pending_cleaned(&f, GeminiPendingEnd::CallEnded).await;
    assert_eq!(
        binding(&f.vendor.row()).interaction_id.as_deref(),
        Some(INTERACTION)
    );
    assert_eq!(*vendor.cancel_windows.lock().unwrap(), [end_at]);
    assert_eq!(f.vendor.creates.load(Ordering::SeqCst), 1);
    assert!(f.vendor.mint_lifetimes.lock().unwrap().is_empty());
    assert!(vendor.revoke_ids.lock().unwrap().is_empty());
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn pending_mint_reply_after_end_never_returns_a_pass() {
    for (reply_at_ms, phone_end, expected) in [
        (1_500, true, "call_id_reuse"),
        (2_000, false, "admission_lapsed"),
    ] {
        let mut f = TokenFixture::new(1, BudgetFake::new([allow()]));
        let vendor = PendingVendor::install(&mut f, false);
        f.f.routing.set_admission_ttl_ms(2_000 - NOW);
        f.vendor.hold_mint.store(true, Ordering::SeqCst);
        let handler = f.handler(60_000).await;
        let first = routed_token(&handler, request());
        tokio::pin!(first);
        assert!(futures_util::poll!(&mut first).is_pending());
        tokio::time::timeout(Duration::from_secs(3), f.vendor.mint_entered.notified())
            .await
            .unwrap();

        f.f.clock.0.store(reply_at_ms, Ordering::SeqCst);
        let reason = if phone_end {
            end(&handler).await;
            pending_cleaned(&f, GeminiPendingEnd::CallEnded).await;
            GeminiPendingEnd::CallEnded
        } else {
            assert!(!f.vendor.row().terminal);
            GeminiPendingEnd::AdmissionLapsed
        };
        assert!(vendor.revoke_ids.lock().unwrap().is_empty());
        f.vendor.mint_release.notify_one();
        assert_eq!(first.await.unwrap_err().code, expected);
        pending_cleaned(&f, reason).await;
        assert_eq!(
            vendor.revoke_ids.lock().unwrap().len(),
            usize::from(phone_end)
        );
        assert_eq!(*vendor.cancel_windows.lock().unwrap(), [reply_at_ms]);
        assert_eq!(f.vendor.mint_lifetimes.lock().unwrap().len(), 1);
        f.f.calls.shutdown().await;
    }
}

fn tool() -> Value {
    json!({"call_id":CALL,"tool_call_id":"fixture-tool","name":"ask","arguments":{"question":"fixture question"},"elapsed_ms":0})
}

fn report(seq: u64, tokens: u64, text: &str) -> Value {
    json!({"seq":seq,
        "usage":[{"event_type":"interaction.completed", "usage":{
            "total_input_tokens": tokens,
            "input_tokens_by_modality":[{"modality":"text", "tokens":tokens}]
        }}],
        "transcript":[{"line_id":"fixture-line","speaker":"person","text":text}],
        "said":["fixture-say"]
    })
}

fn call_report() -> Value {
    let mut body = report(1, 25, "fixture transcript");
    body["call_id"] = json!(CALL);
    body
}

async fn unknown(handler: &Handler, principal: &str, with_final: bool) {
    let params = [
        ("realtime.tool_call", tool()),
        ("realtime.call_report", call_report()),
    ];
    for (op, params) in params {
        assert_eq!(
            route(handler, principal, op, params).await.unwrap_err(),
            "unknown_call"
        );
    }
    if with_final {
        assert_eq!(
            route(
                handler,
                principal,
                "realtime.call_ended",
                json!({"call_id":CALL,"final":{"reports":[]}})
            )
            .await
            .unwrap_err(),
            "unknown_call"
        );
    }
}

#[tokio::test]
async fn pending_relay_refusals_do_not_touch_the_owner_binding_or_capacity() {
    let mut f = TokenFixture::new(1, BudgetFake::new([allow()]));
    let vendor = PendingVendor::install(&mut f, false);
    let handler = f.handler(60_000).await;
    unknown(&handler, PRINCIPAL, true).await;
    assert!(f
        .f
        .calls
        .store
        .call_ended_answer(PRINCIPAL, CALL)
        .unwrap()
        .is_none());
    let answer = routed_token(&handler, request()).await.unwrap();

    let original = f.vendor.row();
    unknown(&handler, PRINCIPAL, false).await;
    unknown(&handler, OTHER, true).await;
    assert_eq!(f.vendor.row(), original);
    assert!(f
        .f
        .calls
        .store
        .call_ended_answer(OTHER, CALL)
        .unwrap()
        .is_none());
    assert_eq!(f.lane.in_use(), 1);
    assert!(f.lane.acquire().is_err());
    assert_eq!(f.usage_count(), 0);
    assert_eq!(count_route(&f.f.routing, "run_finished"), 0);
    assert!(vendor.revoke_ids.lock().unwrap().is_empty());
    assert!(vendor.cancel_windows.lock().unwrap().is_empty());
    end(&handler).await;
    pending_cleaned(&f, GeminiPendingEnd::CallEnded).await;
    vendor.assert_only_revoked(&answer);
    f.f.calls.shutdown().await;
}

fn attach_fixture(call_id: &str, interaction: &str) -> CallBinding {
    CallBinding {
        request: CallStartedRequest::new(
            call_id.into(),
            "fixture-reference".into(),
            interaction.into(),
        ),
        answer: CallStartedAnswer::new(call_id.into(), interaction.into()),
        vendor_session_id: interaction.into(),
    }
}

fn another_binding(f: &TokenFixture, principal: &str) -> Record {
    let original = f.vendor.row();
    let mut usage = original.usage;
    usage.record_id = call_record_id(principal, CALL, &usage.provider, &usage.model);
    usage.principal = principal.into();
    usage.budget_request_id = None;
    f.f.calls
        .store
        .begin_gemini(
            usage,
            original.admission,
            original.base_url,
            GeminiSetup {
                agent_id: AGENT.into(),
                purpose: RealtimePurpose::VoiceFront,
                hold_id: None,
                fork: original.forks[0].clone(),
            },
        )
        .unwrap()
}

#[tokio::test]
async fn relay_refuses_other_protocols_and_purposes_without_mutation() {
    let f = TokenFixture::new(1, BudgetFake::new([allow()]));
    let handler = f.handler(60_000).await;
    routed_token(&handler, request()).await.unwrap();
    let row = f.vendor.row();
    let store = &f.f.calls.store;
    let mut usage = row.usage.clone();
    usage.record_id = call_record_id(OTHER, CALL, "openai", "gpt-realtime-2.1");
    usage.principal = OTHER.into();
    usage.provider = "openai".into();
    usage.model = "gpt-realtime-2.1".into();
    let legacy = store
        .attach_call(
            usage,
            row.admission.clone(),
            row.base_url.clone(),
            attach_fixture(CALL, "fixture-openai"),
        )
        .unwrap();
    unknown(&handler, OTHER, false).await;
    // The media contract allows `final` only on a Gemini call: on a recorded
    // call of another protocol it is a misplaced member, not an unknown call.
    assert_eq!(
        route(
            &handler,
            OTHER,
            "realtime.call_ended",
            json!({"call_id":CALL,"final":{"reports":[]}})
        )
        .await
        .unwrap_err(),
        "invalid_params"
    );
    assert_eq!(store.call(OTHER, CALL).unwrap(), Some(legacy));
    assert!(store.call_ended_answer(OTHER, CALL).unwrap().is_none());

    // Setup rejects this combination. Seed an attached row to exercise the
    // relay's purpose check independently of the check at token time.
    let mut misplaced = another_binding(&f, "fixture-other-purpose");
    let Work::Gemini(work) = &mut misplaced.work else {
        unreachable!()
    };
    work.purpose = RealtimePurpose::Dictation;
    work.attached = Some(Box::new(attach_fixture(CALL, "fixture-other-interaction")));
    f.f.calls
        .inputs
        .store
        .lock()
        .unwrap()
        .connection()
        .execute(
            "UPDATE realtime_records SET body=?1 WHERE record_id=?2",
            (
                serde_json::to_vec(&misplaced).unwrap(),
                &misplaced.usage.record_id,
            ),
        )
        .unwrap();
    unknown(&handler, "fixture-other-purpose", true).await;
    assert_eq!(
        store.gemini_binding("fixture-other-purpose", CALL).unwrap(),
        Some(misplaced)
    );
    assert!(store
        .call_ended_answer("fixture-other-purpose", CALL)
        .unwrap()
        .is_none());
    assert_eq!(f.usage_count(), 0);
    f.f.calls.shutdown().await;
}

#[tokio::test]
async fn identical_call_ids_do_not_share_final_reports_usage_or_terminal_answers() {
    let f = TokenFixture::new(1, BudgetFake::new([allow()]));
    let handler = f.handler(60_000).await;
    routed_token(&handler, request()).await.unwrap();
    let store = &f.f.calls.store;
    let first = store
        .attach_gemini(
            &f.vendor.row().usage.record_id,
            attach_fixture(CALL, INTERACTION),
            NOW,
        )
        .unwrap();
    let second = another_binding(&f, OTHER);
    let second_id = &second.usage.record_id;
    store
        .record_gemini_interaction(second_id, "fixture-second-interaction".into(), NOW)
        .unwrap();
    store
        .attach_gemini(
            second_id,
            attach_fixture(CALL, "fixture-second-interaction"),
            NOW,
        )
        .unwrap();
    let first_report = report(1, 25, "owner-one text");
    let second_report = report(1, 37, "owner-two text");
    store
        .apply_gemini_report(
            &first.usage.record_id,
            serde_json::from_value(first_report.clone()).unwrap(),
            NOW,
        )
        .unwrap();
    let first_answer =
        f.f.calls
            .commit_gemini_end(&first, GeminiEnd::Restart)
            .unwrap()
            .unwrap();
    assert_eq!(
        first_answer.failure.as_ref().unwrap().code,
        "module_restarted"
    );
    assert_eq!(f.usage_count(), 1);

    let final_params = json!({"call_id":CALL,"final":{"reports":[second_report]}});
    assert_eq!(
        route(&handler, OTHER, "realtime.call_ended", final_params.clone()).await,
        Ok(json!({"call_id":CALL,"status":"ended"}))
    );
    assert_eq!(
        route(&handler, PRINCIPAL, "realtime.call_ended", final_params).await,
        Ok(serde_json::to_value(first_answer).unwrap())
    );
    assert_eq!(f.usage_count(), 2);
    for (principal, record, expected_report, tokens) in [
        (PRINCIPAL, &first, first_report, "25"),
        (OTHER, &second, second_report, "37"),
    ] {
        let row = store.gemini_binding(principal, CALL).unwrap().unwrap();
        assert_eq!(row.usage.principal, principal);
        assert_eq!(row.usage.record_id, record.usage.record_id);
        assert_eq!(
            serde_json::to_value(&binding(&row).reports).unwrap(),
            json!([expected_report])
        );
        assert_eq!(row.usage.measurements.len(), 1);
        assert_eq!(row.usage.measurements[0].quantity, tokens);
    }
    assert_eq!(
        routed_token(&handler, request()).await.unwrap_err().code,
        "call_id_reuse"
    );
    assert_eq!(f.vendor.creates.load(Ordering::SeqCst), 1);
    assert_eq!(f.vendor.mint_lifetimes.lock().unwrap().len(), 1);
    f.f.calls.shutdown().await;
}

#[tokio::test]
async fn restart_tombstone_refuses_a_matching_token_request() {
    let f = super::binding::CleanupFixture::new();
    let row = f.pending(None);
    let restarted = f.restart();
    let records = restarted.store.recover(restarted.now()).unwrap();
    assert_eq!(records, std::slice::from_ref(&row));
    // Startup dispatch is separate; run the recovery entry point for the
    // pending row returned by the store.
    restarted
        .recover_gemini_pending(records.into_iter().next().unwrap(), None)
        .unwrap();
    let request = TokenRequest::new(
        row.usage.call_id.unwrap(),
        binding(&f.row()).agent_id.clone(),
        RealtimePurpose::VoiceFront,
        row.usage.model,
        "fixture-new-decision".into(),
    )
    .with_protocols(vec![CallProtocol::GeminiLive]);
    assert_eq!(
        restarted
            .token(&row.usage.principal, request, &f.f.lane)
            .await
            .unwrap_err()
            .code,
        "call_id_reuse"
    );
    assert_eq!(
        binding(&f.row()).end_reason,
        Some(GeminiPendingEnd::ModuleRestarted)
    );
    assert_eq!(f.f.lane.in_use(), 0);
    restarted.shutdown().await;
}

#[tokio::test]
async fn gemini_lifecycle_logs_keep_only_diagnostics() {
    for model in LiveModel::ALL {
        gemini_lifecycle_logs_keep_only_diagnostics_on(model).await;
    }
}

async fn gemini_lifecycle_logs_keep_only_diagnostics_on(model: LiveModel) {
    use crate::logging::tests::{in_fresh_process, Capture};
    use tracing_subscriber::prelude::*;

    if !in_fresh_process(&format!(
        "{}::gemini_lifecycle_logs_keep_only_diagnostics",
        module_path!().split_once("::").unwrap().1
    )) {
        return;
    }
    let capture = Capture::default();
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(capture.clone()))
        .unwrap();

    let f = TokenFixture::for_model(model, 1, BudgetFake::new([allow()]));
    let handler = f.handler(60_000).await;
    let answer = routed_token(&handler, request_for(model)).await.unwrap();
    let mut relay_report = call_report();
    relay_report["usage"][0]["usage"]["audio"] = json!("fixture-audio-capture-marker");
    assert_eq!(
        route(&handler, PRINCIPAL, "realtime.call_report", relay_report)
            .await
            .unwrap_err(),
        "unknown_call"
    );
    assert_eq!(
        route(&handler, PRINCIPAL, "realtime.tool_call", tool())
            .await
            .unwrap_err(),
        "unknown_call"
    );
    end(&handler).await;
    pending_cleaned(&f, GeminiPendingEnd::CallEnded).await;

    // A malformed usage envelope logs a count, not the vendor's payload.
    let bad_counts = CallReportBody::new(
        1,
        vec![json!({"event_type":"usage_update","usage":{
            "total_input_tokens":"fixture-vendor-text"
        }})],
        vec![],
        vec![],
    );
    crate::realtime::calls::gemini::usage::read(&[bad_counts]);
    let logs = capture.0.lock().unwrap().clone();
    for (message, code) in [
        ("Gemini pass revoke", "revoked"),
        ("Gemini interaction cancel", "cancelled"),
    ] {
        assert!(logs
            .iter()
            .any(|entry| entry.get("message").is_some_and(|m| m == message)
                && entry.get("code").is_some_and(|c| c == code)));
    }
    for operation in ["realtime.call_report", "realtime.tool_call"] {
        assert!(logs.iter().any(
            |entry| entry.get("operation").is_some_and(|op| op == operation)
                && entry.get("call_id").is_some_and(|id| id == CALL)
                && entry.get("code").is_some_and(|c| c == "unknown_call")
        ));
    }
    assert!(logs
        .iter()
        .any(|entry| entry.get("undecodable_events").is_some_and(|n| n == "1")));
    let forbidden = [
        answer.token.as_str(),
        answer.token.strip_prefix("auth_tokens/").unwrap(),
        answer.connect_url.as_deref().unwrap(),
        "fixture question",
        "fixture transcript",
        "fixture-audio-capture-marker",
        "fixture-vendor-text",
    ];
    assert!(
        logs.iter()
            .flat_map(|entry| entry.values())
            .all(|value| forbidden.iter().all(|secret| !value.contains(secret))),
        "Gemini lifecycle logs quoted conversation data or a connection secret"
    );
    f.f.calls.shutdown().await;
}
