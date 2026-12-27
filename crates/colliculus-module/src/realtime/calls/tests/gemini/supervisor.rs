use super::{
    super::*,
    attach::start,
    binding::binding,
    front::{request, request_for, AGENT, CALL, PRINCIPAL},
    token::{allow, count_route, routed_token, TokenFixture, EXTENDED_TTL, HOLD, INTERACTION, NOW},
    usage::{counts, probe, probe_for, PROBE_COUNTS},
};
use crate::{
    budget::tests::{limit, Fake as BudgetFake},
    peers::{fake::RoutingPeerFake, PeerError, PeerTransport, RoutingClient},
};
use colliculus_core::realtime::GeminiEnd;
use colliculus_engines::gemini_live::{
    CancelOutcome, CreateError, CreateRequest, GeminiLiveEngine, InteractionRequest, LiveModel,
    MintedPass, PassLifetime, RevokeId,
};
use cortexkit_role_budget::Verdict;

async fn tick(f: &TokenFixture, now: u64) {
    let delta = now - f.f.calls.now();
    f.f.clock.0.store(now, Ordering::SeqCst);
    f.f.routing.advance_clock(delta);
    tokio::time::advance(Duration::from_millis(delta)).await;
    tokio::task::yield_now().await;
}

async fn attach(f: &TokenFixture, pass: &TokenAnswer) -> CallWatch {
    f.f.calls
        .started(PRINCIPAL, start(pass, INTERACTION))
        .await
        .unwrap();
    let watch =
        f.f.calls
            .watch(PRINCIPAL, WatchRequest::new(CALL.into()))
            .unwrap();
    assert_eq!(watch.initial.event_type, WatchType::Started);
    watch
}

async fn end(f: &TokenFixture) -> CallEndedAnswer {
    f.f.calls
        .ended(PRINCIPAL, CallEndedRequest::new(CALL.into()))
        .await
        .unwrap()
}

async fn closed(watch: &mut CallWatch) -> WatchEvent {
    let event = tokio::time::timeout(Duration::from_secs(3), watch.events.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(event.event_type, WatchType::Ended);
    assert!(matches!(
        watch.events.try_recv(),
        Err(broadcast::error::TryRecvError::Empty | broadcast::error::TryRecvError::Closed)
    ));
    event
}

async fn torn_down(f: &TokenFixture) {
    until(|| {
        let record = f.vendor.row();
        let binding = binding(&record);
        record.terminal
            && record.admission_released
            && record.forks.is_empty()
            && binding.passes.is_empty()
            && binding.hold_id.is_none()
            && !binding.slot_pending
            && binding.cancel.is_none()
    })
    .await;
    assert_eq!(f.lane.in_use(), 0);
    assert_eq!(f.usage_count(), 1);
    assert_eq!(count_route(&f.f.routing, "run_finished"), 1);
    assert_eq!(f.forks("session.fork_end"), 1);
    assert_eq!(*f.budget.releases.lock().unwrap(), [HOLD]);
}

struct CountRevokes {
    vendor: Arc<dyn GeminiLiveEngine>,
    revokes: AtomicUsize,
}

impl CountRevokes {
    fn install(f: &mut TokenFixture) -> Arc<Self> {
        let vendor = Arc::new(Self {
            vendor: f.vendor.clone(),
            revokes: AtomicUsize::new(0),
        });
        *Arc::get_mut(&mut f.f.calls)
            .unwrap()
            .gemini_adapter
            .get_mut()
            .unwrap() = Some(vendor.clone());
        vendor
    }
}

#[async_trait]
impl GeminiLiveEngine for CountRevokes {
    async fn create(&self, request: CreateRequest<'_>) -> Result<String, CreateError> {
        self.vendor.create(request).await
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
        self.revokes.fetch_add(1, Ordering::SeqCst);
        self.vendor.revoke(request, id).await
    }

    async fn cancel(
        &self,
        request: InteractionRequest<'_>,
    ) -> Result<CancelOutcome, EngineFailure> {
        self.vendor.cancel(request).await
    }
}

#[tokio::test(start_paused = true)]
async fn gemini_ends_if_it_cannot_store_the_first_hold_of_a_running_call() {
    let f = TokenFixture::new(1, BudgetFake::new([Verdict::allow(), allow()]));
    f.vendor.expect_initial_hold.store(false, Ordering::SeqCst);
    let pass = f.token(request()).await.unwrap();
    let mut watch = attach(&f, &pass).await;
    assert!(binding(&f.vendor.row()).hold_id.is_none());
    // Break the progress update, but leave the terminal transaction writable.
    f.f.calls
        .inputs
        .store
        .lock()
        .unwrap()
        .connection()
        .execute_batch(
            "CREATE TRIGGER reject_hold BEFORE UPDATE OF body ON realtime_records
         WHEN json_extract(NEW.body, '$.terminal') = 0
         BEGIN SELECT RAISE(FAIL, 'fixture failure'); END;",
        )
        .unwrap();

    tick(&f, NOW + 60_000).await;
    let failure = closed(&mut watch).await.failure.unwrap();
    assert_eq!(failure.code, "storage_unavailable");
    assert_eq!(end(&f).await.failure.unwrap().code, failure.code);
    assert_eq!(f.token(request()).await.unwrap_err().code, "call_id_reuse");
    torn_down(&f).await;
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn gemini_lapses_at_lease_not_pass_or_report_silence_and_extends_budget_without_a_repeat() {
    for model in LiveModel::ALL {
        gemini_lapses_at_lease_not_pass_or_report_silence_and_extends_budget_without_a_repeat_on(
            model,
        )
        .await;
    }
}

async fn gemini_lapses_at_lease_not_pass_or_report_silence_and_extends_budget_without_a_repeat_on(
    model: LiveModel,
) {
    let (usage, billed) = probe_for(model, 9);
    let mut f = TokenFixture::for_model(model, 1, BudgetFake::new([allow(), allow(), allow()]));
    let vendor = CountRevokes::install(&mut f);
    let handler = f.handler(15_000).await;
    let pass = routed_token(&handler, request_for(model)).await.unwrap();
    let mut watch = attach(&f, &pass).await;
    let lease = f.vendor.row().admission.pin.lease_valid_until_ms;
    assert_eq!(lease, NOW + EXTENDED_TTL);

    tick(&f, NOW + 60_000).await;
    f.budget.wait_for_calls(2).await;
    {
        let requests = f.budget.requests.lock().unwrap();
        assert_eq!(requests[1].hold_id.as_deref(), Some(HOLD));
        assert_eq!(requests[1].est_cost_nanos, requests[0].est_cost_nanos);
        assert_eq!(
            requests[1].request_id,
            format!("{}:minute-1", requests[0].request_id)
        );
    }
    tick(&f, NOW + 90_000).await;
    f.budget.wait_for_calls(3).await;
    assert!(watch.events.try_recv().is_err());
    assert!(!f.vendor.row().terminal);
    assert_eq!(count_route(&f.f.routing, "route.account_for"), 1);
    let row = f.vendor.row();
    assert!(f
        .f
        .calls
        .store
        .apply_gemini_report(&row.usage.record_id, usage, f.f.calls.now())
        .unwrap());
    assert_eq!(count_route(&f.f.routing, "route.account_for"), 1);

    tick(&f, lease - 1).await;
    assert!(!f.vendor.row().terminal);
    tick(&f, lease).await;
    // Nobody asked routing to renew, so there is no failure to name.
    assert!(closed(&mut watch).await.failure.is_none());
    assert!(end(&f).await.failure.is_none());
    assert!(f.vendor.row().usage.failure.is_none());
    assert_eq!(f.vendor.row().usage.finished_at_ms, lease);
    assert!(!f.vendor.row().usage.incomplete);
    assert_eq!(counts(&f.vendor.row().usage.measurements), billed);
    assert_eq!(
        f.token(request_for(model)).await.unwrap_err().code,
        "call_id_reuse"
    );
    torn_down(&f).await;
    assert_eq!(vendor.revokes.load(Ordering::SeqCst), 0);
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn gemini_keeps_asking_for_minutes_when_a_renewal_wins_the_lease_race() {
    const FIRST_LEASE_MS: u64 = 30_000;
    let f = TokenFixture::new(1, BudgetFake::new([allow(), allow(), allow()]));
    f.f.routing.set_admission_ttl_ms(FIRST_LEASE_MS);
    let pass = f.token(request()).await.unwrap();
    let mut watch = attach(&f, &pass).await;
    let row = f.vendor.row();
    let lease = row.admission.pin.lease_valid_until_ms;
    assert_eq!(lease, NOW + FIRST_LEASE_MS);
    let store = &f.f.calls.store;
    let sql = |statement| {
        let store = f.f.calls.inputs.store.lock().unwrap();
        store.connection().execute_batch(statement).unwrap();
    };

    // Let the spending supervisor see the expired lease before the renewal
    // commits, without letting the lapse watcher end the call first.
    sql("CREATE TRIGGER fail_end BEFORE INSERT ON usage_entries BEGIN SELECT RAISE(ABORT, 'fixture failure'); END;");
    tick(&f, lease - 1).await;
    let pending = store
        .reserve_gemini_renewal(&row.usage.record_id, lease - 1)
        .unwrap();
    tick(&f, lease).await;
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert!(!f.vendor.row().terminal);
    assert_eq!(f.budget.asked().len(), 1);

    let mut renewed = pending.admission.clone();
    renewed.pin.admission_valid_until_ms = lease + EXTENDED_TTL;
    renewed.pin.lease_valid_until_ms = lease + EXTENDED_TTL;
    store
        .update_gemini_admission(
            &row.usage.record_id,
            renewed,
            binding(&pending).renewal_attempt,
            lease,
        )
        .unwrap();
    sql("DROP TRIGGER fail_end");
    tick(&f, lease + 1_000).await;
    f.budget.wait_for_calls(2).await;
    assert_eq!(f.budget.asked()[1]["hold_id"], HOLD);
    tick(&f, NOW + 90_000).await;
    f.budget.wait_for_calls(3).await;
    assert!(!f.vendor.row().terminal);
    assert!(f.budget.releases.lock().unwrap().is_empty());
    assert!(end(&f).await.failure.is_none());
    closed(&mut watch).await;
    torn_down(&f).await;
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn gemini_lapse_after_a_refused_renewal_names_routing_s_last_code() {
    for refused_before_attach in [false, true] {
        let f = TokenFixture::new(1, BudgetFake::new([allow(), allow(), allow()]));
        let pass = f.token(request()).await.unwrap();
        let refuse = || async {
            f.f.routing.refuse_renewals(true);
            assert_eq!(
                f.token(request()).await.unwrap_err().code,
                "routing_refused"
            );
            f.f.routing.refuse_renewals(false);
        };
        if refused_before_attach {
            refuse().await;
        }
        let mut watch = attach(&f, &pass).await;
        if !refused_before_attach {
            refuse().await;
        }
        let lease = f.vendor.row().admission.pin.lease_valid_until_ms;
        tick(&f, lease).await;
        let failure = closed(&mut watch).await.failure;
        let named = failure.clone().unwrap();
        assert_eq!(named.code, "routing_refused");
        assert_eq!(named.detail.unwrap()["routing_code"], "account_hold");
        assert_eq!(end(&f).await.failure, failure);
        f.f.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_refusal_before_a_granted_renewal_is_not_the_reason_of_a_later_lapse() {
    let f = TokenFixture::new(1, BudgetFake::new([allow(), allow(), allow()]));
    let pass = f.token(request()).await.unwrap();
    let mut watch = attach(&f, &pass).await;
    f.f.routing.refuse_renewals(true);
    f.token(request()).await.unwrap_err();
    f.f.routing.refuse_renewals(false);
    f.token(request()).await.unwrap();
    let lease = f.vendor.row().admission.pin.lease_valid_until_ms;
    tick(&f, lease).await;
    assert!(closed(&mut watch).await.failure.is_none());
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn gemini_repeats_rearm_the_lapse_timer_without_reattaching() {
    let f = TokenFixture::new(1, BudgetFake::new([allow(), allow(), allow(), allow()]));
    let mut pass = f.token(request()).await.unwrap();
    let mut watch = attach(&f, &pass).await;
    for sequence in 1..=7 {
        let now = f.f.calls.now();
        tick(&f, now + (pass.expires_at_ms - now) / 2).await;
        pass = f.token(request()).await.unwrap();
        assert_eq!(pass.interaction_id.as_deref(), Some(INTERACTION));
        let row = f.vendor.row();
        assert_eq!(row.renewal_sequence, sequence);
        assert_eq!(
            row.admission.pin.lease_valid_until_ms,
            f.f.calls.now() + EXTENDED_TTL
        );
        assert!(watch.events.try_recv().is_err());
        assert_eq!(f.lane.in_use(), 1);
    }
    assert!(f.f.calls.now() > NOW + EXTENDED_TTL);
    assert_eq!(f.vendor.creates.load(Ordering::SeqCst), 1);
    assert_eq!(count_route(&f.f.routing, "admission_started"), 1);
    assert!(end(&f).await.failure.is_none());
    closed(&mut watch).await;
    torn_down(&f).await;
    f.f.calls.shutdown().await;
}

#[tokio::test]
async fn gemini_terminal_transaction_rolls_back_final_reports_answer_and_duties_on_feed_error() {
    let f = TokenFixture::new(1, BudgetFake::new([allow()]));
    let pass = f.token(request()).await.unwrap();
    let mut watch = attach(&f, &pass).await;
    let row = f.vendor.row();
    let store = &f.f.calls.store;
    let mut initial = probe(1);
    initial.usage[0]["usage"]["total_thought_tokens"] = json!(1000);
    assert!(store
        .apply_gemini_report(&row.usage.record_id, initial, NOW)
        .unwrap());
    let mut conflict = probe(1);
    conflict.usage[0]["usage"]["total_thought_tokens"] = json!(100);
    let later_status = CallReportBody::new(
        3,
        vec![
            json!({"event_type":"interaction.status_update", "usage": {"total_thought_tokens": 9}}),
        ],
        vec![],
        vec![],
    );
    let request = CallEndedRequest::new(CALL.into()).with_final_report(FinalReport::new(vec![
        later_status,
        conflict,
        probe(2),
    ]));
    let sql = |statement| {
        f.f.calls
            .inputs
            .store
            .lock()
            .unwrap()
            .connection()
            .execute_batch(statement)
            .unwrap()
    };
    sql("CREATE TRIGGER reject_gemini_usage BEFORE INSERT ON usage_entries BEGIN SELECT RAISE(FAIL, 'fixture failure'); END;");
    assert!(f.f.calls.ended(PRINCIPAL, request.clone()).await.is_err());
    assert!(store.call_ended_answer(PRINCIPAL, CALL).unwrap().is_none());
    assert!(!f.vendor.row().terminal);
    assert_eq!(binding(&f.vendor.row()).reports.len(), 1);
    assert!(binding(&f.vendor.row()).voice_cleanup.is_none());
    assert_eq!(f.usage_count(), 0);
    assert_eq!(f.lane.in_use(), 1);
    assert!(watch.events.try_recv().is_err());
    sql("DROP TRIGGER reject_gemini_usage");

    let answer = f.f.calls.ended(PRINCIPAL, request).await.unwrap();
    closed(&mut watch).await;
    let row = f.vendor.row();
    let binding = binding(&row);
    assert_eq!(
        binding
            .reports
            .iter()
            .map(|report| report.seq)
            .collect::<Vec<_>>(),
        [1, 2, 3]
    );
    assert_eq!(
        binding.reports[0].usage[0]["usage"]["total_thought_tokens"],
        1000
    );
    assert_eq!(counts(&row.usage.measurements), PROBE_COUNTS);
    assert!(!row.usage.incomplete);
    assert_eq!(row.usage.provider, "google");
    assert_eq!(row.usage.model, "gemini-live-1");
    assert_eq!(row.usage.call_id.as_deref(), Some(CALL));
    assert_eq!(row.usage.decision_id.as_deref(), Some("invented-decision"));
    assert_eq!(
        row.usage.auth_method,
        Some(cortexkit_role_media::usage::AuthMethod::ApiKey)
    );
    let duties = binding.voice_cleanup.as_ref().unwrap();
    assert!(duties.transcript_pending && duties.lease_end_pending && duties.purge_pending);
    assert_eq!(end(&f).await, answer);
    torn_down(&f).await;
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn gemini_lapse_that_was_not_saved_is_saved_a_second_later_whatever_the_renewal_wait_is() {
    let mut f = TokenFixture::new(1, BudgetFake::new([allow(), allow(), allow(), allow()]));
    let calls = Arc::get_mut(&mut f.f.calls).unwrap();
    calls.inputs.config.renewal_retry_ms = 600_000;
    let pass = f.token(request()).await.unwrap();
    let mut watch = attach(&f, &pass).await;
    let sql = |statement| {
        let store = f.f.calls.inputs.store.lock().unwrap();
        store.connection().execute_batch(statement).unwrap();
    };
    sql("CREATE TRIGGER fail_end BEFORE INSERT ON usage_entries BEGIN SELECT RAISE(ABORT, 'invented failure'); END;");
    tick(&f, f.vendor.row().admission.pin.lease_valid_until_ms).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!f.vendor.row().terminal);
    assert_eq!(f.lane.in_use(), 1);
    sql("DROP TRIGGER fail_end");
    // `closed` stops waiting long before the renewal wait would end.
    closed(&mut watch).await;
    torn_down(&f).await;
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_duplex_call_is_not_billed_for_more_seconds_than_it_lasted() {
    // The phone reports 88 seconds of sound, 69 of them with the camera on.
    for (lasted_ms, sound, camera, incomplete) in
        [(84_000, "88", "69", false), (60_500, "65.5", "65.5", true)]
    {
        let model = LiveModel::Duplex1;
        let f = TokenFixture::for_model(model, 1, BudgetFake::new([allow(), allow(), allow()]));
        let pass = f.token(request_for(model)).await.unwrap();
        attach(&f, &pass).await;
        tick(&f, NOW + lasted_ms).await;
        let (report, billed) = probe_for(model, 1);
        let request =
            CallEndedRequest::new(CALL.into()).with_final_report(FinalReport::new(vec![report]));
        f.f.calls.ended(PRINCIPAL, request).await.unwrap();
        let usage = f.vendor.row().usage;
        assert_eq!(
            counts(&usage.measurements)[..2],
            [("input_audio", sound), ("input_video", camera)]
        );
        assert_eq!(counts(&usage.measurements)[2..], billed[2..]);
        assert!(usage
            .measurements
            .iter()
            .all(|m| m.source == cortexkit_role_media::usage::Source::VendorReply));
        assert_eq!(usage.incomplete, incomplete);
        f.f.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn five_minutes_without_a_word_a_tool_call_or_an_answer_end_a_call() {
    const SILENCE: u64 = 300_000;
    let f = TokenFixture::new(1, BudgetFake::new((0..30).map(|_| allow())));
    f.f.routing.set_admission_ttl_ms(10 * SILENCE);
    let pass = f.token(request()).await.unwrap();
    let mut watch = attach(&f, &pass).await;
    let report = |seq, usage, lines: &[&str]| {
        let line = |id: &&str| {
            TranscriptLine::new((*id).into(), TranscriptSpeaker::Person, "Hello.".into())
        };
        let lines = lines.iter().map(line).collect();
        let request = CallReportRequest::new(CALL.into(), seq, usage, lines, vec![]);
        f.f.calls.gemini_call_report(PRINCIPAL, request).unwrap();
    };

    // Each of these puts the end off by five minutes from then on.
    tick(&f, NOW + 200_000).await;
    report(1, vec![], &["line-1"]);
    tick(&f, NOW + 400_000).await;
    assert!(!f.vendor.row().terminal);
    let tool = ToolCallRequest::new(
        CALL.into(),
        "tool-1".into(),
        WatchTool::new("wait_for_user"),
        json!({}),
        0,
    );
    f.f.calls.gemini_tool_call(PRINCIPAL, tool).await.unwrap();
    tick(&f, NOW + 600_000).await;
    assert!(!f.vendor.row().terminal);
    let live =
        f.f.calls
            .gemini_live
            .lock()
            .unwrap()
            .values()
            .next()
            .unwrap()
            .clone();
    live.reports.lock().unwrap().reply_targets.insert(
        "invented-send".into(),
        (AGENT.into(), "invented-head".into()),
    );
    let reply = json!({
        "agent_id":AGENT, "session":"invented-head", "send_id":"invented-send",
        "mid":"invented-mid", "call_key":"invented-reply", "text":"Done.",
        "has_media":false, "level":"chat"
    });
    let reply = serde_json::from_value(reply).unwrap();
    assert_eq!(f.f.calls.voice_reply(reply), "accepted");
    assert_eq!(
        watch.events.recv().await.unwrap().event_type,
        WatchType::Say
    );

    // Reports go on while nobody speaks, and a line can come twice.
    tick(&f, NOW + 850_000).await;
    let running =
        json!({"event_type":"interaction.status_update","usage":{"total_input_tokens":1}});
    report(2, vec![running], &["line-1"]);
    tick(&f, NOW + 600_000 + SILENCE - 1).await;
    assert!(!f.vendor.row().terminal);
    tick(&f, NOW + 600_000 + SILENCE).await;
    assert!(closed(&mut watch).await.failure.is_none());
    assert!(end(&f).await.failure.is_none());
    let row = f.vendor.row();
    assert_eq!(row.usage.finished_at_ms, NOW + 600_000 + SILENCE);
    assert_eq!(counts(&row.usage.measurements), [("input", "1")]);
    torn_down(&f).await;
    f.f.calls.shutdown().await;
}

struct LateRenewal {
    delegate: RoutingPeerFake,
    store: RealtimeStore,
    move_account: bool,
    entered: Notify,
    resume: Notify,
    start_attempts: Mutex<Vec<Value>>,
    release: Mutex<Vec<AccountForAnswer>>,
}

impl LateRenewal {
    fn install(f: &mut TokenFixture, move_account: bool) -> Arc<Self> {
        let route = Arc::new(Self {
            delegate: RoutingPeerFake::new(f.f.routing.clone()),
            store: RealtimeStore::new(f.f.calls.inputs.store.clone()),
            move_account,
            entered: Notify::new(),
            resume: Notify::new(),
            start_attempts: Mutex::default(),
            release: Mutex::default(),
        });
        let inputs = &mut Arc::get_mut(&mut f.f.calls).unwrap().inputs;
        inputs.routing = Arc::new(RoutingClient::new(route.clone()));
        inputs.config.renewal_retry_ms = 25;
        route
    }
}

#[async_trait]
impl PeerTransport for LateRenewal {
    async fn call(&self, method: &str, body: Value) -> Result<Vec<u8>, PeerError> {
        if method == "route.account_observe" && body["kind"] == "admission_started" {
            let mut attempts = self.start_attempts.lock().unwrap();
            attempts.push(body.clone());
            if attempts.len() == 1 {
                return Err(PeerError::Unavailable);
            }
        }
        if method == "route.account_observe" && body["kind"] == "run_finished" {
            let current = self
                .store
                .gemini_binding(PRINCIPAL, CALL)
                .unwrap()
                .unwrap()
                .admission;
            assert_eq!(body["admission_id"], current.admission.id);
            self.release.lock().unwrap().push(current);
        }
        if method == "route.account_for"
            && body["mode"] == "renew"
            && body["admission_id"].as_str().unwrap().ends_with("/renew/1")
        {
            self.entered.notify_one();
            self.resume.notified().await;
            if self.move_account {
                let mut answer = self
                    .store
                    .gemini_binding(PRINCIPAL, CALL)
                    .unwrap()
                    .unwrap()
                    .admission;
                answer.account.account_id = "invented-other-account".into();
                return cortexkit_role_routing::wire::reply_body(&answer)
                    .map_err(|_| PeerError::InvalidReply);
            }
        }
        self.delegate.call(method, body).await
    }
}

#[tokio::test(start_paused = true)]
async fn gemini_end_waits_only_for_routing_release_to_reconcile_a_late_renewal() {
    for (spend, move_account) in [(false, false), (true, false), (false, true)] {
        let pending = Verdict::Pending {
            limit: limit(),
            card_id: "invented-card".into(),
        };
        let mut f = TokenFixture::new(1, BudgetFake::new([allow(), pending.clone(), pending]));
        let route = LateRenewal::install(&mut f, move_account);
        let pass = f.token(request()).await.unwrap();
        let mut watch = attach(&f, &pass).await;
        until(|| route.start_attempts.lock().unwrap().len() == 2).await;
        {
            let attempts = route.start_attempts.lock().unwrap();
            assert_eq!(attempts[0], attempts[1]);
        }
        if spend {
            tick(&f, NOW + 59_999).await;
            f.budget.wait_for_calls(2).await;
        }
        let prior = f.vendor.row();
        let mut report = probe(9);
        if spend {
            report.usage[0]["event_type"] = json!("interaction.status_update");
        }
        assert!(f
            .f
            .calls
            .store
            .apply_gemini_report(&prior.usage.record_id, report, f.f.calls.now())
            .unwrap());
        let mut repeat = Box::pin(f.token(request()));
        assert!(futures_util::poll!(&mut repeat).is_pending());
        tokio::time::timeout(Duration::from_secs(2), route.entered.notified())
            .await
            .unwrap();

        if spend {
            tick(&f, NOW + 60_000).await;
        } else {
            assert!(end(&f).await.failure.is_none());
        }
        let event = closed(&mut watch).await;
        assert_eq!(
            event.failure.as_ref().map(|failure| failure.code.as_str()),
            spend.then_some("spend_limit_reached")
        );
        assert_eq!(f.lane.in_use(), 0);
        assert_eq!(f.usage_count(), 1);
        let questions = f.budget.asked();
        assert_eq!(questions.len(), if spend { 3 } else { 1 });
        if spend {
            assert_eq!(questions[1], questions[2]);
        }
        assert_eq!(counts(&f.vendor.row().usage.measurements), PROBE_COUNTS);
        assert_eq!(f.vendor.row().usage.incomplete, spend);
        assert!(route.release.lock().unwrap().is_empty());
        assert_eq!(f.forks("session.fork_end"), 0);
        route.resume.notify_one();
        assert_eq!(repeat.await.unwrap_err().code, "call_id_reuse");
        assert_eq!(f.vendor.mint_lifetimes.lock().unwrap().len(), 1);
        torn_down(&f).await;
        {
            let released = route.release.lock().unwrap();
            assert_eq!(released.len(), 1);
            assert_eq!(released[0].admission.id, prior.admission.admission.id);
            assert_eq!(released[0].pin == prior.admission.pin, move_account);
            assert_eq!(released[0].account, prior.admission.account);
        }
        assert_eq!(end(&f).await.failure, event.failure);
        f.f.calls.shutdown().await;
    }
}

#[tokio::test]
async fn gemini_late_remint_is_revoked_without_reopening_committed_teardown() {
    for model in LiveModel::ALL {
        gemini_late_remint_is_revoked_without_reopening_committed_teardown_on(model).await;
    }
}

async fn gemini_late_remint_is_revoked_without_reopening_committed_teardown_on(model: LiveModel) {
    let mut f = TokenFixture::for_model(model, 1, BudgetFake::new([allow()]));
    let vendor = CountRevokes::install(&mut f);
    let pass = f.token(request_for(model)).await.unwrap();
    let mut watch = attach(&f, &pass).await;
    f.vendor.hold_mint.store(true, Ordering::SeqCst);
    let mut repeat = Box::pin(f.token(request_for(model)));
    assert!(futures_util::poll!(&mut repeat).is_pending());
    tokio::time::timeout(Duration::from_secs(2), f.vendor.mint_entered.notified())
        .await
        .unwrap();
    let answer = end(&f).await;
    closed(&mut watch).await;
    // Neither the release nor the fork end is held behind a vendor mint.
    torn_down(&f).await;
    assert_eq!(vendor.revokes.load(Ordering::SeqCst), 1);
    f.vendor.mint_release.notify_one();
    assert_eq!(repeat.await.unwrap_err().code, "call_id_reuse");
    assert_eq!(f.vendor.mint_lifetimes.lock().unwrap().len(), 2);
    torn_down(&f).await;
    assert_eq!(vendor.revokes.load(Ordering::SeqCst), 2);
    assert_eq!(end(&f).await, answer);
    f.f.calls.shutdown().await;
}

#[tokio::test]
async fn gemini_restart_commits_returned_attached_record_with_the_same_usage_reader() {
    let f = TokenFixture::new(1, BudgetFake::new([allow()]));
    let pass = f.token(request()).await.unwrap();
    attach(&f, &pass).await;
    let row = f.vendor.row();
    let store = &f.f.calls.store;
    assert!(store
        .apply_gemini_report(&row.usage.record_id, probe(9), NOW)
        .unwrap());
    let mut older = probe(2);
    older.usage[0]["usage"]["total_thought_tokens"] = json!(1);
    assert!(store
        .apply_gemini_report(&row.usage.record_id, older, NOW)
        .unwrap());
    f.f.calls.shutdown().await;

    let mut records = store.recover(NOW).unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(f.usage_count(), 0);
    let record = records.pop().unwrap();
    assert!(!record.terminal);
    let answer =
        f.f.calls
            .commit_gemini_end(&record, GeminiEnd::Restart)
            .unwrap()
            .unwrap();
    assert_eq!(answer.failure.as_ref().unwrap().code, "module_restarted");
    let watch =
        f.f.calls
            .watch(PRINCIPAL, WatchRequest::new(CALL.into()))
            .unwrap();
    assert_eq!(watch.initial.event_type, WatchType::Ended);
    assert_eq!(watch.initial.failure, answer.failure);
    let after = f.vendor.row();
    assert_eq!(counts(&after.usage.measurements), PROBE_COUNTS);
    assert!(!after.usage.incomplete);
    assert_eq!(end(&f).await, answer);
    torn_down(&f).await;
    f.f.calls.shutdown().await;
}
