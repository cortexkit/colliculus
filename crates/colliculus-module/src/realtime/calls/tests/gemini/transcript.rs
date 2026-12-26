use super::{
    super::*,
    binding::binding,
    front::{request_for, LiveFixture, AGENT, CALL, PRINCIPAL},
    reports::attach,
    token::{allow, count_route, TokenFixture, Vendor},
    tools::runner,
};
use crate::{
    budget::tests::Fake as BudgetFake,
    peers::fake::{RunnerFake, RunnerReply},
};
use colliculus_core::realtime::{GeminiEnd, GeminiHandOffAttempt, GeminiHandOffState as State};
use colliculus_engines::gemini_live::{
    CancelOutcome, CreateError, CreateRequest, GeminiLiveEngine, InteractionRequest, LiveModel,
    MintedPass, PassLifetime, RevokeId,
};

const PERSON: &str = "Please file the garden plan.";
const VOICE: &str = "I can pass that on.";

fn fixture() -> (TokenFixture, RunnerFake) {
    let mut f = TokenFixture::new(1, BudgetFake::new([allow()]));
    Arc::get_mut(&mut f.f.calls)
        .unwrap()
        .inputs
        .config
        .vendor_timeout_s = 5;
    let runner = scripted_runner(&mut f);
    (f, runner)
}

fn scripted_runner(f: &mut TokenFixture) -> RunnerFake {
    let runner = runner(f, vec![], true);
    f.f.inputs.script(
        "head_reader.end",
        vec![Ok(json!({"result":{"ended":true}}))],
    );
    runner.script(
        "session.fork_end",
        vec![RunnerReply::Refused(json!({"code":"unknown_fork"}))],
    );
    runner
}

fn report(f: &TokenFixture) {
    let ack = f
        .f
        .calls
        .gemini_call_report(
            PRINCIPAL,
            CallReportRequest::new(
                CALL.into(),
                1,
                vec![],
                vec![
                    TranscriptLine::new("line-a".into(), TranscriptSpeaker::Person, PERSON.into()),
                    TranscriptLine::new("line-b".into(), TranscriptSpeaker::Voice, VOICE.into()),
                ],
                vec!["say-a".into()],
            ),
        )
        .unwrap();
    assert_eq!(ack.acked_seq, 1);
}

fn pending() -> RunnerReply {
    RunnerReply::Answer(json!({"state":"pending"}))
}

fn arrived() -> RunnerReply {
    RunnerReply::Answer(json!({"state":"active"}))
}

fn host_refused() -> RunnerReply {
    RunnerReply::Answer(
        json!({"state":"not_delivered","reason":cortexkit_role_llm_runner::send::REASON_HOST_REFUSED}),
    )
}

fn held(entered: &Arc<Notify>, release: &Arc<Notify>, reply: RunnerReply) -> RunnerReply {
    RunnerReply::Held {
        entered: entered.clone(),
        release: release.clone(),
        reply: Box::new(reply),
    }
}

async fn handoff(calls: Arc<Calls>) -> ToolCallAnswer {
    calls
        .gemini_tool_call(
            PRINCIPAL,
            ToolCallRequest::new(
                CALL.into(),
                "tool-a".into(),
                WatchTool::HandOff,
                json!({}),
                0,
            ),
        )
        .await
        .unwrap()
}

async fn end(f: &TokenFixture) -> CallEndedAnswer {
    f.f.calls
        .ended(PRINCIPAL, CallEndedRequest::new(CALL.into()))
        .await
        .unwrap()
}

fn sends(runner: &RunnerFake) -> Vec<Value> {
    runner
        .calls()
        .into_iter()
        .filter(|call| call.method == "session.send")
        .map(|call| call.params)
        .collect()
}

fn statuses(runner: &RunnerFake) -> Vec<Value> {
    runner
        .calls()
        .into_iter()
        .filter(|call| call.method == "session.send_status")
        .map(|call| call.params)
        .collect()
}

fn lease_ends(f: &TokenFixture) -> Vec<Value> {
    f.f.inputs
        .calls()
        .into_iter()
        .filter(|call| call.method == "head_reader.end")
        .map(|call| call.params)
        .collect()
}

fn assert_purged(record: &Record) {
    let bound = binding(record);
    assert!(bound.voice_cleanup.is_none());
    assert_eq!(bound.reports[0].seq, 1);
    assert_eq!(bound.reports[0].said, ["say-a"]);
    assert_eq!(bound.reports[0].transcript[0].line_id, "line-a");
    assert!(bound
        .reports
        .iter()
        .flat_map(|report| &report.transcript)
        .all(|line| line.text.is_empty()));
    let blob = serde_json::to_string(record).unwrap();
    assert!(!blob.contains(PERSON));
    assert!(!blob.contains(VOICE));
}

async fn until(bound: Duration, mut condition: impl FnMut() -> bool) {
    tokio::time::timeout(bound, async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test(start_paused = true)]
async fn gemini_transcript_freezes_a_pending_handoff_before_sending_and_purges_even_on_refusal() {
    let (mut f, runner) = fixture();
    let display = RunnerFake::new();
    let front = Arc::get_mut(&mut f.f.calls).unwrap().front.as_mut();
    front.unwrap().notice_display = Arc::new(display.clone());
    attach(&f).await;
    report(&f);
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    runner.script(
        "session.send",
        vec![pending(), held(&entered, &release, host_refused())],
    );
    assert!(!handoff(f.f.calls.clone()).await.is_error);
    let now = tokio::time::Instant::now();
    let ended = end(&f).await;
    tokio::time::timeout(Duration::from_secs(1), entered.notified())
        .await
        .unwrap();
    assert_eq!(
        binding(&f.vendor.row()).handoffs[0].state,
        State::Unconfirmed
    );
    assert_eq!(
        binding(&f.vendor.row()).reports[0].transcript[0].text,
        PERSON
    );
    assert!(lease_ends(&f).is_empty());

    // The head would now definitively refuse the hand-off if polled.
    runner.script("session.send_status", vec![host_refused()]);
    let bound = f.f.calls.timeout();
    tokio::time::advance((bound / 2).min(Duration::from_secs(3))).await;
    assert!(statuses(&runner).is_empty());
    release.notify_one();
    until(bound.saturating_sub(now.elapsed()), || {
        !f.vendor.row().cleanup_pending
    })
    .await;

    let sent = sends(&runner);
    assert_eq!(sent.len(), 2);
    let cards: Vec<Value> = display
        .calls()
        .into_iter()
        .map(|call| call.params)
        .filter(|params| params["body"]["view"] == "call:1")
        .collect();
    assert_eq!(cards.len(), 1);
    assert_eq!(cards[0]["send_id"], sent[1]["send_id"]);
    let usage = f.vendor.row().usage;
    assert_eq!(
        cards[0]["body"]["data"],
        json!({
            "call_id": CALL,
            "started_at_ms": usage.started_at_ms,
            "duration_ms": usage.finished_at_ms - usage.started_at_ms,
            "lines": [{"who": "person", "text": PERSON}, {"who": "fonso", "text": VOICE}],
            "omitted_lines": 0,
            "passed_on": [sent[0]["send_id"]],
        })
    );
    let text = sent[1]["prompt"].as_str().unwrap();
    // Accepted is not arrived: the runner may still refuse it.
    assert!(text.contains(&format!("> the person [not confirmed]: {PERSON}")));
    assert!(text.contains(&format!("> voice front: {VOICE}")));
    assert_eq!(sent[1]["delivery"], json!(["steer", "idle_start"]));
    assert_eq!(
        lease_ends(&f),
        [json!({"agent_id":AGENT,"purpose":"voice_front","call_id":CALL})]
    );
    assert_purged(&f.vendor.row());
    assert_eq!(end(&f).await, ended);
    tokio::time::advance(Duration::from_secs(10)).await;
    assert!(statuses(&runner).is_empty());
    assert_eq!(sends(&runner).len(), 2);
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn gemini_transcript_freezes_unconfirmed_when_a_send_outlives_the_vendor_timeout() {
    let (f, runner) = fixture();
    attach(&f).await;
    report(&f);
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    runner.script(
        "session.send",
        vec![held(&entered, &release, pending()), arrived()],
    );
    let tool = tokio::spawn(handoff(f.f.calls.clone()));
    tokio::time::timeout(Duration::from_secs(1), entered.notified())
        .await
        .unwrap();
    end(&f).await;
    let bound = f.f.calls.timeout();
    tokio::time::advance(bound - Duration::from_millis(1)).await;
    assert_eq!(sends(&runner).len(), 1);
    tokio::time::advance(Duration::from_millis(1)).await;
    until(Duration::from_secs(1), || !f.vendor.row().cleanup_pending).await;
    release.notify_one();
    assert!(tool.await.unwrap().is_error);
    let sent = sends(&runner);
    assert_eq!(sent.len(), 2);
    assert!(sent[1]["prompt"]
        .as_str()
        .unwrap()
        .contains(&format!("> the person [not confirmed]: {PERSON}")));
    let row = f.vendor.row();
    assert_eq!(binding(&row).handoffs[0].state, State::Unconfirmed);
    assert_eq!(binding(&row).handoffs[0].line_ids, ["line-a"]);
    assert!(statuses(&runner).is_empty());
    assert_purged(&row);
    f.f.calls.shutdown().await;
}

pub(super) fn restart(f: &TokenFixture, store: Arc<Mutex<Store>>) -> Arc<Calls> {
    let inputs = &f.f.calls.inputs;
    let calls = Calls::new(StreamInputs {
        store,
        clock: inputs.clock.clone(),
        routing: inputs.routing.clone(),
        vault: inputs.vault.clone(),
        catalog: inputs.catalog.clone(),
        declared: inputs.declared.clone(),
        rows: inputs.rows.clone(),
        config: inputs.config.clone(),
    })
    .unwrap()
    .with_voice_front(f.f.calls.front.clone())
    .with_budget(f.budget.client());
    *calls.gemini_adapter.lock().unwrap() = Some(f.vendor.clone());
    Arc::new(calls)
}

#[tokio::test(start_paused = true)]
async fn gemini_transcript_recovery_checks_each_attempt_at_its_recorded_head_without_resending() {
    let (mut f, head) = fixture();
    let display = display();
    let front = Arc::get_mut(&mut f.f.calls).unwrap().front.as_mut();
    front.unwrap().notice_display = Arc::new(display.clone());
    let next_head = RunnerFake::new();
    let original = head.clone();
    let next = next_head.clone();
    Arc::get_mut(&mut f.f.calls)
        .unwrap()
        .front
        .as_mut()
        .unwrap()
        .runner = Arc::new(move |target| {
        if target.session == "new-head" {
            next.client(Duration::from_secs(5))
        } else {
            original.client(Duration::from_secs(5))
        }
    });
    attach(&f).await;
    report(&f);
    let row = f.vendor.row();
    let record_id = &row.usage.record_id;
    let store = &f.f.calls.store;
    let now = f.f.calls.now();
    let (id, _) = store.claim_gemini_handoff(record_id, now).unwrap().unwrap();
    let original_head = row.forks[0].target.clone();
    let mut new_head = original_head.clone();
    new_head.session = "new-head".into();
    let retry = format!("{id}-r2");
    store
        .register_gemini_handoff_attempt(
            record_id,
            &id,
            GeminiHandOffAttempt {
                send_id: id.clone(),
                agent: AGENT.into(),
                head: original_head,
                accepted: false,
                on_its_way: false,
                failure: None,
            },
            now,
        )
        .unwrap();
    store
        .observe_gemini_handoff_attempt(record_id, &id, &id, Some("yield_refused"), now)
        .unwrap();
    store
        .register_gemini_handoff_attempt(
            record_id,
            &id,
            GeminiHandOffAttempt {
                send_id: retry.clone(),
                agent: AGENT.into(),
                head: new_head,
                accepted: false,
                on_its_way: false,
                failure: None,
            },
            now,
        )
        .unwrap();
    let (committed, _) = store
        .end_attached_gemini(record_id, GeminiEnd::Restart, now, |_, _| (vec![], true))
        .unwrap()
        .unwrap();
    f.f.calls.shutdown().await;

    head.script(
        "session.send_status",
        vec![RunnerReply::Refused(json!({"code":"unknown_send"}))],
    );
    head.script("session.send", vec![arrived()]);
    next_head.script("session.send_status", vec![arrived()]);
    let restarted = restart(&f, f.f.calls.inputs.store.clone());
    f.f.clock.0.store(
        now + 2 * restarted.timeout().as_millis() as u64,
        Ordering::SeqCst,
    );
    let recovered = restarted.store.recover(restarted.now()).unwrap();
    assert_eq!(recovered, std::slice::from_ref(&committed));
    restarted
        .recover_gemini_pending(committed, Some(f.vendor.clone()))
        .unwrap();
    until(restarted.timeout(), || !f.vendor.row().cleanup_pending).await;

    assert_eq!(statuses(&head), [json!({"send_id":id})]);
    assert_eq!(statuses(&next_head), [json!({"send_id":retry})]);
    assert!(sends(&next_head).is_empty());
    let sent = sends(&head);
    assert_eq!(sent.len(), 1);
    // The card names the attempt that arrived, not the one that was refused.
    let [card] = display.calls().try_into().unwrap();
    assert_eq!(card.params["send_id"], sent[0]["send_id"]);
    assert_eq!(card.params["body"]["data"]["passed_on"], json!([retry]));
    assert!(sent[0]["prompt"]
        .as_str()
        .unwrap()
        .contains(&format!("> the person [passed]: {PERSON}")));
    let row = f.vendor.row();
    assert_eq!(binding(&row).handoffs[0].state, State::Passed);
    assert_eq!(
        binding(&row).handoffs[0].attempts[0].failure.as_deref(),
        Some("yield_refused")
    );
    assert_eq!(
        binding(&row)
            .ended_answer
            .as_ref()
            .unwrap()
            .failure
            .as_ref()
            .unwrap()
            .code,
        "module_restarted"
    );
    assert_purged(&row);
    restarted.shutdown().await;
}

struct BusyCancel {
    vendor: Arc<Vendor>,
    busy: AtomicBool,
    revokes: AtomicUsize,
    cancels: AtomicUsize,
}

#[async_trait]
impl GeminiLiveEngine for BusyCancel {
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
        self.vendor.revoke(request, id).await?;
        self.revokes.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn cancel(
        &self,
        request: InteractionRequest<'_>,
    ) -> Result<CancelOutcome, EngineFailure> {
        self.cancels.fetch_add(1, Ordering::SeqCst);
        if self.busy.load(Ordering::SeqCst) {
            Ok(CancelOutcome::Busy)
        } else {
            self.vendor.cancel(request).await
        }
    }
}

/// A runner that checks something before each end of a fork.
struct ForkEnds(RunnerFake, Arc<dyn Fn() + Send + Sync>);

#[async_trait]
impl crate::peers::PeerTransport for ForkEnds {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, crate::peers::PeerError> {
        if method == "session.fork_end" {
            (self.1)();
        }
        self.0.call(method, params).await
    }
}

#[tokio::test(start_paused = true)]
async fn gemini_transcript_purges_while_cancel_is_busy_and_restart_keeps_it_purged() {
    for model in LiveModel::ALL {
        gemini_transcript_purges_while_cancel_is_busy_and_restart_keeps_it_purged_on(model).await;
    }
}

async fn gemini_transcript_purges_while_cancel_is_busy_and_restart_keeps_it_purged_on(
    model: LiveModel,
) {
    std::fs::create_dir_all("target/scratch").unwrap();
    let temp = tempfile::tempdir_in("target/scratch").unwrap();
    let path = temp.path().join("transcript.sqlite");
    let budget = BudgetFake::new([allow()]);
    let live = LiveFixture::for_model(
        model,
        Some(13),
        budget.client(),
        Store::open(&path).unwrap(),
    );
    let mut f = TokenFixture::from_live(1, budget, live);
    let runner = scripted_runner(&mut f);
    let vendor = Arc::new(BusyCancel {
        vendor: f.vendor.clone(),
        busy: true.into(),
        revokes: 0.into(),
        cancels: 0.into(),
    });
    let setup = Arc::get_mut(&mut f.f.calls).unwrap();
    *setup.gemini_adapter.get_mut().unwrap() = Some(vendor.clone());
    let front = setup.front.as_mut().unwrap();
    let routing = f.f.routing.clone();
    let durable = RealtimeStore::new(setup.inputs.store.clone());
    let released = Arc::new(move || {
        let record = durable.gemini_binding(PRINCIPAL, CALL).unwrap().unwrap();
        assert!(
            record.admission_released,
            "fork end must wait for durable routing release"
        );
        assert_eq!(count_route(&routing, "run_finished"), 1);
    });
    let transport = runner.clone();
    front.runner = Arc::new(move |_| {
        let peer = ForkEnds(transport.clone(), released.clone());
        crate::peers::runner::RunnerClient::new(Arc::new(peer), Duration::from_secs(30))
    });
    attach(&f).await;
    f.token(request_for(model)).await.unwrap();
    assert_eq!(binding(&f.vendor.row()).passes.len(), 2);
    report(&f);
    runner.script("session.send", vec![host_refused(), arrived()]);
    assert!(handoff(f.f.calls.clone()).await.is_error);
    let done = CallReportBody::new(
        2,
        vec![json!({"event_type":"interaction.completed", "usage":{
            "total_thought_tokens": 9,
            // Duplex counts a report as a total only when it names the seconds.
            "total_audio_seconds": 0,
        }})],
        vec![],
        vec![],
    );
    let request =
        CallEndedRequest::new(CALL.into()).with_final_report(FinalReport::new(vec![done]));
    let answer = f.f.calls.ended(PRINCIPAL, request).await.unwrap();
    until(Duration::from_secs(2), || {
        let row = f.vendor.row();
        let bound = binding(&row);
        bound.voice_cleanup.is_none()
            && row.forks.is_empty()
            && bound.passes.is_empty()
            && bound
                .cancel
                .is_some_and(|cancel| cancel.next_attempt_at_ms > cancel.window_start_ms)
    })
    .await;

    let sent = sends(&runner);
    assert_eq!(sent.len(), 2);
    assert!(sent[1]["prompt"]
        .as_str()
        .unwrap()
        .contains(&format!("> the person [not passed]: {PERSON}")));
    let row = f.vendor.row();
    assert_eq!(answer.status, CallStatus::Ended);
    assert_eq!(binding(&row).ended_answer.as_ref(), Some(&answer));
    assert_eq!(binding(&row).handoffs[0].state, State::Failed);
    assert_eq!(row.usage.measurements[0].quantity, "9");
    assert!(!row.usage.incomplete);
    assert!(row.admission_released);
    assert_eq!(f.usage_count(), 1);
    assert_eq!(vendor.revokes.load(Ordering::SeqCst), 2);
    assert_eq!(vendor.cancels.load(Ordering::SeqCst), 1);
    assert_eq!(count_route(&f.f.routing, "run_finished"), 1);
    assert_eq!(
        runner
            .calls()
            .iter()
            .filter(|call| call.method == "session.fork_end")
            .count(),
        1
    );
    assert_eq!(lease_ends(&f).len(), 1);
    assert_purged(&row);

    vendor.busy.store(false, Ordering::SeqCst);
    f.f.clock.0.store(
        binding(&row).cancel.unwrap().next_attempt_at_ms,
        Ordering::SeqCst,
    );
    tokio::time::advance(Duration::from_secs(30)).await;
    until(Duration::from_secs(2), || !f.vendor.row().cleanup_pending).await;
    assert_eq!(vendor.cancels.load(Ordering::SeqCst), 2);
    f.f.calls.shutdown().await;

    let restarted = restart(&f, Arc::new(Mutex::new(Store::open(&path).unwrap())));
    assert!(restarted.store.recover(restarted.now()).unwrap().is_empty());
    assert_eq!(
        restarted
            .ended(PRINCIPAL, CallEndedRequest::new(CALL.into()))
            .await
            .unwrap(),
        answer
    );
    let row = restarted
        .store
        .gemini_binding(PRINCIPAL, CALL)
        .unwrap()
        .unwrap();
    assert_eq!(row.usage.measurements[0].quantity, "9");
    assert_purged(&row);
    assert_eq!(vendor.cancels.load(Ordering::SeqCst), 2);
    assert_eq!(lease_ends(&f).len(), 1);
    assert_eq!(sends(&runner).len(), 2);
    restarted.shutdown().await;
}

/// Moves the clock on and lets everything that is due by then happen.
async fn later(f: &TokenFixture, ms: u64) {
    f.f.clock.0.fetch_add(ms, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_secs(2)).await;
}

/// The message was never handed to a host, for example because it restarted.
fn dropped() -> RunnerReply {
    RunnerReply::Answer(json!({"state":"not_delivered","reason":"handover_failed"}))
}

#[tokio::test(start_paused = true)]
async fn gemini_message_that_a_restarting_host_dropped_is_sent_once_more_within_the_lease() {
    for restarts in [false, true] {
        let (f, runner) = fixture();
        attach(&f).await;
        report(&f);
        runner.script("session.send", vec![pending(), arrived()]);
        runner.script("session.send_status", vec![dropped(), dropped()]);
        end(&f).await;
        later(&f, 0).await;
        assert_eq!(sends(&runner).len(), 1);
        // Only the message is left, and it keeps the call's texts and its lease.
        assert!(lease_ends(&f).is_empty());
        let row = f.vendor.row();
        assert!(row.admission_released && row.forks.is_empty());
        assert!(row.end_message.is_some());

        later(&f, 5_000).await;
        assert_eq!(statuses(&runner).len(), 1);
        let mut calls = f.f.calls.clone();
        if restarts {
            calls.shutdown().await;
            calls = restart(&f, calls.inputs.store.clone());
            calls.recover().await.unwrap();
            later(&f, 0).await;
            assert_eq!(statuses(&runner).len(), 2);
        }
        later(&f, 4_999).await;
        assert_eq!(sends(&runner).len(), 1);
        assert!(lease_ends(&f).is_empty());
        later(&f, 1).await;
        let sent = sends(&runner);
        assert_eq!(sent.len(), 2);
        let first = sent[0]["send_id"].as_str().unwrap();
        assert!(first.ends_with("-end"));
        assert_eq!(sent[1]["send_id"], format!("{first}-2"));
        assert_eq!(sent[0]["prompt"], sent[1]["prompt"]);
        assert_purged(&f.vendor.row());
        assert!(f.vendor.row().end_message.is_none());
        assert_eq!(lease_ends(&f).len(), 1);
        calls.shutdown().await;
        f.f.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn gemini_message_of_unknown_fate_is_not_repeated_and_one_nobody_confirms_is_given_up() {
    let (f, runner) = fixture();
    attach(&f).await;
    report(&f);
    let unknown = json!({"state": "active", "delivered": {"as": "unknown"}});
    runner.script(
        "session.send",
        vec![RunnerReply::Answer(unknown), arrived()],
    );
    end(&f).await;
    later(&f, 0).await;
    assert_purged(&f.vendor.row());
    later(&f, 24 * 60 * 60_000).await;
    assert_eq!(sends(&runner).len(), 1);
    f.f.calls.shutdown().await;

    // The runner keeps it, but the agent never gets it.
    let (f, runner) = fixture();
    attach(&f).await;
    report(&f);
    runner.script("session.send", vec![pending()]);
    runner.script("session.send_status", (0..4).map(|_| pending()).collect());
    end(&f).await;
    later(&f, 0).await;
    for pause in [5_000, 10_000, 20_000, 40_000] {
        let kept = serde_json::to_string(&f.vendor.row()).unwrap();
        assert!(kept.contains(PERSON));
        assert!(lease_ends(&f).is_empty());
        later(&f, pause).await;
    }
    assert_eq!(statuses(&runner).len(), 4);
    assert_purged(&f.vendor.row());
    assert!(f.vendor.row().end_message.is_none());
    assert_eq!((sends(&runner).len(), lease_ends(&f).len()), (1, 1));
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn gemini_start_long_after_the_call_asks_nothing_and_deletes_the_texts() {
    let (f, runner) = fixture();
    attach(&f).await;
    report(&f);
    // A request that was still on its way when the module stopped.
    runner.script("session.send", vec![pending(), arrived()]);
    assert!(!handoff(f.f.calls.clone()).await.is_error);
    let id = f.vendor.row().usage.record_id;
    let now = f.f.calls.now();
    f.f.calls
        .store
        .end_attached_gemini(&id, GeminiEnd::Restart, now, |_, _| (vec![], true))
        .unwrap();
    f.f.calls.shutdown().await;
    let asked = statuses(&runner).len();
    f.f.clock.0.fetch_add(90_000, Ordering::SeqCst);
    let calls = restart(&f, f.f.calls.inputs.store.clone());
    calls.recover().await.unwrap();
    until(Duration::from_secs(3), || {
        binding(&f.vendor.row()).voice_cleanup.is_none()
    })
    .await;
    assert_eq!((sends(&runner).len(), statuses(&runner).len()), (1, asked));
    assert_purged(&f.vendor.row());
    assert_eq!(lease_ends(&f).len(), 1);
    calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn gemini_message_does_not_spend_its_time_waiting_for_a_request_nobody_answers() {
    let (mut f, runner) = fixture();
    let calls = Arc::get_mut(&mut f.f.calls).unwrap();
    calls.inputs.config.vendor_timeout_s = 300;
    attach(&f).await;
    report(&f);
    let entered = Arc::new(Notify::new());
    let never = Arc::new(Notify::new());
    runner.script(
        "session.send",
        vec![held(&entered, &never, pending()), arrived()],
    );
    let tool = tokio::spawn(handoff(f.f.calls.clone()));
    entered.notified().await;
    end(&f).await;
    // The runner's client would wait for its answer for half a minute.
    until(Duration::from_secs(12), || sends(&runner).len() == 2).await;
    assert!(sends(&runner)[1]["prompt"]
        .as_str()
        .unwrap()
        .contains(&format!("> the person [not confirmed]: {PERSON}")));
    assert!(tool.await.unwrap().is_error);
    f.f.calls.shutdown().await;
}

/// Before the message was kept on the record, only the session it was sent to was.
#[tokio::test(start_paused = true)]
async fn gemini_message_an_older_version_sent_is_asked_for_before_it_is_sent_again() {
    let (f, runner) = fixture();
    attach(&f).await;
    report(&f);
    let row = f.vendor.row();
    let store = &f.f.calls.store;
    let now = f.f.calls.now();
    store
        .end_attached_gemini(&row.usage.record_id, GeminiEnd::Restart, now, |_, _| {
            (vec![], true)
        })
        .unwrap();
    f.f.calls.shutdown().await;
    let raw = f.f.calls.inputs.store.clone();
    let target = json!(row.forks[0].target).to_string();
    raw.lock()
        .unwrap()
        .connection()
        .execute(
            "UPDATE realtime_records SET body=CAST(json_set(CAST(body AS TEXT),
             '$.work.Gemini.voice_cleanup.handoffs_frozen', json('true'),
             '$.work.Gemini.voice_cleanup.transcript_target', json(?1)) AS BLOB)",
            [target],
        )
        .unwrap();
    runner.script("session.send_status", vec![arrived()]);
    let calls = restart(&f, raw);
    calls.recover().await.unwrap();
    until(Duration::from_secs(3), || {
        binding(&f.vendor.row()).voice_cleanup.is_none()
    })
    .await;
    let [asked] = statuses(&runner).try_into().unwrap();
    assert!(asked["send_id"].as_str().unwrap().ends_with("-end"));
    assert!(sends(&runner).is_empty());
    assert_purged(&f.vendor.row());
    calls.shutdown().await;
}
