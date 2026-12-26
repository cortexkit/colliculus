use super::{
    super::*,
    attach::start,
    binding::binding,
    front::{request, request_for, AGENT, CALL, PRINCIPAL},
    token::{allow, count_route, TokenFixture, Vendor, HOLD, NOW},
    usage::{counts, probe, probe_for},
};
use crate::{
    budget::tests::Fake as BudgetFake,
    peers::fake::{RunnerFake, RunnerReply, VaultCall, VaultReply},
};
use colliculus_core::realtime::{GeminiHandOffAttempt, GeminiHandOffState, GeminiPendingEnd};
use colliculus_engines::gemini_live::{
    CancelOutcome, CreateError, CreateRequest, GeminiLiveEngine, InteractionRequest, LiveModel,
    MintedPass, PassLifetime, RevokeId,
};

const LINE: &str = "Please send the garden plan.";
const RETRY_MS: u64 = 30_000;

struct CleanupVendor {
    live: Arc<Vendor>,
    clock: Arc<TestClock>,
    passes: Mutex<Vec<RevokeId>>,
    cancels: Mutex<Vec<u64>>,
    busy_once: AtomicBool,
}

impl CleanupVendor {
    fn install(f: &TokenFixture, busy_once: bool) -> Arc<Self> {
        let vendor = Arc::new(Self {
            live: f.vendor.clone(),
            clock: f.f.clock.clone(),
            passes: Mutex::default(),
            cancels: Mutex::default(),
            busy_once: busy_once.into(),
        });
        *f.f.calls.gemini_adapter.lock().unwrap() = Some(vendor.clone());
        vendor
    }

    fn assert_revoked(&self, before: &Record) {
        let passes = self.passes.lock().unwrap();
        assert_eq!(passes.len(), binding(before).passes.len());
        for expected in &binding(before).passes {
            assert_eq!(
                passes
                    .iter()
                    .filter(|actual| actual.expose() == expected.revoke_suffix())
                    .count(),
                1,
                "each recorded pass must be revoked once"
            );
        }
    }
}

#[async_trait]
impl GeminiLiveEngine for CleanupVendor {
    async fn create(&self, request: CreateRequest<'_>) -> Result<String, CreateError> {
        self.live.create(request).await
    }

    async fn mint(
        &self,
        request: InteractionRequest<'_>,
        lifetime: PassLifetime,
    ) -> Result<MintedPass, EngineFailure> {
        self.live.mint(request, lifetime).await
    }

    async fn revoke(
        &self,
        request: InteractionRequest<'_>,
        id: &RevokeId,
    ) -> Result<(), EngineFailure> {
        self.live.revoke(request, id).await?;
        self.passes
            .lock()
            .unwrap()
            .push(RevokeId::from_suffix(id.expose()).unwrap());
        Ok(())
    }

    async fn cancel(
        &self,
        request: InteractionRequest<'_>,
    ) -> Result<CancelOutcome, EngineFailure> {
        self.live.cancel(request).await?;
        self.cancels.lock().unwrap().push(self.clock.now_ms());
        Ok(if self.busy_once.swap(false, Ordering::SeqCst) {
            CancelOutcome::Busy
        } else {
            CancelOutcome::Cancelled
        })
    }
}

fn restart(f: &TokenFixture, vendor: &Arc<CleanupVendor>) -> Arc<Calls> {
    let calls = &f.f.calls;
    let inputs = &calls.inputs;
    let service = Calls::new(StreamInputs {
        store: inputs.store.clone(),
        clock: inputs.clock.clone(),
        routing: inputs.routing.clone(),
        vault: inputs.vault.clone(),
        catalog: inputs.catalog.clone(),
        declared: inputs.declared.clone(),
        rows: inputs.rows.clone(),
        config: inputs.config.clone(),
    })
    .unwrap()
    .with_voice_front(calls.front.clone())
    .with_budget(f.budget.client());
    *service.gemini_adapter.lock().unwrap() = Some(vendor.clone());
    Arc::new(service)
}

fn report(calls: &Calls, seq: u64, usage: Vec<Value>) -> u64 {
    calls
        .gemini_call_report(
            PRINCIPAL,
            CallReportRequest::new(
                CALL.into(),
                seq,
                usage,
                vec![TranscriptLine::new(
                    "person-line".into(),
                    TranscriptSpeaker::Person,
                    LINE.into(),
                )],
                vec!["invented-say".into()],
            ),
        )
        .unwrap()
        .acked_seq
}

fn watch_ended(calls: &Calls, answer: &CallEndedAnswer, at_ms: u64) {
    let watch = calls
        .watch(PRINCIPAL, WatchRequest::new(CALL.into()))
        .unwrap();
    assert_eq!(watch.initial.event_type, WatchType::Ended);
    assert_eq!(watch.initial.failure, answer.failure);
    assert_eq!(watch.initial.call_id, CALL);
    assert_eq!(watch.initial.at_ms, at_ms);
    assert!(watch.replay.is_empty());
}

async fn assert_terminal_replay(calls: &Arc<Calls>, before: &Record) {
    let answer = binding(before).ended_answer.as_ref().unwrap();
    watch_ended(calls, answer, before.usage.finished_at_ms);
    assert_eq!(report(calls, 99, probe(99).usage), 99);
    let tool = calls
        .gemini_tool_call(
            PRINCIPAL,
            ToolCallRequest::new(
                CALL.into(),
                "late-tool".into(),
                WatchTool::new("wait_for_user"),
                json!({}),
                0,
            ),
        )
        .await
        .unwrap();
    assert!(tool.is_error);
    assert_eq!(
        calls
            .ended(PRINCIPAL, CallEndedRequest::new(CALL.into()))
            .await
            .unwrap(),
        *answer
    );
    assert_eq!(
        &calls
            .store
            .gemini_binding(PRINCIPAL, CALL)
            .unwrap()
            .unwrap(),
        before
    );
}

#[tokio::test(start_paused = true)]
async fn gemini_startup_ends_attached_calls_with_the_shared_usage_reader() {
    for (model, completed) in [
        (LiveModel::Live1, false),
        (LiveModel::Live1, true),
        (LiveModel::Duplex1, false),
        (LiveModel::Duplex1, true),
    ] {
        let f = TokenFixture::for_model(model, 1, BudgetFake::new([allow()]));
        let vendor = CleanupVendor::install(&f, true);
        let pass = f.token(request_for(model)).await.unwrap();
        f.f.calls
            .started(
                PRINCIPAL,
                start(&pass, pass.interaction_id.as_deref().unwrap()),
            )
            .await
            .unwrap();
        // The call lasts as long as the seconds that the Duplex report counts. Its
        // first pass has expired by then, so the phone has asked for another.
        let ended_at = NOW + 88_000;
        f.f.routing.advance_clock(ended_at - NOW);
        f.f.clock.0.store(ended_at, Ordering::SeqCst);
        f.token(request_for(model)).await.unwrap();
        let (report, billed) = probe_for(model, 9);
        let mut usage = report.usage;
        if !completed {
            usage[0]["event_type"] = json!("interaction.status_update");
        }
        f.f.calls
            .gemini_call_report(
                PRINCIPAL,
                CallReportRequest::new(CALL.into(), 9, usage, vec![], vec![]),
            )
            .unwrap();
        let before = f.vendor.row();
        assert!(!before.terminal);
        assert_eq!(f.usage_count(), 0);
        assert_eq!(f.lane.in_use(), 1);
        f.f.calls.shutdown().await;

        let calls = restart(&f, &vendor);
        calls.recover().await.unwrap();
        let committed = f.vendor.row();
        assert!(
            committed.terminal,
            "startup must commit before admitting callers"
        );
        assert_eq!(counts(&committed.usage.measurements), billed);
        assert_eq!(committed.usage.incomplete, !completed);
        assert_eq!(f.usage_count(), 1);
        let answer = binding(&committed).ended_answer.as_ref().unwrap();
        assert_eq!(answer.failure.as_ref().unwrap().code, "module_restarted");
        watch_ended(&calls, answer, ended_at);

        until(|| {
            let row = f.vendor.row();
            binding(&row).cancel.unwrap().next_attempt_at_ms == ended_at + RETRY_MS
                && row.forks.is_empty()
                && binding(&row).passes.is_empty()
        })
        .await;
        assert!(f.lane.acquire().is_ok());
        f.f.clock.0.store(ended_at + RETRY_MS, Ordering::SeqCst);
        tokio::time::advance(Duration::from_millis(RETRY_MS)).await;
        until(|| !f.vendor.row().cleanup_pending).await;
        assert_eq!(
            *vendor.cancels.lock().unwrap(),
            [ended_at, ended_at + RETRY_MS]
        );
        vendor.assert_revoked(&before);
        assert_eq!(count_route(&f.f.routing, "run_finished"), 1);
        assert_eq!(f.forks("session.fork_end"), 1);
        assert_eq!(*f.budget.releases.lock().unwrap(), [HOLD]);
        assert_eq!(f.usage_count(), 1);
        let cleaned = f.vendor.row();
        assert_eq!(binding(&cleaned).ended_answer.as_ref(), Some(answer));
        assert_terminal_replay(&calls, &cleaned).await;
        // The ended call can neither be attached again nor get another pass.
        let mut other = start(&pass, pass.interaction_id.as_deref().unwrap());
        other.token_ref = "invented-other-reference".into();
        assert_eq!(
            calls.started(PRINCIPAL, other).await.unwrap_err().code,
            "call_id_reuse"
        );
        assert_eq!(
            calls
                .token(PRINCIPAL, request(), &f.lane)
                .await
                .unwrap_err()
                .code,
            "call_id_reuse"
        );
        assert_eq!(f.usage_count(), 1);
        calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn gemini_startup_ends_pending_binding_with_recorded_credential_and_fork() {
    for model in LiveModel::ALL {
        gemini_startup_ends_pending_binding_with_recorded_credential_and_fork_on(model).await;
    }
}

async fn gemini_startup_ends_pending_binding_with_recorded_credential_and_fork_on(
    model: LiveModel,
) {
    let f = TokenFixture::for_model(model, 1, BudgetFake::new([allow()]));
    let vendor = CleanupVendor::install(&f, false);
    f.token(request_for(model)).await.unwrap();
    f.token(request_for(model)).await.unwrap();
    let before = f.vendor.row();
    assert_eq!(binding(&before).passes.len(), 2);
    assert_eq!(f.lane.in_use(), 1);
    f.f.calls.shutdown().await;

    let recorded = before.admission.account.credential_id.clone();
    let vault_before = f.f.vault.calls().len();
    f.f.vault.set_default_descriptor(KeyDescriptor::default());
    f.f.vault.script(
        &recorded,
        (0..3)
            .map(|_| {
                VaultReply::Described(ScopedCredential {
                    credential: cortexkit_claustrum_client::ResolvedCredential::new(
                        vec![],
                        "1".into(),
                        None,
                    ),
                    descriptor: KeyDescriptor {
                        hosts: Some(vec!["generativelanguage.googleapis.com".into()]),
                        auth: Some(AuthDescriptor {
                            header: "X-Fixture-Live".into(),
                            scheme: AuthScheme::Bearer,
                        }),
                        invalid_key: None,
                    },
                })
            })
            .collect(),
    );
    f.f.inputs.script(
        "runner_head.locate",
        vec![Ok(json!({"result": {
            "runner_module":"invented-runner", "harness":"invented-harness",
            "session":"moved-head", "residence_epoch":2
        }}))],
    );
    let calls = restart(&f, &vendor);
    let mut calls = Arc::try_unwrap(calls).ok().unwrap();
    let front = calls.front.as_mut().unwrap();
    let runner = front.runner.clone();
    let original = before.forks[0].target.clone();
    front.runner = Arc::new(move |target| {
        assert_eq!(target, &original);
        runner(target)
    });
    assert_eq!(
        front
            .directory
            .locate_head(AGENT)
            .await
            .unwrap()
            .unwrap()
            .session,
        "moved-head"
    );
    let calls = Arc::new(calls);
    calls.recover().await.unwrap();
    assert_eq!(
        binding(&f.vendor.row()).end_reason,
        Some(GeminiPendingEnd::ModuleRestarted)
    );
    for _ in 0..2 {
        let answer = calls
            .ended(PRINCIPAL, CallEndedRequest::new(CALL.into()))
            .await
            .unwrap();
        assert_eq!(answer.failure.unwrap().code, "module_restarted");
    }
    assert_eq!(
        calls
            .token(PRINCIPAL, request_for(model), &f.lane)
            .await
            .unwrap_err()
            .code,
        "call_id_reuse"
    );
    until(|| !f.vendor.row().cleanup_pending).await;
    vendor.assert_revoked(&before);
    assert_eq!(
        f.f.vault.calls()[vault_before..],
        vec![
            VaultCall::GetScoped {
                credential_id: recorded
            };
            3
        ]
    );
    assert_eq!(*vendor.cancels.lock().unwrap(), [NOW]);
    assert_eq!(count_route(&f.f.routing, "run_finished"), 1);
    assert_eq!(f.forks("session.fork_end"), 1);
    assert_eq!(*f.budget.releases.lock().unwrap(), [HOLD]);
    assert_eq!(f.usage_count(), 0);
    assert!(f.lane.acquire().is_ok());
    calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn gemini_startup_resumes_busy_cancel_without_releasing_a_lapsed_binding_twice() {
    for model in LiveModel::ALL {
        gemini_startup_resumes_busy_cancel_without_releasing_a_lapsed_binding_twice_on(model).await;
    }
}

async fn gemini_startup_resumes_busy_cancel_without_releasing_a_lapsed_binding_twice_on(
    model: LiveModel,
) {
    let f = TokenFixture::for_model(model, 1, BudgetFake::new([allow()]));
    let vendor = CleanupVendor::install(&f, true);
    f.f.routing.set_admission_ttl_ms(40_497);
    let pass = f.token(request_for(model)).await.unwrap();
    let bound = f.vendor.row().admission.pin.admission_valid_until_ms;
    assert_eq!(bound, pass.expires_at_ms);
    f.f.clock.0.store(bound, Ordering::SeqCst);
    assert_eq!(
        f.token(request_for(model)).await.unwrap_err().code,
        "call_id_reuse"
    );
    until(|| {
        let row = f.vendor.row();
        row.forks.is_empty()
            && binding(&row).cancel.unwrap().next_attempt_at_ms == bound + RETRY_MS
            && binding(&row).passes.is_empty()
    })
    .await;
    let lapsed = f.vendor.row();
    assert!(lapsed.admission_released);
    assert_eq!(
        binding(&lapsed).end_reason,
        Some(GeminiPendingEnd::AdmissionLapsed)
    );
    assert_eq!(binding(&lapsed).cancel.unwrap().window_start_ms, bound);
    f.f.calls.shutdown().await;

    let calls = restart(&f, &vendor);
    calls.recover().await.unwrap();
    tokio::task::yield_now().await;
    assert_eq!(binding(&f.vendor.row()).cancel, binding(&lapsed).cancel);
    assert_eq!(*vendor.cancels.lock().unwrap(), [bound]);
    f.f.clock.0.store(bound + RETRY_MS, Ordering::SeqCst);
    tokio::time::advance(Duration::from_millis(RETRY_MS)).await;
    until(|| !f.vendor.row().cleanup_pending).await;
    assert_eq!(*vendor.cancels.lock().unwrap(), [bound, bound + RETRY_MS]);
    assert_eq!(count_route(&f.f.routing, "run_finished"), 1);
    assert_eq!(f.forks("session.fork_end"), 1);
    assert_eq!(f.usage_count(), 0);
    assert_eq!(
        calls
            .token(PRINCIPAL, request_for(model), &f.lane)
            .await
            .unwrap_err()
            .code,
        "call_id_reuse"
    );
    calls.shutdown().await;
}

#[derive(Clone, Copy)]
enum Receipt {
    Accepted,
    AcceptedLateRestart,
    FallbackAccepted,
    Unobservable,
    FailedResend,
}

fn accepted() -> RunnerReply {
    RunnerReply::Answer(json!({"state":"active"}))
}

fn runner_params(runner: &RunnerFake, method: &str) -> Vec<Value> {
    runner
        .calls()
        .into_iter()
        .filter(|call| call.method == method)
        .map(|call| call.params)
        .collect()
}

#[tokio::test(start_paused = true)]
async fn gemini_startup_resumes_terminal_duties_and_resolves_hand_offs_without_resending() {
    for receipt in [
        Receipt::Accepted,
        Receipt::AcceptedLateRestart,
        Receipt::FallbackAccepted,
        Receipt::Unobservable,
        Receipt::FailedResend,
    ] {
        recover_terminal(receipt).await;
    }
}

async fn recover_terminal(receipt: Receipt) {
    let mut f = TokenFixture::new(1, BudgetFake::new([allow()]));
    Arc::get_mut(&mut f.f.calls)
        .unwrap()
        .inputs
        .config
        .vendor_timeout_s = 5;
    let vendor = CleanupVendor::install(&f, false);
    f.token(request()).await.unwrap();
    super::reports::attach(&f).await;
    assert_eq!(report(&f.f.calls, 1, probe(1).usage), 1);
    let before = f.vendor.row();
    let id = &before.usage.record_id;
    let store = &f.f.calls.store;
    let (send_id, _) = store.claim_gemini_handoff(id, NOW).unwrap().unwrap();
    let retry_id = format!("{send_id}-r2");
    let mut first_head = before.forks[0].target.clone();
    first_head.session = "handoff-head".into();
    let mut next_head = first_head.clone();
    next_head.session = "moved-head".into();
    next_head.residence_epoch += 1;
    let record_attempt = |send: &str, head| {
        store
            .register_gemini_handoff_attempt(
                id,
                &send_id,
                GeminiHandOffAttempt {
                    send_id: send.into(),
                    agent: AGENT.into(),
                    head,
                    accepted: false,
                    on_its_way: false,
                    failure: None,
                },
                NOW,
            )
            .unwrap();
    };
    record_attempt(&send_id, first_head.clone());
    match receipt {
        Receipt::FallbackAccepted => {
            store
                .observe_gemini_handoff_attempt(id, &send_id, &send_id, Some("yield_refused"), NOW)
                .unwrap();
            record_attempt(&retry_id, next_head.clone());
        }
        Receipt::FailedResend => {
            store
                .observe_gemini_handoff_attempt(id, &send_id, &send_id, None, NOW)
                .unwrap();
            store
                .observe_gemini_handoff_attempt(
                    id,
                    &send_id,
                    &send_id,
                    Some("handover_failed"),
                    NOW,
                )
                .unwrap();
            record_attempt(&retry_id, first_head.clone());
            store
                .observe_gemini_handoff_attempt(id, &send_id, &retry_id, Some("host_refused"), NOW)
                .unwrap();
        }
        _ => {}
    }

    // Nothing yields between the terminal commit and aborting the old tasks.
    let answer =
        f.f.calls
            .ended(PRINCIPAL, CallEndedRequest::new(CALL.into()))
            .await
            .unwrap();
    watch_ended(&f.f.calls, &answer, NOW);
    f.f.calls.shutdown().await;
    let committed = f.vendor.row();
    assert!(committed.cleanup_pending);
    assert_eq!(binding(&committed).passes.len(), 2);
    assert!(!committed.admission_released);
    assert_eq!(f.usage_count(), 1);

    let old = RunnerFake::new();
    let next = RunnerFake::new();
    let transcript = if matches!(receipt, Receipt::FallbackAccepted) {
        next.clone()
    } else {
        old.clone()
    };
    let mut expected_old = vec![json!({"send_id":send_id})];
    let mut expected_next = vec![];
    let entered = Arc::new(Notify::new());
    let (state, mark) = match receipt {
        Receipt::Accepted | Receipt::AcceptedLateRestart => {
            old.script("session.send_status", vec![accepted()]);
            (GeminiHandOffState::Passed, "passed")
        }
        Receipt::FallbackAccepted => {
            old.script(
                "session.send_status",
                vec![RunnerReply::Refused(json!({"code":"unknown_send"}))],
            );
            next.script("session.send_status", vec![accepted()]);
            expected_next.push(json!({"send_id":retry_id}));
            (GeminiHandOffState::Passed, "passed")
        }
        Receipt::Unobservable => {
            old.script(
                "session.send_status",
                vec![RunnerReply::Held {
                    entered: entered.clone(),
                    release: Arc::new(Notify::new()),
                    reply: Box::new(accepted()),
                }],
            );
            (GeminiHandOffState::Unconfirmed, "not confirmed")
        }
        Receipt::FailedResend => {
            // Stale acceptance cannot erase either recorded failure.
            old.script("session.send_status", vec![accepted(), accepted()]);
            expected_old.push(json!({"send_id":retry_id}));
            (GeminiHandOffState::Failed, "not passed")
        }
    };
    transcript.script("session.send", vec![accepted()]);
    let head = if matches!(receipt, Receipt::FallbackAccepted) {
        &next_head
    } else {
        &first_head
    };
    f.f.inputs
        .script("runner_head.locate", vec![Ok(json!({"result":head}))]);
    f.f.inputs.script(
        "head_reader.end",
        vec![Ok(json!({"result":{"ended":true}}))],
    );

    let mut calls = Arc::try_unwrap(restart(&f, &vendor)).ok().unwrap();
    let front = calls.front.as_mut().unwrap();
    let fork = front.runner.clone();
    let old_transport = old.clone();
    let next_transport = next.clone();
    front.runner = Arc::new(move |target| {
        if target == &first_head {
            old_transport.client(Duration::from_secs(60))
        } else if target == &next_head {
            next_transport.client(Duration::from_secs(60))
        } else {
            fork(target) // The original fork runner requires acknowledged release.
        }
    });
    let calls = Arc::new(calls);
    if matches!(receipt, Receipt::AcceptedLateRestart) {
        let delay = 2 * calls.timeout();
        f.f.clock
            .0
            .store(NOW + delay.as_millis() as u64, Ordering::SeqCst);
        tokio::time::advance(delay).await;
    }
    calls.recover().await.unwrap();
    watch_ended(&calls, &answer, NOW);
    if matches!(receipt, Receipt::Unobservable) {
        entered.notified().await;
        tokio::time::advance(calls.timeout() - Duration::from_millis(100)).await;
        assert!(runner_params(&old, "session.send").is_empty());
        tokio::time::advance(Duration::from_millis(100)).await;
        tokio::task::yield_now().await;
        assert_eq!(runner_params(&old, "session.send").len(), 1);
    }
    until(|| !f.vendor.row().cleanup_pending).await;
    assert_eq!(runner_params(&old, "session.send_status"), expected_old);
    assert_eq!(runner_params(&next, "session.send_status"), expected_next);
    let mut sends = runner_params(&old, "session.send");
    sends.extend(runner_params(&next, "session.send"));
    assert_eq!(sends.len(), 1, "only the transcript is sent at startup");
    assert!(sends[0]["send_id"].as_str().unwrap().ends_with("-end"));
    assert!(sends[0]["prompt"]
        .as_str()
        .unwrap()
        .contains(&format!("> the person [{mark}]: {LINE}")));

    let cleaned = f.vendor.row();
    let binding = binding(&cleaned);
    assert_eq!(binding.handoffs[0].state, state);
    if matches!(receipt, Receipt::FailedResend) {
        let attempts = &binding.handoffs[0].attempts;
        assert!(attempts[0].accepted);
        assert_eq!(attempts[0].failure.as_deref(), Some("handover_failed"));
        assert_eq!(attempts[1].failure.as_deref(), Some("host_refused"));
    }
    assert!(binding.voice_cleanup.is_none());
    assert!(binding.passes.is_empty());
    assert!(binding.cancel.is_none());
    assert_eq!(binding.reports[0].seq, 1);
    assert_eq!(binding.reports[0].said, ["invented-say"]);
    assert!(binding.reports[0].transcript[0].text.is_empty());
    assert!(!serde_json::to_string(&cleaned).unwrap().contains(LINE));
    vendor.assert_revoked(&before);
    assert_eq!(vendor.cancels.lock().unwrap().len(), 1);
    assert_eq!(count_route(&f.f.routing, "run_finished"), 1);
    assert_eq!(f.forks("session.fork_end"), 1);
    assert_eq!(
        f.f.inputs
            .calls()
            .iter()
            .filter(|call| call.method == "head_reader.end")
            .count(),
        1
    );
    assert_eq!(f.usage_count(), 1);
    assert_terminal_replay(&calls, &cleaned).await;
    calls.shutdown().await;
}
