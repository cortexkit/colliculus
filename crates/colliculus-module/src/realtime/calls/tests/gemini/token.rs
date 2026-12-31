use super::super::*;
use super::{binding::binding, front::*};
use crate::{
    budget::tests::{key_limit, limit, Fake as BudgetFake},
    peers::fake::{RunnerFake, RunnerReply},
    service::Handler,
};
use colliculus_core::realtime::GeminiPendingEnd;
use colliculus_engines::{
    engine::ClassifiedOutcome as Outcome,
    gemini_live::{
        CancelOutcome, CreateError, CreateRequest, GeminiLiveEngine, InteractionRequest, LiveModel,
        MintedPass, PassLifetime, PhoneSecret, RevokeId,
    },
};
use cortexkit_role_budget::Verdict;
use cortexkit_role_llm_runner::{
    capabilities,
    describe::{Major, RoleDescribe},
    PROVIDES, REQUIRED_OPS,
};
use cortexkit_role_media_conformance::peers::RecordingRoutingPeer;

pub(super) const HOLD: &str = "fixture-hold";
pub(super) const INTERACTION: &str = "fixture-interaction";
pub(super) const EXTENDED_TTL: u64 = 120_000;
pub(super) const NOW: u64 = 1_003;

pub(in crate::realtime::calls::tests) struct Vendor {
    model: LiveModel,
    store: RealtimeStore,
    lane: Lane,
    routing: RecordingRoutingPeer,
    pub(super) creates: AtomicUsize,
    create_reply: Mutex<Option<CreateError>>,
    mint_reply: Mutex<Option<EngineFailure>>,
    pub(super) mint_lifetimes: Mutex<Vec<[u64; 3]>>,
    pub(super) expect_initial_hold: AtomicBool,
    pub(super) hold_create: AtomicBool,
    pub(super) create_entered: Notify,
    pub(super) create_release: Notify,
    pub(super) hold_mint: AtomicBool,
    pub(super) mint_entered: Notify,
    pub(super) mint_release: Notify,
    revokes: AtomicUsize,
    cancels: AtomicUsize,
}

impl Vendor {
    pub(in crate::realtime::calls::tests) fn row(&self) -> Record {
        self.store.gemini_binding(PRINCIPAL, CALL).unwrap().unwrap()
    }

    fn check_interaction(&self, request: &InteractionRequest<'_>) {
        assert_eq!(request.interaction_id, INTERACTION);
        assert_eq!(request.base_url, self.row().base_url);
        assert_eq!(request.credential.auth.header, "X-Fixture-Live");
    }
}

#[async_trait]
impl GeminiLiveEngine for Vendor {
    async fn create(&self, request: CreateRequest<'_>) -> Result<String, CreateError> {
        assert_eq!(self.creates.fetch_add(1, Ordering::SeqCst), 0);
        let row = self.row();
        assert_eq!(self.lane.in_use(), 1);
        let calls = self.routing.calls();
        let (method, admission) = calls.last().unwrap();
        assert_eq!(method, "route.account_for");
        assert_eq!(admission["admission_id"], row.admission.admission.id);
        let expected = if admission["other_key"].is_object() {
            "second-reference"
        } else {
            "fixture-credential"
        };
        assert_eq!(row.admission.account.credential_id, expected);
        assert_eq!(row.usage.decision_id.as_deref(), Some("invented-decision"));
        assert!(row.usage.budget_request_id.is_some());
        assert_eq!(request.model, self.model);
        assert_eq!(row.usage.model, self.model.name());
        assert!(row.forks[0].fork_id.starts_with("fixture-fork-"));
        assert_eq!(row.forks[0].target.session, "invented-head");
        assert_eq!(
            binding(&row).hold_id.as_ref().map(|hold| hold.id.as_str()),
            self.expect_initial_hold
                .load(Ordering::SeqCst)
                .then_some(HOLD)
        );
        assert!(binding(&row).interaction_id.is_none());
        assert!(binding(&row).passes.is_empty());
        assert_eq!(request.base_url, row.base_url);
        assert_eq!(request.credential.auth.header, "X-Fixture-Live");
        let (voice, instruction, tools): (_, _, &[&str]) = match self.model {
            LiveModel::Live1 => (
                "Zephyr",
                SYSTEM_INSTRUCTION,
                &["ask", "hand_off", "wait_for_user"],
            ),
            LiveModel::Duplex1 => (
                "Puck",
                DUPLEX_SYSTEM_INSTRUCTION,
                &["ask", "hand_off", "wait_for_user", "check_replies"],
            ),
        };
        assert_eq!(request.voice, voice);
        // The pinned text is the one for an app that names no language.
        let told = instruction.replace(
            &language::instruction(&[]),
            &language::instruction(&["en".into()]),
        );
        assert_ne!(told, instruction);
        assert_eq!(request.system_instruction, told);
        assert_eq!(request.silent_seed, SILENT_SEED);
        assert_eq!(
            request
                .tools
                .iter()
                .map(|tool| tool.name.as_str())
                .collect::<Vec<_>>(),
            tools
        );
        if self.hold_create.load(Ordering::SeqCst) {
            self.create_entered.notify_one();
            self.create_release.notified().await;
        }
        match self.create_reply.lock().unwrap().take() {
            Some(error) => Err(error),
            None => Ok(INTERACTION.into()),
        }
    }

    async fn mint(
        &self,
        request: InteractionRequest<'_>,
        lifetime: PassLifetime,
    ) -> Result<MintedPass, EngineFailure> {
        self.check_interaction(&request);
        assert_eq!(
            binding(&self.row()).interaction_id.as_deref(),
            Some(INTERACTION)
        );
        let attempt = {
            let mut lifetimes = self.mint_lifetimes.lock().unwrap();
            lifetimes.push([
                lifetime.issued_at_ms,
                lifetime.token_max_ttl_ms,
                lifetime.bound_ms,
            ]);
            lifetimes.len()
        };
        if let Some(error) = self.mint_reply.lock().unwrap().take() {
            return Err(error);
        }
        if self.hold_mint.load(Ordering::SeqCst) {
            self.mint_entered.notify_one();
            self.mint_release.notified().await;
        }
        let suffix = format!("{attempt:064x}");
        let pass = format!("auth_tokens/{suffix}");
        let expires_at_ms =
            (lifetime.issued_at_ms + lifetime.token_max_ttl_ms).min(lifetime.bound_ms);
        Ok(MintedPass {
            connect_url: PhoneSecret::new(format!(
                "{}/interactions/{INTERACTION}:webrtc?auth_token={pass}",
                request.base_url
            )),
            pass: PhoneSecret::new(pass),
            revoke_id: RevokeId::from_suffix(&suffix).unwrap(),
            expires_at_ms,
            vendor_expires_at_ms: expires_at_ms.div_ceil(1_000) * 1_000,
        })
    }

    async fn revoke(
        &self,
        request: InteractionRequest<'_>,
        _: &RevokeId,
    ) -> Result<(), EngineFailure> {
        self.check_interaction(&request);
        self.revokes.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn cancel(
        &self,
        request: InteractionRequest<'_>,
    ) -> Result<CancelOutcome, EngineFailure> {
        self.check_interaction(&request);
        self.cancels.fetch_add(1, Ordering::SeqCst);
        Ok(CancelOutcome::Cancelled)
    }
}

pub(in crate::realtime::calls::tests) struct TokenFixture {
    pub(in crate::realtime::calls::tests) f: LiveFixture,
    pub(super) lane: Lane,
    pub(super) budget: Arc<BudgetFake>,
    pub(in crate::realtime::calls::tests) vendor: Arc<Vendor>,
    runner: RunnerFake,
}

impl TokenFixture {
    pub(in crate::realtime::calls::tests) fn new(capacity: usize, budget: Arc<BudgetFake>) -> Self {
        Self::for_model(LiveModel::Live1, capacity, budget)
    }

    pub(in crate::realtime::calls::tests) fn for_model(
        model: LiveModel,
        capacity: usize,
        budget: Arc<BudgetFake>,
    ) -> Self {
        let store = Store::in_memory().unwrap();
        let f = LiveFixture::for_model(model, Some(13), budget.client(), store);
        Self::from_live(capacity, budget, f)
    }

    /// The request a phone sends for a call on this fixture's model.
    pub(in crate::realtime::calls::tests) fn request(&self) -> TokenRequest {
        request_for(self.vendor.model)
    }

    pub(super) fn from_live(capacity: usize, budget: Arc<BudgetFake>, mut f: LiveFixture) -> Self {
        let lane = Lane::new(capacity.try_into().unwrap());
        f.clock.0.store(NOW, Ordering::SeqCst);
        f.routing.advance_clock(NOW);
        f.routing.set_admission_ttl_ms(EXTENDED_TTL);
        f.vault.set_default_descriptor(KeyDescriptor {
            hosts: Some(vec!["generativelanguage.googleapis.com".into()]),
            auth: Some(AuthDescriptor {
                header: "X-Fixture-Live".into(),
                scheme: AuthScheme::Bearer,
            }),
            invalid_key: None,
        });
        script_context(&f.inputs, 4);
        let calls = Arc::get_mut(&mut f.calls).unwrap();
        let vendor = Arc::new(Vendor {
            model: LiveModel::from_name(&calls.inputs.rows[0].engine.model).unwrap(),
            store: RealtimeStore::new(calls.inputs.store.clone()),
            lane: lane.clone(),
            routing: f.routing.clone(),
            creates: 0.into(),
            create_reply: Mutex::default(),
            mint_reply: Mutex::default(),
            mint_lifetimes: Mutex::default(),
            expect_initial_hold: true.into(),
            hold_create: false.into(),
            create_entered: Notify::new(),
            create_release: Notify::new(),
            hold_mint: false.into(),
            mint_entered: Notify::new(),
            mint_release: Notify::new(),
            revokes: 0.into(),
            cancels: 0.into(),
        });
        *calls.gemini_adapter.get_mut().unwrap() = Some(vendor.clone());
        let runner = RunnerFake::new();
        let transport = runner.clone();
        let owner = budget.clone();
        let routing = f.routing.clone();
        let store = RealtimeStore::new(calls.inputs.store.clone());
        calls.front.as_mut().unwrap().runner = Arc::new(move |_| {
            if let Some(record) = store.gemini_binding(PRINCIPAL, CALL).unwrap() {
                assert!(record.terminal && record.admission_released);
                assert_eq!(count_route(&routing, "run_finished"), 1);
            } else {
                assert!(!owner.asked().is_empty());
            }
            transport.client(Duration::from_secs(2))
        });
        let ops = REQUIRED_OPS
            .iter()
            .copied()
            .chain(
                capabilities::GROUPS
                    .iter()
                    .find(|(group, _)| *group == "fork_answer")
                    .unwrap()
                    .1
                    .iter()
                    .copied(),
            )
            .map(str::to_owned)
            .collect();
        let description =
            RoleDescribe::new(vec![Major::new(PROVIDES, ops, "stable")], "fixture-runner")
                .with_capabilities(vec!["fork_answer".into()])
                .with_session_capabilities_from("admission")
                .with_fork_idle_s(120);
        runner.script(
            "role.describe",
            (0..4)
                .map(|_| RunnerReply::Answer(json!(description)))
                .collect(),
        );
        runner.script(
            "session.fork_prepare",
            (1..=4)
                .map(|n| RunnerReply::Answer(json!({"fork_id":format!("fixture-fork-{n}")})))
                .collect(),
        );
        runner.script(
            "session.fork_end",
            (0..4)
                .map(|_| RunnerReply::Refused(json!({"code":"unknown_fork"})))
                .collect(),
        );
        Self {
            f,
            lane,
            budget,
            vendor,
            runner,
        }
    }

    pub(in crate::realtime::calls::tests) async fn token(
        &self,
        request: TokenRequest,
    ) -> Result<TokenAnswer, Refusal> {
        self.f.calls.token(PRINCIPAL, request, &self.lane).await
    }

    pub(super) async fn handler(&self, ttl_ms: u64) -> Handler {
        serve(
            &self.f.calls,
            &self.f.routing,
            &self.lane,
            PRINCIPAL,
            ttl_ms,
        )
        .await
    }

    pub(super) fn forks(&self, method: &str) -> usize {
        self.runner
            .calls()
            .iter()
            .filter(|call| call.method == method)
            .count()
    }

    pub(super) fn usage_count(&self) -> i64 {
        self.f
            .calls
            .inputs
            .store
            .lock()
            .unwrap()
            .connection()
            .query_row("SELECT count(*) FROM usage_entries", [], |row| row.get(0))
            .unwrap()
    }
}

pub(super) async fn routed_token(
    handler: &Handler,
    request: TokenRequest,
) -> Result<TokenAnswer, Refusal> {
    let bytes = serde_json::to_vec(&json!({"method":"realtime.token", "params":request})).unwrap();
    match handler.request_as(PRINCIPAL, &bytes).await {
        subc_client_rs::HandlerOutcome::Response(bytes) => {
            Ok(cortexkit_role_media::wire::read_reply(&bytes).unwrap())
        }
        subc_client_rs::HandlerOutcome::ErrorWithDetail {
            code,
            message,
            detail,
        } => Err(
            serde_json::from_value(json!({"code":code,"message":message,"detail":detail})).unwrap(),
        ),
        _ => panic!("expected a token answer or structured refusal"),
    }
}

pub(super) fn count_route(routing: &RecordingRoutingPeer, method_or_kind: &str) -> usize {
    routing
        .calls()
        .iter()
        .filter(|(method, body)| method == method_or_kind || body["kind"] == method_or_kind)
        .count()
}

fn vendor_error(outcome: Outcome, provider_code: Option<&str>) -> EngineFailure {
    EngineFailure::Classified {
        outcome,
        message: "fixture failure".into(),
        provider_code: provider_code.map(str::to_owned),
        retry_after_ms: None,
    }
}

pub(super) fn allow() -> Verdict {
    Verdict::allow_with_hold(HOLD, 200_000)
}

#[tokio::test]
async fn gemini_protocol_refusal_leaves_no_setup_or_vendor_work() {
    for model in LiveModel::ALL {
        gemini_protocol_refusal_leaves_no_setup_or_vendor_work_on(model).await;
    }
}

async fn gemini_protocol_refusal_leaves_no_setup_or_vendor_work_on(model: LiveModel) {
    let f = TokenFixture::for_model(model, 1, Arc::new(BudgetFake::default()));
    let handler = f.handler(60_000).await;
    for offered in [None, Some(vec![]), Some(vec![CallProtocol::OpenAiLive])] {
        let mut token = request_for(model);
        token.protocols = offered;
        assert_eq!(
            routed_token(&handler, token).await.unwrap_err().code,
            "protocol_unsupported"
        );
    }
    assert!(f.budget.requests.lock().unwrap().is_empty());
    assert!(f.runner.calls().is_empty());
    assert!(f.f.routing.calls().is_empty());
    assert!(f.f.vault.calls().is_empty());
    assert_eq!(f.lane.in_use(), 0);
    assert_eq!(f.vendor.creates.load(Ordering::SeqCst), 0);
    f.f.calls.shutdown().await;
}

#[tokio::test]
async fn gemini_pass_uses_described_ttl_or_admission_bound_and_persists_vendor_expiry() {
    for (ttl, admission_ttl, phone, vendor) in [
        (60_000, EXTENDED_TTL, 61_003, 62_000),
        (11_200, EXTENDED_TTL, 12_203, 13_000),
        (60_000, 497, 1_500, 2_000),
    ] {
        let f = TokenFixture::new(1, BudgetFake::new([allow()]));
        f.f.routing.set_admission_ttl_ms(admission_ttl);
        let answer = routed_token(&f.handler(ttl).await, request())
            .await
            .unwrap();
        assert_eq!(answer.protocol, CallProtocol::GeminiLive);
        assert_eq!(answer.interaction_id.as_deref(), Some(INTERACTION));
        assert_eq!(answer.expires_at_ms, phone);
        assert_eq!(
            *f.vendor.mint_lifetimes.lock().unwrap(),
            [[NOW, ttl, NOW + admission_ttl]]
        );
        let reference = Reference::decode(&answer.token_ref, &f.f.calls.key).unwrap();
        assert_eq!(reference.expires_at_ms, phone);
        let row = f.vendor.row();
        assert_eq!(binding(&row).passes.len(), 1);
        let recorded = &binding(&row).passes[0];
        assert_eq!(recorded.vendor_expires_at_ms, vendor);
        let suffix = answer.token.strip_prefix("auth_tokens/").unwrap();
        assert!(suffix == recorded.revoke_suffix());
        let serialized = serde_json::to_string(&row).unwrap();
        assert!(!serialized.contains(&answer.token));
        assert!(!serialized.contains(answer.connect_url.as_deref().unwrap()));
        assert_eq!(f.usage_count(), 0);
        assert_eq!(f.lane.in_use(), 1);
        let budget = f.budget.requests.lock().unwrap()[0].clone();
        assert_eq!(
            budget.est_cost_nanos,
            45_000 * 3 + 1_500 * 5 + 800 * 13 + (50 + 500) * 7 + 750 * 11
        );
        f.f.calls.shutdown().await;
    }
}

#[tokio::test]
async fn gemini_real_route_refuses_lapsed_binding_before_and_after_the_tombstone() {
    for model in LiveModel::ALL {
        gemini_real_route_refuses_lapsed_binding_before_and_after_the_tombstone_on(model).await;
    }
}

async fn gemini_real_route_refuses_lapsed_binding_before_and_after_the_tombstone_on(
    model: LiveModel,
) {
    let f = TokenFixture::for_model(model, 1, BudgetFake::new([allow()]));
    let handler = f.handler(60_000).await;
    routed_token(&handler, request_for(model)).await.unwrap();
    f.f.clock.0.store(NOW + EXTENDED_TTL, Ordering::SeqCst);
    for _ in 0..2 {
        let error = routed_token(&handler, request_for(model))
            .await
            .unwrap_err();
        assert_eq!(error.code, "call_id_reuse");
        assert_eq!(error.detail.class, RefusalClass::Permanent);
        assert_eq!(
            binding(&f.vendor.row()).end_reason,
            Some(GeminiPendingEnd::AdmissionLapsed)
        );
        assert_eq!(f.lane.in_use(), 0);
    }
    assert_eq!(f.vendor.mint_lifetimes.lock().unwrap().len(), 1);
    until(|| !f.vendor.row().cleanup_pending).await;
    assert_eq!(f.vendor.revokes.load(Ordering::SeqCst), 0);
    assert_eq!(f.vendor.cancels.load(Ordering::SeqCst), 1);
    f.f.calls.shutdown().await;
}

#[tokio::test]
async fn gemini_overlapping_first_requests_share_setup_and_the_first_decision() {
    for model in LiveModel::ALL {
        gemini_overlapping_first_requests_share_setup_and_the_first_decision_on(model).await;
    }
}

#[tokio::test(start_paused = true)]
async fn spend_limit_gemini_caller_drop_only_prevents_a_create_not_yet_sent() {
    for sent in [false, true] {
        let mut f = TokenFixture::new(1, BudgetFake::new([allow()]));
        let vault = HeldVault::install(&mut f.f.calls);
        f.vendor.hold_create.store(sent, Ordering::SeqCst);
        let mut token = Box::pin(f.token(f.request()));
        assert!(futures_util::poll!(&mut token).is_pending());
        vault.entered.notified().await;
        assert_eq!(f.vendor.creates.load(Ordering::SeqCst), 0);
        assert!(!f.vendor.row().terminal);
        if sent {
            vault.resume.notify_one();
            f.vendor.create_entered.notified().await;
        }
        drop(token);
        if sent {
            f.vendor.create_release.notify_one();
            until(|| binding(&f.vendor.row()).passes.len() == 1).await;
            assert_eq!(f.vendor.creates.load(Ordering::SeqCst), 1);
        } else {
            vault.resume.notify_one();
            until(|| f.vendor.row().admission_released).await;
            let record = f.vendor.row();
            assert!(record.terminal);
            assert_eq!(
                binding(&record).end_reason,
                Some(GeminiPendingEnd::CreateRefused)
            );
            assert_eq!(f.lane.in_use(), 0);
            assert_eq!(f.vendor.creates.load(Ordering::SeqCst), 0);
            assert_eq!(f.vendor.cancels.load(Ordering::SeqCst), 0);
            until(|| f.budget.releases.lock().unwrap().as_slice() == [HOLD]).await;
            assert_eq!(f.usage_count(), 0);
        }
        f.f.calls.shutdown().await;
    }
}

async fn gemini_overlapping_first_requests_share_setup_and_the_first_decision_on(model: LiveModel) {
    for capacity in [1, 3] {
        let f = TokenFixture::for_model(model, capacity, BudgetFake::new([allow()]));
        f.vendor.hold_create.store(true, Ordering::SeqCst);
        let first = f.token(request_for(model));
        tokio::pin!(first);
        assert!(futures_util::poll!(&mut first).is_pending());
        tokio::time::timeout(Duration::from_secs(3), f.vendor.create_entered.notified())
            .await
            .unwrap();
        let mut repeated = request_for(model);
        repeated.decision_id = "repeat-decision".into();
        let repeat = f.token(repeated);
        tokio::pin!(repeat);
        assert!(futures_util::poll!(&mut repeat).is_pending());
        f.vendor.create_release.notify_one();
        let (first, repeat) = tokio::join!(first, repeat);
        let (first, repeat) = (first.unwrap(), repeat.unwrap());
        assert_eq!(first.interaction_id, repeat.interaction_id);
        assert!(first.token != repeat.token);
        assert_ne!(first.token_ref, repeat.token_ref);
        let reference = Reference::decode(&repeat.token_ref, &f.f.calls.key).unwrap();
        assert_eq!(reference.request.decision_id, "invented-decision");
        assert_eq!(f.budget.requests.lock().unwrap().len(), 1);
        assert_eq!(f.forks("session.fork_prepare"), 1);
        assert_eq!(f.lane.in_use(), 1);
        assert_eq!(count_route(&f.f.routing, "route.account_for"), 2);
        assert_eq!(f.vendor.creates.load(Ordering::SeqCst), 1);
        assert_eq!(binding(&f.vendor.row()).passes.len(), 2);
        f.f.calls.shutdown().await;
    }
}

#[tokio::test]
async fn gemini_claim_without_a_binding_lets_the_next_waiter_try_setup() {
    let budget = BudgetFake::new([
        Verdict::Pending {
            limit: limit(),
            card_id: "fixture-card".into(),
        },
        allow(),
    ]);
    let f = TokenFixture::new(1, budget.clone());
    let (denied, waiter) = tokio::join!(f.token(request()), f.token(request()));
    assert_eq!(denied.unwrap_err().code, "spend_limit_reached");
    assert!(waiter.is_ok());
    assert_eq!(budget.requests.lock().unwrap().len(), 2);
    assert!(budget.releases.lock().unwrap().is_empty());
    assert_eq!(f.forks("session.fork_prepare"), 1);
    assert_eq!(count_route(&f.f.routing, "route.account_for"), 1);
    assert!(f.token(request()).await.is_ok());
    f.f.calls.shutdown().await;

    let f = TokenFixture::new(1, BudgetFake::new([allow(), allow()]));
    f.runner.script(
        "session.fork_prepare",
        vec![
            RunnerReply::Refused(json!({"code":"fork_unsupported"})),
            RunnerReply::Answer(json!({"fork_id":"fixture-fork-2"})),
        ],
    );
    let (denied, waiter) = tokio::join!(f.token(request()), f.token(request()));
    assert_eq!(
        denied.unwrap_err().detail.members["reason"],
        "fork_unsupported"
    );
    assert!(waiter.is_ok());
    assert_eq!(f.budget.requests.lock().unwrap().len(), 2);
    assert_eq!(*f.budget.releases.lock().unwrap(), [HOLD]);
    assert_eq!(f.forks("session.fork_prepare"), 2);
    assert_eq!(count_route(&f.f.routing, "route.account_for"), 1);
    assert!(f.token(request()).await.is_ok());
    f.f.calls.shutdown().await;

    let f = TokenFixture::new(1, BudgetFake::new([allow(), allow()]));
    f.f.routing.refuse_next(json!({"code":"account_hold", "message":"fixture refusal", "detail":{"class":"transient","until_ms":2000}}));
    let (denied, waiter) = tokio::join!(f.token(request()), f.token(request()));
    let denied = denied.unwrap_err();
    assert_eq!(denied.code, "routing_refused");
    assert_eq!(denied.detail.members["routing_code"], "account_hold");
    assert!(waiter.is_ok());
    assert_eq!(f.budget.requests.lock().unwrap().len(), 2);
    assert_eq!(*f.budget.releases.lock().unwrap(), [HOLD]);
    assert_eq!(f.forks("session.fork_prepare"), 2);
    assert_eq!(f.forks("session.fork_end"), 1);
    assert_eq!(count_route(&f.f.routing, "route.account_for"), 2);
    assert_eq!(count_route(&f.f.routing, "run_finished"), 0);
    assert!(f.token(request()).await.is_ok());
    f.f.calls.shutdown().await;

    let f = TokenFixture::new(1, BudgetFake::new([allow(), allow(), allow()]));
    let occupied = f.lane.acquire().unwrap();
    let (denied, waiter) = tokio::join!(f.token(request()), f.token(request()));
    for result in [denied, waiter] {
        assert_eq!(result.unwrap_err().code, "realtime_lane_full");
    }
    assert_eq!(*f.budget.releases.lock().unwrap(), [HOLD, HOLD]);
    assert_eq!(f.forks("session.fork_end"), 2);
    assert!(f.f.routing.calls().is_empty());
    assert!(f.f.vault.calls().is_empty());
    drop(occupied);
    assert!(f.token(request()).await.is_ok());
    assert_eq!(f.budget.requests.lock().unwrap().len(), 3);
    assert_eq!(f.vendor.creates.load(Ordering::SeqCst), 1);
    f.f.calls.shutdown().await;
}

#[tokio::test]
async fn with_several_keys_a_new_call_asks_about_the_chosen_one_before_its_key_is_read() {
    let no_room = Verdict::Refuse {
        limit: key_limit("fixture-credential"),
    };
    let budget = BudgetFake::new([allow(), no_room, Verdict::allow(), allow()]);
    let f = TokenFixture::new(1, budget.with_several_keys());
    let error = f.token(request()).await.unwrap_err();
    assert_eq!(error.code, "spend_limit_reached");
    assert_eq!(error.detail.members["limit"]["id"], "fixture-credential");
    assert_eq!(*f.budget.releases.lock().unwrap(), [HOLD]);
    assert_eq!(f.forks("session.fork_end"), 1);
    until(|| count_route(&f.f.routing, "run_finished") == 1).await;
    assert!(f.f.vault.calls().is_empty());
    assert_eq!(f.vendor.creates.load(Ordering::SeqCst), 0);
    assert_eq!(f.lane.in_use(), 0);

    // No other limit applies now, so only the question about the key brings a hold.
    assert!(f.token(request()).await.is_ok());
    let asked = f.budget.asked();
    assert_eq!(asked.len(), 4);
    for pair in asked.chunks(2) {
        assert!(pair[0].get("credential_id").is_none());
        let mut repeat = pair[0].clone();
        repeat["credential_id"] = json!("fixture-credential");
        assert_eq!(pair[1], repeat);
    }
    let row = f.vendor.row();
    assert_eq!(
        binding(&row).hold_id.as_ref().map(|hold| hold.id.as_str()),
        Some(HOLD)
    );
    assert_eq!(
        row.usage.budget_request_id.as_deref(),
        asked[2]["request_id"].as_str()
    );
    f.f.calls.shutdown().await;
}

#[tokio::test]
async fn budget_other_key_gemini_uses_only_the_replacement() {
    let budget = BudgetFake::new([
        allow(),
        Verdict::Refuse {
            limit: key_limit("fixture-credential"),
        },
        allow(),
    ])
    .with_several_keys();
    let f = TokenFixture::new(1, budget);
    f.f.routing_fake.offer_other_key();
    f.f.vault.allow_default_for("second-reference");
    f.token(request()).await.unwrap();
    assert_eq!(
        f.vendor.row().usage.credential_ref.as_deref(),
        Some("second-reference")
    );
    let asked = f.budget.asked();
    assert_eq!(asked.len(), 3);
    assert_eq!(asked[2]["credential_id"], "second-reference");
    assert_eq!(asked[0]["request_id"], asked[2]["request_id"]);
    let first =
        f.f.routing
            .calls()
            .into_iter()
            .find(|(method, _)| method == "route.account_for")
            .unwrap()
            .1;
    until(|| f.f.routing_fake.unused_admissions().len() == 1).await;
    assert_eq!(
        f.f.routing_fake.unused_admissions(),
        [first["admission_id"].as_str().unwrap()]
    );
    let reads = f.f.vault.calls();
    assert!(!reads.is_empty());
    assert!(reads.iter().all(|read| matches!(read,
        crate::peers::fake::VaultCall::GetScoped { credential_id } if credential_id == "second-reference"
    )));
    assert_eq!(f.vendor.creates.load(Ordering::SeqCst), 1);
    f.token(request()).await.unwrap();
    assert_eq!(f.budget.asked(), asked);
    let calls = f.f.routing.calls();
    let renew = calls
        .iter()
        .find(|(method, params)| method == "route.account_for" && params["mode"] == "renew")
        .unwrap();
    assert!(renew.1.get("other_key").is_none());
    assert_eq!(
        calls
            .iter()
            .filter(
                |(method, params)| method == "route.account_for" && params["other_key"].is_object()
            )
            .count(),
        1
    );
    f.f.calls.shutdown().await;
}

#[tokio::test]
async fn budget_other_key_gemini_stops_on_exhaustion_wider_limit_or_pending() {
    use crate::budget::tests::OtherKeyDenial as Denial;
    let mut baseline = None;
    for (offered, denial) in Denial::CASES {
        let script = std::iter::once(allow()).chain(denial.verdicts("fixture-credential"));
        let f = TokenFixture::new(1, BudgetFake::new(script).with_several_keys());
        if offered {
            f.f.routing_fake.offer_other_key();
        }
        let error = f.token(request()).await.unwrap_err();
        let (routes, checks) = denial.questions(offered);
        assert_eq!(count_route(&f.f.routing, "route.account_for"), routes);
        assert_eq!(f.budget.asked().len(), checks + 1);
        match (offered, denial) {
            (false, _) => baseline = Some(serde_json::to_vec(&error).unwrap()),
            (true, Denial::Exhausted) => {
                assert_eq!(Some(serde_json::to_vec(&error).unwrap()), baseline)
            }
            (_, Denial::Wider) => assert_eq!(error.detail.members["limit"]["scope"], "overall"),
            (_, Denial::Pending) => assert_eq!(error.detail.members["card_id"], "fixture-card"),
        }
        assert!(f.f.vault.calls().is_empty());
        assert_eq!(f.vendor.creates.load(Ordering::SeqCst), 0);
        f.f.calls.shutdown().await;
    }
}

#[tokio::test]
async fn gemini_create_refusal_or_lost_reply_ends_once_and_never_recreates() {
    for model in LiveModel::ALL {
        gemini_create_refusal_or_lost_reply_ends_once_and_never_recreates_on(model).await;
    }
}

async fn gemini_create_refusal_or_lost_reply_ends_once_and_never_recreates_on(model: LiveModel) {
    for (reply, code, reason) in [
        (
            CreateError::Refused(vendor_error(Outcome::Refused, Some("http_400"))),
            "vendor_refused",
            GeminiPendingEnd::CreateRefused,
        ),
        (
            CreateError::Unknown(vendor_error(Outcome::Unavailable, None)),
            "vendor_unavailable",
            GeminiPendingEnd::CreateUnknown,
        ),
    ] {
        let f = TokenFixture::for_model(model, 1, BudgetFake::new([allow()]));
        *f.vendor.create_reply.lock().unwrap() = Some(reply);
        f.vendor.hold_create.store(true, Ordering::SeqCst);
        let first = f.token(request_for(model));
        tokio::pin!(first);
        assert!(futures_util::poll!(&mut first).is_pending());
        tokio::time::timeout(Duration::from_secs(3), f.vendor.create_entered.notified())
            .await
            .unwrap();
        let waiter = f.token(request_for(model));
        tokio::pin!(waiter);
        assert!(futures_util::poll!(&mut waiter).is_pending());
        f.vendor.create_release.notify_one();
        let (first, waiter) = tokio::join!(first, waiter);
        assert_eq!(first.unwrap_err().code, code);
        assert_eq!(waiter.unwrap_err().code, "call_id_reuse");
        assert_eq!(
            f.token(request_for(model)).await.unwrap_err().code,
            "call_id_reuse"
        );
        assert_eq!(f.lane.in_use(), 0);
        until(|| !f.vendor.row().cleanup_pending).await;
        assert_eq!(binding(&f.vendor.row()).end_reason, Some(reason));
        assert_eq!(f.vendor.creates.load(Ordering::SeqCst), 1);
        assert!(f.vendor.mint_lifetimes.lock().unwrap().is_empty());
        assert_eq!(f.usage_count(), 0);
        assert_eq!(count_route(&f.f.routing, "run_finished"), 1);
        assert_eq!(count_route(&f.f.routing, "credential_refused"), 0);
        assert_eq!(*f.budget.releases.lock().unwrap(), [HOLD]);
        assert_eq!(f.forks("session.fork_end"), 1);
        f.f.calls.shutdown().await;
    }
}

#[tokio::test]
async fn gemini_malformed_mint_keeps_the_binding_for_a_matching_retry() {
    // At the HTTP boundary the adapter revokes earlier and later expiry mismatches;
    // both appear to the service as a malformed reply, not as a second create.
    let f = TokenFixture::new(1, BudgetFake::new([allow()]));
    *f.vendor.mint_reply.lock().unwrap() = Some(vendor_error(Outcome::MalformedReply, None));
    assert_eq!(
        f.token(request()).await.unwrap_err().code,
        "vendor_malformed_reply"
    );
    let row = f.vendor.row();
    assert!(!row.terminal);
    assert_eq!(binding(&row).interaction_id.as_deref(), Some(INTERACTION));
    assert!(binding(&row).passes.is_empty());
    let retry = f.token(request()).await.unwrap();
    assert_eq!(retry.interaction_id.as_deref(), Some(INTERACTION));
    assert_eq!(f.vendor.creates.load(Ordering::SeqCst), 1);
    assert_eq!(f.vendor.mint_lifetimes.lock().unwrap().len(), 2);
    assert_eq!(binding(&f.vendor.row()).passes.len(), 1);
    assert_eq!(f.budget.requests.lock().unwrap().len(), 1);
    assert_eq!(f.lane.in_use(), 1);
    assert_eq!(count_route(&f.f.routing, "route.account_for"), 2);
    assert_eq!(count_route(&f.f.routing, "run_finished"), 0);
    f.f.calls.shutdown().await;
}

#[tokio::test]
async fn gemini_account_evidence_is_sent_once_before_releasing_failed_setup() {
    for create in [true, false] {
        for status in ["http_401", "http_403"] {
            let f = TokenFixture::new(1, BudgetFake::new([allow()]));
            let failure = vendor_error(Outcome::CredentialInvalid, Some(status));
            let reason = if create {
                *f.vendor.create_reply.lock().unwrap() = Some(CreateError::Refused(failure));
                GeminiPendingEnd::CreateRefused
            } else {
                *f.vendor.mint_reply.lock().unwrap() = Some(failure);
                GeminiPendingEnd::MintRefused
            };
            assert_eq!(
                f.token(request()).await.unwrap_err().code,
                "credential_invalid"
            );
            assert_eq!(f.token(request()).await.unwrap_err().code, "call_id_reuse");
            until(|| !f.vendor.row().cleanup_pending).await;
            let row = f.vendor.row();
            assert_eq!(binding(&row).end_reason, Some(reason));
            let observed: Vec<_> =
                f.f.routing
                    .calls()
                    .into_iter()
                    .filter(|(method, _)| method == "route.account_observe")
                    .map(|(_, body)| body)
                    .collect();
            assert_eq!(observed.len(), 2);
            assert_eq!(observed[0]["kind"], "credential_refused");
            assert_eq!(observed[0]["provider_code"], status);
            assert_eq!(observed[1]["kind"], "run_finished");
            assert!(observed
                .iter()
                .all(|body| body["admission_id"] == row.admission.admission.id));
            assert_eq!(f.lane.in_use(), 0);
            assert_eq!(f.usage_count(), 0);
            assert_eq!(*f.budget.releases.lock().unwrap(), [HOLD]);
            f.f.calls.shutdown().await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn gemini_late_mint_is_not_returned_and_revokes_only_while_connectable() {
    for (reply_at_ms, expected_revokes) in [(1_500, 1), (2_000, 0)] {
        let f = TokenFixture::new(1, BudgetFake::new([allow()]));
        f.f.routing.set_admission_ttl_ms(497);
        f.vendor.hold_mint.store(true, Ordering::SeqCst);
        let request = f.token(request());
        tokio::pin!(request);
        assert!(futures_util::poll!(&mut request).is_pending());
        tokio::time::timeout(Duration::from_secs(3), f.vendor.mint_entered.notified())
            .await
            .unwrap();
        f.f.clock.0.store(reply_at_ms, Ordering::SeqCst);
        until(|| f.vendor.row().terminal && !f.vendor.row().cleanup_pending).await;
        assert_eq!(f.lane.in_use(), 0);
        f.vendor.mint_release.notify_one();
        assert_eq!(request.await.unwrap_err().code, "admission_lapsed");
        until(|| binding(&f.vendor.row()).passes.is_empty()).await;
        assert_eq!(f.vendor.revokes.load(Ordering::SeqCst), expected_revokes);
        assert_eq!(count_route(&f.f.routing, "run_finished"), 1);
        assert_eq!(f.usage_count(), 0);
        f.f.calls.shutdown().await;
    }
}

#[tokio::test]
async fn gemini_call_without_a_known_price_asks_without_an_estimate() {
    let f = TokenFixture::new(1, BudgetFake::new([allow()]).taking_unpriced());
    crate::budget::tests::forget_price(
        &f.f.calls.inputs.store.lock().unwrap(),
        "google",
        colliculus_engines::gemini_live::MODEL,
    );
    f.token(request()).await.unwrap();
    crate::budget::tests::assert_unpriced(&f.budget, 1);
    f.f.calls.shutdown().await;
}

#[tokio::test]
async fn a_model_is_not_offered_while_any_of_its_prices_is_missing() {
    let live_1: &[&str] = &[
        "rate.input",
        "rate.input_audio",
        "rate.input_video",
        "rate.cache_read",
        "rate.cached_input_audio",
        "rate.cached_input_video",
        "rate.output",
        "rate.output_audio",
        "rate.reasoning",
    ];
    let duplex_1: &[&str] = &[
        "rate.input_audio.per_second",
        "rate.input_video.per_second",
        "rate.input",
        "rate.cache_read",
        "rate.output",
        "rate.reasoning",
    ];
    for (model, keys) in [(LiveModel::Live1, live_1), (LiveModel::Duplex1, duplex_1)] {
        for missing in std::iter::once(None).chain(keys.iter().copied().map(Some)) {
            offered_only_with_every_price(model, missing).await;
        }
    }
}

async fn offered_only_with_every_price(model: LiveModel, missing: Option<&str>) {
    let f = TokenFixture::for_model(model, 1, BudgetFake::new([allow()]));
    if let Some(key) = missing {
        let inputs = &f.f.calls.inputs;
        let stored = inputs.catalog.record("google", model.name()).unwrap();
        let CatalogValue::Entry(mut entry) = stored.unwrap().value else {
            panic!("missing fixture price row");
        };
        assert!(entry.price_states.remove(key).is_some(), "{key}");
        entry.pricing.usd.remove(key);
        apply(
            &inputs.store.lock().unwrap(),
            "google",
            model.name(),
            &CatalogAnswer {
                trust_id: None,
                resolved_at_ms: Some(1),
                value: CatalogValue::Entry(entry),
            },
        )
        .unwrap();
    }
    let answer = f.token(f.request()).await;
    if let Some(key) = missing {
        let refusal = answer.unwrap_err();
        assert_eq!(refusal.detail.members["reason"], "unpriced", "{key}");
        assert!(f.budget.asked().is_empty());
        assert_eq!(f.vendor.creates.load(Ordering::SeqCst), 0);
    } else {
        answer.unwrap();
        assert_eq!(f.budget.requests.lock().unwrap().len(), 1);
    }
    f.f.calls.shutdown().await;
}
