use super::{
    super::*,
    attach::{conversation_key, start},
    binding::binding,
    front::{request, request_for, CALL, PRINCIPAL},
    token::{allow, count_route, routed_token, TokenFixture, INTERACTION, NOW},
};
use crate::{
    budget::tests::Fake as BudgetFake,
    peers::{fake::RoutingPeerFake, PeerError, PeerTransport, RoutingClient},
};
use colliculus_core::realtime::GeminiPendingEnd;
use colliculus_engines::gemini_live::LiveModel;
use std::collections::VecDeque;

#[derive(Default)]
struct Gate {
    entered: Notify,
    release: Notify,
}

impl Gate {
    async fn hold(&self) {
        self.entered.notify_one();
        self.release.notified().await;
    }

    async fn wait_until_held(&self) {
        wait_for(&self.entered).await;
    }
}

async fn wait_for(signal: &Notify) {
    tokio::time::timeout(Duration::from_secs(5), signal.notified())
        .await
        .unwrap();
}

#[derive(Clone, Copy)]
enum Renewal {
    Forward,
    Hold,
    Refuse,
    RefuseForGood,
    Timeout,
    Transport,
    MoveAccount,
    MoveCredential,
}

struct Route {
    delegate: RoutingPeerFake,
    store: RealtimeStore,
    start: Option<Gate>,
    held_renewal: Gate,
    script: Mutex<VecDeque<Renewal>>,
    renewals: Mutex<Vec<Value>>,
}

impl Route {
    fn install(
        f: &mut TokenFixture,
        held_start: bool,
        script: impl Into<VecDeque<Renewal>>,
    ) -> Arc<Self> {
        let route = Arc::new(Self {
            delegate: RoutingPeerFake::new(f.f.routing.clone()),
            store: RealtimeStore::new(f.f.calls.inputs.store.clone()),
            start: held_start.then(Gate::default),
            held_renewal: Gate::default(),
            script: Mutex::new(script.into()),
            renewals: Mutex::default(),
        });
        Arc::get_mut(&mut f.f.calls).unwrap().inputs.routing =
            Arc::new(RoutingClient::new(route.clone()));
        route
    }

    fn check(&self, sequence: u64, previous: &AccountForAnswer) {
        let renewals = self.renewals.lock().unwrap();
        let renew = &renewals[(sequence - 1) as usize];
        assert_eq!(
            renew["admission_id"],
            format!("{}/renew/{sequence}", previous.admission.id)
        );
        assert_eq!(renew["conversation_key"], conversation_key().as_str());
        assert_eq!(renew["provider"], "google");
        assert_eq!(renew["mode"], "renew");
        assert_eq!(
            renew["expected_pin"],
            json!({"id":previous.pin.id,"generation":previous.pin.generation})
        );
        assert!(renew.get("decision_id").is_none());
    }
}

#[async_trait]
impl PeerTransport for Route {
    async fn call(&self, method: &str, body: Value) -> Result<Vec<u8>, PeerError> {
        if method == "route.account_observe" && body["kind"] == "admission_started" {
            let record = self.store.gemini_binding(PRINCIPAL, CALL).unwrap().unwrap();
            assert!(record.admission_served);
            assert_eq!(body["admission_id"], record.admission.admission.id);
            assert_eq!(body["run_id"], CALL);
            if let Some(start) = &self.start {
                start.hold().await;
            }
        }
        if method == "route.account_for" && body["mode"] == "renew" {
            self.renewals.lock().unwrap().push(body.clone());
            let step = self
                .script
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(Renewal::Forward);
            match step {
                Renewal::Forward => {}
                Renewal::Hold => self.held_renewal.hold().await,
                Renewal::Refuse => {
                    return Err(PeerError::Refused(
                        json!({"code":"account_hold","message":"fixture hold","detail":{"until_ms":2000}}),
                    ))
                }
                Renewal::RefuseForGood => {
                    return Err(PeerError::Refused(
                        json!({"code":"account_not_authorized","message":"fixture refusal","detail":{}}),
                    ))
                }
                Renewal::Timeout => return std::future::pending().await,
                Renewal::Transport => return Err(PeerError::Unavailable),
                Renewal::MoveAccount | Renewal::MoveCredential => {
                    let mut admission = self
                        .store
                        .gemini_binding(PRINCIPAL, CALL)
                        .unwrap()
                        .unwrap()
                        .admission;
                    admission.admission.id = body["admission_id"].as_str().unwrap().into();
                    let account = &mut admission.account;
                    if matches!(step, Renewal::MoveAccount) {
                        account.account_id = "invented-other-account".into();
                    } else {
                        account.credential_id = "invented-other-credential".into();
                    }
                    admission.pin.generation += 1;
                    return cortexkit_role_routing::wire::reply_body(&admission)
                        .map_err(|_| PeerError::InvalidReply);
                }
            }
            let reply = self.delegate.call(method, body).await?;
            let mut answer: AccountForAnswer = cortexkit_role_routing::wire::read_reply(&reply)
                .map_err(|_| PeerError::InvalidReply)?;
            // Routing distinguishes the initial admission deadline from the running lease.
            answer.pin.admission_valid_until_ms = answer.pin.lease_valid_until_ms - 10_000;
            return cortexkit_role_routing::wire::reply_body(&answer)
                .map_err(|_| PeerError::InvalidReply);
        }
        self.delegate.call(method, body).await
    }
}

async fn attach(f: &TokenFixture, pass: &TokenAnswer) {
    f.f.calls
        .started(PRINCIPAL, start(pass, INTERACTION))
        .await
        .unwrap();
}

/// A repeat that routing did not grant says so, with routing's code if it gave one.
fn assert_not_renewed(error: Refusal, step: Renewal) {
    use RefusalClass::{Permanent, Transient};
    let (class, code, retry) = match step {
        // Routing names the time 2000 for its hold.
        Renewal::Refuse => (Transient, Some("account_hold"), Some(2_000 - NOW)),
        Renewal::RefuseForGood => (Permanent, Some("account_not_authorized"), None),
        _ => (Transient, None, Some(5_000)),
    };
    assert_eq!(error.code, "routing_refused");
    assert_eq!(error.detail.class, class);
    assert_eq!(error.detail.retry_after_ms, retry);
    assert_eq!(
        error.detail.members.get("routing_code"),
        code.map(Value::from).as_ref()
    );
}

#[tokio::test]
async fn gemini_repeat_identity_and_protocol_are_checked_before_available() {
    let f = TokenFixture::new(2, BudgetFake::new([allow()]));
    let handler = f.handler(60_000).await;
    let first = routed_token(&handler, request()).await.unwrap();
    for attached in [false, true] {
        if attached {
            f.f.calls
                .started(PRINCIPAL, start(&first, INTERACTION))
                .await
                .unwrap();
            until(|| count_route(&f.f.routing, "admission_started") == 1).await;
        }
        let row = f.vendor.row();
        let routing = f.f.routing.calls();
        let mints = f.vendor.mint_lifetimes.lock().unwrap().len();
        assert_eq!(f.lane.in_use(), 1);
        // Another model, agent or purpose is not a repeat of this call, whatever
        // protocols the request offers.
        for offered in [
            request().protocols,
            Some(vec![CallProtocol::OpenAiLive]),
            Some(vec![]),
        ] {
            for model in [LiveModel::Duplex1.name(), "gpt-live-1.2", "invented-model"] {
                let mut changed = request();
                changed.model = model.into();
                changed.protocols = offered.clone();
                let error = routed_token(&handler, changed).await.unwrap_err();
                assert_eq!(error.code, "call_id_reuse", "{model}");
                assert_eq!(error.detail.class, RefusalClass::Permanent);
            }
        }
        let mut changed = request();
        changed.agent_id = "invented-other-agent".into();
        assert_eq!(f.token(changed).await.unwrap_err().code, "call_id_reuse");
        let mut changed = request();
        changed.purpose = RealtimePurpose::new("dictation");
        let error = routed_token(&handler, changed).await.unwrap_err();
        assert_eq!(error.code, "unsupported");
        assert_eq!(error.detail.members["field"], "purpose");
        let mut changed = request();
        changed.protocols = Some(vec![CallProtocol::OpenAiLive]);
        assert_eq!(
            routed_token(&handler, changed).await.unwrap_err().code,
            "protocol_unsupported"
        );
        let mut changed = request();
        changed.decision_id = "é".repeat(257);
        let error = routed_token(&handler, changed).await.unwrap_err();
        assert_eq!(error.code, "invalid_params");
        assert_eq!(error.detail.members["field"], "decision_id");
        assert_eq!(f.vendor.row(), row);
        assert_eq!(f.f.routing.calls(), routing);
        assert_eq!(f.vendor.mint_lifetimes.lock().unwrap().len(), mints);
        // A repeat's own decision is only checked for its length.
        let mut later = request();
        later.decision_id = "é".repeat(256);
        let again = routed_token(&handler, later).await.unwrap();
        let reference = Reference::decode(&again.token_ref, &f.f.calls.key).unwrap();
        assert_eq!(reference.request.decision_id, request().decision_id);
    }
    assert_eq!(f.vendor.creates.load(Ordering::SeqCst), 1);
    assert_eq!(f.budget.requests.lock().unwrap().len(), 1);
    assert_eq!(f.forks("session.fork_prepare"), 1);
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn call_started_renews_nothing_and_its_report_holds_up_no_repeat() {
    let mut f = TokenFixture::new(1, BudgetFake::new([allow()]));
    let route = Route::install(&mut f, true, VecDeque::new());
    let pass = f.token(request()).await.unwrap();
    let initial = f.vendor.row().admission;
    attach(&f, &pass).await;
    let gate = route.start.as_ref().unwrap();
    gate.wait_until_held().await;
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(route.renewals.lock().unwrap().is_empty());

    f.f.routing.set_admission_ttl_ms(30_000);
    let second = f.token(request()).await.unwrap();
    route.check(1, &initial);
    let renewed = f.vendor.row();
    assert_eq!(renewed.renewal_sequence, 1);
    assert_eq!(renewed.admission.admission.id, initial.admission.id);
    // A running call goes by the lease, not by the time given to work that waits.
    assert_eq!(renewed.admission.pin.admission_valid_until_ms, NOW + 20_000);
    assert_eq!(renewed.admission.pin.lease_valid_until_ms, NOW + 30_000);
    assert_eq!(second.expires_at_ms, NOW + 30_000);
    assert_eq!(second.interaction_id, pass.interaction_id);
    assert_eq!(count_route(&f.f.routing, "admission_started"), 0);
    gate.release.notify_one();
    until(|| count_route(&f.f.routing, "admission_started") == 1).await;
    assert_eq!(route.renewals.lock().unwrap().len(), 1);
    assert_eq!(f.lane.in_use(), 1);
    assert_eq!(f.vendor.creates.load(Ordering::SeqCst), 1);
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn renewals_not_granted_give_no_pass_and_leave_the_call_as_it_was() {
    let steps = [
        Renewal::Refuse,
        Renewal::RefuseForGood,
        Renewal::Timeout,
        Renewal::Transport,
        Renewal::MoveAccount,
        Renewal::MoveCredential,
    ];
    for attached in [false, true] {
        let mut f = TokenFixture::new(1, BudgetFake::new([allow()]));
        let route = Route::install(&mut f, false, steps);
        let pass = f.token(request()).await.unwrap();
        if attached {
            attach(&f, &pass).await;
        }
        let before = f.vendor.row();
        for (sequence, step) in (1..).zip(steps) {
            assert_not_renewed(f.token(request()).await.unwrap_err(), step);
            route.check(sequence, &before.admission);
            let row = f.vendor.row();
            assert_eq!(row.renewal_sequence, 0);
            assert_eq!(row.admission, before.admission);
            assert_eq!(row.admission_served, attached);
            assert!(!row.terminal);
            assert_eq!(binding(&row).passes.len(), 1);
            assert_eq!(f.vendor.mint_lifetimes.lock().unwrap().len(), 1);
        }
        tokio::time::advance(f.f.calls.timeout() * 2).await;
        assert_eq!(route.renewals.lock().unwrap().len(), steps.len());
        let next = f.token(request()).await.unwrap();
        assert_eq!(next.interaction_id, pass.interaction_id);
        route.check(7, &before.admission);
        let row = f.vendor.row();
        assert_eq!(row.renewal_sequence, 7);
        assert_ne!(
            row.admission.pin.generation,
            before.admission.pin.generation
        );
        assert_eq!(row.admission.admission.id, before.admission.admission.id);
        assert_eq!(f.vendor.mint_lifetimes.lock().unwrap().len(), 2);
        assert_eq!(count_route(&f.f.routing, "run_finished"), 0);
        f.f.calls.shutdown().await;
    }
}

#[tokio::test]
async fn concurrent_repeats_wait_and_use_successive_renewal_ids_and_pins() {
    for (model, attached) in [
        (LiveModel::Live1, false),
        (LiveModel::Live1, true),
        (LiveModel::Duplex1, false),
        (LiveModel::Duplex1, true),
    ] {
        let mut f = TokenFixture::for_model(model, 1, BudgetFake::new([allow()]));
        let route = Route::install(&mut f, false, [Renewal::Hold]);
        let pass = f.token(request_for(model)).await.unwrap();
        if attached {
            attach(&f, &pass).await;
        }
        let initial = f.vendor.row();
        let mut a = Box::pin(f.token(request_for(model)));
        assert!(futures_util::poll!(&mut a).is_pending());
        route.held_renewal.wait_until_held().await;
        route.check(1, &initial.admission);
        let mut b = Box::pin(f.token(request_for(model)));
        assert!(futures_util::poll!(&mut b).is_pending());
        tokio::task::yield_now().await;
        assert_eq!(route.renewals.lock().unwrap().len(), 1);
        // The old pass expires while renewal is in flight, not during reservation or mint.
        let now = pass.expires_at_ms.div_ceil(1_000) * 1_000;
        f.f.clock.0.store(now, Ordering::SeqCst);
        f.f.routing.advance_clock(now - NOW);
        f.vendor.hold_mint.store(true, Ordering::SeqCst);
        route.held_renewal.release.notify_one();
        wait_for(&f.vendor.mint_entered).await;
        let renewed = f.vendor.row();
        assert_eq!(renewed.renewal_sequence, 1);
        assert!(binding(&renewed).passes.is_empty());
        f.vendor.hold_mint.store(false, Ordering::SeqCst);
        f.vendor.mint_release.notify_one();
        let (a, b) = tokio::join!(a, b);
        let a = a.unwrap();
        let b = b.unwrap();
        assert!(a.token_ref != b.token_ref);
        let a_pin = Reference::decode(&a.token_ref, &f.f.calls.key)
            .unwrap()
            .admission;
        route.check(2, &a_pin);
        assert_eq!(route.renewals.lock().unwrap().len(), 2);
        assert_eq!(f.vendor.row().renewal_sequence, 2);
        assert_eq!(f.lane.in_use(), 1);
        assert_eq!(f.budget.requests.lock().unwrap().len(), 1);
        assert_eq!(f.forks("session.fork_prepare"), 1);
        assert_eq!(f.vendor.creates.load(Ordering::SeqCst), 1);
        f.f.calls.shutdown().await;
    }
}

fn set_clock(f: &TokenFixture, now: u64) {
    f.f.routing.advance_clock(now - f.f.calls.now());
    f.f.clock.0.store(now, Ordering::SeqCst);
}

#[tokio::test(start_paused = true)]
async fn repeats_alone_keep_a_call_that_has_not_started_until_the_latest_bound() {
    let mut f = TokenFixture::new(1, BudgetFake::new([allow()]));
    let route = Route::install(&mut f, false, VecDeque::new());
    f.f.routing.set_admission_ttl_ms(60_000);
    f.token(request()).await.unwrap();
    set_clock(&f, NOW + 45_000);
    f.token(request()).await.unwrap();
    tokio::time::sleep(Duration::from_secs(3)).await;
    let row = f.vendor.row();
    assert!(!row.terminal);
    // The fixture's routing gives waiting work ten seconds less than running work.
    assert_eq!(
        row.admission.pin.admission_valid_until_ms,
        f.f.calls.now() + 50_000
    );
    let bound = f.vendor.row().admission.pin.admission_valid_until_ms;
    set_clock(&f, bound - 1);
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(!f.vendor.row().terminal);
    set_clock(&f, bound);
    until(|| !f.vendor.row().cleanup_pending).await;
    assert_eq!(f.token(request()).await.unwrap_err().code, "call_id_reuse");
    assert_eq!(route.renewals.lock().unwrap().len(), 1);
    let answer = f.f.calls.store.call_ended_answer(PRINCIPAL, CALL).unwrap();
    assert!(answer.unwrap().failure.is_none());
    assert_eq!(count_route(&f.f.routing, "run_finished"), 1);
    assert_eq!(f.usage_count(), 0);
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn no_repeat_keeps_a_call_that_never_starts_past_two_minutes() {
    const LIMIT: u64 = 120_000;
    for starts in [false, true] {
        let mut f = TokenFixture::new(1, BudgetFake::new([allow(), allow()]));
        Route::install(&mut f, false, VecDeque::new());
        f.f.routing.set_admission_ttl_ms(60_000);
        let mut pass = f.token(request()).await.unwrap();
        for at in [45_000, 90_000, LIMIT - 1_000] {
            set_clock(&f, NOW + at);
            pass = f.token(request()).await.unwrap();
        }
        assert_eq!(pass.expires_at_ms, NOW + LIMIT);
        if starts {
            attach(&f, &pass).await;
        }
        set_clock(&f, NOW + LIMIT - 1);
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert!(!f.vendor.row().terminal);

        set_clock(&f, NOW + LIMIT);
        if starts {
            tokio::time::sleep(Duration::from_secs(3)).await;
            f.token(request()).await.unwrap();
            assert!(!f.vendor.row().terminal);
        } else {
            until(|| !f.vendor.row().cleanup_pending && f.vendor.row().terminal).await;
            assert_eq!(f.token(request()).await.unwrap_err().code, "call_id_reuse");
            assert_eq!(
                binding(&f.vendor.row()).end_reason,
                Some(GeminiPendingEnd::AdmissionLapsed)
            );
            assert_eq!(f.lane.in_use(), 0);
            assert_eq!(f.usage_count(), 0);
        }
        f.f.calls.shutdown().await;
    }
}

#[tokio::test]
async fn ending_an_unstarted_call_releases_it_only_after_a_sent_renewal() {
    let mut f = TokenFixture::new(1, BudgetFake::new([allow()]));
    let route = Route::install(&mut f, false, [Renewal::Hold]);
    f.token(request()).await.unwrap();
    let initial = f.vendor.row().admission;
    let mut repeat = Box::pin(f.token(request()));
    assert!(futures_util::poll!(&mut repeat).is_pending());
    route.held_renewal.wait_until_held().await;
    let ended =
        f.f.calls
            .ended(PRINCIPAL, CallEndedRequest::new(CALL.into()))
            .await
            .unwrap();
    assert!(ended.failure.is_none());
    assert_eq!(f.lane.in_use(), 0);
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(count_route(&f.f.routing, "run_finished"), 0);
    route.held_renewal.release.notify_one();
    assert_eq!(repeat.await.unwrap_err().code, "call_id_reuse");
    until(|| !f.vendor.row().cleanup_pending).await;
    assert_eq!(count_route(&f.f.routing, "run_finished"), 1);
    let released = f.vendor.row().admission;
    assert_eq!(released.admission.id, initial.admission.id);
    assert_ne!(released.pin.generation, initial.pin.generation);
    assert_eq!(f.vendor.mint_lifetimes.lock().unwrap().len(), 1);
    f.f.calls.shutdown().await;
}
