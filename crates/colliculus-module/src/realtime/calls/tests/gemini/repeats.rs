use super::{
    super::*,
    attach::start,
    binding::binding,
    front::{request, request_for, CALL, PRINCIPAL},
    token::{allow, count_route, routed_token, TokenFixture, INTERACTION, NOW},
};
use crate::{
    budget::tests::Fake as BudgetFake,
    peers::{fake::RoutingPeerFake, PeerError, PeerTransport, RoutingClient},
};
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
    Timeout,
    Transport,
    MoveAccount,
}

struct Route {
    delegate: RoutingPeerFake,
    store: RealtimeStore,
    start: Option<Gate>,
    held_renewal: Gate,
    unanswered: Notify,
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
            unanswered: Notify::new(),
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
                Renewal::Timeout => {
                    self.unanswered.notify_one();
                    return std::future::pending().await;
                }
                Renewal::Transport => return Err(PeerError::Unavailable),
                Renewal::MoveAccount => {
                    let mut admission = self
                        .store
                        .gemini_binding(PRINCIPAL, CALL)
                        .unwrap()
                        .unwrap()
                        .admission;
                    admission.admission.id = body["admission_id"].as_str().unwrap().into();
                    admission.account.account_id = "invented-other-account".into();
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

fn assert_unavailable(error: Refusal) {
    assert_eq!(error.code, "vendor_unavailable");
    assert_eq!(error.detail.class, RefusalClass::Transient);
    assert_eq!(error.detail.retry_after_ms, Some(5_000));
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
            // A successful repeat waits for the start observation and first renewal.
            routed_token(&handler, request()).await.unwrap();
        }
        let row = f.vendor.row();
        let routing = f.f.routing.calls();
        let mints = f.vendor.mint_lifetimes.lock().unwrap().len();
        assert_eq!(f.lane.in_use(), 1);
        let mut changed = request();
        changed.model = "gpt-realtime-2.1".into();
        changed.protocols = Some(vec![CallProtocol::OpenAiRealtime]);
        assert_eq!(
            routed_token(&handler, changed.clone())
                .await
                .unwrap_err()
                .code,
            "protocol_unsupported"
        );
        changed.protocols = request().protocols;
        let model_error = routed_token(&handler, changed).await.unwrap_err();
        assert_eq!(model_error.code, "invalid_params");
        assert_eq!(model_error.detail.members["field"], "model");
        let mut other_google_model = request();
        other_google_model.model = LiveModel::Duplex1.name().into();
        let model_error = routed_token(&handler, other_google_model)
            .await
            .unwrap_err();
        assert_eq!(model_error.detail.members["field"], "model");
        let mut changed = request();
        changed.purpose = RealtimePurpose::Dictation;
        let purpose_error = routed_token(&handler, changed).await.unwrap_err();
        assert_eq!(purpose_error.code, "invalid_params");
        assert_eq!(purpose_error.detail.members["field"], "purpose");
        let mut changed = request();
        changed.agent_id = "invented-other-agent".into();
        let agent_error = f.token(changed).await.unwrap_err();
        assert_eq!(agent_error.code, "invalid_params");
        assert_eq!(agent_error.detail.members["field"], "agent_id");
        assert_eq!(f.vendor.row(), row);
        assert_eq!(f.f.routing.calls(), routing);
        assert_eq!(f.vendor.mint_lifetimes.lock().unwrap().len(), mints);
    }
    assert_eq!(f.vendor.creates.load(Ordering::SeqCst), 1);
    assert_eq!(f.budget.requests.lock().unwrap().len(), 1);
    assert_eq!(f.forks("session.fork_prepare"), 1);
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn start_answer_precedes_held_observation_and_repeat_uses_the_second_ordinal() {
    for (first, succeeds) in [(Renewal::Forward, true), (Renewal::Refuse, false)] {
        let mut f = TokenFixture::new(1, BudgetFake::new([allow()]));
        let route = Route::install(&mut f, true, [first, Renewal::Hold]);
        let pass = f.token(request()).await.unwrap();
        let initial = f.vendor.row().admission;
        let answer =
            f.f.calls
                .started(PRINCIPAL, start(&pass, INTERACTION))
                .await
                .unwrap();
        assert_eq!(answer.vendor_session_id, INTERACTION);
        let gate = route.start.as_ref().unwrap();
        gate.wait_until_held().await;
        assert_eq!(f.vendor.row().renewal_sequence, 0);
        assert!(route.renewals.lock().unwrap().is_empty());

        let mut repeat = Box::pin(f.token(request()));
        assert!(futures_util::poll!(&mut repeat).is_pending());
        tokio::task::yield_now().await;
        assert!(route.renewals.lock().unwrap().is_empty());
        gate.release.notify_one();
        route.held_renewal.wait_until_held().await;
        route.check(1, &initial);
        let after_start = f.vendor.row();
        route.check(2, &after_start.admission);
        assert_eq!(after_start.renewal_sequence, u64::from(succeeds));
        assert_eq!(after_start.admission == initial, !succeeds);
        assert_eq!(count_route(&f.f.routing, "admission_started"), 1);
        assert_eq!(f.vendor.mint_lifetimes.lock().unwrap().len(), 1);

        f.f.routing.set_admission_ttl_ms(30_000);
        route.held_renewal.release.notify_one();
        let second = repeat.await.unwrap();
        let renewed = f.vendor.row();
        assert_eq!(renewed.renewal_sequence, 2);
        assert_eq!(renewed.admission.admission.id, initial.admission.id);
        assert_eq!(renewed.admission.pin.admission_valid_until_ms, NOW + 20_000);
        assert_eq!(renewed.admission.pin.lease_valid_until_ms, NOW + 30_000);
        assert_eq!(second.expires_at_ms, NOW + 30_000);
        assert_eq!(second.interaction_id, pass.interaction_id);
        assert_eq!(f.lane.in_use(), 1);
        assert_eq!(f.vendor.creates.load(Ordering::SeqCst), 1);
        f.f.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn failed_renewals_keep_the_pin_and_later_success_does_not_reuse_an_id() {
    let mut f = TokenFixture::new(1, BudgetFake::new([allow()]));
    let route = Route::install(
        &mut f,
        false,
        [
            Renewal::Timeout,
            Renewal::Refuse,
            Renewal::Timeout,
            Renewal::Transport,
            Renewal::MoveAccount,
        ],
    );
    let pass = f.token(request()).await.unwrap();
    let initial = f.vendor.row().admission;
    let start = start(&pass, INTERACTION);
    let answer = f.f.calls.started(PRINCIPAL, start.clone()).await.unwrap();
    wait_for(&route.unanswered).await;
    assert_eq!(f.f.calls.started(PRINCIPAL, start).await.unwrap(), answer);
    route.check(1, &initial);
    assert_eq!(f.vendor.row().admission, initial);

    for sequence in 2..=5 {
        assert_unavailable(f.token(request()).await.unwrap_err());
        route.check(sequence, &initial);
        let attached = f.vendor.row();
        assert_eq!(attached.renewal_sequence, 0);
        assert_eq!(attached.admission, initial);
        assert!(attached.admission_served && !attached.terminal);
        assert_eq!(binding(&attached).passes.len(), 1);
        assert_eq!(f.vendor.mint_lifetimes.lock().unwrap().len(), 1);
    }
    tokio::time::advance(f.f.calls.timeout() * 2).await;
    assert_eq!(route.renewals.lock().unwrap().len(), 5);
    let next = f.token(request()).await.unwrap();
    assert_eq!(next.interaction_id, pass.interaction_id);
    route.check(6, &initial);
    let attached = f.vendor.row();
    assert_eq!(attached.renewal_sequence, 6);
    assert_ne!(attached.admission.pin.generation, initial.pin.generation);
    assert_eq!(attached.admission.admission.id, initial.admission.id);
    assert_eq!(f.vendor.mint_lifetimes.lock().unwrap().len(), 2);
    f.f.calls.shutdown().await;
}

#[tokio::test]
async fn concurrent_repeats_wait_and_use_successive_renewal_ids_and_pins() {
    for model in LiveModel::ALL {
        concurrent_repeats_wait_and_use_successive_renewal_ids_and_pins_on(model).await;
    }
}

async fn concurrent_repeats_wait_and_use_successive_renewal_ids_and_pins_on(model: LiveModel) {
    let mut f = TokenFixture::for_model(model, 1, BudgetFake::new([allow()]));
    let route = Route::install(&mut f, false, [Renewal::Forward, Renewal::Hold]);
    let pass = f.token(request_for(model)).await.unwrap();
    f.f.calls
        .started(PRINCIPAL, start(&pass, INTERACTION))
        .await
        .unwrap();
    let mut a = Box::pin(f.token(request_for(model)));
    assert!(futures_util::poll!(&mut a).is_pending());
    route.held_renewal.wait_until_held().await;
    let after_start = f.vendor.row();
    assert_eq!(after_start.renewal_sequence, 1);
    route.check(2, &after_start.admission);
    let mut b = Box::pin(f.token(request_for(model)));
    assert!(futures_util::poll!(&mut b).is_pending());
    tokio::task::yield_now().await;
    assert_eq!(route.renewals.lock().unwrap().len(), 2);
    // The old pass expires while renewal is in flight, not during reservation or mint.
    let now = pass.expires_at_ms.div_ceil(1_000) * 1_000;
    f.f.clock.0.store(now, Ordering::SeqCst);
    f.f.routing.advance_clock(now - NOW);
    f.vendor.hold_mint.store(true, Ordering::SeqCst);
    route.held_renewal.release.notify_one();
    wait_for(&f.vendor.mint_entered).await;
    let renewed = f.vendor.row();
    assert_eq!(renewed.renewal_sequence, 2);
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
    route.check(3, &a_pin);
    assert_eq!(route.renewals.lock().unwrap().len(), 3);
    assert_eq!(f.vendor.row().renewal_sequence, 3);
    assert_eq!(f.lane.in_use(), 1);
    assert_eq!(f.budget.requests.lock().unwrap().len(), 1);
    assert_eq!(f.forks("session.fork_prepare"), 1);
    assert_eq!(f.vendor.creates.load(Ordering::SeqCst), 1);
    f.f.calls.shutdown().await;
}
