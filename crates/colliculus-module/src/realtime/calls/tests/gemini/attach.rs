use super::{
    super::*,
    binding::binding,
    front::{request, request_for, LiveFixture, CALL, PRINCIPAL},
    token::{allow, count_route, routed_token, TokenFixture, EXTENDED_TTL, HOLD, INTERACTION, NOW},
};
use crate::budget::tests::Fake as BudgetFake;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine as _};
use colliculus_engines::gemini_live::LiveModel;

pub(super) fn start(pass: &TokenAnswer, interaction: &str) -> CallStartedRequest {
    CallStartedRequest::new(CALL.into(), pass.token_ref.clone(), interaction.into())
}

/// Routing knows a call by the caller and the call id alone.
pub(super) fn conversation_key() -> String {
    let identity = format!(r#"{{"call_id":"{CALL}","principal":"{PRINCIPAL}"}}"#);
    format!("call:{:x}", Sha256::digest(identity))
}

#[tokio::test]
async fn expired_pass_does_not_consume_the_binding_and_fresh_pass_attaches_once() {
    for model in LiveModel::ALL {
        expired_pass_does_not_consume_the_binding_and_fresh_pass_attaches_once_on(model).await;
    }
}

async fn expired_pass_does_not_consume_the_binding_and_fresh_pass_attaches_once_on(
    model: LiveModel,
) {
    let f = TokenFixture::for_model(model, 1, BudgetFake::new([allow()]));
    let handler = f.handler(1_000).await;
    let a = routed_token(&handler, request_for(model)).await.unwrap();
    assert!(!f.vendor.row().admission_served);
    let delta = 2_000;
    f.f.clock.0.store(NOW + delta, Ordering::SeqCst);
    f.f.routing.advance_clock(delta);
    let mut repeat = request_for(model);
    repeat.decision_id = "invented-repeat-decision".into();
    let b = routed_token(&handler, repeat).await.unwrap();
    assert_eq!(b.interaction_id.as_deref(), Some(INTERACTION));
    assert!(a.token_ref != b.token_ref);
    assert_eq!(f.lane.in_use(), 1);
    assert_eq!(count_route(&f.f.routing, "route.account_for"), 2);
    assert_eq!(f.budget.requests.lock().unwrap().len(), 1);
    assert_eq!(f.forks("session.fork_prepare"), 1);
    let pending = f.vendor.row();
    let asked = f.f.routing.calls();
    let (_, asked) = asked
        .iter()
        .find(|(method, _)| method == "route.account_for")
        .unwrap();
    assert_eq!(asked["conversation_key"], conversation_key().as_str());
    assert!(pending
        .admission
        .admission
        .id
        .starts_with(&format!("{}/t/", conversation_key())));
    assert_eq!(binding(&pending).passes.len(), 1);
    assert_eq!(
        binding(&pending)
            .hold_id
            .as_ref()
            .map(|hold| hold.id.as_str()),
        Some(HOLD)
    );
    let calls = &f.f.calls;
    assert_eq!(
        calls
            .started(PRINCIPAL, start(&a, INTERACTION))
            .await
            .unwrap_err()
            .code,
        "token_call_mismatch"
    );
    assert_eq!(
        calls
            .started(PRINCIPAL, start(&b, "invented-other-interaction"))
            .await
            .unwrap_err()
            .code,
        "vendor_call_mismatch"
    );
    assert_eq!(f.vendor.row(), pending);
    // Passes that never attached start and release nothing, the expired one
    // included.
    assert_eq!(count_route(&f.f.routing, "admission_started"), 0);
    assert_eq!(count_route(&f.f.routing, "run_finished"), 0);

    let started = start(&b, INTERACTION);
    let answer = calls.started(PRINCIPAL, started.clone()).await.unwrap();
    let attached = f.vendor.row();
    assert!(attached.admission_served);
    assert_eq!(attached.usage.started_at_ms, NOW + delta);
    assert_eq!(attached.forks, pending.forks);
    assert_eq!(attached.usage.decision_id, pending.usage.decision_id);
    assert_eq!(
        attached.usage.budget_request_id,
        pending.usage.budget_request_id
    );
    assert_eq!(
        binding(&attached)
            .hold_id
            .as_ref()
            .map(|hold| hold.id.as_str()),
        Some(HOLD)
    );
    assert_eq!(binding(&attached).attached.as_ref().unwrap().answer, answer);
    assert_eq!(f.lane.in_use(), 1);
    f.f.clock.0.store(b.expires_at_ms, Ordering::SeqCst);
    assert_eq!(calls.started(PRINCIPAL, started).await.unwrap(), answer);
    assert_eq!(f.usage_count(), 0);

    // One start and one release for the whole call, both on its admission.
    calls
        .ended(PRINCIPAL, CallEndedRequest::new(CALL.into()))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        while !f.vendor.row().admission_released {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let observed: Vec<_> =
        f.f.routing
            .calls()
            .into_iter()
            .filter(|(method, _)| method == "route.account_observe")
            .map(|(_, body)| body)
            .collect();
    for kind in ["admission_started", "run_finished"] {
        let sent: Vec<_> = observed
            .iter()
            .filter(|body| body["kind"] == kind)
            .collect();
        assert_eq!(sent.len(), 1, "{kind}");
        assert_eq!(
            sent[0]["admission_id"],
            pending.admission.admission.id.as_str()
        );
    }
    calls.shutdown().await;
}

#[tokio::test]
async fn interaction_id_is_authenticated_in_gemini_reference() {
    let f = TokenFixture::new(1, BudgetFake::new([allow()]));
    let pass = f.token(request()).await.unwrap();
    let newer = f.token(request()).await.unwrap();
    let (body, signature) = pass.token_ref.split_once('.').unwrap();
    let reference = Reference::decode(&pass.token_ref, &f.f.calls.key).unwrap();
    assert_eq!(reference.interaction_id.as_deref(), Some(INTERACTION));
    let json = String::from_utf8(B64.decode(body).unwrap()).unwrap();
    let altered = json.replacen(
        &format!(r#""interaction_id":"{INTERACTION}""#),
        r#""interaction_id":"invented-different-interaction""#,
        1,
    );
    assert!(altered != json);
    let mut tampered = start(&pass, INTERACTION);
    tampered.token_ref = format!("{}.{signature}", B64.encode(altered));
    assert_eq!(
        Reference::decode(&tampered.token_ref, &f.f.calls.key)
            .err()
            .unwrap()
            .code,
        "token_call_mismatch"
    );
    assert_eq!(
        f.f.calls
            .started(PRINCIPAL, tampered)
            .await
            .unwrap_err()
            .code,
        "token_call_mismatch"
    );
    assert!(!f.vendor.row().admission_served);
    f.f.calls
        .started(PRINCIPAL, start(&pass, INTERACTION))
        .await
        .unwrap();
    assert_eq!(
        f.f.calls
            .started(PRINCIPAL, start(&newer, INTERACTION))
            .await
            .unwrap_err()
            .code,
        "call_id_reuse"
    );
    f.f.calls.shutdown().await;
}

#[tokio::test]
async fn attach_with_repeat_reference_preserves_first_decision_after_reopening_store() {
    for model in LiveModel::ALL {
        attach_with_repeat_reference_preserves_first_decision_after_reopening_store_on(model).await;
    }
}

async fn attach_with_repeat_reference_preserves_first_decision_after_reopening_store_on(
    model: LiveModel,
) {
    std::fs::create_dir_all("target/scratch").unwrap();
    let directory = tempfile::tempdir_in("target/scratch").unwrap();
    let path = directory.path().join("realtime.sqlite");
    let budget = BudgetFake::new([allow()]);
    let live = LiveFixture::for_model(
        model,
        Some(13),
        budget.client(),
        Store::open(&path).unwrap(),
    );
    let f = TokenFixture::from_live(1, budget, live);
    let first = f.token(request_for(model)).await.unwrap();
    let first_row = f.vendor.row();
    let mut repeat = request_for(model);
    repeat.decision_id = "invented-repeat-decision".into();
    let second = f.token(repeat).await.unwrap();
    assert!(first.token_ref != second.token_ref);
    let before_attach = f.vendor.row();
    assert_eq!(
        before_attach.admission.admission,
        first_row.admission.admission
    );
    assert_eq!(before_attach.admission.account, first_row.admission.account);
    assert_eq!(before_attach.renewal_sequence, 1);
    {
        let verdicts = f.budget.requests.lock().unwrap();
        assert_eq!(verdicts.len(), 1);
        assert_eq!(
            verdicts[0].decision_id.as_deref(),
            Some("invented-decision")
        );
    }
    assert_eq!(
        f.vendor.mint_lifetimes.lock().unwrap().as_slice(),
        &[[NOW, 60_000, NOW + EXTENDED_TTL]; 2]
    );
    let start = start(&second, INTERACTION);
    f.f.calls.started(PRINCIPAL, start.clone()).await.unwrap();
    f.f.calls.shutdown().await;
    drop(f);

    let store = RealtimeStore::new(Arc::new(Mutex::new(Store::open(&path).unwrap())));
    let recovered = store.recover(NOW + 1).unwrap();
    assert_eq!(recovered.len(), 1);
    let row = &recovered[0];
    assert!(!row.terminal);
    assert!(row.admission_served);
    assert_eq!(row.usage.decision_id.as_deref(), Some("invented-decision"));
    assert!(row.usage.budget_request_id.is_some());
    assert_eq!(
        row.usage.budget_request_id,
        first_row.usage.budget_request_id
    );
    assert_eq!(
        binding(row).hold_id.as_ref().map(|hold| hold.id.as_str()),
        Some(HOLD)
    );
    assert!(binding(row).attached.as_ref().unwrap().request == start);
}
