//! What a withdrawn or unchecked model catalog does to Gemini Live calls.
use colliculus_engines::gemini_live::LiveModel;

use super::{
    super::*,
    attach::start,
    front::{request_for, CALL, PRINCIPAL},
    token::{allow, count_route, TokenFixture, HOLD, INTERACTION},
};
use crate::budget::tests::Fake as BudgetFake;

fn reads(f: &TokenFixture) -> usize {
    use crate::peers::fake::VaultCall;
    f.f.vault
        .calls()
        .iter()
        .filter(|call| matches!(call, VaultCall::GetScoped { .. }))
        .count()
}

#[tokio::test(start_paused = true)]
async fn a_withdrawal_refuses_a_gemini_call_before_anything_is_created() {
    for model in LiveModel::ALL {
        a_withdrawal_refuses_a_gemini_call_before_anything_is_created_on(model).await;
    }
}

async fn a_withdrawal_refuses_a_gemini_call_before_anything_is_created_on(model: LiveModel) {
    let f = TokenFixture::for_model(model, 1, BudgetFake::new([allow()]));
    f.f.trust.withdraw();
    let error = f.token(request_for(model)).await.unwrap_err();
    assert_eq!(error.detail.members["reason"], "catalog_withdrawn");
    assert!(f.budget.requests.lock().unwrap().is_empty());
    assert_eq!(reads(&f), 0);

    let f = TokenFixture::for_model(model, 1, BudgetFake::new([allow()]));
    let trust = f.f.trust.clone();
    f.f.vault.on_read(move || trust.withdraw());
    let error = f.token(request_for(model)).await.unwrap_err();
    assert_eq!(error.code, "engine_unavailable");
    assert_eq!(error.detail.members["reason"], "catalog_withdrawn");
    assert_eq!(reads(&f), 1);
    assert_eq!(f.vendor.creates.load(Ordering::SeqCst), 0);
    assert!(f.vendor.mint_lifetimes.lock().unwrap().is_empty());
    until(|| {
        *f.budget.releases.lock().unwrap() == [HOLD]
            && count_route(&f.f.routing, "run_finished") == 1
    })
    .await;
    assert_eq!(f.lane.in_use(), 0);
    assert_eq!(f.usage_count(), 0);
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn catalog_trust_sample_a_withdrawal_ends_a_gemini_call_once_and_mints_no_other_pass() {
    for model in LiveModel::ALL {
        catalog_trust_sample_a_withdrawal_ends_a_gemini_call_once_and_mints_no_other_pass_on(model)
            .await;
    }
}

async fn catalog_trust_sample_a_withdrawal_ends_a_gemini_call_once_and_mints_no_other_pass_on(
    model: LiveModel,
) {
    let f = TokenFixture::for_model(model, 1, BudgetFake::new([allow(), allow()]));
    let pass = f.token(request_for(model)).await.unwrap();
    f.f.calls
        .started(PRINCIPAL, start(&pass, INTERACTION))
        .await
        .unwrap();
    let mut watch =
        f.f.calls
            .watch(PRINCIPAL, WatchRequest::new(CALL.into()))
            .unwrap();

    // While the check can't be made the call goes on, but gets no new pass.
    f.f.trust
        .set_file(Err(std::io::ErrorKind::PermissionDenied));
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(!f.vendor.row().terminal);
    let error = f.token(request_for(model)).await.unwrap_err();
    assert_eq!(error.detail.members["reason"], "catalog_unchecked");
    assert_eq!(f.vendor.mint_lifetimes.lock().unwrap().len(), 1);

    f.f.trust.withdraw();
    let event = watch.events.recv().await.unwrap();
    let ended = crate::service::Handler::watch_answer(&watch, event);
    assert_eq!(ended.event_type, WatchType::Ended);
    crate::catalog::samples::sample(
        "gemini-call-ended.json",
        serde_json::json!({"frame":"stream_data","event":ended}),
    );
    let failure = ended.failure.unwrap();
    assert_eq!(failure.code, "engine_unavailable");
    assert_eq!(failure.detail.unwrap()["reason"], "catalog_withdrawn");
    until(|| {
        *f.budget.releases.lock().unwrap() == [HOLD]
            && count_route(&f.f.routing, "run_finished") == 1
    })
    .await;
    assert_eq!(f.vendor.row().usage.status, UsageStatus::Ended);
    assert_eq!(f.usage_count(), 1);
    assert_eq!(f.lane.in_use(), 0);
    assert!(watch.events.try_recv().is_err());
    f.f.calls.shutdown().await;
}
