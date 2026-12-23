//! "Keep on my devices" for GPT-Live calls.

use super::{
    super::*,
    token::{allow, request, LiveFixture, CALL, OFFER, PRINCIPAL},
};
use crate::budget::tests::Fake as BudgetFake;

fn fixture(media: Option<MediaPrivacy>, local: bool) -> LiveFixture {
    let mut f = LiveFixture::new(BudgetFake::new([allow()]));
    choose(&mut f.calls, Kind::Realtime, media);
    let inputs = &mut Arc::get_mut(&mut f.calls).unwrap().inputs;
    inputs.rows[0].engine.local = local;
    inputs.declared.write().unwrap()[0].engine.local = local;
    f
}

#[tokio::test(start_paused = true)]
async fn a_gpt_live_call_kept_on_the_devices_is_refused_before_anything_happens() {
    let f = fixture(Some(MediaPrivacy::LocalOnly), false);
    let mut unoffered = request(Some(OFFER));
    unoffered.protocols = None;
    let mut dictation = request(Some(OFFER));
    dictation.purpose = RealtimePurpose::Dictation;
    for (request, expected) in [
        (unoffered, "protocol_unsupported"),
        (dictation, "unsupported"),
        (request(None), "invalid_params"),
    ] {
        assert_eq!(f.token(request).await.unwrap_err().code, expected);
    }

    stays_on_devices(&f.token(request(Some(OFFER))).await.unwrap_err());
    assert!(f.budget.asked().is_empty());
    assert!(f.runner.calls().is_empty());
    assert_eq!(realtime_rows(&f.calls), 0);
    f.nothing_held();

    // The refusal leaves the call id free, and an ended call id stays reused.
    f.calls
        .ended(PRINCIPAL, CallEndedRequest::new(CALL.into()))
        .await
        .unwrap();
    let error = f.token(request(Some(OFFER))).await.unwrap_err();
    assert_eq!(error.code, "call_id_reuse");
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_gpt_live_call_without_a_rule_or_on_a_local_engine_starts() {
    for (media, local) in [(None, false), (Some(MediaPrivacy::LocalOnly), true)] {
        let f = fixture(media, local);
        f.token(request(Some(OFFER))).await.unwrap();
        assert_eq!(f.vendor.created(), 1);
        f.calls.shutdown().await;
    }
}
