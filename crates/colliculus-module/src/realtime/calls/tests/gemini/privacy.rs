//! "Keep on my devices" for Gemini Live calls.

use super::{
    super::*,
    front::request,
    token::{allow, routed_token, TokenFixture},
};
use crate::budget::tests::Fake as BudgetFake;

fn fixture(media: Option<MediaPrivacy>, local: bool) -> TokenFixture {
    let mut f = TokenFixture::new(1, BudgetFake::new([allow()]));
    choose(&mut f.f.calls, Kind::Realtime, media);
    let inputs = &mut Arc::get_mut(&mut f.f.calls).unwrap().inputs;
    inputs.rows[0].engine.local = local;
    inputs.declared.write().unwrap()[0].engine.local = local;
    f
}

#[tokio::test(start_paused = true)]
async fn a_gemini_call_kept_on_the_devices_is_refused_before_anything_happens() {
    let f = fixture(Some(MediaPrivacy::LocalOnly), false);
    let handler = f.handler(60_000).await;
    let mut unoffered = request();
    unoffered.protocols = None;
    let mut dictation = request();
    dictation.purpose = RealtimePurpose::Dictation;
    let mut stranger = request();
    stranger.agent_id = "another-agent".into();
    for (request, expected) in [
        (unoffered, "protocol_unsupported"),
        (dictation, "unsupported"),
        (stranger, "unknown_agent"),
    ] {
        let error = routed_token(&handler, request).await.unwrap_err();
        assert_eq!(error.code, expected);
    }

    stays_on_devices(&routed_token(&handler, request()).await.unwrap_err());
    assert!(f.budget.asked().is_empty());
    assert_eq!(f.forks("role.describe"), 0);
    assert_eq!(f.forks("session.fork_prepare"), 0);
    assert!(f.f.routing.calls().is_empty());
    assert!(f.f.vault.calls().is_empty());
    assert_eq!(f.vendor.creates.load(Ordering::SeqCst), 0);
    assert!(f.vendor.mint_lifetimes.lock().unwrap().is_empty());
    assert_eq!(realtime_rows(&f.f.calls), 0);
    assert_eq!(f.lane.in_use(), 0);
    handler.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_gemini_call_without_a_rule_or_on_a_local_engine_gets_its_pass() {
    for (media, local) in [(None, false), (Some(MediaPrivacy::LocalOnly), true)] {
        let f = fixture(media, local);
        f.token(request()).await.unwrap();
        assert_eq!(f.vendor.creates.load(Ordering::SeqCst), 1);
        f.f.calls.shutdown().await;
    }
}
