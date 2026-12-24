//! "Keep on my devices" for Gemini Live calls.

use super::{
    super::*,
    attach::start,
    front::{request, PRINCIPAL},
    token::{allow, count_route, routed_token, TokenFixture, INTERACTION},
};
use crate::budget::tests::Fake as BudgetFake;

fn fixture(media: Option<MediaPrivacy>, local: bool) -> TokenFixture {
    let mut f = TokenFixture::new(1, BudgetFake::new([allow()]));
    choose(&f.f.calls, Kind::Realtime, media);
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
    dictation.purpose = RealtimePurpose::new("dictation");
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

#[tokio::test(start_paused = true)]
async fn a_gemini_repeat_after_the_choice_was_tightened_gets_no_pass_and_ends_nothing() {
    let f = fixture(Some(MediaPrivacy::LocalOnly), false);
    stays_on_devices(&f.token(request()).await.unwrap_err());
    // The refused call id still works once the person allows cloud engines.
    choose(
        &f.f.calls,
        Kind::Realtime,
        Some(MediaPrivacy::RemoteAllowed),
    );
    let pass = f.token(request()).await.unwrap();

    for attached in [false, true] {
        if attached {
            f.f.calls
                .started(PRINCIPAL, start(&pass, INTERACTION))
                .await
                .unwrap();
            f.token(request()).await.unwrap();
            until(|| count_route(&f.f.routing, "admission_started") == 1).await;
        }
        choose(&f.f.calls, Kind::Realtime, Some(MediaPrivacy::LocalOnly));
        let row = f.vendor.row();
        let routed = f.f.routing.calls();
        let mints = f.vendor.mint_lifetimes.lock().unwrap().len();
        stays_on_devices(&f.token(request()).await.unwrap_err());
        // What is wrong with the repeat itself is still said first.
        let mut other_agent = request();
        other_agent.agent_id = "another-agent".into();
        assert_eq!(
            f.token(other_agent).await.unwrap_err().code,
            "call_id_reuse"
        );
        assert_eq!(f.vendor.row(), row);
        assert!(!row.terminal);
        assert_eq!(f.f.routing.calls(), routed);
        assert_eq!(f.vendor.mint_lifetimes.lock().unwrap().len(), mints);
        assert_eq!(f.lane.in_use(), 1);
        choose(&f.f.calls, Kind::Realtime, None);
    }
    let again = f.token(request()).await.unwrap();
    assert_eq!(again.interaction_id, pass.interaction_id);
    f.f.calls.shutdown().await;
}
