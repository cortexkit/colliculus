//! GPT-Live requests share the per-call claim with Gemini, so a call id never
//! gets a vendor call from each protocol.

use super::{
    super::*,
    front::{request, CALL, PRINCIPAL},
    token::{allow, routed_token, TokenFixture},
};
use crate::budget::tests::Fake as BudgetFake;
use colliculus_engines::openai_live::MODEL as LIVE_MODEL;

fn live_request(protocols: Vec<CallProtocol>) -> TokenRequest {
    let mut live = request();
    live.model = LIVE_MODEL.into();
    live.protocols = Some(protocols);
    live
}

fn field(error: &Refusal) -> &str {
    error.detail.members["field"].as_str().unwrap()
}

#[tokio::test]
async fn fresh_gpt_live_request_holds_admits_and_creates_nothing() {
    let f = TokenFixture::new(1, BudgetFake::new([allow()]));
    let handler = f.handler(60_000).await;
    let error = routed_token(&handler, live_request(vec![CallProtocol::GeminiLive]))
        .await
        .unwrap_err();
    assert_eq!(error.code, "protocol_unsupported");
    assert_eq!(error.detail.members["protocol"], "openai_live");
    assert_eq!(error.detail.members["model"], LIVE_MODEL);
    // The handler skips its purpose check for requests routed by call, so the
    // GPT-Live path refuses another purpose with that check's own refusal.
    let mut dictation = live_request(vec![CallProtocol::OpenAiLive]);
    dictation.purpose = RealtimePurpose::Dictation;
    let error = routed_token(&handler, dictation).await.unwrap_err();
    assert_eq!(
        (error.code.as_str(), field(&error)),
        ("unsupported", "model")
    );
    // An offered request without a usable offer is refused before anything
    // is held; with one, this fixture has no GPT-Live engine row, so the
    // request is refused as an unserved model, still holding nothing.
    let error = routed_token(&handler, live_request(vec![CallProtocol::OpenAiLive]))
        .await
        .unwrap_err();
    assert_eq!(
        (error.code.as_str(), field(&error)),
        ("invalid_params", "offer_sdp")
    );
    let offered = live_request(vec![CallProtocol::OpenAiLive])
        .with_offer_sdp("v=0\r\no=- 1 2 IN IP4 192.0.2.10\r\n".into());
    let error = routed_token(&handler, offered).await.unwrap_err();
    assert_eq!(
        (error.code.as_str(), field(&error)),
        ("unsupported", "model")
    );
    assert!(f.budget.requests.lock().unwrap().is_empty());
    assert_eq!(f.forks("session.fork_prepare"), 0);
    assert!(f.f.routing.calls().is_empty());
    assert!(f.f.vault.calls().is_empty());
    assert_eq!(f.lane.in_use(), 0);
    assert_eq!(f.vendor.creates.load(Ordering::SeqCst), 0);
    // None of those refusals consumed the call id.
    routed_token(&handler, request()).await.unwrap();
    assert_eq!(f.vendor.creates.load(Ordering::SeqCst), 1);
    f.f.calls.shutdown().await;
}

#[tokio::test]
async fn gemini_call_turns_away_gpt_live_requests_and_video_time() {
    let f = TokenFixture::new(1, BudgetFake::new([allow()]));
    let handler = f.handler(60_000).await;
    routed_token(&handler, request()).await.unwrap();
    let error = routed_token(&handler, live_request(vec![CallProtocol::OpenAiLive]))
        .await
        .unwrap_err();
    assert_eq!(error.code, "protocol_unsupported");
    assert_eq!(error.detail.members["protocol"], "gemini_live");
    let error = routed_token(
        &handler,
        live_request(vec![CallProtocol::OpenAiLive, CallProtocol::GeminiLive]),
    )
    .await
    .unwrap_err();
    assert_eq!(
        (error.code.as_str(), field(&error)),
        ("invalid_params", "model")
    );
    assert_eq!(f.vendor.creates.load(Ordering::SeqCst), 1);
    assert_eq!(f.vendor.mint_lifetimes.lock().unwrap().len(), 1);
    assert_eq!(f.budget.requests.lock().unwrap().len(), 1);

    let error =
        f.f.calls
            .ended(
                PRINCIPAL,
                CallEndedRequest::new(CALL.into()).with_video_ms(1_000),
            )
            .await
            .unwrap_err();
    assert_eq!(
        (error.code.as_str(), field(&error)),
        ("invalid_params", "video_ms")
    );
    let record = f.vendor.row();
    assert!(!record.terminal);
    assert!(f
        .f
        .calls
        .store
        .call_ended_answer(PRINCIPAL, CALL)
        .unwrap()
        .is_none());
    f.f.calls.shutdown().await;
}

#[tokio::test]
async fn concurrent_gemini_and_gpt_live_first_requests_create_once() {
    let f = TokenFixture::new(1, BudgetFake::new([allow()]));
    f.vendor.hold_create.store(true, Ordering::SeqCst);
    let first = f.token(request());
    tokio::pin!(first);
    assert!(futures_util::poll!(&mut first).is_pending());
    tokio::time::timeout(Duration::from_secs(3), f.vendor.create_entered.notified())
        .await
        .unwrap();
    let live = f.token(live_request(vec![
        CallProtocol::OpenAiLive,
        CallProtocol::GeminiLive,
    ]));
    tokio::pin!(live);
    // The GPT-Live request waits on the call's claim instead of starting its own setup.
    assert!(futures_util::poll!(&mut live).is_pending());
    f.vendor.create_release.notify_one();
    let (first, live) = tokio::join!(first, live);
    first.unwrap();
    let error = live.unwrap_err();
    assert_eq!(
        (error.code.as_str(), field(&error)),
        ("invalid_params", "model")
    );
    assert_eq!(f.vendor.creates.load(Ordering::SeqCst), 1);
    assert_eq!(f.budget.requests.lock().unwrap().len(), 1);
    f.f.calls.shutdown().await;
}
