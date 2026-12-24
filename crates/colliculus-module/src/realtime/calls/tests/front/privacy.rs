//! "Keep on my devices" for phone dictation and calls on OpenAI Realtime.

use super::*;
use crate::budget::tests::Fake;
use cortexkit_role_budget::Verdict;

fn fixture(kind: Kind, media: Option<MediaPrivacy>) -> (FrontFixture, Arc<Fake>) {
    let fake = Fake::new([Verdict::allow_with_hold("privacy-hold", 500_000)]);
    // The other kind says the opposite, so only the right rule passes a test.
    let other = match kind {
        Kind::Realtime => Kind::StreamTranscribe,
        _ => Kind::Realtime,
    };
    let opposite = match media {
        Some(MediaPrivacy::LocalOnly) => MediaPrivacy::RemoteAllowed,
        _ => MediaPrivacy::LocalOnly,
    };
    let fixture = FrontFixture::with_privacy(
        None,
        "gpt-live-transcribe",
        fake.client(),
        [(kind, media), (other, Some(opposite))],
    );
    (fixture, fake)
}

fn request(fixture: &FrontFixture, kind: &Kind) -> TokenRequest {
    match kind {
        Kind::Realtime => fixture.request(),
        _ => fixture.f.request(),
    }
}

#[tokio::test]
async fn a_key_for_audio_kept_on_the_devices_is_refused_before_anything_happens() {
    for kind in [Kind::StreamTranscribe, Kind::Realtime] {
        let (fixture, fake) = fixture(kind.clone(), Some(MediaPrivacy::LocalOnly));
        let valid = request(&fixture, &kind);
        for (principal, call, agent, model, expected) in [
            ("stranger", "new", "invented-agent", None, "unknown_agent"),
            (
                "reader",
                "recorded",
                "invented-agent",
                None,
                "call_id_reuse",
            ),
            ("reader", "new", "missing", None, "unknown_agent"),
            (
                "reader",
                "new",
                "invented-agent",
                Some("another-model"),
                "unsupported",
            ),
            (
                "reader",
                "new",
                "invented-agent",
                // The other purpose's model.
                Some(match kind {
                    Kind::Realtime => "gpt-live-transcribe",
                    _ => "gpt-realtime-2.1",
                }),
                "unsupported",
            ),
        ] {
            let mut request = valid.clone();
            request.call_id = call.into();
            request.agent_id = agent.into();
            if let Some(model) = model {
                request.model = model.into();
            }
            let error = fixture.token(principal, request).await.unwrap_err();
            assert_eq!(error.code, expected, "{kind:?} {principal} {call} {agent}");
        }

        stays_on_devices(&fixture.token("reader", valid).await.unwrap_err());
        assert!(fake.asked().is_empty());
        assert!(fixture.runner.calls().is_empty());
        assert!(fixture.f.peers.admissions.lock().unwrap().is_empty());
        assert_eq!(fixture.f.peers.reads.load(Ordering::SeqCst), 0);
        assert!(fixture.adapter.sessions.lock().unwrap().is_empty());
        assert!(fixture.f.calls.tokens.lock().unwrap().is_empty());
        assert_eq!(realtime_rows(&fixture.f.calls), 0);
        assert_eq!(fixture.f.lane.in_use(), 0);
        fixture.f.calls.shutdown().await;
    }
}

#[tokio::test]
async fn a_key_without_a_rule_or_for_a_local_engine_is_issued() {
    for kind in [Kind::StreamTranscribe, Kind::Realtime] {
        for local in [false, true] {
            let media = local.then_some(MediaPrivacy::LocalOnly);
            let (fixture, _) = fixture(kind.clone(), media);
            for binding in &mut *fixture.f.calls.inputs.declared.write().unwrap() {
                binding.engine.local = local;
            }
            let request = request(&fixture, &kind);
            fixture.token("reader", request).await.unwrap();
            assert_eq!(fixture.adapter.sessions.lock().unwrap().len(), 1);
            fixture.f.calls.shutdown().await;
        }
    }
}

#[tokio::test]
async fn a_repeat_after_the_choice_was_tightened_gets_no_new_key() {
    for kind in [Kind::StreamTranscribe, Kind::Realtime] {
        let (fixture, _) = fixture(kind.clone(), Some(MediaPrivacy::LocalOnly));
        let request = request(&fixture, &kind);
        let repeat = || fixture.token("reader", request.clone());
        stays_on_devices(&repeat().await.unwrap_err());
        // The refused call id still works once the person allows cloud engines.
        choose(&fixture.f.calls, kind.clone(), None);
        repeat().await.unwrap();
        let admitted = fixture.f.peers.admissions.lock().unwrap().len();
        choose(&fixture.f.calls, kind, Some(MediaPrivacy::LocalOnly));
        stays_on_devices(&repeat().await.unwrap_err());
        assert_eq!(fixture.f.peers.admissions.lock().unwrap().len(), admitted);
        assert_eq!(fixture.adapter.sessions.lock().unwrap().len(), 1);
        // The key issued before keeps its slot until it expires.
        assert_eq!(fixture.f.lane.in_use(), 1);
        assert_eq!(fixture.f.calls.tokens.lock().unwrap().len(), 1);
        fixture.f.calls.shutdown().await;
    }
}
