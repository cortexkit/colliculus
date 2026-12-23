//! "Keep on my devices" for live dictation by an app on this computer.

use super::*;
use crate::budget::tests::Fake;
use cortexkit_role_budget::Verdict;
use cortexkit_role_media::bias::{MediaPrivacy, PrivacyRule};

fn fixture(media: Option<MediaPrivacy>) -> (Fixture, Arc<Fake>) {
    let fake = Fake::new([Verdict::allow_with_hold("privacy-hold", 500_000)]);
    let clock = Arc::new(TestClock(AtomicU64::new(1_000)));
    let mut f = Fixture::with_budget(clock, fake.client());
    let privacy = &mut Arc::get_mut(&mut f.streams).unwrap().inputs.config.privacy;
    privacy.remove(&Kind::StreamTranscribe);
    if let Some(media) = media {
        privacy.insert(Kind::StreamTranscribe, PrivacyRule::new(media, true));
    }
    // Voice messages have a rule of their own, which must not decide here.
    privacy.insert(
        Kind::Transcribe,
        PrivacyRule::new(
            match media {
                Some(MediaPrivacy::LocalOnly) => MediaPrivacy::RemoteAllowed,
                _ => MediaPrivacy::LocalOnly,
            },
            true,
        ),
    );
    (f, fake)
}

#[tokio::test(start_paused = true)]
async fn dictation_kept_on_the_devices_is_refused_before_anything_happens() {
    let (f, fake) = fixture(Some(MediaPrivacy::LocalOnly));
    let refused = |request| f.streams.open("direct", request, &f.lane).err().unwrap();
    let mut unknown = f.request();
    unknown.model = "another-model".into();
    let error = refused(unknown);
    assert_eq!(
        (error.code.as_str(), &error.detail.members["field"]),
        ("unsupported", &json!("model"))
    );
    let mut undecided = f.request();
    undecided.decision_id = None;
    assert_eq!(refused(undecided).code, "invalid_params");

    // Audio that arrived before the open is dropped with the refusal.
    let mut early = Box::pin(f.audio(0));
    assert!(futures_util::poll!(&mut early).is_pending());
    assert_eq!(
        serde_json::to_value(refused(f.request())).unwrap(),
        json!({"code":"privacy_local_only",
            "message":"this media must stay on the person's devices",
            "detail":{"class":"permanent"}})
    );
    assert_eq!(early.await.unwrap_err().code, "stream_closed");
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(fake.asked().is_empty());
    assert!(f.peers.calls.lock().unwrap().is_empty());
    assert_eq!(f.peers.vault_reads.load(Ordering::SeqCst), 0);
    assert_eq!(f.adapter.opens.load(Ordering::SeqCst), 0);
    assert!(f.adapter.writes.lock().unwrap().is_empty());
    assert_eq!(f.lane.in_use(), 0);
    assert!(f
        .streams
        .store
        .stream("direct", "invented-stream")
        .unwrap()
        .is_none());
    f.streams.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_finished_stream_id_is_still_refused_as_reused() {
    let (mut f, _) = fixture(None);
    let mut call = f.open().await;
    f.finish();
    (&mut call.answer).await.unwrap().unwrap();
    f.streams.shutdown().await;
    drop(call);
    Arc::get_mut(&mut f.streams)
        .unwrap()
        .inputs
        .config
        .privacy
        .insert(
            Kind::StreamTranscribe,
            PrivacyRule::new(MediaPrivacy::LocalOnly, true),
        );
    let error = f.streams.open("direct", f.request(), &f.lane).err();
    assert_eq!(error.unwrap().code, "stream_id_reuse");
}

#[tokio::test(start_paused = true)]
async fn dictation_without_a_rule_or_on_a_local_engine_opens() {
    for local in [false, true] {
        let (f, _) = fixture(local.then_some(MediaPrivacy::LocalOnly));
        f.streams.inputs.declared.write().unwrap()[0].engine.local = local;
        let mut call = f.open().await;
        assert_eq!(f.adapter.opens.load(Ordering::SeqCst), 1, "local={local}");
        f.finish();
        (&mut call.answer).await.unwrap().unwrap();
        f.streams.shutdown().await;
    }
}
