use super::*;
use crate::vault::ScopedCredential;
use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use colliculus_core::routing::ObserveDelivery as AccountObserveAnswer;
use colliculus_core::{
    catalog::{apply, CatalogAnswer, CatalogEntry},
    clock::SystemClock,
    routing::RoutingService,
};
use colliculus_engines::engine::{
    stream::{StreamEngineReport, StreamUpdate},
    AuthDescriptor, AuthScheme, EngineFailure, KeyDescriptor,
};
use cortexkit_role_media::{
    streams::Segment,
    usage::{Measure, Measurement, MeasurementRole as Role, Source, Unit},
};
use cortexkit_role_routing::{
    account::AccountMode,
    observe::{AccountObserveRequest, ObserveKind},
};
use serde_json::json;
use std::sync::atomic::{AtomicU64, AtomicUsize};
use tokio::sync::mpsc;

mod privacy;
mod release;
mod spend;
mod trust;

struct TestClock(AtomicU64);
impl Clock for TestClock {
    fn now_ms(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}

#[derive(Default)]
struct Peers {
    calls: Mutex<Vec<(String, Value)>>,
    expired_admission: AtomicBool,
    vault_reads: AtomicUsize,
    on_vault_read: Mutex<Option<Box<dyn Fn() + Send>>>,
    admission_gate: Mutex<Option<Arc<tokio::sync::Notify>>>,
    lease: AtomicU64,
    admission_valid_until: AtomicU64,
    finish: crate::realtime::observations::fake::Script,
    start: crate::realtime::observations::fake::Script,
    success: AtomicBool,
    served: crate::realtime::observations::fake::Script,
    failure: crate::realtime::observations::fake::Script,
    renewal: crate::realtime::observations::fake::Script,
    /// Renewals bring another account than the one that was admitted.
    other_account: AtomicBool,
    /// The account has more keys than the one that is chosen here.
    several_keys: AtomicBool,
    other_key: AtomicBool,
    other_key_gate: Mutex<Option<Arc<Notify>>>,
}
impl colliculus_core::budget::KeyList for Peers {
    fn only_key(&self, _: &str, _: &str) -> Option<String> {
        (!self.several_keys.load(Ordering::SeqCst)).then(|| "invented-credential".into())
    }
}
#[async_trait]
impl RoutingService for Peers {
    async fn startup(&self) -> Result<(), Refusal> {
        Ok(())
    }

    async fn settle(&self) -> Result<(), Refusal> {
        Ok(())
    }

    async fn capability_groups(&self) -> Option<Vec<String>> {
        Some(self.role_describe().await.unwrap().capabilities)
    }

    fn supports_account_observe_success(&self) -> bool {
        self.success.load(Ordering::SeqCst)
    }
    async fn account_for(&self, request: AccountForRequest) -> Result<AccountForAnswer, Refusal> {
        self.calls
            .lock()
            .unwrap()
            .push(("admit".into(), serde_json::to_value(&request).unwrap()));
        if request.other_key.as_ref().is_some_and(|other| {
            other
                .limited_keys
                .iter()
                .any(|key| key == "second-reference")
        }) {
            return Err(permanent("no_other_key"));
        }
        let admission_gate = if request.other_key.is_some() {
            self.other_key_gate.lock().unwrap().clone()
        } else {
            self.admission_gate.lock().unwrap().clone()
        };
        if let Some(gate) = admission_gate {
            gate.notified().await;
        }
        let mut account = "invented-account";
        if request.mode == Some(AccountMode::Renew) {
            self.renewal.observe().await?;
            if self.other_account.load(Ordering::SeqCst) {
                account = "another-account";
            }
        }
        let valid_until = if self.expired_admission.load(Ordering::SeqCst) {
            0_u64
        } else {
            match self.admission_valid_until.load(Ordering::SeqCst) {
                0 => 9999999999999_u64,
                value => value,
            }
        };
        let lease = match self.lease.load(Ordering::SeqCst) {
            0 => 9999999999999_u64,
            value => value,
        };
        // A further admission's id ends in a digest, and its renewals name it.
        let replacement = request.other_key.is_some() || request.admission_id.contains("/k-");
        let credential = if replacement {
            "second-reference"
        } else {
            "invented-credential"
        };
        Ok(serde_json::from_value(json!({
            "admission":{"id":request.admission_id,"state":"active"},
            "account":{"provider":request.provider,"account_id":account,"credential_id":credential,"method":"api_key"},
            "pin":{"id":"invented-pin","generation":1,"affinity_expires_at_ms":9999999999999_u64,"admission_valid_until_ms":valid_until,"lease_valid_until_ms":lease,"mode":"admit"},
            "reason":{"code":"headroom","decision_id":"invented-decision","policy_version":"1","quota_age_band":"fresh"}
        })).unwrap())
    }
    async fn account_release(
        &self,
        request: cortexkit_role_routing::account_release::AccountReleaseRequest,
    ) -> Result<(), Refusal> {
        self.calls
            .lock()
            .unwrap()
            .push(("release".into(), serde_json::to_value(request).unwrap()));
        Ok(())
    }
    async fn account_observe(
        &self,
        request: AccountObserveRequest,
    ) -> Result<AccountObserveAnswer, Refusal> {
        self.calls
            .lock()
            .unwrap()
            .push(("observe".into(), serde_json::to_value(&request).unwrap()));
        match request.kind {
            ObserveKind::RunFinished => self.finish.observe().await?,
            ObserveKind::AdmissionStarted => self.start.observe().await?,
            ObserveKind::Attempt => self.served.observe().await?,
            ObserveKind::CredentialRefused | ObserveKind::TransientBackoff => {
                self.failure.observe().await?
            }
            _ => {}
        }
        Ok(serde_json::from_value(json!({"observation":{"id":"invented-observation","duplicate":false,"bound":true,"effects":[]}})).unwrap())
    }
}
#[async_trait]
impl RoutingPeer for Peers {
    async fn role_describe(
        &self,
    ) -> Result<cortexkit_role_routing::describe::RoleDescribe, Refusal> {
        let mut describe = cortexkit_role_routing::describe::RoleDescribe::new(vec![], false)
            .with_capability("observe_backoff")
            .with_capability("observe_credential_refused");
        if self.other_key.load(Ordering::SeqCst) {
            describe = describe
                .with_capability("media_other_key")
                .with_capability("account_release");
        }
        Ok(describe)
    }
}
#[async_trait]
impl VaultService for Peers {
    async fn get_scoped(&self, _: &str) -> Result<ScopedCredential, Refusal> {
        self.vault_reads.fetch_add(1, Ordering::SeqCst);
        if let Some(hook) = self.on_vault_read.lock().unwrap().as_ref() {
            hook();
        }
        Ok(ScopedCredential {
            credential: cortexkit_claustrum_client::ResolvedCredential::new(
                vec![],
                "1".into(),
                None,
            ),
            descriptor: KeyDescriptor {
                hosts: Some(vec!["127.0.0.1".into()]),
                auth: Some(AuthDescriptor {
                    header: "Authorization".into(),
                    scheme: AuthScheme::Bearer,
                }),
                invalid_key: None,
            },
        })
    }
}

struct Adapter {
    updates: Mutex<Option<mpsc::UnboundedReceiver<StreamUpdate>>>,
    writes: Arc<Mutex<Vec<Vec<u8>>>>,
    block: Arc<Notify>,
    blocked: Arc<AtomicBool>,
    /// Writes begun, finished or not.
    appends: Arc<AtomicUsize>,
    opens: AtomicUsize,
    hang_setup: AtomicBool,
    release_setup: Notify,
    input_ended: Arc<Notify>,
    open_failure: Mutex<Option<EngineFailure>>,
}
#[async_trait]
impl StreamEngine for Adapter {
    async fn open(&self, _: StreamEngineRequest) -> Result<Box<dyn StreamSession>, EngineFailure> {
        self.opens.fetch_add(1, Ordering::SeqCst);
        if let Some(error) = self.open_failure.lock().unwrap().take() {
            return Err(error);
        }
        if self.hang_setup.load(Ordering::SeqCst) {
            self.release_setup.notified().await;
        }
        Ok(Box::new(Session {
            updates: self.updates.lock().unwrap().take().unwrap(),
            report: StreamEngineReport {
                segments: vec![],
                measurements: vec![],
                failure: None,
            },
            writes: self.writes.clone(),
            block: self.block.clone(),
            blocked: self.blocked.clone(),
            appends: self.appends.clone(),
            input_ended: self.input_ended.clone(),
        }))
    }
}
struct Session {
    updates: mpsc::UnboundedReceiver<StreamUpdate>,
    report: StreamEngineReport,
    writes: Arc<Mutex<Vec<Vec<u8>>>>,
    block: Arc<Notify>,
    blocked: Arc<AtomicBool>,
    appends: Arc<AtomicUsize>,
    input_ended: Arc<Notify>,
}
#[async_trait]
impl StreamSession for Session {
    async fn append_audio(&mut self, data: &[u8]) -> Result<(), EngineFailure> {
        self.appends.fetch_add(1, Ordering::SeqCst);
        if self.blocked.load(Ordering::SeqCst) {
            self.block.notified().await;
        }
        self.writes.lock().unwrap().push(data.to_vec());
        Ok(())
    }
    async fn end_input(&mut self) -> Result<(), EngineFailure> {
        self.input_ended.notify_one();
        Ok(())
    }
    async fn next_update(&mut self) -> Option<StreamUpdate> {
        let update = self.updates.recv().await?;
        match &update {
            StreamUpdate::Event(StreamEvent::Final {
                segment,
                text,
                words,
            }) if !text.trim().is_empty() => {
                self.report
                    .segments
                    .push(Segment::new(*segment, text.clone(), words.clone()))
            }
            StreamUpdate::Usage(measurements) => {
                self.report.measurements.extend(measurements.clone())
            }
            StreamUpdate::Finished(report) => self.report.failure = report.failure.clone(),
            _ => {}
        }
        Some(update)
    }
    fn report(&self) -> StreamEngineReport {
        self.report.clone()
    }
}

struct Fixture {
    streams: Arc<Streams>,
    lane: Lane,
    peers: Arc<Peers>,
    adapter: Arc<Adapter>,
    updates: mpsc::UnboundedSender<StreamUpdate>,
    trust: Arc<crate::catalog::fake::ScriptedTrust>,
}

#[test]
fn an_unrepresentable_word_cannot_produce_an_over_budget_final() {
    let event = StreamEvent::final_segment(Segment::new(
        0,
        "x".repeat(cortexkit_role_media::MESSAGE_MAX),
        vec![],
    ));
    assert!(colliculus_engines::engine::stream::normalize_event(event, &mut 0).is_err());
}

#[test]
fn timed_word_splits_preserve_non_separator_whitespace_and_words() {
    let words: Vec<_> = (0..4)
        .map(|index| {
            cortexkit_role_media::jobs::Word::new(
                format!(
                    "{index}{}",
                    "é".repeat(cortexkit_role_media::MESSAGE_MAX / 12)
                ),
                index,
                index + 1,
            )
        })
        .collect();
    let mut text = words[0].text.clone();
    for (separator, word) in ["  \t\n ", "\t \n  ", " \t\n   "]
        .into_iter()
        .zip(&words[1..])
    {
        text.push_str(separator);
        text.push_str(&word.text);
    }
    let events = colliculus_engines::engine::stream::normalize_event(
        StreamEvent::final_segment(Segment::new(0, text.clone(), words.clone())),
        &mut 0,
    )
    .unwrap();
    assert!(events.len() > 1);
    let mut chunks = Vec::new();
    let mut observed_words = Vec::new();
    for (index, event) in events.into_iter().enumerate() {
        assert!(serde_json::to_vec(&event).unwrap().len() <= cortexkit_role_media::MESSAGE_MAX);
        let StreamEvent::Final {
            segment,
            text,
            words,
        } = event
        else {
            panic!("only final chunks")
        };
        assert_eq!(segment, index as u64);
        chunks.push(text);
        observed_words.extend(words);
    }
    assert!(
        chunks.join(" ") == text,
        "splitting must preserve every non-separator whitespace byte"
    );
    assert!(
        observed_words == words,
        "timed words must remain unchanged and in order"
    );
}

#[tokio::test]
async fn pending_setup_holds_and_acknowledges_only_the_bounded_audio_window() {
    let f = Fixture::new();
    f.adapter.hang_setup.store(true, Ordering::SeqCst);
    let mut call = f
        .streams
        .open("direct", f.request(), &f.lane, Attribution::default())
        .unwrap();
    for seq in (0..8).rev() {
        tokio::time::timeout(Duration::from_millis(100), f.audio(seq))
            .await
            .unwrap()
            .unwrap();
    }
    // The window follows arrival: 0-7 arrived, so 8-15 are inside it and 16 is not.
    assert_eq!(f.audio(16).await.unwrap_err().code, "stream_seq_mismatch");
    assert!(f.adapter.writes.lock().unwrap().is_empty());
    assert_eq!(
        (&mut call.answer).await.unwrap().unwrap_err().code,
        "vendor_unavailable"
    );
    assert!(f.adapter.writes.lock().unwrap().is_empty());
    assert_eq!(f.releases(), 1);
    assert_eq!(f.lane.in_use(), 0);
    f.streams.shutdown().await;
}

#[tokio::test]
async fn oversize_partial_is_omitted_and_final_splits_preserve_text_and_numbering() {
    let f = Fixture::new();
    let mut call = f.open().await;
    let transcript = "word \"é\\\n ".repeat(cortexkit_role_media::MESSAGE_MAX / 8);
    f.updates
        .send(StreamUpdate::Event(StreamEvent::partial(
            0,
            transcript.clone(),
        )))
        .unwrap();
    for (segment, text) in [
        (0, transcript.clone()),
        (1, " \n\t".into()),
        (2, "Last.".into()),
    ] {
        f.updates
            .send(StreamUpdate::Event(StreamEvent::final_segment(
                Segment::new(segment, text, vec![]),
            )))
            .unwrap();
    }
    let mut emitted = Vec::new();
    loop {
        let event = call.events.recv().await.unwrap();
        assert!(serde_json::to_vec(&event).unwrap().len() <= cortexkit_role_media::MESSAGE_MAX);
        let StreamEvent::Final {
            segment,
            text,
            words,
        } = event
        else {
            panic!("oversized partial must be omitted")
        };
        assert_eq!(segment, emitted.len() as u64);
        assert!(words.is_empty());
        let last = text == "Last.";
        emitted.push(text);
        if last {
            break;
        }
    }
    assert!(emitted.len() >= 4);
    let split_count = emitted.len() - 2;
    assert_eq!(emitted[..split_count].concat(), transcript);
    assert!(emitted[..split_count - 1]
        .iter()
        .all(|chunk| chunk.ends_with(char::is_whitespace)));
    assert_eq!(emitted[split_count], " \n\t");
    f.finish();
    assert!(matches!(
        (&mut call.answer).await.unwrap().unwrap(),
        StreamAnswer::Object(_)
    ));
    f.streams.shutdown().await;
}
impl Fixture {
    fn new() -> Self {
        Self::with_clock(Arc::new(SystemClock))
    }
    fn with_clock(clock: Arc<dyn Clock>) -> Self {
        Self::with_budget(clock, Default::default())
    }
    fn with_budget(clock: Arc<dyn Clock>, budget: colliculus_core::budget::Budget) -> Self {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let mut store = Store::in_memory().unwrap();
        crate::service::migrate(&mut store).unwrap();
        let row = colliculus_engines::rows::compiled_rows()
            .unwrap()
            .into_iter()
            .find(|row| row.engine.kind == Kind::StreamTranscribe)
            .unwrap();
        apply(
            &store,
            &row.engine.provider,
            &row.engine.model,
            &CatalogAnswer {
                trust_id: None,
                resolved_at_ms: Some(0),
                value: CatalogValue::Entry(CatalogEntry {
                    pricing: crate::budget::tests::audio_pricing(),
                    decommissioned: false,
                    wire_api: Some("http://127.0.0.1/v1".into()),
                    price_states: [("rate.input_audio.per_second".into(), "priced".into())].into(),
                }),
            },
        )
        .unwrap();
        let store = Arc::new(Mutex::new(store));
        let trust = crate::catalog::fake::ScriptedTrust::verified();
        let peers = Arc::new(Peers::default());
        let (updates, receive) = mpsc::unbounded_channel();
        let adapter = Arc::new(Adapter {
            updates: Mutex::new(Some(receive)),
            writes: Arc::default(),
            block: Arc::default(),
            blocked: Arc::new(AtomicBool::new(false)),
            appends: Arc::default(),
            opens: AtomicUsize::new(0),
            hang_setup: AtomicBool::new(false),
            release_setup: Notify::new(),
            input_ended: Arc::new(Notify::new()),
            open_failure: Mutex::default(),
        });
        let streams = Arc::new(
            Streams::new(StreamInputs {
                store: store.clone(),
                clock: clock.clone(),
                routing: peers.clone(),
                vault: peers.clone(),
                catalog: Arc::new(CatalogService::new(
                    store,
                    Arc::new(crate::catalog::fake::RecordingCatalog::default()),
                    trust.clone(),
                )),
                declared: Arc::new(RwLock::new(vec![row.engine.clone().into()])),
                rows: vec![row],
                config: Config {
                    vendor_timeout_s: 1,
                    renewal_retry_ms: 100,
                    ..Config::default()
                },
            })
            .with_budget(budget.with_keys(peers.clone())),
        );
        *streams.adapter.lock().unwrap() = Some(adapter.clone());
        Self {
            streams,
            lane: Lane::new(std::num::NonZeroUsize::new(1).unwrap()),
            peers,
            adapter,
            updates,
            trust,
        }
    }
    fn request(&self) -> StreamRequest {
        StreamRequest::new(
            "invented-stream".into(),
            "gpt-live-transcribe".into(),
            "audio/L16;rate=24000;channels=1".into(),
        )
        .with_decision_id("invented-decision".into())
    }
    async fn open(&self) -> StreamCall {
        self.open_with(self.request()).await
    }
    async fn open_with(&self, request: StreamRequest) -> StreamCall {
        let call = self
            .streams
            .open("direct", request, &self.lane, Attribution::default())
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if self
                    .streams
                    .live
                    .lock()
                    .unwrap()
                    .values()
                    .any(|live| live.ready.load(Ordering::Acquire))
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        call
    }
    async fn sized_audio(&self, seq: u64, bytes: usize) -> Result<(), Refusal> {
        let data = STANDARD.encode(vec![seq as u8; bytes]);
        self.streams
            .audio(
                "direct",
                json!({"stream_id":"invented-stream","seq":seq,"data":data}),
            )
            .await
    }
    /// Waits for the vendor's `count`th write to begin.
    async fn append_begun(&self, count: usize) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while self.adapter.appends.load(Ordering::SeqCst) < count {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
    /// Waits until routing was asked `count` times to renew the permission.
    async fn renewals_asked(&self, count: usize) {
        let asked = || {
            let calls = self.peers.calls.lock().unwrap();
            calls
                .iter()
                .filter(|(_, value)| value["mode"] == "renew")
                .count()
        };
        tokio::time::timeout(Duration::from_secs(5), async {
            while asked() < count {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
    }
    async fn audio(&self, seq: u64) -> Result<(), Refusal> {
        self.streams
            .audio(
                "direct",
                json!({"stream_id":"invented-stream","seq":seq,"data":"AA=="}),
            )
            .await
    }
    fn usage(&self) {
        self.updates
            .send(StreamUpdate::Usage(vec![Measurement::new(
                Role::InputAudio,
                Unit::Second,
                "1.25".into(),
                Measure::Billed,
                Source::VendorReply,
            )]))
            .unwrap();
    }
    fn final_text(&self) {
        self.updates
            .send(StreamUpdate::Event(StreamEvent::final_segment(
                Segment::new(0, "a final".into(), vec![]),
            )))
            .unwrap();
    }
    fn finish(&self) {
        self.updates
            .send(StreamUpdate::Finished(StreamEngineReport {
                segments: vec![],
                measurements: vec![],
                failure: None,
            }))
            .unwrap();
    }
    fn releases(&self) -> usize {
        self.peers
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, value)| value["kind"] == "run_finished")
            .count()
    }
}

#[tokio::test(start_paused = true)]
async fn audio_before_open_is_held_then_processed_in_sequence_order() {
    let clock = Arc::new(TestClock(AtomicU64::new(1000)));
    let f = Fixture::with_clock(clock.clone());
    let mut second = Box::pin(f.streams.audio(
        "direct",
        json!({"stream_id":"invented-stream","seq":1,"data":"AQ=="}),
    ));
    let mut first = Box::pin(f.audio(0));
    assert!(futures_util::poll!(&mut second).is_pending());
    assert!(futures_util::poll!(&mut first).is_pending());
    assert!(f.adapter.writes.lock().unwrap().is_empty());
    clock.0.store(1_000_000, Ordering::SeqCst);
    tokio::time::advance(Duration::from_millis(1999)).await;
    let _call = f.open().await;
    first.await.unwrap();
    second.await.unwrap();
    assert_eq!(*f.adapter.writes.lock().unwrap(), vec![vec![0], vec![1]]);
    f.streams.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn preopen_frames_count_toward_eight_and_apply_the_window_at_acceptance() {
    let f = Fixture::new();
    let mut frames = Vec::new();
    for seq in (0..8).rev() {
        let mut frame = Box::pin(f.streams.audio(
            "direct",
            json!({
                "stream_id":"invented-stream","seq":seq,"data":STANDARD.encode([seq as u8])
            }),
        ));
        assert!(futures_util::poll!(&mut frame).is_pending());
        frames.push(frame);
    }
    assert_eq!(f.audio(8).await.unwrap_err().code, "stream_seq_mismatch");
    let _call = f.open().await;
    for frame in frames {
        frame.await.unwrap();
    }
    assert_eq!(
        *f.adapter.writes.lock().unwrap(),
        (0..8).map(|seq| vec![seq]).collect::<Vec<_>>()
    );
    f.streams.shutdown().await;

    let f = Fixture::new();
    let mut outside = Box::pin(f.audio(8));
    assert!(futures_util::poll!(&mut outside).is_pending());
    let _call = f.open().await;
    assert_eq!(outside.await.unwrap_err().code, "stream_seq_mismatch");
    assert!(f.adapter.writes.lock().unwrap().is_empty());
    f.audio(0).await.unwrap();
    f.streams.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn grace_expires_all_frames_from_the_first_frames_deadline() {
    let clock = Arc::new(TestClock(AtomicU64::new(1000)));
    let f = Fixture::with_clock(clock.clone());
    let mut first = Box::pin(f.audio(0));
    assert!(futures_util::poll!(&mut first).is_pending());
    tokio::time::advance(Duration::from_millis(1500)).await;
    let mut later = Box::pin(f.audio(1));
    assert!(futures_util::poll!(&mut later).is_pending());
    tokio::time::advance(Duration::from_millis(499)).await;
    assert!(futures_util::poll!(&mut first).is_pending());
    assert!(futures_util::poll!(&mut later).is_pending());
    tokio::time::advance(Duration::from_millis(1)).await;
    tokio::task::yield_now().await;
    for mut frame in [first, later] {
        let std::task::Poll::Ready(result) = futures_util::poll!(&mut frame) else {
            panic!("held frame did not expire at the first frame's monotonic deadline");
        };
        assert_eq!(result.unwrap_err().code, "stream_closed");
    }
    assert_eq!(clock.now_ms(), 1000);
    assert!(f.streams.pending.lock().unwrap().is_empty());
    assert_eq!(f.adapter.opens.load(Ordering::SeqCst), 0);
    assert_eq!(f.releases(), 0);
    f.streams.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn acceptance_at_the_grace_deadline_does_not_process_expired_frames() {
    let f = Fixture::new();
    let mut frame = Box::pin(f.audio(0));
    assert!(futures_util::poll!(&mut frame).is_pending());
    // Acceptance must enforce expiry even if the timer has not been scheduled.
    f.streams.tasks.lock().unwrap().last().unwrap().abort();
    tokio::time::advance(Duration::from_millis(2000)).await;
    let _call = f.open().await;
    assert_eq!(frame.await.unwrap_err().code, "stream_closed");
    assert!(f.adapter.writes.lock().unwrap().is_empty());
    f.audio(0).await.unwrap();
    assert_eq!(*f.adapter.writes.lock().unwrap(), vec![vec![0]]);
    f.streams.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn refused_opens_close_held_frames_without_consuming_the_id() {
    for refusal in ["validation", "lane"] {
        let f = Fixture::new();
        let mut frame = Box::pin(f.audio(0));
        assert!(futures_util::poll!(&mut frame).is_pending());
        let mut request = f.request();
        let permit = (refusal == "lane").then(|| f.lane.acquire().unwrap());
        if refusal == "validation" {
            request.language = Some("en".into());
        }
        let result = f
            .streams
            .open("direct", request, &f.lane, Attribution::default());
        match result {
            Ok(mut call) => assert!((&mut call.answer).await.unwrap().is_err()),
            Err(error) => assert!(matches!(
                error.code.as_str(),
                "unsupported" | "realtime_lane_full"
            )),
        }
        let std::task::Poll::Ready(result) = futures_util::poll!(&mut frame) else {
            panic!("refused open left audio waiting for grace expiry: {refusal}");
        };
        assert_eq!(result.unwrap_err().code, "stream_closed", "{refusal}");
        assert!(f
            .streams
            .store
            .stream("direct", "invented-stream")
            .unwrap()
            .is_none());
        assert!(f.adapter.writes.lock().unwrap().is_empty());
        drop(permit);
        let _call = f.open().await;
        f.audio(0).await.unwrap();
        f.streams.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn held_ids_are_bounded_per_principal_and_never_share_frames() {
    let f = Fixture::new();
    let mut frames = Vec::new();
    for id in ["invented-stream", "two", "three", "four"] {
        let mut frame = Box::pin(
            f.streams
                .audio("direct", json!({"stream_id":id,"seq":0,"data":"AA=="})),
        );
        assert!(futures_util::poll!(&mut frame).is_pending());
        frames.push(frame);
    }
    let mut refused = Box::pin(
        f.streams
            .audio("direct", json!({"stream_id":"five","seq":0,"data":"AA=="})),
    );
    let std::task::Poll::Ready(result) = futures_util::poll!(&mut refused) else {
        panic!("a fifth pending id received a grace period");
    };
    assert_eq!(result.unwrap_err().code, "stream_closed");
    let mut foreign = Box::pin(f.streams.audio(
        "other",
        json!({"stream_id":"invented-stream","seq":0,"data":"AQ=="}),
    ));
    assert!(futures_util::poll!(&mut foreign).is_pending());
    let _call = f.open().await;
    frames.remove(0).await.unwrap();
    assert!(futures_util::poll!(&mut foreign).is_pending());
    assert_eq!(*f.adapter.writes.lock().unwrap(), vec![vec![0]]);
    // Accepting one id frees one of this principal's four waiting slots.
    let mut fifth = Box::pin(
        f.streams
            .audio("direct", json!({"stream_id":"five","seq":0,"data":"AA=="})),
    );
    assert!(futures_util::poll!(&mut fifth).is_pending());
    f.streams.shutdown().await;
    for frame in frames {
        assert_eq!(frame.await.unwrap_err().code, "stream_closed");
    }
    assert_eq!(foreign.await.unwrap_err().code, "stream_closed");
    assert_eq!(fifth.await.unwrap_err().code, "stream_closed");
}

#[tokio::test(start_paused = true)]
async fn ended_and_recovered_ids_refuse_audio_without_grace() {
    let f = Fixture::new();
    let mut call = f.open().await;
    f.final_text();
    f.finish();
    (&mut call.answer).await.unwrap().unwrap();
    for restarted in [false, true] {
        if restarted {
            f.streams.shutdown().await;
            f.streams.recover().await.unwrap();
        }
        let mut frame = Box::pin(f.audio(0));
        let std::task::Poll::Ready(result) = futures_util::poll!(&mut frame) else {
            panic!("accepted ended id received a grace period");
        };
        assert_eq!(result.unwrap_err().code, "stream_closed");
        assert!(f.streams.pending.lock().unwrap().is_empty());
    }
    f.streams.shutdown().await;
}

#[tokio::test]
async fn invalid_audio_does_not_consume_seq_or_close_the_stream() {
    let f = Fixture::new();
    let mut call = f.open().await;
    for data in [
        STANDARD.encode(vec![0; 2_097_153]),
        "%%%=".into(),
        "AA".into(),
        "AB==".into(),
    ] {
        let error = f
            .streams
            .audio(
                "direct",
                json!({"stream_id":"invented-stream","seq":0,"data":data}),
            )
            .await
            .unwrap_err();
        assert_eq!(error.code, "invalid_params");
        assert_eq!(error.detail.members["field"], "data");
        assert!(f.adapter.writes.lock().unwrap().is_empty());
    }
    f.streams.audio("direct", json!({"stream_id":"invented-stream","seq":0,"data":STANDARD.encode(vec![0; 2_097_152])})).await.unwrap();
    f.audio(1).await.unwrap();
    assert_eq!(
        f.adapter
            .writes
            .lock()
            .unwrap()
            .iter()
            .map(Vec::len)
            .collect::<Vec<_>>(),
        [2_097_152, 1]
    );
    f.final_text();
    f.finish();
    assert!(matches!(
        (&mut call.answer).await.unwrap().unwrap(),
        StreamAnswer::Success(_)
    ));
    f.streams.shutdown().await;
}

#[tokio::test]
async fn validation_and_full_lane_have_no_admission_or_vendor_work() {
    let fixture = Fixture::new();
    let mut language = fixture.request();
    language.language = Some("en".into());
    assert_eq!(
        fixture
            .streams
            .open("direct", language, &fixture.lane, Attribution::default())
            .err()
            .unwrap()
            .code,
        "unsupported"
    );
    let mut bias = fixture.request();
    bias.bias =
        Some(serde_json::from_value(json!({"terms":[{"text":"invented","weight":1.0}]})).unwrap());
    assert_eq!(
        fixture
            .streams
            .open("direct", bias, &fixture.lane, Attribution::default())
            .err()
            .unwrap()
            .code,
        "unsupported"
    );
    let _held = fixture.lane.acquire().unwrap();
    assert_eq!(
        fixture
            .streams
            .open(
                "direct",
                fixture.request(),
                &fixture.lane,
                Attribution::default()
            )
            .err()
            .unwrap()
            .code,
        "realtime_lane_full"
    );
    assert!(fixture.peers.calls.lock().unwrap().is_empty());
    assert_eq!(fixture.adapter.opens.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn audio_window_holds_reordered_frames_and_waits_for_contiguous_writes() {
    let fixture = Fixture::new();
    let mut call = fixture.open().await;
    fixture.adapter.blocked.store(true, Ordering::SeqCst);
    assert_eq!(
        fixture
            .streams
            .audio(
                "other",
                json!({"stream_id":"invented-stream","seq":0,"data":"AA=="})
            )
            .await
            .unwrap_err()
            .code,
        "stream_closed"
    );
    assert_eq!(
        fixture
            .streams
            .audio(
                "direct",
                json!({"stream_id":"unknown","seq":0,"data":"AA=="})
            )
            .await
            .unwrap_err()
            .code,
        "stream_closed"
    );
    let live = fixture
        .streams
        .live
        .lock()
        .unwrap()
        .values()
        .next()
        .unwrap()
        .clone();
    let mut replies = vec![];
    for seq in (0..8).rev() {
        replies.push(
            live.audio
                .lock()
                .unwrap()
                .insert(
                    Input::Audio(cortexkit_role_media::streams::StreamAudioRequest::new(
                        "invented-stream".into(),
                        seq,
                        STANDARD.encode([seq as u8]),
                    )),
                    false,
                )
                .unwrap(),
        );
    }
    assert_eq!(
        live.audio
            .lock()
            .unwrap()
            .insert(
                Input::Audio(cortexkit_role_media::streams::StreamAudioRequest::new(
                    "invented-stream".into(),
                    16,
                    "AA==".into()
                )),
                false
            )
            .unwrap_err()
            .code,
        "stream_seq_mismatch"
    );
    live.changed.notify_one();
    tokio::task::yield_now().await;
    assert!(fixture.adapter.writes.lock().unwrap().is_empty());
    let mut write_reply = replies.pop().unwrap();
    assert!(replies
        .iter_mut()
        .all(|reply| matches!(reply.try_recv(), Ok(Ok(())))));
    assert!(matches!(
        write_reply.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    fixture.adapter.blocked.store(false, Ordering::SeqCst);
    fixture.adapter.block.notify_one();
    write_reply.await.unwrap().unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        while fixture.adapter.writes.lock().unwrap().len() < 8 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        *fixture.adapter.writes.lock().unwrap(),
        (0..8).map(|seq| vec![seq]).collect::<Vec<_>>()
    );
    assert_eq!(fixture.streams.audio("direct", json!({"stream_id":"invented-stream","seq":8,"data":STANDARD.encode(vec![0;2_097_153])})).await.unwrap_err().code, "invalid_params");
    assert_eq!(fixture.adapter.writes.lock().unwrap().len(), 8);
    fixture.final_text();
    fixture.finish();
    assert!(matches!(
        (&mut call.answer).await.unwrap().unwrap(),
        StreamAnswer::Success(_)
    ));
    assert_eq!(fixture.releases(), 1);
    assert_eq!(fixture.lane.in_use(), 0);
}

#[tokio::test(start_paused = true)]
async fn audio_past_the_room_during_setup_waits_for_its_answer_and_is_not_lost() {
    let f = Fixture::new();
    f.adapter.hang_setup.store(true, Ordering::SeqCst);
    let _call = f
        .streams
        .open("direct", f.request(), &f.lane, Attribution::default())
        .unwrap();
    const FULL: usize = cortexkit_role_media::CHUNK_MAX as usize;
    for seq in 0..2 {
        f.sized_audio(seq, FULL).await.unwrap();
    }
    let mut waiting = Box::pin(f.sized_audio(2, 1));
    assert!(futures_util::poll!(&mut waiting).is_pending());
    f.adapter.release_setup.notify_one();
    waiting.await.unwrap();
    let writes = std::mem::take(&mut *f.adapter.writes.lock().unwrap());
    assert_eq!(
        writes.iter().map(Vec::len).collect::<Vec<_>>(),
        [FULL, FULL, 1]
    );
    f.streams.shutdown().await;
}

#[tokio::test]
async fn the_frame_that_crosses_a_limit_is_refused_itself_and_ends_the_stream() {
    let f = Fixture::new();
    f.streams.inputs.declared.write().unwrap()[0]
        .engine
        .max_input_bytes = Some(3);
    let mut call = f.open().await;
    // The later frame is accepted first, so the missing one no longer fits.
    f.sized_audio(1, 2).await.unwrap();
    let refused = f.sized_audio(0, 2).await.unwrap_err();
    assert_eq!(refused.code, "input_too_large");
    assert_eq!(refused.detail.members["field"], "audio");
    assert_eq!(refused.detail.members["limit"], "max_input_bytes");
    let StreamAnswer::Failure(answer) = (&mut call.answer).await.unwrap().unwrap() else {
        panic!("a stream over its limit succeeded")
    };
    assert_eq!(answer.failure, crate::attempt::outcome::refusal(refused));
    assert!(f.adapter.writes.lock().unwrap().is_empty());
    assert_eq!(f.releases(), 1);
    f.streams.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_cancelled_stream_forwards_none_of_the_frames_that_still_wait() {
    let f = Fixture::new();
    let mut call = f.open().await;
    f.adapter.blocked.store(true, Ordering::SeqCst);
    let mut frames: Vec<_> = (0..3).map(|seq| Box::pin(f.audio(seq))).collect();
    for frame in &mut frames {
        assert!(futures_util::poll!(frame).is_pending());
    }
    f.append_begun(1).await;
    // The provider takes no more, so the write that has begun never ends.
    call.cancel();
    assert_cancelled_at_once(&mut call).await;
    assert_eq!(f.adapter.appends.load(Ordering::SeqCst), 1);
    for frame in frames {
        assert_eq!(frame.await.unwrap_err().code, "stream_closed");
    }
    assert_eq!(f.lane.in_use(), 0);
    f.streams.shutdown().await;
}

/// Lets no time pass, so that a limit on what the stream waits for can't end it.
async fn assert_cancelled_at_once(call: &mut StreamCall) {
    for _ in 0..1_000 {
        if let Ok(answer) = call.answer.try_recv() {
            let StreamAnswer::Failure(answer) = answer.unwrap() else {
                panic!("a cancelled stream succeeded")
            };
            assert_eq!(answer.failure.code, "cancelled");
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("the cancelled stream still waits");
}

#[tokio::test(start_paused = true)]
async fn a_stream_is_cancelled_while_routing_leaves_a_renewal_unanswered() {
    let clock = Arc::new(TestClock(AtomicU64::new(1000)));
    let f = Fixture::with_clock(clock.clone());
    f.peers.lease.store(2000, Ordering::SeqCst);
    f.peers.renewal.timed_out.store(1, Ordering::SeqCst);
    let mut call = f.open().await;
    clock.0.store(1500, Ordering::SeqCst);
    f.renewals_asked(1).await;
    call.cancel();
    assert_cancelled_at_once(&mut call).await;
    f.streams.shutdown().await;
}

/// Routing refuses the first renewal with this code, if there is one, and then
/// can't be reached until the permission runs out.
async fn assert_lapse(in_setup: bool, refused: Option<&str>, expected: (&str, RefusalClass)) {
    let clock = Arc::new(TestClock(AtomicU64::new(1000)));
    let f = Fixture::with_clock(clock.clone());
    f.peers.lease.store(2000, Ordering::SeqCst);
    let first = refused
        .map(|code| crate::realtime::observations::fake::refused_by_routing(code, json!({})));
    f.peers.renewal.answers.lock().unwrap().extend(first);
    f.peers.renewal.refused.store(usize::MAX, Ordering::SeqCst);
    f.adapter.hang_setup.store(in_setup, Ordering::SeqCst);
    let mut call = if in_setup {
        let call = f
            .streams
            .open("direct", f.request(), &f.lane, Attribution::default())
            .unwrap();
        while f.adapter.opens.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        call
    } else {
        f.open().await
    };
    // Half of the time is over, then the retry interval has passed, then the rest.
    clock.0.store(1500, Ordering::SeqCst);
    f.renewals_asked(1).await;
    clock.0.store(1600, Ordering::SeqCst);
    f.renewals_asked(2).await;
    clock.0.store(2000, Ordering::SeqCst);
    let error = match (&mut call.answer).await.unwrap() {
        Ok(StreamAnswer::Failure(answer)) => refusal(answer.failure),
        Ok(_) => panic!("a stream without a permission succeeded"),
        Err(error) => error,
    };
    assert_eq!((error.code.as_str(), error.detail.class), expected);
    let code = error.detail.members.get("routing_code");
    assert_eq!(code.and_then(Value::as_str), refused);
    f.streams.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_stream_that_loses_its_permission_says_why() {
    use RefusalClass::{Permanent, Transient};
    for in_setup in [false, true] {
        for (refused, code, class) in [
            (Some("policy_denied"), "routing_refused", Permanent),
            (Some("account_hold"), "routing_refused", Transient),
            (None, "admission_lapsed", Transient),
        ] {
            assert_lapse(in_setup, refused, (code, class)).await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn only_a_granted_renewal_makes_a_stream_forget_an_earlier_refusal() {
    for granted in [false, true] {
        let clock = Arc::new(TestClock(AtomicU64::new(1000)));
        let f = Fixture::with_clock(clock.clone());
        f.peers.lease.store(2000, Ordering::SeqCst);
        let refused =
            crate::realtime::observations::fake::refused_by_routing("policy_denied", json!({}));
        f.peers.renewal.answers.lock().unwrap().push_back(refused);
        let mut call = f.open().await;
        clock.0.store(1500, Ordering::SeqCst);
        f.renewals_asked(1).await;
        // The second answer brings the same account, or one that can't be used.
        f.peers.other_account.store(!granted, Ordering::SeqCst);
        f.peers.lease.store(3000, Ordering::SeqCst);
        clock.0.store(1600, Ordering::SeqCst);
        f.renewals_asked(2).await;
        let ends_at = if granted { 3000 } else { 2000 };
        if granted {
            f.peers.renewal.refused.store(usize::MAX, Ordering::SeqCst);
            clock.0.store(2300, Ordering::SeqCst);
            f.renewals_asked(3).await;
        }
        clock.0.store(ends_at, Ordering::SeqCst);
        let StreamAnswer::Failure(answer) = (&mut call.answer).await.unwrap().unwrap() else {
            panic!("a stream without a permission succeeded")
        };
        let expected = if granted {
            "admission_lapsed"
        } else {
            "routing_refused"
        };
        assert_eq!(answer.failure.code, expected);
        f.streams.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn what_the_provider_sent_is_passed_on_between_two_frames() {
    let f = Fixture::new();
    let mut call = f.open().await;
    f.adapter.blocked.store(true, Ordering::SeqCst);
    let mut frames: Vec<_> = (0..2).map(|seq| Box::pin(f.audio(seq))).collect();
    for frame in &mut frames {
        assert!(futures_util::poll!(frame).is_pending());
    }
    f.append_begun(1).await;
    f.updates
        .send(StreamUpdate::Event(StreamEvent::partial(0, "a par".into())))
        .unwrap();
    f.usage();
    // Only the first write goes on; the second one is held in turn.
    f.adapter.block.notify_one();
    assert_eq!(
        call.events.recv().await,
        Some(StreamEvent::partial(0, "a par".into()))
    );
    f.append_begun(2).await;
    let record = f.streams.store.stream("direct", "invented-stream");
    assert_eq!(record.unwrap().unwrap().usage.measurements.len(), 1);
    f.adapter.blocked.store(false, Ordering::SeqCst);
    f.adapter.block.notify_one();
    for frame in frames {
        frame.await.unwrap();
    }
    assert_eq!(*f.adapter.writes.lock().unwrap(), [[0], [0]]);
    f.streams.shutdown().await;
}

#[tokio::test]
async fn live_partials_and_finals_precede_end_and_usage_is_persisted_once() {
    let fixture = Fixture::new();
    let mut call = fixture.open().await;
    fixture.audio(0).await.unwrap();
    fixture
        .updates
        .send(StreamUpdate::Event(StreamEvent::partial(0, "a par".into())))
        .unwrap();
    assert!(matches!(
        call.events.recv().await.unwrap(),
        StreamEvent::Partial { .. }
    ));
    fixture.usage();
    fixture.usage();
    fixture.final_text();
    assert!(matches!(
        call.events.recv().await.unwrap(),
        StreamEvent::Final { .. }
    ));
    assert!(matches!(
        call.answer.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    fixture
        .streams
        .audio(
            "direct",
            json!({"stream_id":"invented-stream","seq":1,"end":true}),
        )
        .await
        .unwrap();
    fixture.finish();
    let answer = (&mut call.answer).await.unwrap().unwrap();
    cortexkit_role_media::streams::check_stream_answer(&answer).unwrap();
    let record = fixture
        .streams
        .store
        .stream("direct", "invented-stream")
        .unwrap()
        .unwrap();
    assert_eq!(record.usage.measurements.len(), 1);
    assert_eq!(record.usage.measurements[0].quantity, "2.50");
    assert_eq!(record.usage.measurements[0].measure, Measure::Billed);
    assert_eq!(record.usage.model, "gpt-live-transcribe");
    assert_eq!(record.usage.status, UsageStatus::Done);
    assert_eq!(fixture.releases(), 1);
}

#[tokio::test]
async fn openai_platform_stream_admits_account_provider_but_keeps_catalog_usage() {
    let fixture = Fixture::new();
    fixture.streams.inputs.declared.write().unwrap()[0].account_provider = "openai-platform".into();
    let mut call = fixture.open().await;
    fixture.usage();
    fixture.final_text();
    fixture
        .streams
        .audio(
            "direct",
            json!({"stream_id":"invented-stream","seq":0,"end":true}),
        )
        .await
        .unwrap();
    fixture.finish();
    (&mut call.answer).await.unwrap().unwrap();
    let record = fixture
        .streams
        .store
        .stream("direct", "invented-stream")
        .unwrap()
        .unwrap();
    assert_eq!(record.usage.provider, "openai");
    assert_eq!(record.admission.account.provider, "openai-platform");
}

#[tokio::test]
async fn local_stream_persists_stated_agent_without_device() {
    let fixture = Fixture::new();
    let agent = "🦀".repeat(256);
    let mut call = fixture
        .open_with(fixture.request().with_agent_id(agent.clone()))
        .await;
    let read_record = || {
        fixture
            .streams
            .store
            .stream("direct", "invented-stream")
            .unwrap()
            .unwrap()
    };
    let accepted = read_record().usage;
    let caller = serde_json::json!({"agent_id": agent, "device": null, "purpose": "dictation"});
    assert_eq!(serde_json::to_value(&accepted).unwrap()["caller"], caller);
    assert_eq!(accepted.principal, "direct");
    fixture.usage();
    fixture.final_text();
    fixture
        .streams
        .audio(
            "direct",
            json!({"stream_id":"invented-stream","seq":0,"end":true}),
        )
        .await
        .unwrap();
    fixture.finish();
    (&mut call.answer).await.unwrap().unwrap();
    let ended = read_record().usage;
    assert_eq!(ended.status, UsageStatus::Done);
    assert_eq!(ended.record_id, accepted.record_id);
    assert_eq!(ended.caller, accepted.caller);
}

#[tokio::test]
async fn empty_final_result_fails_without_inventing_measurements() {
    let fixture = Fixture::new();
    let mut call = fixture.open().await;
    fixture
        .streams
        .audio(
            "direct",
            json!({"stream_id":"invented-stream","seq":0,"end":true}),
        )
        .await
        .unwrap();
    fixture.finish();
    let StreamAnswer::Failure(answer) = (&mut call.answer).await.unwrap().unwrap() else {
        panic!("empty stream succeeded")
    };
    assert_eq!(answer.failure.code, "engine_empty_result");
    let record = fixture
        .streams
        .store
        .stream("direct", "invented-stream")
        .unwrap()
        .unwrap();
    assert!(record.usage.measurements.is_empty());
    assert_eq!(record.usage.status, UsageStatus::Failed);
    assert_eq!(fixture.releases(), 1);
}

#[tokio::test]
async fn vendor_failure_preserves_delivered_finals_and_provider_code() {
    let fixture = Fixture::new();
    let mut call = fixture.open().await;
    fixture.usage();
    fixture.final_text();
    let _ = call.events.recv().await.unwrap();
    fixture
        .updates
        .send(StreamUpdate::Finished(StreamEngineReport {
            segments: vec![],
            measurements: vec![],
            failure: Some(EngineFailure::Classified {
                outcome: colliculus_engines::engine::ClassifiedOutcome::Refused,
                message: "provider refused".into(),
                provider_code: Some("invented_provider_code".into()),
                retry_after_ms: None,
            }),
        }))
        .unwrap();
    let StreamAnswer::Failure(answer) = (&mut call.answer).await.unwrap().unwrap() else {
        panic!("failure became success")
    };
    assert_eq!(answer.segments[0].text, "a final");
    assert_eq!(answer.failure.code, "vendor_refused");
    assert_eq!(
        answer.failure.detail.unwrap()["provider_code"],
        "invented_provider_code"
    );
    assert_eq!(fixture.releases(), 1);
    assert_eq!(fixture.lane.in_use(), 0);
}

#[tokio::test]
async fn lapsed_admission_reads_no_key_and_opens_no_vendor_session() {
    let fixture = Fixture::new();
    fixture
        .peers
        .expired_admission
        .store(true, Ordering::SeqCst);
    let mut call = fixture
        .streams
        .open(
            "direct",
            fixture.request(),
            &fixture.lane,
            Attribution::default(),
        )
        .unwrap();
    assert_eq!(
        (&mut call.answer).await.unwrap().unwrap_err().code,
        "admission_lapsed"
    );
    assert_eq!(fixture.peers.vault_reads.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.adapter.opens.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.releases(), 1);
    assert_eq!(fixture.lane.in_use(), 0);
}

#[tokio::test]
async fn bounded_setup_releases_and_remembers_no_refused_id() {
    let fixture = Fixture::new();
    fixture.adapter.hang_setup.store(true, Ordering::SeqCst);
    let mut call = fixture
        .streams
        .open(
            "direct",
            fixture.request(),
            &fixture.lane,
            Attribution::default(),
        )
        .unwrap();
    assert_eq!(
        (&mut call.answer).await.unwrap().unwrap_err().code,
        "vendor_unavailable"
    );
    assert_eq!(fixture.releases(), 1);
    assert_eq!(fixture.lane.in_use(), 0);
    assert!(fixture
        .streams
        .store
        .stream("direct", "invented-stream")
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn bounded_write_and_end_fail_with_prior_finals_and_one_release() {
    for write in [false, true] {
        let fixture = Fixture::new();
        let mut call = fixture.open().await;
        fixture.final_text();
        let _ = call.events.recv().await.unwrap();
        if write {
            fixture.adapter.blocked.store(true, Ordering::SeqCst);
            assert_eq!(
                fixture.audio(0).await.unwrap_err().code,
                "vendor_unavailable"
            );
        } else {
            fixture
                .streams
                .audio(
                    "direct",
                    json!({"stream_id":"invented-stream","seq":0,"end":true}),
                )
                .await
                .unwrap();
        }
        let StreamAnswer::Failure(answer) = (&mut call.answer).await.unwrap().unwrap() else {
            panic!("timeout succeeded")
        };
        assert_eq!(answer.failure.code, "vendor_unavailable");
        assert_eq!(answer.segments[0].text, "a final");
        assert_eq!(fixture.releases(), 1);
        assert_eq!(fixture.lane.in_use(), 0);
    }
}

#[tokio::test]
async fn restart_records_only_persisted_usage_and_releases_once() {
    for usage in [false, true] {
        let fixture = Fixture::new();
        let mut call = fixture.open().await;
        if usage {
            fixture.usage();
        }
        fixture.final_text();
        let _ = call.events.recv().await.unwrap();
        fixture.streams.shutdown().await;
        assert_eq!(fixture.lane.in_use(), 0);
        assert!(fixture
            .peers
            .calls
            .lock()
            .unwrap()
            .iter()
            .all(|(_, value)| value["kind"] != "run_finished"));
        fixture.streams.recover().await.unwrap();
        for _ in 0..32 {
            tokio::task::yield_now().await;
        }
        fixture.streams.recover().await.unwrap();
        let record = fixture
            .streams
            .store
            .stream("direct", "invented-stream")
            .unwrap()
            .unwrap();
        assert_eq!(record.usage.status, UsageStatus::Failed);
        assert_eq!(record.usage.failure.unwrap().code, "module_restarted");
        if usage {
            assert_eq!(record.usage.measurements[0].quantity, "1.25");
        } else {
            assert!(record.usage.measurements.is_empty());
        }
        assert_eq!(fixture.releases(), 1);
        assert!(fixture
            .streams
            .open(
                "direct",
                fixture.request(),
                &fixture.lane,
                Attribution::default()
            )
            .is_err());
    }
}

#[tokio::test]
async fn oversized_terminal_answer_is_preserved_as_a_json_object() {
    use colliculus_core::objects::ObjectService;
    use cortexkit_role_media::objects::ReadRequest;
    const MINUTE_MS: u64 = 60_000;
    let clock = Arc::new(TestClock(AtomicU64::new(0)));
    let fixture = Fixture::with_clock(clock.clone());
    let answer = StreamAnswer::Success(StreamSuccess::new(
        vec![Segment::new(0, "word ".repeat(700_000), vec![])],
        false,
    ));
    let expected = serde_json::to_vec(&answer).unwrap();
    let StreamAnswer::Object(object) = fixture.streams.answer("direct", answer).await.unwrap()
    else {
        panic!("oversize answer stayed inline")
    };
    assert_eq!(object.output_object.mime, "application/json");
    let (media, bytes) = fixture
        .streams
        .objects
        .resolve_input("direct", &object.output_object, "output_object")
        .await
        .unwrap();
    assert_eq!(bytes, expected);
    assert_eq!(media.bytes, expected.len() as u64);

    // Each read keeps the answer for another hour, so a slow download can finish.
    let objects = &fixture.streams.objects;
    let id = media.object_id.unwrap();
    for minute in [59, 61] {
        clock.0.store(minute * MINUTE_MS, Ordering::SeqCst);
        objects.fire_timer(minute * MINUTE_MS).await.unwrap();
        objects
            .read_bytes("direct", ReadRequest::new(id.clone(), 0, 1))
            .await
            .unwrap();
    }
    objects.fire_timer(121 * MINUTE_MS).await.unwrap();
    let error = objects
        .read_bytes("direct", ReadRequest::new(id, 0, 1))
        .await
        .unwrap_err();
    assert_eq!(error.code, "unknown_object");
}

#[tokio::test]
async fn refreshed_unpriced_stream_refuses_even_after_its_declaration_is_removed() {
    let fixture = Fixture::new();
    fixture.streams.inputs.declared.write().unwrap().clear();
    apply(
        &fixture.streams.inputs.store.lock().unwrap(),
        "openai",
        "gpt-live-transcribe",
        &CatalogAnswer {
            trust_id: None,
            resolved_at_ms: Some(1),
            value: CatalogValue::Entry(CatalogEntry {
                pricing: Default::default(),
                decommissioned: false,
                wire_api: Some("http://127.0.0.1/v1".into()),
                price_states: [("rate.input_audio.per_second".into(), "unpriced".into())].into(),
            }),
        },
    )
    .unwrap();
    let error = fixture
        .streams
        .open(
            "direct",
            fixture.request(),
            &fixture.lane,
            Attribution::default(),
        )
        .err()
        .unwrap();
    assert_eq!(error.code, "engine_unavailable");
    assert_eq!(error.detail.class, RefusalClass::Permanent);
    assert_eq!(error.detail.members["reason"], "unpriced");
    assert_eq!(fixture.lane.in_use(), 0);
    assert!(fixture.peers.calls.lock().unwrap().is_empty());
}
