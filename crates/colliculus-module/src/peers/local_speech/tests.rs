use super::*;
use crate::{
    budget::tests::Fake as Money,
    config::Config,
    peers::fake::{LocalAiFake, LocalJob, RecordingVault, RoutingPeerFake},
    service::{assemble_with_budget, migrate, AssemblyInputs, Services},
    vault::ScopedVault,
};
use colliculus_core::{clock::Clock, context::StubContext, objects::StoredFor, store::Store};
use cortexkit_role_budget::Verdict;
use cortexkit_role_media::{
    jobs::{CancelRequest, ResultRequest, StatusAnswer, StatusRequest, TranscribeOutput},
    usage::UsageReadRequest,
};
use cortexkit_role_media_conformance::peers::RecordingRoutingPeer;
use sha2::{Digest, Sha256};

const QWEN: &str = "qwen3-asr-1.7b";
const PARAKEET: &str = "parakeet-tdt-0.6b-v3";
/// Only stops a test that would hang. No test compares a time with it.
const HANG: Duration = Duration::from_secs(24 * 3_600);

fn settings(order: VoiceMessageOrder, model: LocalSpeechModel) -> VoiceMessageModel {
    match (order, model) {
        (VoiceMessageOrder::OnlineFirst, model) => VoiceMessageModel::LegacyOnlineFirst(model),
        (VoiceMessageOrder::LocalFirst, LocalSpeechModel::Parakeet) => {
            VoiceMessageModel::Local(model)
        }
        _ => VoiceMessageModel::Automatic,
    }
}

fn local_first(model: LocalSpeechModel) -> VoiceMessageModel {
    settings(VoiceMessageOrder::LocalFirst, model)
}

fn models(offer: &Offer) -> Vec<&str> {
    offer
        .engines
        .iter()
        .map(|facts| facts.model.as_str())
        .collect()
}

#[tokio::test]
async fn the_chosen_model_comes_first_and_parakeet_is_offered_only_if_it_was_chosen() {
    use LocalSpeechModel::{Parakeet, Qwen3Asr};
    use VoiceMessageOrder::{LocalFirst, OnlineFirst};
    for (order, model, installed, engines, preferred) in [
        (
            LocalFirst,
            Qwen3Asr,
            vec![QWEN, PARAKEET],
            vec![QWEN],
            vec![QWEN],
        ),
        (
            LocalFirst,
            Parakeet,
            vec![QWEN, PARAKEET],
            vec![PARAKEET, QWEN],
            vec![PARAKEET, QWEN],
        ),
        (LocalFirst, Parakeet, vec![QWEN], vec![QWEN], vec![QWEN]),
        (LocalFirst, Qwen3Asr, vec![PARAKEET], vec![], vec![]),
        (LocalFirst, Qwen3Asr, vec![], vec![], vec![]),
        (
            OnlineFirst,
            Parakeet,
            vec![QWEN, PARAKEET],
            vec![PARAKEET, QWEN],
            vec![],
        ),
    ] {
        let fake = Arc::new(LocalAiFake::default());
        for model in &installed {
            fake.install(model, Some(15.0));
        }
        let speech = fake.client();
        speech.refresh().await;
        assert!(
            speech.offer().engines.is_empty(),
            "the settings aren't known"
        );
        speech.configure(settings(order, model));
        let offer = speech.offer();
        assert_eq!(models(&offer), engines, "{order:?} {model:?} {installed:?}");
        assert_eq!(
            offer.preferred, preferred,
            "{order:?} {model:?} {installed:?}"
        );
        assert!(offer.engines.iter().all(|facts| facts.local));
    }
}

#[tokio::test]
async fn a_model_is_preferred_only_once_it_is_known_to_be_fast_enough() {
    for (speed, preferred) in [
        (None, vec![]),
        (Some(15.1), vec![]),
        (Some(15.0), vec![QWEN]),
        (Some(3.4), vec![QWEN]),
    ] {
        let fake = Arc::new(LocalAiFake::default());
        fake.install(QWEN, speed);
        let speech = fake.client();
        speech.configure(local_first(LocalSpeechModel::Qwen3Asr));
        speech.refresh().await;
        assert_eq!(models(&speech.offer()), [QWEN]);
        assert_eq!(speech.offer().preferred, preferred, "{speed:?}");
    }
}

#[tokio::test]
async fn explicitly_picked_local_models_are_preferred_even_when_slow_or_unmeasured() {
    for speed in [None, Some(15.1)] {
        let fake = Arc::new(LocalAiFake::default());
        fake.install(QWEN, speed);
        fake.install(PARAKEET, speed);
        let speech = fake.client();
        speech.refresh().await;
        for model in LocalSpeechModel::ALL {
            speech.configure(VoiceMessageModel::Local(model));
            assert_eq!(speech.offer().preferred, [model.id()]);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_silent_engine_keeps_its_models_for_five_minutes_and_an_absent_one_none() {
    let fake = Arc::new(LocalAiFake::default());
    fake.install(QWEN, Some(5.0));
    let speech = fake.client();
    speech.configure(local_first(LocalSpeechModel::Qwen3Asr));
    speech.refresh().await;

    fake.set_answers(false);
    tokio::time::advance(KEEP_UNANSWERED - Duration::from_secs(1)).await;
    speech.refresh().await;
    assert_eq!(models(&speech.offer()), [QWEN]);
    assert_eq!(speech.offer().missing, None);
    tokio::time::advance(Duration::from_secs(1)).await;
    speech.refresh().await;
    assert!(speech.offer().engines.is_empty());
    let id = format!("local/{QWEN}");
    assert_eq!(
        speech.offer().missing,
        Some((id, "the Local AI Engine doesn't answer"))
    );

    fake.set_answers(true);
    speech.refresh().await;
    assert_eq!(models(&speech.offer()), [QWEN]);
    fake.set_presence(Presence::Absent);
    speech.refresh().await;
    assert!(speech.offer().engines.is_empty());
    assert_eq!(
        speech.offer().missing,
        None,
        "nobody misses what isn't there"
    );
}

#[tokio::test]
async fn a_missing_model_is_named_with_its_reason_if_local_comes_first() {
    let fake = Arc::new(LocalAiFake::default());
    let speech = fake.client();
    speech.configure(local_first(LocalSpeechModel::Qwen3Asr));
    speech.refresh().await;
    let id = || format!("local/{QWEN}");
    assert_eq!(
        speech.offer().missing,
        Some((id(), "not installed on this computer"))
    );
    fake.install(QWEN, Some(5.0));
    fake.fail_check(QWEN);
    speech.refresh().await;
    assert_eq!(
        speech.offer().missing,
        Some((id(), "it failed its own check on this computer"))
    );
    assert!(speech.offer().engines.is_empty());
    speech.configure(settings(
        VoiceMessageOrder::OnlineFirst,
        LocalSpeechModel::Qwen3Asr,
    ));
    assert_eq!(speech.offer().missing, None);
}

#[tokio::test(start_paused = true)]
async fn news_of_a_module_and_the_minute_look_both_find_a_new_model() {
    let fake = Arc::new(LocalAiFake::default());
    let speech = fake.client();
    speech.configure(local_first(LocalSpeechModel::Qwen3Asr));
    let running = tokio::spawn({
        let speech = speech.clone();
        async move { speech.run().await }
    });
    fake.install(QWEN, None);
    fake.modules_changed.notify_one();
    offered(&speech, &[QWEN]).await;
    fake.remove(QWEN);
    offered(&speech, &[]).await;
    running.abort();
}

async fn offered(speech: &LocalSpeech, wanted: &[&str]) {
    let mut changes = speech.changes();
    tokio::time::timeout(HANG, async {
        while models(&speech.offer()) != wanted {
            changes.changed().await.unwrap();
        }
    })
    .await
    .expect("the change was never noticed");
}

struct PeerClock(RecordingRoutingPeer);
impl Clock for PeerClock {
    fn now_ms(&self) -> u64 {
        self.0.now_ms()
    }
}

struct Fixture {
    fake: Arc<LocalAiFake>,
    services: Services,
    store: Arc<Mutex<Store>>,
    routing: RecordingRoutingPeer,
    vault: Arc<RecordingVault>,
    money: Arc<Money>,
}

impl Fixture {
    async fn new(model: LocalSpeechModel) -> Self {
        let fake = Arc::new(LocalAiFake::default());
        fake.install(QWEN, Some(5.0));
        fake.install(PARAKEET, Some(5.0));
        let speech = fake.client();
        speech.configure(local_first(model));
        speech.refresh().await;
        let mut store = Store::in_memory().unwrap();
        migrate(&mut store).unwrap();
        let store = Arc::new(Mutex::new(store));
        let routing = RecordingRoutingPeer::new();
        let vault = Arc::new(RecordingVault::new());
        // It would allow everything, so it only shows whether it was asked.
        let money = Money::new([Verdict::allow()]);
        let (rows, bases) = colliculus_engines::rows::synthetic_inventory(&[]);
        let catalog = crate::service::fake::synthetic_catalog(store.clone(), &rows, bases.as_ref());
        let services = assemble_with_budget(
            AssemblyInputs {
                voice_front: None,
                stream_engines: None,
                store: store.clone(),
                clock: Arc::new(PeerClock(routing.clone())),
                routing: Arc::new(RoutingPeerFake::new(routing.clone()).client()),
                vault: Arc::new(ScopedVault::new(vault.clone())),
                inventory: Default::default(),
                context: Arc::new(StubContext),
                engines: speech.engines().collect(),
                rows,
                catalog,
                facts: speech.offer().engines,
                config: Config::default(),
            },
            money.client(),
        )
        .unwrap();
        services.jobs.startup().await.unwrap();
        services.usage.startup().await.unwrap();
        services.routing.startup().await.unwrap();
        services.objects.startup().await.unwrap();
        Self {
            fake,
            services,
            store,
            routing,
            vault,
            money,
        }
    }

    async fn submit(&self, model: &str, input: TranscribeInput) -> String {
        let request = SubmitRequest::new(
            uuid::Uuid::new_v4().to_string(),
            Kind::Transcribe,
            JobInput::Transcribe(input),
            model.into(),
        );
        let answer = self.services.jobs.submit("alice", request).await.unwrap();
        answer.job_id
    }

    async fn status(&self, id: &str) -> StatusAnswer {
        let request = StatusRequest::new(id.into());
        self.services.jobs.status("alice", request).await.unwrap()
    }

    async fn ended(&self, id: &str) -> StatusAnswer {
        tokio::time::timeout(HANG, async {
            loop {
                self.services.jobs.settle().await.unwrap();
                let answer = self.status(id).await;
                if !matches!(answer.status, JobStatus::Queued | JobStatus::Running) {
                    return answer;
                }
                sleep(FIRST_PAUSE).await;
            }
        })
        .await
        .expect("the job never ended")
    }

    async fn pass(&self, ms: u64) {
        self.routing.advance_clock(ms);
        let now = self.routing.now_ms();
        self.services.jobs.fire_timer(now).await.unwrap();
        self.services.jobs.settle().await.unwrap();
    }

    async fn result(&self, id: &str) -> TranscribeOutput {
        let request = ResultRequest::new(id.into());
        match self.services.jobs.result("alice", request).await.unwrap() {
            JobOutput::Transcribe(output) => output,
            _ => panic!("expected a transcript"),
        }
    }

    fn rows(&self, table: &str) -> i64 {
        let store = self.store.lock().unwrap();
        let count = format!("SELECT count(*) FROM {table}");
        store
            .connection()
            .query_row(&count, [], |row| row.get(0))
            .unwrap()
    }
}

/// Silence of this length, 32 bytes for each millisecond.
fn wav(ms: u32) -> Vec<u8> {
    let size = ms * 32;
    let mut bytes = b"RIFF".to_vec();
    bytes.extend((size + 36).to_le_bytes());
    bytes.extend(b"WAVEfmt ");
    bytes.extend(16_u32.to_le_bytes());
    bytes.extend(1_u16.to_le_bytes());
    bytes.extend(1_u16.to_le_bytes());
    bytes.extend(16_000_u32.to_le_bytes());
    bytes.extend(32_000_u32.to_le_bytes());
    bytes.extend(2_u16.to_le_bytes());
    bytes.extend(16_u16.to_le_bytes());
    bytes.extend(b"data");
    bytes.extend(size.to_le_bytes());
    bytes.resize(size as usize + 44, 0);
    bytes
}

fn recording() -> TranscribeInput {
    let bytes = wav(1_000);
    TranscribeInput::new(
        MediaValue::new(
            "audio/wav".into(),
            bytes.len() as u64,
            format!("{:x}", Sha256::digest(&bytes)),
        )
        .with_data(STANDARD.encode(bytes)),
    )
}

fn names(count: usize) -> Bias {
    let term =
        |index: usize| cortexkit_role_media::bias::BiasTerm::new(format!("Name {index}"), 1.0);
    Bias::new((0..count).map(term).collect())
}

fn transcript(text: &str) -> LocalJob {
    LocalJob::Done(json!({"text":text,"words":[],"no_speech":text.is_empty(),"language":"en"}))
}

#[tokio::test(start_paused = true)]
async fn a_long_recording_goes_there_in_pieces_and_costs_asks_and_sends_nothing() {
    let f = Fixture::new(LocalSpeechModel::Qwen3Asr).await;
    let bytes = wav(150_000);
    let stored = f
        .services
        .objects
        .store_bytes(
            "alice",
            "audio/wav",
            &bytes,
            format!("{:x}", Sha256::digest(&bytes)),
            StoredFor::Input,
        )
        .await
        .unwrap();
    f.fake.script([transcript("Example words")]);
    let input = TranscribeInput::new(stored)
        .with_language("en".into())
        .with_bias(names(40));
    let id = f.submit(QWEN, input).await;
    assert_eq!(f.ended(&id).await.status, JobStatus::Done);
    let output = f.result(&id).await;
    assert_eq!(output.text, "Example words");
    assert!(output.words.is_empty());
    let applied = output.bias_applied.unwrap();
    assert_eq!((applied.terms_used, applied.terms_dropped), (30, 10));

    assert_eq!(f.fake.recordings(), [bytes]);
    let pieces = f.fake.calls("media.upload_append");
    assert_eq!(pieces.len(), 3);
    for piece in &pieces {
        let sent = STANDARD.decode(piece["data"].as_str().unwrap()).unwrap();
        assert!(sent.len() <= 2 * 1024 * 1024);
    }
    let [submit] = <[Value; 1]>::try_from(f.fake.calls("media.submit")).unwrap();
    assert_eq!(submit["input"]["language"], "en");
    assert_eq!(
        submit["input"]["bias"]["terms"].as_array().unwrap().len(),
        30
    );
    assert!(submit["input"]["audio"].get("data").is_none());

    assert!(f.money.asked().is_empty());
    let routed = f.routing.calls();
    assert!(routed.iter().all(|(method, _)| method == "role.describe"));
    assert!(f.vault.calls().is_empty());
    assert_eq!(f.rows("job_provider_sends"), 0);
    let usage = f
        .services
        .usage
        .read("reserved:astrocyte", UsageReadRequest::new(100))
        .await
        .unwrap();
    let [entry] = usage.entries.as_slice() else {
        panic!("expected one usage record")
    };
    let record = serde_json::to_value(&entry.record).unwrap();
    assert_eq!(record["charge_basis"], "local");
    assert_eq!(record["provider"], "local");
    for paid in ["credential_ref", "budget_request_id", "auth_method"] {
        assert!(record.get(paid).is_none(), "{paid}");
    }
    assert!(record["measurements"]
        .as_array()
        .unwrap()
        .iter()
        .all(|measurement| measurement["measure"] == "observed"));
}

#[tokio::test(start_paused = true)]
async fn word_times_are_requested_only_from_a_peer_that_declares_them() {
    let f = Fixture::new(LocalSpeechModel::Qwen3Asr).await;
    f.fake.script([
        transcript("Example"),
        LocalJob::Done(json!({
            "text": "Example", "no_speech": false,
            "words": [{"text": "Example", "start_ms": 10, "end_ms": 100}]
        })),
        transcript("Example"),
    ]);
    let no_times = f.submit(QWEN, recording().with_words(true)).await;
    assert_eq!(f.ended(&no_times).await.status, JobStatus::Done);
    assert!(f.result(&no_times).await.words.is_empty());

    f.fake.set_word_times(true);
    let timed = f.submit(QWEN, recording().with_words(true)).await;
    assert_eq!(f.ended(&timed).await.status, JobStatus::Done);
    let output = f.result(&timed).await;
    assert_eq!(output.words.len(), 1);
    assert_eq!(output.words[0].end_ms, 100);

    f.fake.set_word_times(false);
    let after_downgrade = f.submit(QWEN, recording().with_words(false)).await;
    assert_eq!(f.ended(&after_downgrade).await.status, JobStatus::Done);
    let submits = f.fake.calls("media.submit");
    assert_eq!(submits.len(), 3);
    assert!(submits[0]["input"].get("words").is_none());
    assert_eq!(submits[1]["input"]["words"], true);
    assert!(submits[2]["input"].get("words").is_none());
}

#[tokio::test(start_paused = true)]
async fn parakeet_gets_no_names_and_the_result_says_that_they_were_left_out() {
    let f = Fixture::new(LocalSpeechModel::Parakeet).await;
    f.fake.script([transcript("Example words"), transcript("")]);
    let id = f.submit(PARAKEET, recording().with_bias(names(3))).await;
    assert_eq!(f.ended(&id).await.status, JobStatus::Done);
    let applied = f.result(&id).await.bias_applied.unwrap();
    assert_eq!((applied.terms_used, applied.terms_dropped), (0, 3));
    assert!(!applied.prompt_used);
    let submits = f.fake.calls("media.submit");
    assert!(submits[0]["input"].get("bias").is_none());

    let silent = f.submit(PARAKEET, recording()).await;
    assert_eq!(f.ended(&silent).await.status, JobStatus::Done);
    let output = f.result(&silent).await;
    assert!(output.no_speech && output.text.is_empty());
    assert_eq!(output.bias_applied, None);
}

#[tokio::test(start_paused = true)]
async fn parakeet_repairs_only_display_text_without_sending_names_to_the_model() {
    let f = Fixture::new(LocalSpeechModel::Parakeet).await;
    let heard = json!({"text":"Fuzziform follows Carlosum.","no_speech":false,"words":[
        {"text":"Fuzziform","start_ms":0,"end_ms":200},
        {"text":"follows","start_ms":200,"end_ms":500},
        {"text":"Carlosum","start_ms":500,"end_ms":900}
    ]});
    f.fake
        .script([LocalJob::Done(heard.clone()), LocalJob::Done(heard.clone())]);
    let bias = Bias::new(
        ["Fusiform", "Callosum"]
            .map(|text| cortexkit_role_media::bias::BiasTerm::new(text.into(), 1.0))
            .to_vec(),
    );
    let id = f
        .submit(PARAKEET, recording().with_bias(bias.clone()))
        .await;
    assert_eq!(f.ended(&id).await.status, JobStatus::Done);
    let output = f.result(&id).await;
    assert_eq!(output.text, "Fusiform follows Callosum.");
    assert_eq!(json!(output.words), heard["words"]);
    assert_eq!(
        output.bias_applied,
        Some(cortexkit_role_media::bias::BiasApplied::new(0, 2, false))
    );

    let qwen = f.submit(QWEN, recording().with_bias(bias)).await;
    assert_eq!(f.ended(&qwen).await.status, JobStatus::Done);
    assert_eq!(f.result(&qwen).await.text, "Fuzziform follows Carlosum.");
    let submits = f.fake.calls("media.submit");
    assert!(submits[0]["input"].get("bias").is_none());
    assert_eq!(
        submits[1]["input"]["bias"]["terms"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}

/// The failure of a job in `media.status`.
fn failure(code: &str, class: &str, detail: Value) -> LocalJob {
    let mut failure = json!({"code":code,"class":class,"message":code});
    if !detail.is_null() {
        failure["detail"] = detail;
    }
    LocalJob::Failed(failure)
}

#[tokio::test(start_paused = true)]
async fn what_the_engine_cannot_do_ends_the_job_with_its_reason() {
    let refused = |code: &str, detail: Value| {
        LocalJob::Refused(json!({"code":code,"message":code,"detail":detail}))
    };
    for (job, code, class, detail) in [
        (
            failure(
                "language_not_supported",
                "permanent",
                json!({"language":"tr"}),
            ),
            "language_not_supported",
            RefusalClass::Permanent,
            json!({"language":"tr"}),
        ),
        (
            refused(
                "model_not_installed",
                json!({"class":"permanent","download_op":"models.download"}),
            ),
            "engine_unavailable",
            RefusalClass::Permanent,
            json!({"reason":"model_not_installed"}),
        ),
        (
            failure(
                "model_not_installed",
                "permanent",
                json!({"companion_lane_id":"example"}),
            ),
            "engine_unavailable",
            RefusalClass::Permanent,
            json!({"reason":"model_not_installed"}),
        ),
        (
            refused("unsupported", json!({"class":"permanent","field":"model"})),
            "engine_unavailable",
            RefusalClass::Permanent,
            json!({"reason":"local_engine_unavailable"}),
        ),
        (
            // Its details hold numbers as well.
            failure(
                "input_too_large",
                "permanent",
                json!({"field":"input.audio","limit":"max_duration_ms","duration_ms":700_000}),
            ),
            "input_too_large",
            RefusalClass::Permanent,
            json!({"field":"input.audio","limit":"max_duration_ms"}),
        ),
        (
            failure("engine_empty_result", "transient", Value::Null),
            "engine_empty_result",
            RefusalClass::Transient,
            Value::Null,
        ),
    ] {
        let f = Fixture::new(LocalSpeechModel::Qwen3Asr).await;
        f.fake.script([job]);
        let id = f.submit(QWEN, recording()).await;
        let answer = f.ended(&id).await;
        assert_eq!(answer.status, JobStatus::Failed);
        let failure = answer.failure.unwrap();
        assert_eq!(failure.code, code);
        assert_eq!(failure.class, class, "{code}");
        assert_eq!(serde_json::to_value(&failure.detail).unwrap(), detail);
        assert_eq!(f.fake.calls("media.submit").len(), 1, "{code}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_refusal_that_passes_is_waited_out_and_the_recording_is_sent_once() {
    let f = Fixture::new(LocalSpeechModel::Qwen3Asr).await;
    f.fake.script([
        LocalJob::Refused(json!({"code":"queue_full","message":"queue_full",
            "detail":{"class":"transient","retry_after_ms":1_000}})),
        LocalJob::Failed(json!({"code":"insufficient_memory","class":"transient",
            "message":"example","retry_after_ms":30_000,"detail":{"free_bytes":7}})),
        transcript("Example words"),
    ]);
    let id = f.submit(QWEN, recording()).await;
    assert_eq!(f.ended(&id).await.status, JobStatus::Done);
    assert_eq!(f.fake.calls("media.submit").len(), 3);
    assert_eq!(f.fake.recordings().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn an_engine_that_stays_busy_is_given_up_so_that_another_can_do_the_job() {
    for (retry_after_ms, submits) in [(29_000, 3), (600_000, 1)] {
        let f = Fixture::new(LocalSpeechModel::Qwen3Asr).await;
        f.fake.script((0..submits).map(|_| {
            LocalJob::Refused(json!({"code":"insufficient_memory","message":"example",
                "detail":{"class":"transient","retry_after_ms":retry_after_ms}}))
        }));
        let id = f.submit(QWEN, recording()).await;
        let failure = f.ended(&id).await.failure.unwrap();
        assert_eq!(failure.code, "engine_unavailable");
        assert_eq!(failure.class, RefusalClass::Transient);
        assert_eq!(failure.detail.unwrap()["reason"], "local_engine_busy");
        assert_eq!(f.fake.calls("media.submit").len(), submits);
    }
}

#[tokio::test(start_paused = true)]
async fn an_engine_that_does_not_run_fails_the_job_before_the_recording_is_sent() {
    let f = Fixture::new(LocalSpeechModel::Qwen3Asr).await;
    f.fake.set_presence(Presence::Stopped);
    let id = f.submit(QWEN, recording()).await;
    let failure = f.ended(&id).await.failure.unwrap();
    assert_eq!(failure.code, "engine_unavailable");
    assert_eq!(failure.class, RefusalClass::Transient);
    assert_eq!(
        failure.detail.unwrap()["reason"],
        "local_engine_unavailable"
    );
    assert!(f.fake.calls("media.upload_begin").is_empty());
}

#[tokio::test(start_paused = true)]
async fn an_engine_that_falls_silent_during_a_job_ends_it() {
    let f = Fixture::new(LocalSpeechModel::Qwen3Asr).await;
    f.fake.script([LocalJob::Endless]);
    let id = f.submit(QWEN, recording()).await;
    until(|| !f.fake.calls("media.status").is_empty()).await;
    f.fake.set_answers(false);
    let failure = f.ended(&id).await.failure.unwrap();
    assert_eq!(
        failure.detail.unwrap()["reason"],
        "local_engine_unavailable"
    );
}

async fn until(done: impl Fn() -> bool) {
    tokio::time::timeout(HANG, async {
        while !done() {
            sleep(FIRST_PAUSE).await;
        }
    })
    .await
    .expect("it never happened");
}

#[tokio::test(start_paused = true)]
async fn a_cancelled_job_and_one_that_takes_too_long_are_cancelled_there_too() {
    for cancelled in [true, false] {
        let f = Fixture::new(LocalSpeechModel::Qwen3Asr).await;
        f.fake.script([LocalJob::Endless]);
        let id = f.submit(QWEN, recording()).await;
        until(|| !f.fake.calls("media.status").is_empty()).await;
        if cancelled {
            let request = CancelRequest::new(id.clone());
            f.services.jobs.cancel("alice", request).await.unwrap();
            assert_eq!(f.ended(&id).await.status, JobStatus::Cancelled);
        } else {
            // A minute and five times the second that the recording takes.
            f.pass(64_999).await;
            assert_eq!(f.status(&id).await.status, JobStatus::Running);
            f.pass(1).await;
            let failure = f.ended(&id).await.failure.unwrap();
            assert_eq!(failure.code, "engine_unavailable");
            assert_eq!(failure.detail.unwrap()["reason"], "local_engine_busy");
        }
        until(|| !f.fake.calls("media.cancel").is_empty()).await;
        assert_eq!(
            f.fake.calls("media.cancel"),
            [json!({"job_id":"local-0"})],
            "cancelled={cancelled}"
        );
    }
}

#[tokio::test]
async fn a_slow_model_gets_five_times_its_measured_time() {
    let fake = Arc::new(LocalAiFake::default());
    fake.install(QWEN, Some(120.0));
    let speech = fake.client();
    let engine = LocalEngine {
        speech: speech.clone(),
        model: LocalSpeechModel::Qwen3Asr,
    };
    let limit = || {
        engine.time_limit(&EngineRequest {
            url: String::new(),
            request: SubmitRequest::new(
                "example".into(),
                Kind::Transcribe,
                JobInput::Transcribe(recording()),
                QWEN.into(),
            ),
            media: vec![],
            terms: vec![],
            credential: None,
            decoded_duration_ms: 600_000,
            vendor_job: None,
        })
    };
    assert_eq!(limit(), Some(Duration::from_secs(60 + 5 * 600)));
    speech.refresh().await;
    assert_eq!(limit(), Some(Duration::from_secs(5 * 1_200)));
}

/// What the real engine answered on a Mac with both models.
fn real(name: &str) -> Value {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/peers/speech-try-mac-v1/"
    );
    let text = std::fs::read_to_string(format!("{path}{name}.json")).unwrap();
    let recorded: Value = serde_json::from_str(&text).unwrap();
    recorded["response"]["result"].clone()
}

#[test]
fn both_models_of_the_real_engine_are_found_with_their_measured_speed() {
    let catalog = real("models-catalog-both-measured");
    let facts = some_facts();
    for (model, speed) in [(QWEN, 2.3), (PARAKEET, 0.3)] {
        let row = catalog["models"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == model);
        let Found::Ready {
            seconds_per_minute, ..
        } = found(row, Some(&facts))
        else {
            panic!("{model} is ready")
        };
        assert_eq!(seconds_per_minute, Some(speed), "{model}");
    }
}

fn some_facts() -> EngineFacts {
    EngineFacts::new(
        Kind::Transcribe,
        PROVIDER.into(),
        QWEN.into(),
        true,
        vec!["audio/wav".into()],
        cortexkit_role_media::describe::LatencyClass::Interactive,
    )
}

#[tokio::test(start_paused = true)]
async fn jobs_end_as_the_real_engine_says() {
    for (reply, code, detail) in [
        (
            "media-status-language-not-supported",
            "language_not_supported",
            json!({"language":"da"}),
        ),
        (
            "media-status-too-long",
            "input_too_large",
            json!({"field":"input.audio","limit":"max_duration_ms"}),
        ),
    ] {
        let f = Fixture::new(LocalSpeechModel::Qwen3Asr).await;
        f.fake
            .script([LocalJob::Failed(real(reply)["failure"].clone())]);
        let id = f.submit(QWEN, recording()).await;
        let failure = f.ended(&id).await.failure.unwrap();
        assert_eq!(failure.code, code);
        assert_eq!(failure.class, RefusalClass::Permanent, "{code}");
        assert_eq!(serde_json::to_value(&failure.detail).unwrap(), detail);
    }
    for reply in ["media-result-turkish", "media-result-nobody-spoke"] {
        let f = Fixture::new(LocalSpeechModel::Qwen3Asr).await;
        let recorded = real(reply);
        f.fake.script([LocalJob::Done(recorded.clone())]);
        let id = f.submit(QWEN, recording()).await;
        assert_eq!(f.ended(&id).await.status, JobStatus::Done, "{reply}");
        let output = f.result(&id).await;
        assert_eq!(output.text, recorded["text"], "{reply}");
        assert_eq!(output.no_speech, recorded["no_speech"], "{reply}");
        assert_eq!(output.language.as_deref(), recorded["language"].as_str());
    }
}

#[tokio::test(start_paused = true)]
async fn a_recording_that_starts_gets_only_the_model_ready_that_it_will_go_to() {
    use VoiceMessageModel::{Automatic, Local, Online};
    let (fast, slow, online) = (
        Some(3.0),
        Some(40.0),
        Online(crate::config::ONLINE_VOICE_MODELS[0].0),
    );
    for (choice, speed, model, only_local, ready) in [
        (Automatic, fast, None, false, Some(QWEN)),
        (
            Local(LocalSpeechModel::Parakeet),
            fast,
            None,
            false,
            Some(PARAKEET),
        ),
        // The text will come from an online model, so nothing takes up memory here.
        (online, fast, None, false, None),
        (Automatic, slow, None, false, None),
        // Nothing leaves this computer, so it comes from here after all.
        (online, fast, None, true, Some(QWEN)),
        (online, fast, Some(PARAKEET), false, Some(PARAKEET)),
        (Automatic, fast, Some("gpt-transcribe"), false, None),
    ] {
        let fake = Arc::new(LocalAiFake::default());
        fake.install(QWEN, speed);
        fake.install(PARAKEET, speed);
        let speech = fake.client();
        speech.configure(choice);
        speech.refresh().await;
        speech.prepare(model, only_local);
        sleep(Duration::from_millis(1)).await;
        let asked: Vec<_> = ready
            .iter()
            .map(|model| json!({"kind":"transcribe","model":model}))
            .collect();
        assert_eq!(
            fake.calls("media.prepare"),
            asked,
            "{choice:?} {model:?} {only_local}"
        );
    }

    let fake = Arc::new(LocalAiFake::default());
    let speech = fake.client();
    speech.configure(Automatic);
    speech.refresh().await;
    speech.prepare(None, true);
    speech.prepare(Some(QWEN), false);
    sleep(Duration::from_millis(1)).await;
    assert!(
        fake.calls("media.prepare").is_empty(),
        "nothing is installed"
    );
}
