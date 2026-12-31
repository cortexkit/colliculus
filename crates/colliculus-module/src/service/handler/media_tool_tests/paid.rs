use super::*;
use crate::{
    attempt::{AttemptRunner, RunnerServices},
    peers::fake::RecordingVault,
    service::fake::synthetic_inventory,
    vault::ScopedVault,
};
use colliculus_core::{
    jobs::{JobService, TOOL_PRINCIPAL},
    usage::{Usage, UsageService},
};
use colliculus_engines::{
    engine::{Engine as Adapter, EngineReport, EngineRequest},
    rows::compiled_rows,
};
use cortexkit_role_media::{
    jobs::{ResultRequest, SynthesizeOutput, TranscribeOutput, VideoOutput},
    usage::{UsageReadRequest, UsageStatus},
};

const READER: &str = "fixture-usage-reader";

struct ReplyAdapter(JobOutput, Arc<AtomicU64>);

#[async_trait]
impl Adapter for ReplyAdapter {
    async fn decoded_duration_ms(&self, _: &EngineRequest) -> Result<u64, Refusal> {
        Ok(1_000)
    }

    async fn run(&self, _: EngineRequest) -> Result<EngineReport, Refusal> {
        self.1.fetch_add(1, Ordering::SeqCst);
        Ok(EngineReport::new(Ok(self.0.clone()), None, None, 1_000))
    }
}

fn media(mime: &str, data: &[u8]) -> MediaValue {
    MediaValue::new(
        mime.into(),
        data.len() as u64,
        format!("{:x}", Sha256::digest(data)),
    )
    .with_data(STANDARD.encode(data))
}

struct Paid {
    jobs: Arc<Jobs>,
    usage: Arc<Usage>,
    /// How many requests reached the provider.
    sent: Arc<AtomicU64>,
}

/// Give the fixture a lane whose attempts really run and are accounted for.
async fn attach_paid_lane(f: &mut Fixture, output: JobOutput) -> Paid {
    let store = f.fake.store.clone();
    crate::service::migrate(&mut store.lock().unwrap()).unwrap();
    let usage = Arc::new(Usage::new(store.clone(), READER.into()));
    let objects = Arc::new(Objects::new(store.clone(), f.clock.clone()));
    let vault = Arc::new(RecordingVault::new());
    let sent = Arc::<AtomicU64>::default();
    let mut row = compiled_rows()
        .unwrap()
        .into_iter()
        .find(|row| row.engine.kind == f.fake.engine.kind)
        .unwrap();
    row.engine = f.fake.engine.clone();
    row.rate_keys.clear();
    let inventory = synthetic_inventory(&vault, std::slice::from_ref(&row)).await;
    let runner = Arc::new(AttemptRunner::new(
        RunnerServices {
            clock: f.clock.clone(),
            objects: objects.clone(),
            routing: Arc::new(StubRouting),
            usage: usage.clone(),
            vault: Arc::new(ScopedVault::new(vault)),
            inventory,
        },
        [(
            row.key(),
            Arc::new(ReplyAdapter(output, sent.clone())) as Arc<dyn Adapter>,
        )]
        .into(),
        vec![row],
        Arc::new(CatalogService::new(
            store.clone(),
            Arc::new(CatalogClient::new(f.fake.clone())),
            crate::catalog::fake::ScriptedTrust::verified(),
        )),
        Config::default(),
    ));
    let jobs = Arc::new(Jobs::with_shared_engines(
        store,
        f.clock.clone(),
        f.bindings.clone(),
        LaneOptions::default(),
        objects.clone(),
        Arc::new(StubRouting),
        Some(runner),
    ));
    let lane = media_tools::runner::RunLane::new(jobs.clone(), jobs.clone(), objects);
    f.handler = f.handler_with_lane(Config::default(), Some(lane));
    Paid { jobs, usage, sent }
}

async fn run_paid(f: &mut Fixture, args: Value, output: JobOutput) {
    let Paid { jobs, usage, sent } = attach_paid_lane(f, output).await;
    let (error, reply) = f.head("media", args).await;
    assert_eq!(error, None, "{reply}");
    assert_eq!(reply["status"], "accepted");
    let task_id = reply["task_id"].as_str().unwrap();
    f.tick(0).await;
    tokio::time::timeout(Duration::from_secs(2), jobs.settle())
        .await
        .unwrap()
        .unwrap();
    f.tick(100).await;
    let (_, reply) = f
        .head("media", json!({"action":"status","task_id":task_id}))
        .await;
    assert_eq!(reply["status"], "succeeded", "{reply}");
    assert_eq!(reply["artifact_ids"], json!(["art_0000000000000001"]));
    let usage = usage.read(READER, UsageReadRequest::new(10)).await.unwrap();
    let [entry] = usage.entries.as_slice() else {
        panic!("expected one usage record");
    };
    let record = entry.record.as_ref().unwrap();
    assert_eq!(record.status, UsageStatus::Done);
    assert_eq!(sent.load(Ordering::SeqCst), 1);
    assert_eq!(record.budget_request_id.as_deref(), Some(task_id));
    assert!(jobs
        .result(
            TOOL_PRINCIPAL,
            ResultRequest::new(record.job_id.clone().unwrap())
        )
        .await
        .is_ok());
}

fn remote(kind: Kind, mime: &str, rate: &str) -> Fixture {
    let allowed = Verdict::allow_with_hold("fixture-hold", HOLD_ENDS_MS);
    remote_answering(kind, mime, rate, vec![allowed.into()])
}

fn remote_answering(kind: Kind, mime: &str, rate: &str, answers: Vec<Reply>) -> Fixture {
    let mut engine = Engine::new(
        kind.clone(),
        PROVIDER.into(),
        MODEL.into(),
        false,
        vec![mime.into()],
        LatencyClass::Interactive,
    );
    match kind {
        Kind::Image => engine.sizes = Some(vec!["512x512".into()]),
        Kind::Video => {
            engine.aspect_ratios = Some(vec!["16:9".into()]);
            engine.max_duration_ms = Some(8_000);
            engine.audio = Some(false);
        }
        Kind::Synthesize => engine.voices = Some(vec!["fixture-voice".into()]),
        _ => {}
    }
    Fixture::for_engine(
        engine,
        true,
        Some((
            rate,
            Rate {
                units: 125,
                exponent: 9,
                per: 1,
            },
        )),
        answers,
    )
}

/// An order for speech whose provider account has several keys.
struct Order {
    f: Fixture,
    paid: Paid,
    task: String,
}

impl Order {
    async fn start(answers: Vec<Reply>) -> Self {
        let rate = "rate.input.per_character";
        let mut f = remote_answering(Kind::Synthesize, "audio/wav", rate, answers);
        f.fake.several_keys.store(true, Ordering::SeqCst);
        let audio = media("audio/wav", b"fixture sound").with_duration_ms(1_000);
        let output = JobOutput::Synthesize(SynthesizeOutput::new(audio));
        let paid = attach_paid_lane(&mut f, output).await;
        let args = json!({"action":"generate","kind":"speech","provider":PROVIDER,"model":MODEL,
            "text":"Read this","voice":"fixture-voice"});
        let (error, reply) = f.head("media", args).await;
        assert_eq!(error, None, "{reply}");
        let task = reply["task_id"].as_str().unwrap().to_owned();
        Self { f, paid, task }
    }

    /// Lets the task submit a job at `now`, runs it, and lets the task see its end.
    async fn step(&self, now: u64) -> Value {
        self.f.tick(now).await;
        tokio::time::timeout(Duration::from_secs(5), self.paid.jobs.settle())
            .await
            .unwrap()
            .unwrap();
        self.f.tick(now + 100).await;
        let args = json!({"action":"status","task_id":self.task});
        self.f.head("media", args).await.1
    }

    fn sent(&self) -> u64 {
        self.paid.sent.load(Ordering::SeqCst)
    }

    fn released(&self) -> Vec<String> {
        let events = self.f.events().into_iter();
        events
            .filter(|event| event.starts_with("release:"))
            .collect()
    }

    /// Checks that all questions are the first one, the last `repeats` of them with
    /// the key that routing chose.
    fn assert_asked(&self, count: usize, repeats: usize) {
        let asked = self.f.fake.requests.lock().unwrap();
        assert_eq!(asked.len(), count);
        assert_eq!(asked[0].credential_id, None);
        let with_key = asked[0].clone().with_credential_id("fixture-credential");
        let (first, repeated) = asked.split_at(count - repeats);
        assert!(first.iter().all(|request| *request == asked[0]));
        assert!(repeated.iter().all(|request| *request == with_key));
    }
}

#[tokio::test]
async fn an_approved_order_asks_about_the_chosen_key_without_a_second_card() {
    let approved = || Reply::from(Verdict::allow_with_hold("fixture-hold", HOLD_ENDS_MS));
    let card = filed(ask("fixture-card"), "el_fixture");
    let order = Order::start(vec![card, approved(), approved()]).await;
    order.f.tick(5_000).await;
    let status = order.step(5_001).await;
    assert_eq!(status["status"], "succeeded", "{status}");
    assert_eq!(order.sent(), 1);
    order.assert_asked(3, 1);
    assert_eq!(order.f.fake.opened.lock().unwrap().len(), 1);
    let progress = order.f.fake.progress.lock().unwrap();
    assert!(progress.iter().all(|sent| sent.get("card_id").is_none()));
    drop(progress);
    assert_eq!(order.released(), ["release:fixture-hold"]);
}

#[tokio::test]
async fn an_order_gives_back_a_hold_that_came_only_with_the_question_about_its_key() {
    let hold = Verdict::allow_with_hold("key-hold", HOLD_ENDS_MS);
    let order = Order::start(vec![Verdict::allow().into(), hold.into()]).await;
    let status = order.step(0).await;
    assert_eq!(status["status"], "succeeded", "{status}");
    order.assert_asked(2, 1);
    let row = record(&order.f.fake.store, &order.task).unwrap();
    assert_eq!(row["hold_id"], "key-hold");
    assert_eq!(row["hold_expires_at_ms"], HOLD_ENDS_MS);
    assert_eq!(order.released(), ["release:key-hold"]);
}

#[tokio::test]
async fn a_limit_on_the_chosen_key_ends_an_order_before_anything_is_sent() {
    let hold = Verdict::allow_with_hold("fixture-hold", HOLD_ENDS_MS);
    let no_room = Verdict::Refuse { limit: key_limit() };
    let order = Order::start(vec![hold.into(), no_room.into()]).await;
    let status = order.step(0).await;
    assert_eq!(status["status"], "failed", "{status}");
    assert_eq!(status["code"], "key_limit_reached");
    order.assert_asked(2, 1);
    assert_eq!(order.sent(), 0);
    let usage = order.paid.usage.read(READER, UsageReadRequest::new(10));
    assert!(usage.await.unwrap().entries.is_empty());
    assert_eq!(order.released(), ["release:fixture-hold"]);
    let run_over = || {
        let observed = order.f.fake.observed.lock().unwrap();
        observed.len() == 1 && observed[0]["kind"] == "run_finished"
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        while !run_over() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("routing hears that the run is over");
}

#[tokio::test(start_paused = true)]
async fn budget_owner_swap_order_paying_key_sends_nothing() {
    let hold = Verdict::allow_with_hold("old-hold", HOLD_ENDS_MS);
    let other_hold = Verdict::allow_with_hold("new-hold", HOLD_ENDS_MS);
    let order = Order::start(vec![hold.into(), other_hold.into()]).await;
    *order.f.fake.budget_owner.lock().unwrap() = "replacement-tracker";
    let status = order.step(0).await;
    assert_eq!(status["status"], "failed", "{status}");
    assert_eq!(status["code"], "spend_check_unavailable");
    order.assert_asked(1, 0);
    assert_eq!(order.sent(), 0);
    assert!(order.released().is_empty());
    let usage = order.paid.usage.read(READER, UsageReadRequest::new(10));
    assert!(usage.await.unwrap().entries.is_empty());
}

#[tokio::test(start_paused = true)]
async fn an_order_stops_after_the_second_position_loses_its_budget_owner() {
    let hold = || Reply::from(Verdict::allow_with_hold("order-hold", HOLD_ENDS_MS));
    let mut f = remote_answering(
        Kind::Image,
        "image/png",
        "rate.output_image.per_image",
        vec![hold(), hold(), hold()],
    );
    f.fake.several_keys.store(true, Ordering::SeqCst);
    let png = STANDARD.decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jU1sAAAAASUVORK5CYII=").unwrap();
    let output = JobOutput::Image(ImageOutput::new(vec![media("image/png", &png)]));
    let paid = attach_paid_lane(&mut f, output).await;
    let (error, reply) = f
        .head(
            "media",
            json!({"action":"generate","kind":"image","provider":PROVIDER,"model":MODEL,
        "prompt":"Three sketches","size":"512x512","count":3}),
        )
        .await;
    assert_eq!(error, None, "{reply}");
    let task = reply["task_id"].as_str().unwrap().to_owned();
    let settle = || async {
        tokio::time::timeout(Duration::from_secs(5), paid.jobs.settle())
            .await
            .unwrap()
            .unwrap();
    };
    f.tick(0).await;
    settle().await;
    assert_eq!(paid.sent.load(Ordering::SeqCst), 1);

    *f.fake.budget_owner.lock().unwrap() = "replacement-tracker";
    // This turn delivers the first image, then starts the second job's key check.
    f.tick(100).await;
    settle().await;
    assert_eq!(paid.sent.load(Ordering::SeqCst), 1);
    *f.fake.budget_owner.lock().unwrap() = colliculus_core::budget::LEGACY_OWNER;
    f.tick(200).await;
    settle().await;
    f.tick(300).await;

    let (_, status) = f
        .head("media", json!({"action":"status","task_id":task}))
        .await;
    assert_eq!(status["status"], "failed", "{status}");
    assert_eq!(status["code"], "spend_check_unavailable");
    assert_eq!(status["artifact_ids"], json!(["art_0000000000000001"]));
    let row = record(&f.fake.store, &task).unwrap();
    let positions = row["checked"]["positions"].as_array().unwrap();
    for position in &positions[1..] {
        assert_eq!(position["outcome"]["failed"], "spend_check_unavailable");
    }
    assert_eq!(paid.sent.load(Ordering::SeqCst), 1);
    assert_eq!(f.fake.requests.lock().unwrap().len(), 2);
}

#[tokio::test(start_paused = true)]
async fn a_card_from_the_paying_key_check_is_withdrawn_without_retrying_the_position() {
    let hold = Verdict::allow_with_hold("order-hold", HOLD_ENDS_MS);
    let later_card = filed(ask("later-card"), "el_later");
    let order = Order::start(vec![hold.into(), later_card]).await;
    let status = order.step(0).await;
    assert_eq!(status["status"], "failed", "{status}");
    assert_eq!(status["code"], "spend_check_unavailable");
    assert_eq!(order.sent(), 0);
    let withdraw = format!("withdraw:{}", order.task);
    assert_eq!(
        order
            .f
            .events()
            .iter()
            .filter(|event| **event == withdraw)
            .count(),
        1
    );
    order.step(30_000).await;
    order.assert_asked(2, 1);
    assert_eq!(
        order
            .f
            .events()
            .iter()
            .filter(|event| **event == withdraw)
            .count(),
        1
    );
}

#[tokio::test(start_paused = true)]
async fn an_order_sends_nothing_until_the_question_about_its_key_is_answered() {
    let approved = || Reply::from(Verdict::allow_with_hold("fixture-hold", HOLD_ENDS_MS));
    let order = Order::start(vec![approved(), Reply::Absent, approved()]).await;
    let status = order.step(0).await;
    assert_eq!(status["status"], "running", "{status}");
    assert_eq!(order.sent(), 0);
    order.assert_asked(2, 1);
    tokio::time::advance(Duration::from_secs(1)).await;
    let status = order.step(1_100).await;
    assert_eq!(status["status"], "succeeded", "{status}");
    assert_eq!(order.sent(), 1);
    order.assert_asked(3, 2);
}

#[tokio::test]
async fn a_price_that_rises_while_the_job_waits_ends_it_before_anything_is_sent() {
    for (units, outcome) in [(125, None), (126, Some("price_changed"))] {
        let mut f = remote(Kind::Synthesize, "audio/wav", "rate.input.per_character");
        let audio = media("audio/wav", b"fixture sound").with_duration_ms(1_000);
        let output = JobOutput::Synthesize(SynthesizeOutput::new(audio));
        let Paid { jobs, usage, sent } = attach_paid_lane(&mut f, output).await;
        // Like a lane that is busy with another job.
        jobs.set_model_available(MODEL, false).await.unwrap();
        let (error, reply) = f
            .head(
                "media",
                json!({"action":"generate","kind":"speech","provider":PROVIDER,"model":MODEL,
                    "text":"Read this","voice":"fixture-voice"}),
            )
            .await;
        assert_eq!(error, None, "{reply}");
        let task = reply["task_id"].as_str().unwrap();
        f.tick(0).await;
        let queued: i64 = f
            .fake
            .store
            .lock()
            .unwrap()
            .connection()
            .query_row(
                "SELECT count(*) FROM jobs WHERE status='queued'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(queued, 1);
        let rate = Rate {
            units,
            exponent: 9,
            per: 1,
        };
        let price = PriceEntry {
            decommissioned: false,
            wire_api: Some("http://127.0.0.1".into()),
            price_states: Default::default(),
            pricing: Pricing {
                usd: [("rate.input.per_character".into(), rate)].into(),
                ..Pricing::default()
            },
        };
        catalog::apply(
            &f.fake.store.lock().unwrap(),
            PROVIDER,
            MODEL,
            &CatalogAnswer {
                trust_id: None,
                resolved_at_ms: None,
                value: CatalogValue::Entry(price),
            },
        )
        .unwrap();
        jobs.set_model_available(MODEL, true).await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), jobs.settle())
            .await
            .unwrap()
            .unwrap();
        f.tick(100).await;
        let status = if outcome.is_some() {
            "failed"
        } else {
            "succeeded"
        };
        let status = sample_status(&f, task, status).await;
        assert_eq!(status["code"].as_str(), outcome);
        let requests = u64::from(outcome.is_none());
        assert_eq!(sent.load(Ordering::SeqCst), requests);
        let usage = usage.read(READER, UsageReadRequest::new(10)).await.unwrap();
        assert_eq!(usage.entries.len() as u64, requests);
        assert!(f.events().contains(&"release:fixture-hold".to_owned()));
    }
}

#[tokio::test]
async fn paid_image_task_stores_output_usage_and_succeeds() {
    let mut f = remote(Kind::Image, "image/png", "rate.output_image.per_image");
    let png = STANDARD.decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jU1sAAAAASUVORK5CYII=").unwrap();
    run_paid(
        &mut f,
        json!({"action":"generate","kind":"image","provider":PROVIDER,"model":MODEL,
            "prompt":PROMPT,"size":"512x512"}),
        JobOutput::Image(ImageOutput::new(vec![media("image/png", &png)])),
    )
    .await;
}

#[tokio::test]
async fn cancelling_two_images_after_one_provider_send_keeps_the_ordinary_release() {
    let mut f = remote(Kind::Image, "image/png", "rate.output_image.per_image");
    let png = STANDARD.decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jU1sAAAAASUVORK5CYII=").unwrap();
    let Paid { jobs, sent, .. } = attach_paid_lane(
        &mut f,
        JobOutput::Image(ImageOutput::new(vec![media("image/png", &png)])),
    )
    .await;
    let (error, task) = f
        .head(
            "media",
            json!({"action":"generate","kind":"image","provider":PROVIDER,
        "model":MODEL,"prompt":PROMPT,"size":"512x512","count":2}),
        )
        .await;
    assert_eq!(error, None, "{task}");
    assert_eq!(task["status"], "accepted");
    f.tick(0).await;
    tokio::time::timeout(Duration::from_secs(2), jobs.settle())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(sent.load(Ordering::SeqCst), 1);
    let (error, cancelled) = f
        .head(
            "media",
            json!({"action":"cancel","task_id":task["task_id"]}),
        )
        .await;
    assert_eq!(error, None, "{cancelled}");
    assert_eq!(cancelled["status"], "cancelled");
    assert_eq!(sent.load(Ordering::SeqCst), 1);
    assert_eq!(
        *f.fake.release_uses.lock().unwrap(),
        [colliculus_core::budget::ReleaseUse::MayHaveBeenSent]
    );
}

#[tokio::test]
async fn paid_task_reports_that_it_was_served_before_its_finish_if_its_own_route_offers_that() {
    for offered in [true, false] {
        let mut f = remote(Kind::Synthesize, "audio/wav", "rate.input.per_character");
        f.fake.takes_served.store(offered, Ordering::SeqCst);
        let audio = media("audio/wav", b"fixture sound").with_duration_ms(1_000);
        run_paid(
            &mut f,
            json!({"action":"generate","kind":"speech","provider":PROVIDER,"model":MODEL,
                "text":"Read this","voice":"fixture-voice"}),
            JobOutput::Synthesize(SynthesizeOutput::new(audio)),
        )
        .await;
        // The module-wide routing of this fixture refuses every call, so these
        // came over the task's own route.
        let kinds = || -> Vec<String> {
            let observed = f.fake.observed.lock().unwrap();
            observed
                .iter()
                .map(|report| report["kind"].as_str().unwrap().to_owned())
                .collect()
        };
        tokio::time::timeout(Duration::from_secs(5), async {
            while kinds().last().is_none_or(|kind| kind != "run_finished") {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        let expected: &[&str] = if offered {
            &["admission_started", "attempt", "run_finished"]
        } else {
            &["admission_started", "run_finished"]
        };
        assert_eq!(kinds(), expected);
    }
}

#[tokio::test]
async fn paid_task_runs_without_a_tracker_and_checks_again_when_it_appears() {
    let mut f = remote(Kind::Image, "image/png", "rate.output_image.per_image");
    f.fake.tracker_absent.store(true, Ordering::SeqCst);
    let png = STANDARD.decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jU1sAAAAASUVORK5CYII=").unwrap();
    run_paid(
        &mut f,
        json!({"action":"generate","kind":"image","provider":PROVIDER,"model":MODEL,
            "prompt":PROMPT,"size":"512x512"}),
        JobOutput::Image(ImageOutput::new(vec![media("image/png", &png)])),
    )
    .await;
    assert!(f.fake.requests.lock().unwrap().is_empty());
    assert!(!f.events().iter().any(|event| event.starts_with("release:")));
    let opened = f.fake.opened.lock().unwrap().clone();
    assert_eq!(opened.len(), 1);
    assert!(opened[0].get("card_id").is_none());
    assert_eq!(f.fake.finished.lock().unwrap().len(), 1);

    f.fake.tracker_absent.store(false, Ordering::SeqCst);
    let (error, answer) = f.image().await;
    assert_eq!(error, None, "{answer}");
    assert_eq!(answer["status"], "accepted");
    assert_eq!(f.fake.requests.lock().unwrap().len(), 1);
    let row = record(&f.fake.store, answer["task_id"].as_str().unwrap()).unwrap();
    assert_eq!(row["hold_id"], "fixture-hold");
    assert_eq!(row["hold_expires_at_ms"], HOLD_ENDS_MS);
}

#[tokio::test]
async fn paid_video_task_stores_output_usage_and_succeeds() {
    let mut f = remote(Kind::Video, "video/mp4", "rate.output_video.per_second");
    // A vendor can return more bytes than fit inline on the media wire.
    let video = media(
        "video/mp4",
        &vec![7; cortexkit_role_media::CHUNK_MAX as usize + 1],
    )
    .with_width(1280)
    .with_height(720)
    .with_duration_ms(4_000);
    run_paid(
        &mut f,
        json!({"action":"generate","kind":"video","provider":PROVIDER,"model":MODEL,
            "prompt":PROMPT,"duration_s":4,"aspect_ratio":"16:9"}),
        JobOutput::Video(VideoOutput::new(video)),
    )
    .await;
}

#[tokio::test]
async fn paid_speech_task_stores_output_usage_and_succeeds() {
    let mut f = remote(Kind::Synthesize, "audio/wav", "rate.input.per_character");
    let audio = media("audio/wav", b"fixture sound").with_duration_ms(1_000);
    run_paid(
        &mut f,
        json!({"action":"generate","kind":"speech","provider":PROVIDER,"model":MODEL,
            "text":"Read this","voice":"fixture-voice"}),
        JobOutput::Synthesize(SynthesizeOutput::new(audio)),
    )
    .await;
}

#[tokio::test]
async fn paid_transcription_task_stores_output_usage_and_succeeds() {
    let mut f = remote(Kind::Transcribe, "audio/L16", "rate.input_audio.per_second");
    let id = "art_0000000000000030";
    f.fake.audio.read_capable.store(true, Ordering::SeqCst);
    f.fake
        .audio
        .set(id, "audio/L16;rate=16000;channels=1", vec![0; 32_000]);
    run_paid(
        &mut f,
        json!({"action":"generate","kind":"transcription","provider":PROVIDER,"model":MODEL,"artifact_id":id}),
        JobOutput::Transcribe(TranscribeOutput::new(
            "A spoken sentence".into(),
            vec![],
            false,
        )),
    )
    .await;
}
