use super::*;
use crate::{
    context::{SubcContextInputs, UsageReaderCatalog},
    service::tests::wire::{read_frame, write_frame, Daemon},
};
use cortexkit_role_budget::{
    decode_verdict_ask, VerdictAsk, BUDGET_MEDIA_CAPABILITY, CONTRACT,
    MEDIA_OUTPUT_FACTS_CAPABILITY, VERDICT,
};
use std::{collections::BTreeMap, fs, future::Future, path::Path};
use subc_client_rs::{CallOptions, ConsumerOptions, SubcConsumer};
use subc_protocol::FrameType;
use tokio::net::TcpStream;

#[derive(Clone, Copy)]
enum Catalog {
    Legacy,
    WithFacts,
    Unreadable,
}

struct Tracker {
    _daemon: Daemon,
    consumer: Arc<SubcConsumer>,
    socket: TcpStream,
}

impl Tracker {
    async fn new() -> Self {
        let daemon = Daemon::new().await;
        let (consumer, (socket, _)) = tokio::join!(
            SubcConsumer::connect(&daemon.path, ConsumerOptions::default()),
            daemon.accept(),
        );
        Self {
            _daemon: daemon,
            consumer: Arc::new(consumer.unwrap()),
            socket,
        }
    }

    fn attach(&self, fixture: &mut Fixture) {
        let options = CallOptions::default();
        let context = SubcContextInputs::new(
            self.consumer.clone(),
            options.clone(),
            Duration::from_secs(1),
        );
        fixture.budget = crate::budget::with_consumer(
            self.consumer.clone(),
            options,
            Arc::new(UsageReaderCatalog(Arc::new(context))),
        );
        fixture.handler = fixture.handler_for(Config::default());
    }

    async fn capture<T>(
        &mut self,
        catalog: Catalog,
        command: impl Future<Output = T>,
    ) -> (T, Option<Value>, usize) {
        tokio::pin!(command);
        let mut reads = 0;
        let mut captured = None;
        let result = loop {
            tokio::select! {
                result = &mut command => break result,
                frame = read_frame(&mut self.socket) => {
                    let body: Value = serde_json::from_slice(&frame.body).unwrap();
                    let reply = match body["op"].as_str() {
                        Some("catalog.list") => {
                            reads += 1;
                            let mut capabilities = vec![CONTRACT, BUDGET_MEDIA_CAPABILITY];
                            if matches!(catalog, Catalog::WithFacts) {
                                capabilities.push(MEDIA_OUTPUT_FACTS_CAPABILITY);
                            }
                            // Let the installation check succeed, then fail the actual send's check.
                            let modules = if matches!(catalog, Catalog::Unreadable) && reads == 2 {
                                json!("unreadable")
                            } else {
                                json!([
                                    {"module_id":"fixture-owner", "roles":[], "control_ops":[], "nonce_verified":true,
                                        "capabilities":{"provides":capabilities}},
                                    {"module_id":"unrelated-module", "roles":[], "control_ops":[], "nonce_verified":true,
                                        "capabilities":{"provides":[MEDIA_OUTPUT_FACTS_CAPABILITY]}}
                                ])
                            };
                            json!({"op":"catalog.list", "generation":1, "catalog_complete":true, "subc_ops":[], "modules":modules})
                        }
                        Some("route.open") => {
                            assert_eq!(body["target"]["module_id"], "fixture-owner");
                            json!({"op":"route.open","route_channel":30,"route_epoch":1})
                        }
                        None if body["method"] == VERDICT => {
                            if matches!(catalog, Catalog::Legacy) {
                                let media = serde_json::from_value::<LegacyMedia>(body["params"]["media"].clone())
                                    .expect("an older Tracker must be able to read the media request");
                                assert_eq!(serde_json::to_value(media).unwrap(), body["params"]["media"]);
                            }
                            assert!(captured.replace(body).is_none(), "one question per attempt");
                            json!({"result": VerdictReply::new(ask("budget-card"))
                                .with_approval(ApprovalCard::new("fixture-elicitation"))})
                        }
                        _ => panic!("unexpected request: {body}"),
                    };
                    write_frame(&mut self.socket, FrameType::Response, frame.header.channel, frame.header.corr, reply).await;
                }
            }
        };
        (result, captured, reads)
    }
}

// Older Trackers decode the media object strictly and have no output_facts field.
#[derive(serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct LegacyMedia {
    kind: String,
    #[serde(rename = "use")]
    media_use: String,
    provider: String,
    model: String,
    output: String,
}

#[derive(serde::Deserialize)]
struct LegacyTask {
    id: String,
    status: String,
    verdict_request: LegacyVerdictRequest,
}

#[derive(serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct LegacyVerdictRequest {
    request_id: String,
    kind: String,
    est_cost_nanos: u64,
    max_cost_nanos: u64,
    agent_id: String,
    project_id: String,
    media: LegacyMedia,
}

fn image() -> (Fixture, Value) {
    let mut args = image_args();
    args["format"] = json!("png");
    (Fixture::new(false, true, true, vec![]), args)
}

fn video() -> (Fixture, Value) {
    let mut engine = engine(Kind::Video, "video/mp4");
    engine.aspect_ratios = Some(vec!["16:9".into()]);
    engine.resolutions = Some(vec!["1280x720".into()]);
    engine.max_duration_ms = Some(8_000);
    (
        priced(engine, "rate.output_video.per_second"),
        json!({"action":"generate","kind":"video","provider":PROVIDER,"model":MODEL,
            "prompt":PROMPT,"duration_s":4,"aspect_ratio":"16:9","resolution":"1280x720"}),
    )
}

fn speech() -> (Fixture, Value) {
    let mut engine = engine(Kind::Synthesize, "audio/wav");
    engine.voices = Some(vec!["fixture-voice".into()]);
    (
        priced(engine, "rate.input.per_character"),
        json!({"action":"generate","kind":"speech","provider":PROVIDER,"model":MODEL,
            "text":"Olá!","voice":"fixture-voice"}),
    )
}

fn transcript() -> (Fixture, Value) {
    let fixture = transcription::fixture(vec![], None);
    fixture.fake.audio.set(
        transcription::OWN,
        "audio/wav",
        transcription::silent_wav(20_000),
    );
    (fixture, transcription::args(transcription::OWN))
}

fn engine(kind: Kind, mime: &str) -> Engine {
    Engine::new(
        kind,
        PROVIDER.into(),
        MODEL.into(),
        false,
        vec![mime.into()],
        LatencyClass::Interactive,
    )
}

fn priced(engine: Engine, key: &str) -> Fixture {
    Fixture::for_engine(
        engine,
        true,
        Some((
            key,
            Rate {
                units: 125,
                exponent: 9,
                per: 1,
            },
        )),
        vec![],
    )
}

async fn generate(
    tracker: &mut Tracker,
    fixture: &Fixture,
    args: Value,
    catalog: Catalog,
) -> Value {
    let ((error, reply), question, reads) =
        tracker.capture(catalog, fixture.head("media", args)).await;
    assert_eq!(error, None, "{reply}");
    assert_eq!(reply["status"], "waiting_approval");
    let question = question.expect("expected a verdict question from the handler");
    assert_eq!(question["params"]["request_id"], reply["task_id"]);
    assert_eq!(
        reads, 3,
        "installation, provider discovery, and the required capability check"
    );
    question
}

#[tokio::test]
async fn media_output_facts_samples_capture_the_handler_questions() {
    let directory =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../samples/media-output-facts-v1");
    let mut files = BTreeMap::from([("README.md", fs::read(directory.join("README.md")).unwrap())]);
    for (name, (mut fixture, args), catalog, output, facts) in [
        (
            "image.json",
            image(),
            Catalog::WithFacts,
            "2 images, 512x512, image/png",
            json!({"count":2,"width":512,"height":512,"format":"image/png"}),
        ),
        (
            "video.json",
            video(),
            Catalog::WithFacts,
            "1 video, 4 s",
            json!({"count":1,"duration_ms":4000,"width":1280,"height":720,"format":"video/mp4"}),
        ),
        (
            "speech.json",
            speech(),
            Catalog::WithFacts,
            "1 speech clip, 4 characters",
            json!({"count":1,"characters":4,"format":"audio/wav"}),
        ),
        (
            "transcription.json",
            transcript(),
            Catalog::WithFacts,
            "1 transcript, 2 s of audio",
            json!({"duration_ms":1250}),
        ),
        (
            "image-legacy.json",
            image(),
            Catalog::Legacy,
            "2 images, 512x512, image/png",
            Value::Null,
        ),
    ] {
        let mut tracker = Tracker::new().await;
        tracker.attach(&mut fixture);
        let mut question = generate(&mut tracker, &fixture, args, catalog).await;
        let media = &question["params"]["media"];
        assert_eq!(media["output"], output, "{name}");
        assert_eq!(
            media.get("output_facts"),
            (!facts.is_null()).then_some(&facts),
            "{name}"
        );
        // The handler mints a fresh request id on each run; everything else is wire data.
        question["params"]["request_id"] = json!("colliculus-00000000-0000-4000-8000-000000000001");
        files.insert(
            name,
            format!("{}\n", serde_json::to_string_pretty(&question).unwrap()).into_bytes(),
        );
        tracker.consumer.close().await;
    }
    let checksums: String = files
        .iter()
        .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes)))
        .collect();
    files.insert("SHA256SUMS", checksums.into_bytes());
    if std::env::var("COLLICULUS_REGENERATE_MEDIA_OUTPUT_FACTS_SAMPLES").as_deref() == Ok("1") {
        for (name, bytes) in &files {
            fs::write(directory.join(name), bytes).unwrap();
        }
    }
    let mut names: Vec<_> = fs::read_dir(&directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    assert_eq!(names, files.keys().copied().collect::<Vec<_>>());
    for (name, bytes) in files {
        assert_eq!(
            fs::read(directory.join(name)).unwrap(),
            bytes,
            "{name}: captured question"
        );
    }
}

#[tokio::test]
async fn stored_order_is_readable_with_a_legacy_verdict_request() {
    let (mut fixture, args) = image();
    let mut tracker = Tracker::new().await;
    tracker.attach(&mut fixture);
    let question = generate(&mut tracker, &fixture, args, Catalog::WithFacts).await;
    let id = question["params"]["request_id"].as_str().unwrap();
    let row = raw_record(&fixture.fake.store, id).unwrap();

    let old: LegacyTask = serde_json::from_str(&row)
        .expect("an older Voice and Media must still read the stored waiting order");
    assert_eq!(old.id, id);
    assert_eq!(old.status, "waiting_approval");
    let mut original = question["params"].clone();
    assert!(original["media"]
        .as_object_mut()
        .unwrap()
        .remove("output_facts")
        .is_some());
    assert_eq!(serde_json::to_value(old.verdict_request).unwrap(), original);
    tracker.consumer.close().await;
}

#[tokio::test]
async fn stored_order_without_facts_still_sends_the_original_question() {
    let (mut fixture, args) = image();
    let mut tracker = Tracker::new().await;
    tracker.attach(&mut fixture);
    let original = generate(&mut tracker, &fixture, args, Catalog::Legacy).await;
    let id = original["params"]["request_id"].as_str().unwrap();
    assert!(record(&fixture.fake.store, id)
        .unwrap()
        .get("output_facts")
        .is_some());

    fixture
        .fake
        .store
        .lock()
        .unwrap()
        .connection()
        .execute(
            "UPDATE media_tasks SET record = json_remove(record, '$.output_facts') WHERE id = ?1",
            [id],
        )
        .unwrap();
    let ((), question, _) = tracker
        .capture(Catalog::WithFacts, fixture.tick(5_000))
        .await;
    assert_eq!(question.unwrap(), original);
    sample_status(&fixture, id, "waiting_approval").await;
    assert!(record(&fixture.fake.store, id)
        .unwrap()
        .get("output_facts")
        .is_none());
    tracker.consumer.close().await;
}

#[tokio::test]
async fn stored_request_keeps_facts_through_tracker_update_and_rollback() {
    let (mut fixture, args) = image();
    let mut tracker = Tracker::new().await;
    tracker.attach(&mut fixture);
    let original = generate(&mut tracker, &fixture, args, Catalog::Legacy).await;
    let id = original["params"]["request_id"].as_str().unwrap();
    let stored = record(&fixture.fake.store, id).unwrap();
    let facts = json!({"count":2,"width":512,"height":512,"format":"image/png"});
    assert_eq!(stored["output_facts"], facts);
    assert_eq!(stored["verdict_request"], original["params"]);

    let ((), updated, reads) = tracker
        .capture(Catalog::WithFacts, fixture.tick(5_000))
        .await;
    let updated = updated.unwrap();
    assert_eq!(reads, 2, "no extra catalog read on a repeat");
    let mut with_facts = stored["verdict_request"].clone();
    with_facts["media"]["output_facts"] = facts;
    assert_eq!(updated["params"], with_facts);
    assert!(serde_json::from_value::<LegacyMedia>(updated["params"]["media"].clone()).is_err());

    let ((), rolled_back, reads) = tracker.capture(Catalog::Legacy, fixture.tick(35_000)).await;
    assert_eq!(reads, 2, "no extra catalog read after rollback");
    assert_eq!(
        rolled_back.unwrap(),
        original,
        "only the optional facts differ from the updated request"
    );
    let after = record(&fixture.fake.store, id).unwrap();
    assert_eq!(after["verdict_request"], stored["verdict_request"]);
    assert_eq!(after["output_facts"], stored["output_facts"]);
    tracker.consumer.close().await;
}

#[tokio::test]
async fn unreadable_catalog_sends_no_media_question() {
    let (mut fixture, args) = image();
    let mut tracker = Tracker::new().await;
    tracker.attach(&mut fixture);
    let original = generate(&mut tracker, &fixture, args, Catalog::WithFacts).await;
    let id = original["params"]["request_id"].as_str().unwrap();

    let ((), question, reads) = tracker
        .capture(Catalog::Unreadable, fixture.tick(5_000))
        .await;
    assert_eq!(reads, 2);
    assert!(
        question.is_none(),
        "the catalog could not confirm mandatory media support"
    );
    sample_status(&fixture, id, "waiting_approval").await;
    tracker.consumer.close().await;
}

#[test]
fn budget_contract_output_facts_vector_decodes() {
    // The pinned contract's test-vectors/budget-v1/verdict-media-request-output-facts.json.
    let bytes = include_bytes!(
        "../../../../tests/fixtures/budget-v1/verdict-media-request-output-facts.json"
    );
    let VerdictAsk::Priced(request) =
        decode_verdict_ask(&serde_json::from_slice(bytes).unwrap()).unwrap()
    else {
        panic!("expected a priced verdict request");
    };
    let media = request.media.unwrap();
    assert_eq!(media.output, "one 8-second video");
    assert_eq!(
        serde_json::to_value(media.output_facts).unwrap(),
        json!({
            "count":1,"duration_ms":8000,"width":1920,"height":1080,"format":"video/mp4",
        })
    );
}
