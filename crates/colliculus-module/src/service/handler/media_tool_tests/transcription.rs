use super::*;

use std::collections::BTreeMap;

use cortexkit_role_media::{
    bias::{BiasLimit, BiasTerm, BiasUnit, MediaPrivacy, PrivacyRule},
    jobs::TranscribeOutput,
};

pub(super) const OWN: &str = "art_0000000000000030";
pub(super) const FOREIGN: &str = "art_0000000000000031";
const PROJECT: &str = "art_0000000000000032";
const PCM: &str = "audio/L16;rate=16000;channels=1";
const PEER_RANGE_MAX: u64 = 1_048_576;
const STAT_CAPTURE: &str =
    include_str!("../../../../tests/fixtures/peers/artifact-reads/stat.json");
const FOREIGN_CAPTURE: &str =
    include_str!("../../../../tests/fixtures/peers/artifact-reads/refused-foreign-project.json");

#[derive(Default)]
pub(super) struct AudioPeer {
    pub read_capable: AtomicBool,
    pub selections: Mutex<Vec<Value>>,
    pub outputs: Mutex<Vec<Value>>,
    files: Mutex<BTreeMap<&'static str, File>>,
    reads: Mutex<Vec<Value>>,
    stall_range: AtomicBool,
    refuse_range: AtomicBool,
    stat_digest: Mutex<Option<String>>,
}

struct File {
    mime: &'static str,
    bytes: Vec<u8>,
    size: u64,
}

impl AudioPeer {
    pub(super) fn set(&self, id: &'static str, mime: &'static str, bytes: Vec<u8>) {
        let size = bytes.len() as u64;
        self.files
            .lock()
            .unwrap()
            .insert(id, File { mime, bytes, size });
    }

    pub(super) async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, PeerError> {
        self.reads
            .lock()
            .unwrap()
            .push(json!({"method":method,"params":params}));
        let id = params["artifactId"].as_str().unwrap();
        if id == FOREIGN {
            let capture: Value = serde_json::from_str(FOREIGN_CAPTURE).unwrap();
            assert_eq!(capture["request"], json!({"method":method,"params":params}));
            return Err(PeerError::Refused(capture["reply"].clone()));
        }
        if method == "artifact.read_range" && self.stall_range.load(Ordering::SeqCst) {
            return std::future::pending().await;
        }
        let files = self.files.lock().unwrap();
        let file = files
            .get(id)
            .ok_or_else(|| PeerError::Refused(json!({"code":"artifact_not_found"})))?;
        if method == "artifact.stat" {
            assert_eq!(params, json!({"artifactId":id}));
            let capture: Value = serde_json::from_str(STAT_CAPTURE).unwrap();
            let mut reply = capture["reply"].clone();
            reply["result"]["artifactId"] = json!(id);
            reply["result"]["size"] = json!(file.size);
            reply["result"]["mime"] = json!(file.mime);
            if id == PROJECT {
                reply["result"]["sealed"] = json!(false);
                reply["result"].as_object_mut().unwrap().remove("sha256");
            } else {
                let digest = self.stat_digest.lock().unwrap();
                reply["result"]["sha256"] =
                    json!(digest.clone().unwrap_or_else(|| sha(&file.bytes)));
            }
            return Ok(serde_json::to_vec(&reply).unwrap());
        }
        let offset = params["offset"].as_u64().unwrap() as usize;
        let length = params["length"].as_u64().unwrap() as usize;
        assert_eq!(
            params,
            json!({"artifactId":id,"offset":offset,"length":length})
        );
        assert!(length > 0);
        if length as u64 > PEER_RANGE_MAX || self.refuse_range.load(Ordering::SeqCst) {
            return Err(PeerError::Refused(json!({
                "code":"range_too_large","detail":{"maxLength":PEER_RANGE_MAX}
            })));
        }
        Ok(file.bytes[offset..offset + length].to_vec())
    }
}

/// What the name list of the ordering Fonso answers.
#[derive(Default)]
pub(super) enum Hints {
    #[default]
    Refused,
    Silent,
    Terms(Vec<BiasTerm>),
}

#[async_trait]
impl ContextService for Fake {
    async fn spelling_hints(&self, agent_id: &str) -> Result<Vec<BiasTerm>, Refusal> {
        assert_eq!(agent_id, "fixture-alfonso");
        self.event("spelling_hints");
        let terms = match &*self.hints.lock().unwrap() {
            Hints::Refused => Err(internal_error("no directory")),
            Hints::Silent => Ok(None),
            Hints::Terms(terms) => Ok(Some(terms.clone())),
        }?;
        match terms {
            Some(terms) => Ok(terms),
            None => std::future::pending().await,
        }
    }
}

fn sha(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

pub(super) fn fixture(replies: Vec<Reply>, byte_limit: Option<u64>) -> Fixture {
    let mut engine = Engine::new(
        Kind::Transcribe,
        PROVIDER.into(),
        MODEL.into(),
        false,
        vec!["audio/wav".into(), "audio/L16".into()],
        LatencyClass::Interactive,
    )
    .with_languages(vec!["en".into()]);
    engine.max_input_bytes = byte_limit;
    let f = Fixture::for_engine(
        engine,
        true,
        Some((
            "rate.input_audio.per_second",
            Rate {
                units: 1_000,
                exponent: 9,
                per: 1,
            },
        )),
        replies,
    );
    f.fake.audio.read_capable.store(true, Ordering::SeqCst);
    f
}

pub(super) fn args(id: &str) -> Value {
    json!({"action":"generate","kind":"transcription","provider":PROVIDER,"model":MODEL,"artifact_id":id})
}

/// Silence that takes `sample_bytes`.
pub(super) fn silent_wav(sample_bytes: u32) -> Vec<u8> {
    let mut wav = b"RIFF".to_vec();
    wav.extend((36 + sample_bytes).to_le_bytes());
    wav.extend(b"WAVEfmt ");
    wav.extend(16_u32.to_le_bytes());
    wav.extend(1_u16.to_le_bytes());
    wav.extend(1_u16.to_le_bytes());
    wav.extend(8_000_u32.to_le_bytes());
    wav.extend(16_000_u32.to_le_bytes());
    wav.extend(2_u16.to_le_bytes());
    wav.extend(16_u16.to_le_bytes());
    wav.extend(b"data");
    wav.extend(sample_bytes.to_le_bytes());
    wav.resize(wav.len() + sample_bytes as usize, 0);
    wav
}

#[tokio::test]
async fn transcription_of_own_and_project_audio_is_scoped_priced_and_submitted() {
    let pcm_bytes = cortexkit_role_media::CHUNK_MAX as usize + 32_000;
    for (id, mime, bytes, duration_ms, length) in [
        (OWN, "audio/wav", silent_wav(16_000), 1_000, "1 s"),
        (
            PROJECT,
            PCM,
            vec![0; pcm_bytes],
            pcm_bytes as u64 / 32,
            "1 min 7 s",
        ),
    ] {
        let mut f = fixture(
            vec![Verdict::allow_with_hold("fixture-hold", HOLD_ENDS_MS).into()],
            None,
        );
        let jobs = f.attach_lane();
        let size = bytes.len() as u64;
        let digest = sha(&bytes);
        f.fake.audio.set(id, mime, bytes);
        let mut arguments = args(id);
        arguments["language"] = json!("en");
        let (error, accepted) = f.head("media", arguments).await;
        assert_eq!(error, None, "{accepted}");
        assert_eq!(accepted["status"], "accepted");
        let task = accepted["task_id"].as_str().unwrap();
        assert_eq!(
            record(&f.fake.store, task).unwrap()["input"],
            json!({
                "artifact_id":id,"size":size,"sha256":digest,"mime":mime,"duration_ms":duration_ms,
                "language":"en"
            })
        );
        let before = f.fake.audio.reads.lock().unwrap().clone();
        assert_reads(id, size, &before);
        assert_eq!(before[1]["params"]["length"], size.min(PEER_RANGE_MAX));
        assert_eq!(
            f.events(),
            [
                vec![
                    "catalog",
                    "bind:prefrontal",
                    "wake.describe",
                    "bind:striatum",
                    "role.describe",
                    "route.media_choices",
                    "bind:prefrontal",
                    "artifact.stat"
                ],
                vec!["artifact.read_range"; before.len() - 1],
                vec![
                    "media.verdict",
                    "bind:prefrontal",
                    "awaited_work.sync",
                    "awaited_work.open"
                ],
            ]
            .concat()
        );
        {
            let requests = f.fake.requests.lock().unwrap();
            let [verdict] = requests.as_slice() else {
                panic!("expected one verdict")
            };
            assert_eq!(verdict.est_cost_nanos, duration_ms);
            assert_eq!(verdict.max_cost_nanos, Some(duration_ms));
            assert_eq!(
                verdict.media.as_ref().unwrap().output,
                format!("1 transcript, {length} of audio")
            );
        }

        f.tick(0).await;
        assert_eq!(&f.fake.audio.reads.lock().unwrap()[before.len()..], before);
        {
            let selections = f.fake.audio.selections.lock().unwrap();
            let [select] = selections.as_slice() else {
                panic!("expected one pinned selection")
            };
            assert_eq!(select["consumer"], "colliculus.agent.transcription");
            assert_eq!(select["pin"], format!("{PROVIDER}/{MODEL}"));
            assert_eq!(
                select["requirements"],
                json!({"format":mime,"language":"en"})
            );
        }
        let (job, request) = child(&f, task).expect("approved transcript did not queue");
        assert_eq!(request["input"]["audio"]["mime"], mime);
        assert_eq!(request["input"]["audio"]["sha256"], digest);
        assert_eq!(request["input"]["audio"]["bytes"], size);
        assert_eq!(request["input"]["audio"]["duration_ms"], duration_ms);
        assert_eq!(request["input"]["language"], "en");
        assert!(request["input"].get("bias").is_none());
        assert_eq!(
            request["input"]["audio"].get("object_id").is_some(),
            id == PROJECT
        );
        // Nothing may be sent yet, and then the job is made again from this.
        assert!(record(&f.fake.store, task).unwrap()["input"].is_object());

        let text = "Sample transcript";
        jobs.finish(
            &job,
            Ok(JobOutput::Transcribe(TranscribeOutput::new(
                text.into(),
                vec![],
                false,
            ))),
        )
        .await
        .unwrap();
        f.tick(100).await;
        let status = sample_status(&f, task, "succeeded").await;
        assert!(record(&f.fake.store, task).unwrap()["input"].is_null());
        assert_eq!(status["artifact_ids"], json!(["art_0000000000000001"]));
        assert_eq!(
            sample_finish(&f, task, "done")["summary"],
            "Made 1 transcript: art_0000000000000001"
        );
        assert_eq!(
            *f.fake.audio.outputs.lock().unwrap(),
            vec![json!({
                "kind":"file","mime":"text/plain","title":"Transcript","bytes_b64":STANDARD.encode(text)
            })]
        );
        assert_eq!(f.fake.requests.lock().unwrap().len(), 1);
        assert!(f.events().contains(&"release:fixture-hold".to_owned()));
    }
}

#[tokio::test]
async fn a_transcript_on_this_computer_is_listed_free_and_starts_without_a_spending_decision() {
    let engine = Engine::new(
        Kind::Transcribe,
        PROVIDER.into(),
        MODEL.into(),
        true,
        vec!["audio/wav".into()],
        LatencyClass::Batch,
    );
    // The spending check is on, but the fake has no answer ready: asking it would
    // fail the order.
    let mut f = Fixture::for_engine(engine, true, None, vec![]);
    f.fake.audio.read_capable.store(true, Ordering::SeqCst);
    let jobs = f.attach_lane();
    f.fake.audio.set(OWN, "audio/wav", silent_wav(16_000));
    let (error, listed) = f
        .head("media", json!({"action":"models","kind":"transcription"}))
        .await;
    assert_eq!(error, None, "{listed}");
    let [model] = listed["models"].as_array().unwrap().as_slice() else {
        panic!("expected one model: {listed}")
    };
    assert_eq!(model["local"], true);
    assert_eq!(model["formats"], json!(["audio/wav"]));
    assert_eq!(model["prices"], json!({}));

    let (error, accepted) = f.head("media", args(OWN)).await;
    assert_eq!(error, None, "{accepted}");
    assert_eq!(accepted["status"], "accepted");
    assert!(accepted.get("card_id").is_none());
    let task = accepted["task_id"].as_str().unwrap();
    f.tick(0).await;
    let (job, spending): (String, Option<String>) = f
        .fake
        .store
        .lock()
        .unwrap()
        .connection()
        .query_row("SELECT id, budget_request_id FROM jobs", [], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .expect("the transcript did not queue");
    assert_eq!(spending, None);
    let output = TranscribeOutput::new("Sample transcript".into(), vec![], false);
    jobs.finish(&job, Ok(JobOutput::Transcribe(output)))
        .await
        .unwrap();
    f.tick(100).await;
    let status = sample_status(&f, task, "succeeded").await;
    assert_eq!(status["artifact_ids"], json!(["art_0000000000000001"]));
    assert!(status.get("est_cost_nanos").is_none());
    assert!(f.fake.requests.lock().unwrap().is_empty());
    assert!(!f.events().iter().any(|event| event == "route.account_for"));
}

fn assert_reads(id: &str, size: u64, reads: &[Value]) {
    assert_eq!(
        reads[0],
        json!({"method":"artifact.stat","params":{"artifactId":id}})
    );
    let mut offset = 0;
    for range in &reads[1..] {
        let length = range["params"]["length"].as_u64().unwrap();
        assert!((1..=PEER_RANGE_MAX).contains(&length));
        assert_eq!(
            *range,
            json!({"method":"artifact.read_range","params":{"artifactId":id,"offset":offset,"length":length}})
        );
        offset += length;
    }
    assert_eq!(offset, size);
}

fn child(f: &Fixture, task: &str) -> Option<(String, Value)> {
    let store = f.fake.store.lock().unwrap();
    let mut statement = store
        .connection()
        .prepare(
            "SELECT id, request FROM jobs WHERE budget_request_id = ?1 AND budget_hold_id IS NULL",
        )
        .unwrap();
    let mut rows = statement.query([task]).unwrap();
    rows.next().unwrap().map(|row| {
        (
            row.get(0).unwrap(),
            serde_json::from_str(&row.get::<_, String>(1).unwrap()).unwrap(),
        )
    })
}

#[tokio::test]
async fn transcription_refuses_unavailable_input_before_spend() {
    let f = fixture(vec![], None);
    let unavailable = "input_unavailable";
    for (id, bytes, declared_size, expected_reads, code) in [
        (FOREIGN, vec![], 0, 1, unavailable),
        ("art_0000000000000033", vec![], 0, 1, unavailable),
        (OWN, vec![], 25 * 1024 * 1024 + 1, 1, "input_too_large"),
        (OWN, b"not audio".to_vec(), 9, 2, unavailable),
        (OWN, silent_wav(0), 44, 2, unavailable),
    ] {
        if id == OWN {
            f.fake.audio.files.lock().unwrap().insert(
                id,
                File {
                    mime: "audio/wav",
                    bytes,
                    size: declared_size,
                },
            );
        }
        f.fake.audio.reads.lock().unwrap().clear();
        let (error, detail) = f.head("media", args(id)).await;
        assert_eq!(error.as_deref(), Some(code));
        if code == "input_too_large" {
            assert_eq!(detail["max_input_bytes"], 25 * 1024 * 1024);
        }
        assert_eq!(f.fake.audio.reads.lock().unwrap().len(), expected_reads);
        assert_eq!(f.rows(), 0);
    }
    for limit in [None, Some(43)] {
        let f = fixture(vec![], limit);
        f.fake.audio.set(OWN, "audio/wav", silent_wav(16_000));
        let (error, detail) = if limit.is_some() {
            f.head("media", args(OWN)).await
        } else {
            let mut invalid = args(OWN);
            invalid["language"] = json!("unsupported");
            f.head("media", invalid).await
        };
        if limit.is_some() {
            assert_eq!(error.as_deref(), Some("input_too_large"));
            assert_eq!(detail["max_input_bytes"], 43);
            assert_eq!(f.fake.audio.reads.lock().unwrap().len(), 1);
        } else {
            assert_eq!(error.as_deref(), Some("invalid_params"));
            assert_eq!(detail["field"], "language");
            assert!(f.fake.audio.reads.lock().unwrap().is_empty());
        }
        assert_eq!(f.rows(), 0);
    }
}

#[tokio::test(start_paused = true)]
async fn transcription_refuses_a_read_past_preflight_before_spend() {
    let f = fixture(vec![], None);
    f.fake.audio.set(OWN, "audio/wav", silent_wav(16_000));
    f.fake.audio.stall_range.store(true, Ordering::SeqCst);
    let start = tokio::time::Instant::now();
    let (error, _) = f.head("media", args(OWN)).await;
    assert_eq!(error.as_deref(), Some("artifact_unavailable"));
    assert_eq!(start.elapsed(), Duration::from_secs(10));
    assert_eq!(
        f.events(),
        [
            "catalog",
            "bind:prefrontal",
            "wake.describe",
            "bind:striatum",
            "role.describe",
            "route.media_choices",
            "bind:prefrontal",
            "artifact.stat",
            "artifact.read_range",
        ]
    );
    assert_eq!(f.rows(), 0);
}

#[tokio::test]
async fn transcription_requires_the_runtime_read_capability() {
    let f = fixture(vec![], None);
    f.fake.audio.read_capable.store(false, Ordering::SeqCst);
    let (error, _) = f.head("media", args(OWN)).await;
    assert_eq!(error.as_deref(), Some("artifact_unavailable"));
    assert_eq!(f.events(), ["catalog"]);
    assert_eq!(f.rows(), 0);
}

/// An engine that takes two names and has a price only with or only without them.
fn name_engine(keyterms: &str) -> (Fixture, Value) {
    let (provider, model) = ("assemblyai", "assemblyai-stt-3-7");
    let engine = Engine::new(
        Kind::Transcribe,
        provider.into(),
        model.into(),
        false,
        vec!["audio/wav".into()],
        LatencyClass::Interactive,
    )
    .with_bias_limit(BiasLimit::new(BiasUnit::Phrase, 2));
    let rate = format!("rate.input_audio.per_second.keyterms.{keyterms}");
    let f = Fixture::for_engine(
        engine,
        true,
        Some((
            rate.as_str(),
            Rate {
                units: 1_000,
                exponent: 9,
                per: 1,
            },
        )),
        vec![Verdict::allow_with_hold("fixture-hold", HOLD_ENDS_MS).into()],
    );
    f.fake.audio.read_capable.store(true, Ordering::SeqCst);
    f.fake.audio.set(OWN, "audio/wav", silent_wav(16_000));
    let args = json!({"action":"generate","kind":"transcription","provider":provider,
        "model":model,"artifact_id":OWN});
    (f, args)
}

fn names() -> Hints {
    let term = |text: &str, weight| BiasTerm::new(text.into(), weight);
    Hints::Terms(vec![
        term("Aster", 1.0),
        term("Garden", 0.8),
        term("Beryl", 0.4),
    ])
}

#[tokio::test]
async fn a_transcript_is_priced_and_sent_with_the_names_its_engine_takes() {
    let (mut f, args) = name_engine("on");
    *f.fake.hints.lock().unwrap() = names();
    let _jobs = f.attach_lane();
    let (error, accepted) = f.head("media", args).await;
    assert_eq!(error, None, "{accepted}");
    let task = accepted["task_id"].as_str().unwrap();
    let sent = json!({"terms":[{"text":"Aster","weight":1.0},{"text":"Garden","weight":0.8}]});
    assert_eq!(record(&f.fake.store, task).unwrap()["input"]["bias"], sent);
    assert_eq!(f.fake.requests.lock().unwrap()[0].est_cost_nanos, 1_000);
    // The names are those that the approved price was for, whatever they are now.
    *f.fake.hints.lock().unwrap() = Hints::Refused;
    f.tick(0).await;
    let (_, request) = child(&f, task).expect("approved transcript did not queue");
    assert_eq!(request["input"]["bias"], sent);
}

#[tokio::test(start_paused = true)]
async fn a_transcript_goes_ahead_without_names_that_are_late_missing_or_private() {
    for (hints, private) in [
        (Hints::Refused, false),
        (Hints::Silent, false),
        (Hints::Terms(vec![]), false),
        (names(), true),
    ] {
        let (mut f, args) = name_engine("off");
        *f.fake.hints.lock().unwrap() = hints;
        let mut config = Config::default();
        config.privacy.insert(
            Kind::Transcribe,
            PrivacyRule::new(MediaPrivacy::RemoteAllowed, !private),
        );
        let _jobs = f.attach_lane_with_config(config);
        let (error, accepted) = f.head("media", args).await;
        assert_eq!(error, None, "{accepted}");
        let task = accepted["task_id"].as_str().unwrap();
        assert!(record(&f.fake.store, task).unwrap()["input"]
            .get("bias")
            .is_none());
        let asked = f.events().contains(&"spelling_hints".to_owned());
        assert_eq!(asked, !private);
    }
}

#[tokio::test]
async fn a_file_of_the_wrong_kind_is_refused_with_the_kinds_that_work() {
    // It is over the size limit as well, but a smaller video wouldn't help.
    let f = fixture(vec![], Some(43));
    f.fake.audio.set(OWN, "video/mp4", vec![0; 64]);
    let (error, detail) = f.head("media", args(OWN)).await;
    assert_eq!(error.as_deref(), Some("invalid_params"));
    assert_eq!(
        detail,
        json!({"retryable":false,"field":"artifact_id","formats":["audio/wav","audio/L16"]})
    );
    // Only its description was read.
    assert_eq!(f.fake.audio.reads.lock().unwrap().len(), 1);
    assert_eq!(f.rows(), 0);
}

/// How many recordings the module holds, whether a job refers to them or not.
fn stored(f: &Fixture) -> i64 {
    f.fake
        .store
        .lock()
        .unwrap()
        .connection()
        .query_row("SELECT count(*) FROM object_values", [], |row| row.get(0))
        .unwrap()
}

#[tokio::test]
async fn a_recording_that_cannot_be_stored_for_a_moment_is_tried_again() {
    let mut f = fixture(
        vec![Verdict::allow_with_hold("fixture-hold", HOLD_ENDS_MS).into()],
        None,
    );
    let _jobs = f.attach_lane();
    let audio = vec![0; 2 * cortexkit_role_media::CHUNK_MAX as usize];
    f.fake.audio.set(OWN, PCM, audio);
    let (error, accepted) = f.head("media", args(OWN)).await;
    assert_eq!(error, None, "{accepted}");
    let task = accepted["task_id"].as_str().unwrap();
    let sql = |text: &str| {
        let store = f.fake.store.lock().unwrap();
        store.connection().execute_batch(text).unwrap();
    };
    sql("CREATE TEMP TRIGGER full_disk BEFORE INSERT ON object_ids
             BEGIN SELECT RAISE(ABORT, 'fixture'); END;");
    f.tick(0).await;
    sample_status(&f, task, "running").await;
    assert!(child(&f, task).is_none());

    sql("DROP TRIGGER full_disk;");
    f.tick(5_000).await;
    assert!(child(&f, task).is_some(), "the approved task was given up");
}

#[tokio::test]
async fn a_refused_transcription_reads_nothing_while_the_lane_is_full_and_keeps_one_copy() {
    for ends_well in [true, false] {
        let mut f = fixture(
            vec![Verdict::allow_with_hold("fixture-hold", HOLD_ENDS_MS).into()],
            None,
        );
        let full = LaneOptions {
            queue_depth: 0,
            ..LaneOptions::default()
        };
        f.attach_lane_with_options(Config::default(), full);
        let audio = vec![0; 2 * cortexkit_role_media::CHUNK_MAX as usize];
        f.fake.audio.set(OWN, PCM, audio);
        let (error, accepted) = f.head("media", args(OWN)).await;
        assert_eq!(error, None, "{accepted}");
        let task = accepted["task_id"].as_str().unwrap();
        let reads = || f.fake.audio.reads.lock().unwrap().len();
        let approved = reads();
        for turn in 0..10 {
            f.tick(turn * 5_000).await;
        }
        assert_eq!(reads(), approved);
        assert!(f.fake.audio.selections.lock().unwrap().is_empty());
        assert_eq!(stored(&f), 0);

        // The lane has room now, but routing admits nothing for a while.
        let jobs = f.attach_lane();
        let tools = f.handler.0.media_tools.get().unwrap().clone();
        tools.recover().await.unwrap();
        *f.fake.admission_refusal.lock().unwrap() =
            Some(json!({"code":"account_selection_unavailable"}));
        for turn in 10..20 {
            f.tick(turn * 5_000).await;
        }
        let reads = f.fake.audio.reads.lock().unwrap().len();
        assert_eq!(reads, 11 * approved, "every try reads the recording again");
        assert_eq!(stored(&f), 1);
        assert_eq!(
            f.fake.audio.selections.lock().unwrap().len(),
            10,
            "a decision that routing refused isn't offered again"
        );

        if ends_well {
            *f.fake.admission_refusal.lock().unwrap() = None;
            f.tick(100_000).await;
            let (job, _) = child(&f, task).expect("the job was not submitted");
            assert_eq!(stored(&f), 1);
            jobs.finish(
                &job,
                Ok(JobOutput::Transcribe(TranscribeOutput::new(
                    "Sample transcript".into(),
                    vec![],
                    false,
                ))),
            )
            .await
            .unwrap();
            f.tick(100_001).await;
            sample_status(&f, task, "succeeded").await;
        } else {
            // A copy that is about to expire isn't given to a job any more.
            f.tick(3_000_000).await;
            assert_eq!(stored(&f), 1);
            let objects = Objects::new(f.fake.store.clone(), f.clock.clone());
            assert_eq!(
                objects.next_timer_ms().await.unwrap(),
                Some(3_000_000 + 3_600_000)
            );
            f.fake.audio.set(OWN, PCM, vec![1; 32_000]);
            f.tick(3_005_000).await;
            let ended = sample_status(&f, task, "failed").await;
            assert_eq!(ended["code"], "input_unavailable");
            assert!(child(&f, task).is_none());
        }
        assert_eq!(stored(&f), 0, "the copy goes when its position is over");
    }
}

#[tokio::test(start_paused = true)]
async fn an_approved_transcription_waits_for_an_orchestrator_that_does_not_answer() {
    let mut f = fixture(
        vec![Verdict::allow_with_hold("fixture-hold", HOLD_ENDS_MS).into()],
        None,
    );
    let _jobs = f.attach_lane();
    f.fake.audio.set(OWN, PCM, vec![0; 32_000]);
    let (error, accepted) = f.head("media", args(OWN)).await;
    assert_eq!(error, None, "{accepted}");
    let task = accepted["task_id"].as_str().unwrap();
    // The route opens, but then nothing answers.
    f.fake.audio.stall_range.store(true, Ordering::SeqCst);
    f.tick(0).await;
    sample_status(&f, task, "running").await;
    assert!(child(&f, task).is_none());
    f.fake.audio.stall_range.store(false, Ordering::SeqCst);
    f.tick(5_000).await;
    assert!(child(&f, task).is_some());
}

#[tokio::test]
async fn transcription_rejects_changed_or_unreadable_audio_before_submission() {
    for change in [
        "digest",
        "range digest",
        "mime",
        "duration",
        "range too large",
    ] {
        let mut f = fixture(
            vec![Verdict::allow_with_hold("fixture-hold", HOLD_ENDS_MS).into()],
            None,
        );
        let _jobs = f.attach_lane();
        let approved = vec![0; 32_000];
        let approved_digest = sha(&approved);
        f.fake.audio.set(OWN, PCM, approved);
        let (error, accepted) = f.head("media", args(OWN)).await;
        assert_eq!(error, None, "{accepted}");
        let task = accepted["task_id"].as_str().unwrap();
        match change {
            "digest" => f.fake.audio.set(OWN, PCM, vec![1; 32_000]),
            "range digest" => {
                *f.fake.audio.stat_digest.lock().unwrap() = Some(approved_digest);
                f.fake.audio.set(OWN, PCM, vec![1; 32_000]);
            }
            // Changing both parameters preserves duration, isolating the MIME comparison.
            "mime" => f
                .fake
                .audio
                .set(OWN, "audio/L16;rate=8000;channels=2", vec![0; 32_000]),
            "duration" => {
                // Change only the retained measurement, without changing audio or MIME.
                let mut row = record(&f.fake.store, task).unwrap();
                row["input"]["duration_ms"] = json!(999);
                f.fake
                    .store
                    .lock()
                    .unwrap()
                    .connection()
                    .execute(
                        "UPDATE media_tasks SET record = ?1 WHERE id = ?2",
                        (row.to_string(), task),
                    )
                    .unwrap();
            }
            "range too large" => f.fake.audio.refuse_range.store(true, Ordering::SeqCst),
            _ => unreachable!(),
        }
        f.tick(0).await;
        assert_eq!(
            sample_status(&f, task, "failed").await["code"],
            "input_unavailable",
            "{change}"
        );
        assert!(child(&f, task).is_none());
        assert_eq!(f.fake.audio.reads.lock().unwrap().len(), 4);
        let events = f.events();
        assert!(!events
            .iter()
            .any(|event| matches!(event.as_str(), "route.account_for" | "artifact.create")));
        assert_eq!(
            events
                .iter()
                .filter(|event| event.as_str() == "release:fixture-hold")
                .count(),
            1
        );
        assert_eq!(
            sample_finish(&f, task, "failed")["summary"],
            "input_unavailable: The file for this order can't be read, or it changed after the order. Check its artifact id and order again."
        );
    }
}
