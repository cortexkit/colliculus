use super::*;
use crate::objects::{Objects, UploadAppendHead};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_media::{describe::LatencyClass, jobs::TranscribeOutput, objects::*};
use cortexkit_role_routing::{
    account::{
        Account, AccountForAnswer, AccountMode, AccountPin, AccountReason, AccountReasonCode,
        Admission,
    },
    observe::{AccountObserveAnswer, AccountObserveRequest, Observation, ObserveKind},
};
use sha2::{Digest, Sha256};
use std::sync::atomic::AtomicU64;
use tokio::sync::Notify;

mod concurrency;
mod key_check;
mod measure;
mod pending_price;
mod sweep;
mod tool;

const DAY_MS: u64 = 24 * 60 * 60 * 1000;

#[derive(Default)]
struct ManualClock(AtomicU64);
impl Clock for ManualClock {
    fn now_ms(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}

#[derive(Default)]
struct Router {
    calls: AtomicUsize,
}
#[async_trait]
impl RoutingService for Router {
    async fn account_for(&self, _: AccountForRequest) -> Result<AccountForAnswer, Refusal> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Err(member(
            refusal("routing_refused", true),
            "routing_code",
            json!("account_hold"),
        ))
    }
}

struct MutatingRouter {
    store: Arc<Mutex<Store>>,
    objects: Arc<Objects>,
    clock: Arc<ManualClock>,
    object: MediaValue,
    changed_fact: Option<&'static str>,
    admitted: Mutex<Vec<AccountForRequest>>,
    releases: Mutex<Vec<AccountObserveRequest>>,
}

#[async_trait]
impl RoutingService for MutatingRouter {
    async fn account_for(&self, request: AccountForRequest) -> Result<AccountForAnswer, Refusal> {
        self.admitted.lock().unwrap().push(request.clone());
        if let Some(field) = self.changed_fact {
            let mut facts = UploadBeginRequest::new(
                self.object.mime.clone(),
                self.object.bytes,
                self.object.sha256.clone(),
            );
            match field {
                "mime" => facts.mime = "image/jpeg".into(),
                "bytes" => facts.bytes += 1,
                _ => facts.sha256 = "0".repeat(64),
            }
            self.store
                .lock()
                .unwrap()
                .connection()
                .execute(
                    "UPDATE object_values SET facts=?2 WHERE id=?1",
                    params![
                        self.object.object_id,
                        serde_json::to_string(&facts).unwrap()
                    ],
                )
                .unwrap();
        } else {
            self.clock.0.store(3_600_000, Ordering::SeqCst);
            self.objects.fire_timer(3_600_000).await.unwrap();
        }
        let now = self.clock.now_ms();
        Ok(AccountForAnswer::new(
            Admission {
                id: request.admission_id,
                state: "admitted".into(),
            },
            Account {
                provider: "fixture".into(),
                account_id: "test-account".into(),
                credential_id: "test-credential".into(),
                method: "api_key".into(),
            },
            AccountPin::new(
                "test-pin",
                1,
                now + 1_000,
                now + 1_000,
                now + 1_000,
                AccountMode::Admit,
            ),
            AccountReason {
                code: AccountReasonCode::Other("fixture".into()),
                decision_id: "decision".into(),
                policy_version: "1".into(),
                quota_fetched_at_ms: None,
                quota_age_band: "fresh".into(),
            },
        ))
    }
    async fn account_observe(
        &self,
        request: AccountObserveRequest,
    ) -> Result<crate::routing::ObserveDelivery, Refusal> {
        self.releases.lock().unwrap().push(request.clone());
        Ok(crate::routing::ObserveDelivery::Applied(
            AccountObserveAnswer {
                observation: Observation {
                    id: request.event_id,
                    duplicate: false,
                    bound: true,
                    effects: vec![],
                },
            },
        ))
    }
}

#[derive(Default)]
struct PausedRunner {
    store: Option<Arc<Mutex<Store>>>,
    defer_start: bool,
    started: Mutex<Vec<(String, String)>>,
    changed: Notify,
}
#[async_trait]
impl JobRunner for PausedRunner {
    async fn run(&self, job: RunJob) -> Result<JobOutput, Failure> {
        if !self.defer_start {
            persist_test_start(self.store.as_ref().unwrap(), &job.job_id);
        }
        self.started
            .lock()
            .unwrap()
            .push((job.job_id, job.request.client_job_id));
        self.changed.notify_waiters();
        std::future::pending().await
    }
    async fn settle(&self, dispatched: &[Arc<Attempt>]) -> Vec<String> {
        loop {
            let changed = self.changed.notified();
            if dispatched.iter().all(|attempt| {
                self.started
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|(started, _)| started == attempt.job_id())
            }) {
                return dispatched
                    .iter()
                    .map(|attempt| attempt.job_id().to_owned())
                    .collect();
            }
            changed.await;
        }
    }
}

#[derive(Default)]
struct ControlledRunner {
    store: Option<Arc<Mutex<Store>>>,
    states: Mutex<HashMap<String, u8>>,
    changed: Notify,
    alive: AtomicUsize,
    calls: AtomicUsize,
}

struct RunningGuard<'a>(&'a AtomicUsize);
impl Drop for RunningGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl ControlledRunner {
    fn release(&self, id: &str) {
        self.states.lock().unwrap().insert(id.into(), 1);
        self.changed.notify_waiters();
    }
    async fn wait_started(&self, id: &str) {
        loop {
            let changed = self.changed.notified();
            if self.states.lock().unwrap().contains_key(id) {
                return;
            }
            changed.await;
        }
    }
}

#[async_trait]
impl JobRunner for ControlledRunner {
    async fn run(&self, job: RunJob) -> Result<JobOutput, Failure> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        persist_test_start(self.store.as_ref().unwrap(), &job.job_id);
        self.alive.fetch_add(1, Ordering::SeqCst);
        let _guard = RunningGuard(&self.alive);
        self.states.lock().unwrap().insert(job.job_id.clone(), 0);
        self.changed.notify_waiters();
        loop {
            let changed = self.changed.notified();
            if self.states.lock().unwrap()[&job.job_id] == 1 {
                break;
            }
            changed.await;
        }
        self.states.lock().unwrap().insert(job.job_id, 2);
        self.changed.notify_waiters();
        Ok(JobOutput::Synthesize(SynthesizeOutput::new(media(&wav(
            10,
        )))))
    }
    async fn settle(&self, dispatched: &[Arc<Attempt>]) -> Vec<String> {
        loop {
            let changed = self.changed.notified();
            let paused = {
                let states = self.states.lock().unwrap();
                dispatched
                    .iter()
                    .all(|attempt| {
                        states
                            .get(attempt.job_id())
                            .is_some_and(|state| *state != 1)
                    })
                    .then(|| {
                        dispatched
                            .iter()
                            .map(|attempt| attempt.job_id().to_owned())
                            .filter(|id| states[id] == 0)
                            .collect()
                    })
            };
            if let Some(paused) = paused {
                return paused;
            }
            changed.await;
        }
    }
}

struct Fixture {
    jobs: Jobs,
    store: Arc<Mutex<Store>>,
    clock: Arc<ManualClock>,
    objects: Arc<Objects>,
    router: Arc<Router>,
    runner: Arc<PausedRunner>,
    engines: Vec<Engine>,
    options: LaneOptions,
}

impl Fixture {
    fn new(options: LaneOptions, running: bool) -> Self {
        let mut store = Store::in_memory().unwrap();
        store.migrate(MIGRATIONS).unwrap();
        Self::with_store(store, options, running)
    }
    fn with_store(mut store: Store, options: LaneOptions, running: bool) -> Self {
        store.migrate(crate::objects::migrations()).unwrap();
        store.migrate(crate::routing::migrations()).unwrap();
        store.migrate(crate::usage::migrations()).unwrap();
        let store = Arc::new(Mutex::new(store));
        let clock = Arc::new(ManualClock::default());
        let objects = Arc::new(Objects::new(store.clone(), clock.clone()));
        let router = Arc::new(Router::default());
        let runner = Arc::new(PausedRunner {
            store: Some(store.clone()),
            ..Default::default()
        });
        let engines = [Kind::Transcribe, Kind::Synthesize, Kind::Image, Kind::Video]
            .into_iter()
            .map(|kind| {
                Engine::new(
                    kind.clone(),
                    "fixture".into(),
                    kind.as_str().into(),
                    true,
                    vec![match kind {
                        Kind::Image => "image/png",
                        Kind::Video => "video/mp4",
                        _ => "audio/wav",
                    }
                    .into()],
                    LatencyClass::Batch,
                )
                .with_voices(vec!["voice".into()])
                .with_sizes(vec!["small".into()])
                .with_resolutions(vec!["720p".into()])
                .with_aspect_ratios(vec!["1:1".into(), "16:9".into()])
                .with_languages(vec!["en".into()])
                .with_reference_formats(vec!["image/png".into()])
                .with_max_input_bytes(2_097_152)
                .with_max_duration_ms(1_000_000)
            })
            .collect::<Vec<_>>();
        let jobs = Jobs::new(
            store.clone(),
            clock.clone(),
            engines.clone(),
            options.clone(),
            objects.clone(),
            router.clone(),
            running.then(|| runner.clone() as Arc<dyn JobRunner>),
        );
        Self {
            jobs,
            store,
            clock,
            objects,
            router,
            runner,
            engines,
            options,
        }
    }
    fn replacement(&self) -> Jobs {
        Jobs::new(
            self.store.clone(),
            self.clock.clone(),
            self.engines.clone(),
            self.options.clone(),
            self.objects.clone(),
            self.router.clone(),
            None,
        )
    }
    async fn submit(&self, id: &str, kind: Kind, ms: u32) -> String {
        let id = self
            .jobs
            .submit("alice", request(id, kind, ms))
            .await
            .unwrap()
            .job_id;
        self.jobs.settle().await.unwrap();
        id
    }
    async fn status(&self, id: &str) -> StatusAnswer {
        self.jobs
            .status("alice", StatusRequest::new(id.into()))
            .await
            .unwrap()
    }
    fn now(&self, ms: u64) {
        self.clock.0.store(ms, Ordering::SeqCst);
    }
    fn snapshot(&self) -> Vec<Vec<String>> {
        let store = self.store.lock().unwrap();
        ["SELECT quote(id)||quote(request)||quote(status)||quote(failure)||quote(output) FROM jobs ORDER BY rowid", "SELECT quote(provider)||quote(sent_at_ms) FROM job_provider_sends ORDER BY rowid", "SELECT quote(id)||quote(last_read) FROM object_values ORDER BY id", "SELECT quote(object_id)||quote(job_id)||quote(ended_at) FROM object_job_references ORDER BY job_id"].into_iter().map(|sql| store.connection().prepare(sql).unwrap().query_map([], |row| row.get(0)).unwrap().collect::<Result<Vec<_>,_>>().unwrap()).collect()
    }
}

fn wav(ms: u32) -> Vec<u8> {
    let samples = ms * 8;
    let size = samples * 2;
    let mut bytes = b"RIFF".to_vec();
    bytes.extend((size + 36).to_le_bytes());
    bytes.extend(b"WAVEfmt ");
    bytes.extend(16_u32.to_le_bytes());
    bytes.extend(1_u16.to_le_bytes());
    bytes.extend(1_u16.to_le_bytes());
    bytes.extend(8_000_u32.to_le_bytes());
    bytes.extend(16_000_u32.to_le_bytes());
    bytes.extend(2_u16.to_le_bytes());
    bytes.extend(16_u16.to_le_bytes());
    bytes.extend(b"data");
    bytes.extend(size.to_le_bytes());
    bytes.resize(size as usize + 44, 0);
    bytes
}

fn media(bytes: &[u8]) -> MediaValue {
    MediaValue::new(
        "audio/wav".into(),
        bytes.len() as u64,
        format!("{:x}", Sha256::digest(bytes)),
    )
    .with_data(STANDARD.encode(bytes))
}

fn request(id: &str, kind: Kind, ms: u32) -> SubmitRequest {
    let input = match kind {
        Kind::Transcribe => JobInput::Transcribe(TranscribeInput::new(media(&wav(ms)))),
        Kind::Synthesize => JobInput::Synthesize(SynthesizeInput::new(
            "text".into(),
            "voice".into(),
            "audio/wav".into(),
        )),
        Kind::Image => JobInput::Image(ImageInput::new("shape".into()).with_size("small".into())),
        Kind::Video => JobInput::Video(VideoInput::new("shape".into(), 1)),
        _ => unreachable!(),
    };
    SubmitRequest::new(id.into(), kind.clone(), input, kind.as_str().into())
}

fn output() -> JobOutput {
    JobOutput::Transcribe(TranscribeOutput::new("done".into(), vec![], false))
}

fn seed_finished_jobs(store: &Store, engine: &Engine, count: usize, corrupt: bool) {
    let mut insert = store.connection().prepare(
        "INSERT INTO jobs(id,principal,client_job_id,request,engine,accepted_at_ms,status,output,ended_at_ms,objects_linked,objects_ended)
         VALUES (?1,'history',?1,?2,?3,0,'done',?4,1,1,1)",
    ).unwrap();
    let engine = serde_json::to_string(engine).unwrap();
    let output = serde_json::to_string(&output()).unwrap();
    for n in 0..count {
        let id = format!("past-{n}");
        let request = if corrupt {
            "not JSON".into()
        } else {
            serde_json::to_string(&request(&id, Kind::Transcribe, 100)).unwrap()
        };
        insert
            .execute(params![id, request, engine, output])
            .unwrap();
    }
}

#[tokio::test]
async fn dispatch_settle_and_status_ignore_synced_finished_payloads() {
    let f = Fixture::new(LaneOptions::default(), true);
    f.jobs
        .set_model_available("transcribe", false)
        .await
        .unwrap();
    let id = f.submit("live", Kind::Transcribe, 10).await;
    seed_finished_jobs(&f.store.lock().unwrap(), &f.engines[0], 1_000, true);

    assert_eq!(f.status(&id).await.status, JobStatus::Queued);
    f.jobs
        .set_model_available("transcribe", true)
        .await
        .unwrap();
    f.jobs.settle().await.unwrap();
    assert_eq!(f.status(&id).await.status, JobStatus::Running);
    assert_eq!(f.jobs.health().running, 1);
    let past = f
        .jobs
        .status("history", StatusRequest::new("past-0".into()))
        .await
        .unwrap();
    assert_eq!(past.status, JobStatus::Done);
}

#[tokio::test]
async fn only_a_job_that_starts_has_its_request_read() {
    let f = Fixture::new(LaneOptions::default(), true);
    let running = f.submit("running", Kind::Video, 0).await;
    let mut waiting = request("waiting", Kind::Video, 0);
    waiting.deadline_ms = Some(100);
    let waiting = f.jobs.submit("alice", waiting).await.unwrap().job_id;
    f.store
        .lock()
        .unwrap()
        .connection()
        .execute(
            "UPDATE jobs SET request=json_set(request,'$.input','unreadable'),output='unreadable'",
            [],
        )
        .unwrap();

    f.jobs.settle().await.unwrap();
    assert_eq!(f.jobs.next_timer_ms().await.unwrap(), Some(100));
    assert_eq!(
        f.jobs.health(),
        LaneHealth {
            queued: 1,
            running: 1
        }
    );
    assert_eq!(f.status(&running).await.status, JobStatus::Running);
    assert_eq!(f.status(&waiting).await.status, JobStatus::Queued);
    let other = f.submit("other-lane", Kind::Image, 0).await;
    assert_eq!(f.status(&other).await.status, JobStatus::Running);
    f.jobs.shutdown().await.unwrap();
}

/// A long request lies between the columns before it and those after it, and
/// SQLite walks through all of it to reach the latter.
#[test]
fn scheduling_and_status_queries_read_nothing_from_the_table_behind_the_request() {
    let f = Fixture::new(LaneOptions::default(), false);
    let store = f.store.lock().unwrap();
    let connection = store.connection();
    let table: i64 = connection
        .query_row(
            "SELECT rootpage FROM sqlite_schema WHERE name='jobs'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let request: i64 = connection
        .query_row(
            "SELECT cid FROM pragma_table_info('jobs') WHERE name='request'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    for query in [LIVE, STATUS_BY_JOB, STATUS_BY_CALL, STATUS_BY_CLIENT_ID] {
        let mut explain = connection.prepare(&format!("EXPLAIN {query}")).unwrap();
        let unbound = vec![rusqlite::types::Null; explain.parameter_count()];
        let steps: Vec<(String, i64, i64)> = explain
            .query_map(rusqlite::params_from_iter(unbound), |row| {
                Ok((row.get(1)?, row.get(2)?, row.get(3)?))
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        let cursors: Vec<i64> = steps
            .iter()
            .filter(|(step, _, root)| step == "OpenRead" && *root == table)
            .map(|(_, cursor, _)| *cursor)
            .collect();
        for (step, cursor, column) in &steps {
            assert_ne!(step, "Function", "{query}");
            assert!(
                step != "Column" || !cursors.contains(cursor) || *column < request,
                "{query}: column {column} of the table"
            );
        }
    }
}

#[tokio::test]
async fn one_pass_counts_the_slots_it_fills() {
    let mut f = Fixture::new(
        LaneOptions {
            interactive_max_s: 1,
            ..LaneOptions::default()
        },
        false,
    );
    for (id, kind, ms) in [
        ("long-1", Kind::Transcribe, 2_000),
        ("long-2", Kind::Transcribe, 2_000),
        ("short-1", Kind::Transcribe, 100),
        ("short-2", Kind::Transcribe, 100),
        ("video-1", Kind::Video, 0),
        ("video-2", Kind::Video, 0),
    ] {
        f.submit(id, kind, ms).await;
    }
    f.jobs = Jobs::new(
        f.store.clone(),
        f.clock.clone(),
        f.engines.clone(),
        f.options.clone(),
        f.objects.clone(),
        f.router.clone(),
        Some(f.runner.clone()),
    );
    f.jobs.settle().await.unwrap();
    let started: Vec<_> = f
        .runner
        .started
        .lock()
        .unwrap()
        .iter()
        .map(|(_, client)| client.clone())
        .collect();
    assert_eq!(started, ["short-1", "short-2", "long-1", "video-1"]);
    f.jobs.shutdown().await.unwrap();
}

#[tokio::test]
async fn cancel_answers_with_the_end_that_was_stored_first() {
    for status in ["done", "failed"] {
        let f = Fixture::new(LaneOptions::default(), false);
        let id = f.submit("job", Kind::Image, 0).await;
        // The attempt stores its end after the cancel has looked the job up.
        f.store
            .lock()
            .unwrap()
            .connection()
            .execute_batch(&format!(
                "CREATE TRIGGER attempt_first BEFORE UPDATE OF status ON jobs
                     WHEN NEW.status='cancelled'
                 BEGIN
                     UPDATE jobs SET status='{status}',ended_at_ms=1 WHERE id=NEW.id;
                     SELECT RAISE(IGNORE);
                 END;"
            ))
            .unwrap();
        let answer = f
            .jobs
            .cancel("alice", CancelRequest::new(id.clone()))
            .await
            .unwrap();
        assert_eq!(answer.status.as_str(), status);
        assert_eq!(f.status(&id).await.status, answer.status);
    }
}

#[tokio::test]
async fn finished_replay_uses_principal_and_client_job_id() {
    let f = Fixture::new(LaneOptions::default(), false);
    let id = f.submit("past-0", Kind::Transcribe, 10).await;
    f.jobs.finish(&id, Ok(output())).await.unwrap();
    seed_finished_jobs(&f.store.lock().unwrap(), &f.engines[0], 10, true);

    let replay = f
        .jobs
        .submit("alice", request("past-0", Kind::Transcribe, 10))
        .await
        .unwrap();
    assert_eq!(replay.job_id, id);
    assert_eq!(f.status(&id).await.status, JobStatus::Done);
}

#[tokio::test]
async fn settle_and_restart_sync_retention_for_ended_jobs() {
    for restart in [false, true] {
        let f = Fixture::new(LaneOptions::default(), false);
        let id = f.submit("retention", Kind::Synthesize, 0).await;
        let bytes = wav(cortexkit_role_media::CHUNK_MAX as u32 / 16 + 1);
        let output = f
            .objects
            .prepare_output(
                "alice",
                &id,
                JobOutput::Synthesize(SynthesizeOutput::new(media(&bytes))),
            )
            .await
            .unwrap();

        // An attempt can commit the outcome before the lane syncs object retention.
        let ended_at = 1234_i64;
        f.store
            .lock()
            .unwrap()
            .connection()
            .execute(
                "UPDATE jobs SET status='done', output=?2, ended_at_ms=?3 WHERE id=?1",
                params![id, serde_json::to_string(&output).unwrap(), ended_at],
            )
            .unwrap();
        seed_finished_jobs(&f.store.lock().unwrap(), &f.engines[0], 10, true);

        if restart {
            f.replacement().startup().await.unwrap();
        } else {
            f.jobs.settle().await.unwrap();
        }
        let store = f.store.lock().unwrap();
        let retained: (bool, Option<i64>) = store
            .connection()
            .query_row(
                "SELECT jobs.objects_ended, refs.ended_at FROM jobs
             JOIN object_job_references AS refs ON refs.job_id=jobs.id WHERE jobs.id=?1",
                [&id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(retained, (true, Some(ended_at)), "restart={restart}");
    }
}

#[tokio::test]
async fn a_fetched_result_can_be_read_for_another_hour() {
    const MINUTE_MS: u64 = 60_000;
    let speech = wav(cortexkit_role_media::CHUNK_MAX as u32 / 16 + 1);
    let transcript = "x".repeat(cortexkit_role_media::MESSAGE_MAX + 1);
    for (kind, output) in [
        (
            Kind::Synthesize,
            JobOutput::Synthesize(SynthesizeOutput::new(media(&speech))),
        ),
        (
            Kind::Transcribe,
            JobOutput::Transcribe(TranscribeOutput::new(transcript, vec![], false)),
        ),
    ] {
        let f = Fixture::new(LaneOptions::default(), false);
        let id = f.submit("job", kind, 10).await;
        let output = f
            .objects
            .prepare_output("alice", &id, output)
            .await
            .unwrap();
        f.jobs.finish(&id, Ok(output)).await.unwrap();
        assert_eq!(
            f.objects.next_timer_ms().await.unwrap(),
            Some(60 * MINUTE_MS)
        );

        f.now(59 * MINUTE_MS);
        let result = f
            .jobs
            .result("alice", ResultRequest::new(id))
            .await
            .unwrap();
        let object = output_objects(&result).remove(0);
        f.now(61 * MINUTE_MS);
        f.objects.fire_timer(61 * MINUTE_MS).await.unwrap();
        f.objects
            .read_bytes("alice", ReadRequest::new(object, 0, 1))
            .await
            .unwrap();
        assert_eq!(
            f.objects.next_timer_ms().await.unwrap(),
            Some(121 * MINUTE_MS)
        );
    }
}

#[test]
fn query_indexes_are_migrated_on_a_populated_store_copy() {
    let dir = tempfile::tempdir().unwrap();
    let original = dir.path().join("original.sqlite");
    let copy = dir.path().join("copy.sqlite");
    let f = Fixture::new(LaneOptions::default(), false);
    let mut store = Store::open(&original).unwrap();
    store.migrate(&MIGRATIONS[..2]).unwrap();
    seed_finished_jobs(&store, &f.engines[0], 1, false);
    drop(store);
    std::fs::copy(original, &copy).unwrap();

    let mut store = Store::open(copy).unwrap();
    store.migrate(MIGRATIONS).unwrap();
    store.migrate(MIGRATIONS).unwrap();
    let (version, indexes, rows): (u32, u32, u32) = store.connection().query_row(
        "SELECT (SELECT max(version) FROM colliculus_migrations WHERE module='jobs'),
                (SELECT count(*) FROM sqlite_schema WHERE type='index' AND name IN ('jobs_live','jobs_lane','jobs_status','jobs_pending_objects','tool_jobs_by_call','jobs_pending_budget_expiry','jobs_finished')),
                (SELECT count(*) FROM jobs WHERE id='past-0' AND status='done'
                 AND caller_device IS NULL AND budget_request_id IS NULL AND budget_hold_id IS NULL
                 AND budget_question IS NULL)",
        [],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    ).unwrap();
    let newest = MIGRATIONS.last().unwrap().version;
    assert_eq!((version, indexes, rows), (newest, 6, 1));
}

#[test]
fn a_job_that_an_older_version_wrote_has_its_scheduling_facts() {
    let engine = |provider: &str, local| {
        let engine = Engine::new(
            Kind::Image,
            provider.into(),
            "model".into(),
            local,
            vec!["image/png".into()],
            LatencyClass::Batch,
        );
        serde_json::to_string(&engine).unwrap()
    };
    let insert = |store: &Store, id: &str, engine: String, admission: Option<&str>| {
        store
            .connection()
            .execute(
                "INSERT INTO jobs(id,principal,client_job_id,request,engine,decoded_duration_ms,accepted_at_ms,status,admission,origin)
                 VALUES (?1,'alice',?1,?2,?3,7,0,'queued',?4,'operator_eval')",
                params![
                    id,
                    serde_json::to_string(&request(id, Kind::Image, 0)).unwrap(),
                    engine,
                    admission
                ],
            )
            .unwrap();
    };
    let mut store = Store::in_memory().unwrap();
    store.migrate(&MIGRATIONS[..8]).unwrap();
    let admission = r#"{"account":{"provider":"openai-platform"}}"#;
    insert(&store, "before", engine("openai", false), Some(admission));
    store.migrate(MIGRATIONS).unwrap();
    // The older version can open the store again and write to it.
    insert(&store, "after", engine("on-device", true), None);

    let f = Fixture::with_store(store, LaneOptions::default(), false);
    let rows: Vec<_> = f
        .jobs
        .live()
        .unwrap()
        .into_iter()
        .map(|row| {
            assert_eq!((row.kind, row.model.as_str()), (Kind::Image, "image"));
            assert_eq!((row.evaluation, row.decoded_duration_ms), (true, Some(7)));
            (row.job_id, row.account_provider, row.local)
        })
        .collect();
    assert_eq!(
        rows,
        [
            ("before".to_owned(), "openai-platform".to_owned(), false),
            ("after".to_owned(), "on-device".to_owned(), true)
        ]
    );
}

#[tokio::test]
async fn shared_facts_admit_new_engines_and_replay_jobs_after_removal() {
    let f = Fixture::new(LaneOptions::default(), false);
    let declared = Arc::new(RwLock::new(vec![]));
    let jobs = Jobs::with_shared_engines(
        f.store.clone(),
        f.clock.clone(),
        declared.clone(),
        f.options.clone(),
        f.objects.clone(),
        f.router.clone(),
        None,
    );
    let submission = request("invented-live-job", Kind::Transcribe, 10);
    assert_eq!(
        jobs.submit("alice", submission.clone())
            .await
            .unwrap_err()
            .code,
        "unsupported"
    );
    *declared.write().unwrap() = f.engines.iter().cloned().map(Into::into).collect();
    let accepted = jobs.submit("alice", submission.clone()).await.unwrap();
    declared.write().unwrap().clear();
    assert_eq!(
        jobs.submit("alice", submission).await.unwrap().job_id,
        accepted.job_id
    );
    assert_eq!(
        jobs.submit("alice", request("invented-other-job", Kind::Transcribe, 10))
            .await
            .unwrap_err()
            .code,
        "unsupported"
    );
    jobs.shutdown().await.unwrap();
}

// These scheduler-only runners stand in for the usage service's start transaction.
fn persist_test_start(store: &Mutex<Store>, id: &str) {
    let mut store = store.lock().unwrap();
    let tx = store.transaction().unwrap();
    crate::jobs::start_in_transaction(&tx, id, 0).unwrap();
    tx.commit().unwrap();
}

#[tokio::test]
async fn reserved_work_stays_queued_and_cancel_or_restart_writes_no_attempt_record() {
    use crate::usage::{Usage, UsageService};
    use cortexkit_role_media::usage::UsageReadRequest;
    for cancel in [false, true] {
        let mut f = Fixture::new(LaneOptions::default(), true);
        f.store
            .lock()
            .unwrap()
            .migrate(crate::usage::migrations())
            .unwrap();
        f.runner = Arc::new(PausedRunner {
            store: Some(f.store.clone()),
            defer_start: true,
            ..Default::default()
        });
        f.jobs = Jobs::new(
            f.store.clone(),
            f.clock.clone(),
            f.engines.clone(),
            f.options.clone(),
            f.objects.clone(),
            f.router.clone(),
            Some(f.runner.clone()),
        );
        let usage = Usage::new(f.store.clone(), "reader".into()).with_clock(f.clock.clone());
        let id = f.submit("before-start", Kind::Transcribe, 10).await;
        assert_eq!(f.status(&id).await.status, JobStatus::Queued);
        if cancel {
            f.jobs
                .cancel("alice", CancelRequest::new(id.clone()))
                .await
                .unwrap();
        }
        f.jobs.shutdown().await.unwrap();
        let replacement = f.replacement();
        replacement.startup().await.unwrap();
        usage.startup().await.unwrap();
        assert_eq!(
            replacement
                .status("alice", StatusRequest::new(id.clone()))
                .await
                .unwrap()
                .status,
            if cancel {
                JobStatus::Cancelled
            } else {
                JobStatus::Queued
            }
        );
        assert!(usage
            .read("reader", UsageReadRequest::new(100))
            .await
            .unwrap()
            .entries
            .is_empty());
        assert_eq!(
            f.store
                .lock()
                .unwrap()
                .connection()
                .query_row("SELECT count(*) FROM usage_attempts", [], |row| row
                    .get::<_, i64>(0))
                .unwrap(),
            0
        );
        if cancel {
            assert!(usage.attempt_started("alice", &id, 1, 0).await.is_err());
        }
    }
}

#[tokio::test]
async fn running_is_published_with_durable_start_and_cancel_or_restart_recovers_one_record() {
    use crate::usage::{Usage, UsageService};
    use cortexkit_role_media::usage::UsageReadRequest;
    for cancel in [false, true] {
        let mut f = Fixture::new(LaneOptions::default(), true);
        f.store
            .lock()
            .unwrap()
            .migrate(crate::usage::migrations())
            .unwrap();
        f.runner = Arc::new(PausedRunner {
            store: Some(f.store.clone()),
            defer_start: true,
            ..Default::default()
        });
        f.jobs = Jobs::new(
            f.store.clone(),
            f.clock.clone(),
            f.engines.clone(),
            f.options.clone(),
            f.objects.clone(),
            f.router.clone(),
            Some(f.runner.clone()),
        );
        let usage = Usage::new(f.store.clone(), "reader".into()).with_clock(f.clock.clone());
        let id = f.submit("after-start", Kind::Transcribe, 10).await;
        f.store.lock().unwrap().connection().execute_batch(
            "CREATE TRIGGER refuse_start BEFORE INSERT ON usage_attempts BEGIN SELECT RAISE(ABORT, 'fixture start failure'); END;"
        ).unwrap();
        assert!(usage.attempt_started("alice", &id, 1, 0).await.is_err());
        assert_eq!(f.status(&id).await.status, JobStatus::Queued);
        f.store
            .lock()
            .unwrap()
            .connection()
            .execute_batch("DROP TRIGGER refuse_start")
            .unwrap();
        usage.attempt_started("alice", &id, 1, 0).await.unwrap();
        assert_eq!(f.status(&id).await.status, JobStatus::Running);
        if cancel {
            f.jobs
                .cancel("alice", CancelRequest::new(id.clone()))
                .await
                .unwrap();
        }
        f.jobs.shutdown().await.unwrap();
        let replacement = f.replacement();
        replacement.startup().await.unwrap();
        usage.startup().await.unwrap();
        let entries = usage
            .read("reader", UsageReadRequest::new(100))
            .await
            .unwrap()
            .entries;
        assert_eq!(entries.len(), 1);
        let record = serde_json::to_value(&entries[0]).unwrap();
        assert_eq!(
            record["record"]["status"],
            if cancel { "cancelled" } else { "failed" }
        );
        if !cancel {
            assert_eq!(record["record"]["failure"]["code"], "module_restarted");
        }
        replacement.startup().await.unwrap();
        usage.startup().await.unwrap();
        assert_eq!(
            usage
                .read("reader", UsageReadRequest::new(100))
                .await
                .unwrap()
                .entries
                .len(),
            1
        );
    }
}

#[tokio::test]
async fn unavailable_model_never_reserves_or_starts_and_release_dispatches_it() {
    let f = Fixture::new(LaneOptions::default(), true);
    f.jobs
        .set_model_available("transcribe", false)
        .await
        .unwrap();
    let id = f.submit("unavailable", Kind::Transcribe, 10).await;
    assert_eq!(f.status(&id).await.status, JobStatus::Queued);
    assert!(f.runner.started.lock().unwrap().is_empty());
    let reserved: bool = f
        .store
        .lock()
        .unwrap()
        .connection()
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM jobs WHERE lane_slot IS NOT NULL)",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(!reserved);
    f.jobs
        .set_model_available("transcribe", true)
        .await
        .unwrap();
    f.jobs.settle().await.unwrap();
    assert_eq!(f.status(&id).await.status, JobStatus::Running);
    assert_eq!(f.runner.started.lock().unwrap().len(), 1);
    f.jobs.shutdown().await.unwrap();
}

#[tokio::test]
async fn completion_starts_queued_work_without_polling_and_settle_joins_final_writes() {
    let mut f = Fixture::new(LaneOptions::default(), false);
    let runner = Arc::new(ControlledRunner {
        store: Some(f.store.clone()),
        ..Default::default()
    });
    f.jobs = Jobs::new(
        f.store.clone(),
        f.clock.clone(),
        f.engines.clone(),
        f.options.clone(),
        f.objects.clone(),
        f.router.clone(),
        Some(runner.clone()),
    );
    let first = f.submit("first", Kind::Synthesize, 10).await;
    let second = f.submit("second", Kind::Synthesize, 10).await;
    f.jobs.settle().await.unwrap();
    assert_eq!(f.status(&second).await.status, JobStatus::Queued);
    runner.release(&first);
    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        runner.wait_started(&second),
    )
    .await
    .unwrap();
    assert_eq!(f.status(&first).await.status, JobStatus::Done);
    runner.release(&second);
    f.jobs.settle().await.unwrap();
    assert_eq!(f.status(&second).await.status, JobStatus::Done);
    assert!(f.jobs.0.tasks.lock().unwrap().is_empty());
    f.jobs.shutdown().await.unwrap();
}

#[tokio::test]
async fn cancel_and_shutdown_join_runners_before_the_slot_or_instance_is_reused() {
    let mut f = Fixture::new(LaneOptions::default(), false);
    let runner = Arc::new(ControlledRunner {
        store: Some(f.store.clone()),
        ..Default::default()
    });
    f.jobs = Jobs::new(
        f.store.clone(),
        f.clock.clone(),
        f.engines.clone(),
        f.options.clone(),
        f.objects.clone(),
        f.router.clone(),
        Some(runner.clone()),
    );
    let first = f.submit("first", Kind::Synthesize, 10).await;
    let second = f.submit("second", Kind::Synthesize, 10).await;
    f.jobs.settle().await.unwrap();
    assert_eq!(runner.alive.load(Ordering::SeqCst), 1);
    f.jobs
        .cancel("alice", CancelRequest::new(first.clone()))
        .await
        .unwrap();
    f.jobs.settle().await.unwrap();
    assert_eq!(runner.alive.load(Ordering::SeqCst), 1);
    assert_eq!(f.status(&first).await.status, JobStatus::Cancelled);
    assert_eq!(f.status(&second).await.status, JobStatus::Running);
    f.jobs.shutdown().await.unwrap();
    assert_eq!(runner.alive.load(Ordering::SeqCst), 0);
    let before = f.snapshot();
    runner.release(&second);
    assert_eq!(f.snapshot(), before);
    let replacement = f.replacement();
    replacement.startup().await.unwrap();
    assert_eq!(f.status(&first).await.status, JobStatus::Cancelled);
    assert_eq!(
        f.status(&second).await.failure.unwrap().code,
        "module_restarted"
    );
}

#[tokio::test]
async fn replay_and_reuse_are_principal_scoped_and_refusals_write_nothing() {
    let f = Fixture::new(LaneOptions::default(), false);
    let request = request("replay", Kind::Transcribe, 10);
    let id = f
        .jobs
        .submit("alice", request.clone())
        .await
        .unwrap()
        .job_id;
    let before = f.snapshot();
    assert_eq!(
        f.jobs
            .submit("alice", request.clone())
            .await
            .unwrap()
            .job_id,
        id
    );
    for field in ["kind", "input", "model", "decision_id", "deadline_ms"] {
        let mut value = serde_json::to_value(&request).unwrap();
        value[field] = match field {
            "input" => serde_json::to_value(request::changed_input()).unwrap(),
            "deadline_ms" => json!(5),
            _ => json!("different"),
        };
        let error = f
            .jobs
            .submit("alice", serde_json::from_value(value).unwrap())
            .await
            .unwrap_err();
        assert_eq!(error.code, "client_job_id_reuse");
        assert_eq!(error.detail.members["field"], field);
        assert_eq!(f.snapshot(), before);
    }
    for operation in 0..3 {
        let call = |principal: &'static str, job: String| {
            let jobs = f.jobs.clone();
            async move {
                match operation {
                    0 => jobs
                        .status(principal, StatusRequest::new(job))
                        .await
                        .map(|_| ()),
                    1 => jobs
                        .result(principal, ResultRequest::new(job))
                        .await
                        .map(|_| ()),
                    _ => jobs
                        .cancel(principal, CancelRequest::new(job))
                        .await
                        .map(|_| ()),
                }
            }
        };
        assert_eq!(
            call("bob", id.clone()).await.unwrap_err(),
            call("bob", "unknown".into()).await.unwrap_err()
        );
    }
    assert_ne!(f.jobs.submit("bob", request).await.unwrap().job_id, id);
}

mod request {
    use super::*;
    pub fn changed_input() -> JobInput {
        JobInput::Transcribe(TranscribeInput::new(media(&wav(11))))
    }
}

#[tokio::test]
async fn admission_checks_follow_order_and_rejected_keys_remain_free() {
    let mut f = Fixture::new(LaneOptions::default(), false);
    f.engines[0].local = false;
    f.jobs = f.replacement();
    let initial = f.snapshot();
    let mut bad = request("retry", Kind::Transcribe, 10);
    if let JobInput::Transcribe(input) = &mut bad.input {
        input.audio.data = Some(STANDARD.encode(b"not audio"));
        input.audio.bytes = 9;
        input.audio.sha256 = format!("{:x}", Sha256::digest(b"not audio"));
    }
    let error = f.jobs.submit("alice", bad).await.unwrap_err();
    assert_eq!(error.detail.members["field"], "input.audio");
    assert_eq!(f.snapshot(), initial);
    let error = f
        .jobs
        .submit("alice", request("retry", Kind::Transcribe, 10))
        .await
        .unwrap_err();
    assert_eq!(error.code, "invalid_params");
    assert_eq!(error.detail.members["field"], "decision_id");
    assert_eq!(f.router.calls.load(Ordering::SeqCst), 0);
    assert_eq!(f.snapshot(), initial);
    let error = f
        .jobs
        .submit(
            "alice",
            request("retry", Kind::Transcribe, 10).with_decision_id("decision".into()),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "routing_refused");
    assert_eq!(f.snapshot(), initial);
    f.engines[0].local = true;
    f.jobs = f.replacement();
    assert!(f
        .jobs
        .submit("alice", request("retry", Kind::Transcribe, 10))
        .await
        .is_ok());
}

#[tokio::test]
async fn every_unsupported_declared_fact_refuses_before_admission_without_writes() {
    let mut f = Fixture::new(LaneOptions::default(), false);
    for engine in &mut f.engines {
        engine.local = false;
    }
    f.jobs = f.replacement();
    let before = f.snapshot();
    for (kind, field, value) in [
        (Kind::Transcribe, "kind", json!("stream_transcribe")),
        (Kind::Transcribe, "model", json!("absent")),
        (Kind::Transcribe, "input.audio.mime", json!("audio/unknown")),
        (Kind::Synthesize, "input.format", json!("audio/unknown")),
        (Kind::Transcribe, "input.language", json!("fr")),
        (Kind::Synthesize, "input.voice", json!("unknown")),
        (Kind::Image, "input.size", json!("huge")),
        (Kind::Video, "input.resolution", json!("8k")),
        (Kind::Image, "input.quality", json!("unknown")),
        (
            Kind::Image,
            "input.references[0]",
            json!({"mime":"image/jpeg", "bytes":0, "sha256":format!("{:x}", Sha256::digest([])), "data":""}),
        ),
        (Kind::Transcribe, "input.bias", json!({"terms":[]})),
    ] {
        let mut request = serde_json::to_value(request(field, kind, 10)).unwrap();
        if field == "input.references[0]" {
            request["input"]["references"] = json!([value]);
        } else if field == "input.audio.mime" {
            request["input"]["audio"]["mime"] = value;
        } else if let Some(field) = field.strip_prefix("input.") {
            request["input"][field] = value;
        } else {
            request[field] = value;
        }
        let error = f
            .jobs
            .submit("alice", serde_json::from_value(request).unwrap())
            .await
            .unwrap_err();
        assert_eq!(error.code, "unsupported", "{field}");
        assert_eq!(error.detail.members["field"], field);
        assert_eq!(f.snapshot(), before, "{field}");
        assert_eq!(f.router.calls.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn names_for_a_local_engine_that_takes_none_do_not_refuse_the_job() {
    let f = Fixture::new(LaneOptions::default(), false);
    assert!(f.engines[0].local && f.engines[0].bias_limit.is_none());
    let mut named = serde_json::to_value(request("named", Kind::Transcribe, 10)).unwrap();
    named["input"]["bias"] = json!({"terms":[{"text":"Aster","weight":1.0}]});
    let named: SubmitRequest = serde_json::from_value(named).unwrap();
    let id = f.jobs.submit("alice", named.clone()).await.unwrap().job_id;
    // The attempt still sees them, so its result can say that they were left out.
    assert_eq!(f.jobs.load(&id).unwrap().unwrap().request, named);
}

#[tokio::test]
async fn stated_byte_and_duration_limits_precede_decode_decision_and_capacity() {
    let mut f = Fixture::new(
        LaneOptions {
            queue_depth: 1,
            ..LaneOptions::default()
        },
        false,
    );
    f.submit("fill", Kind::Transcribe, 10).await;
    for engine in &mut f.engines {
        engine.local = false;
        engine.max_input_bytes = Some(100);
        engine.max_duration_ms = Some(1_000);
    }
    f.jobs = f.replacement();
    let before = f.snapshot();
    for (kind, limit, field) in [
        (Kind::Transcribe, "max_input_bytes", "input.audio"),
        (Kind::Synthesize, "max_input_bytes", "input.text"),
        (Kind::Video, "max_duration_ms", "input.duration_s"),
    ] {
        let mut request = request(field, kind, 10);
        match &mut request.input {
            JobInput::Synthesize(input) => input.text = "é".repeat(51),
            JobInput::Video(input) => input.duration_s = 2,
            _ => {}
        }
        let error = f.jobs.submit("alice", request).await.unwrap_err();
        assert_eq!(error.code, "input_too_large");
        assert_eq!(error.detail.members["field"], field);
        assert_eq!(error.detail.members["limit"], limit);
        assert_eq!(f.snapshot(), before);
    }
    f.engines[0].max_input_bytes = Some(10_000);
    f.jobs = f.replacement();
    let mut request = request("stated", Kind::Transcribe, 10);
    if let JobInput::Transcribe(input) = &mut request.input {
        input.audio.duration_ms = Some(1_001);
    }
    let error = f.jobs.submit("alice", request).await.unwrap_err();
    assert_eq!(error.detail.members["limit"], "max_duration_ms");
    assert_eq!(f.snapshot(), before);
    assert_eq!(f.router.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn all_four_kinds_keep_typed_results_and_first_terminal_status() {
    let f = Fixture::new(LaneOptions::default(), false);
    for kind in [Kind::Transcribe, Kind::Synthesize, Kind::Image, Kind::Video] {
        let id = f.submit(kind.as_str(), kind.clone(), 10).await;
        let error = f
            .jobs
            .result("alice", ResultRequest::new(id.clone()))
            .await
            .unwrap_err();
        assert_eq!(error.code, "job_not_done");
        assert_eq!(error.detail.class, RefusalClass::Transient);
        assert_eq!(error.detail.members["status"], "queued");
        let mut value = media(&[0]);
        value.mime = match kind {
            Kind::Image => "image/png",
            Kind::Video => "video/mp4",
            _ => "audio/wav",
        }
        .into();
        value.width = Some(1);
        value.height = Some(1);
        value.duration_ms = Some(1);
        let output = match kind {
            Kind::Transcribe => output(),
            Kind::Synthesize => JobOutput::Synthesize(SynthesizeOutput::new(value)),
            Kind::Image => JobOutput::Image(ImageOutput::new(vec![value])),
            Kind::Video => JobOutput::Video(VideoOutput::new(value)),
            _ => unreachable!(),
        };
        f.jobs.finish(&id, Ok(output.clone())).await.unwrap();
        assert_eq!(
            f.jobs
                .result("alice", ResultRequest::new(id.clone()))
                .await
                .unwrap(),
            output
        );
        assert_eq!(
            f.jobs
                .cancel("alice", CancelRequest::new(id.clone()))
                .await
                .unwrap()
                .status,
            JobStatus::Done
        );
        f.jobs
            .finish(&id, Err(failure("module_restarted")))
            .await
            .unwrap();
        assert_eq!(
            f.jobs
                .result("alice", ResultRequest::new(id))
                .await
                .unwrap(),
            output
        );
    }
    let before = f.snapshot();
    f.jobs.startup().await.unwrap();
    f.jobs.startup().await.unwrap();
    assert_eq!(f.snapshot(), before);
}

#[tokio::test]
async fn decoded_duration_reserves_interactive_slot_while_long_slots_are_full() {
    let f = Fixture::new(
        LaneOptions {
            transcribe_concurrency: 2,
            interactive_max_s: 1,
            ..LaneOptions::default()
        },
        true,
    );
    for id in ["long-1", "long-2"] {
        let mut long = request(id, Kind::Transcribe, 2_000);
        if let JobInput::Transcribe(input) = &mut long.input {
            input.audio.duration_ms = Some(1);
        }
        f.jobs.submit("alice", long).await.unwrap();
    }
    let mut short = request("short", Kind::Transcribe, 100);
    if let JobInput::Transcribe(input) = &mut short.input {
        input.audio.duration_ms = Some(900_000);
    }
    let short = f.jobs.submit("alice", short).await.unwrap().job_id;
    let waiting = f.submit("long-3", Kind::Transcribe, 2_000).await;
    f.jobs.settle().await.unwrap();
    assert_eq!(f.status(&short).await.status, JobStatus::Running);
    assert_eq!(f.status(&waiting).await.status, JobStatus::Queued);
    assert_eq!(
        f.jobs.health(),
        LaneHealth {
            queued: 1,
            running: 3
        }
    );
    f.jobs.shutdown().await.unwrap();
}

#[tokio::test]
async fn other_kinds_are_serial_and_health_is_lock_free_for_every_lane() {
    let f = Fixture::new(LaneOptions::default(), true);
    let kinds = [Kind::Transcribe, Kind::Synthesize, Kind::Image, Kind::Video];
    for (earlier, kind) in kinds.into_iter().enumerate() {
        let first = f
            .submit(&format!("{}-1", kind.as_str()), kind.clone(), 10)
            .await;
        if kind != Kind::Transcribe {
            let second = f
                .submit(&format!("{}-2", kind.as_str()), kind.clone(), 10)
                .await;
            assert_eq!(f.status(&second).await.status, JobStatus::Queued);
        }
        f.jobs.settle().await.unwrap();
        assert_eq!(f.status(&first).await.status, JobStatus::Running);
        let _lock = f.jobs.0.lanes[index(&kind).unwrap()].lock().await;
        let jobs = f.jobs.clone();
        let health = tokio::time::timeout(
            std::time::Duration::from_millis(250),
            tokio::task::spawn_blocking(move || jobs.health()),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(health.running, earlier + 1);
        assert_eq!(health.queued, earlier);
    }
    f.jobs.shutdown().await.unwrap();
}

#[tokio::test]
async fn full_queue_refuses_before_routing_and_does_not_remember_submit() {
    let mut f = Fixture::new(
        LaneOptions {
            queue_depth: 1,
            queue_full_retry_ms: 7_123,
            ..LaneOptions::default()
        },
        false,
    );
    f.submit("queued", Kind::Transcribe, 10).await;
    f.engines[0].local = false;
    f.jobs = f.replacement();
    let before = f.snapshot();
    let error = f
        .jobs
        .submit(
            "alice",
            request("overflow", Kind::Transcribe, 10).with_decision_id("decision".into()),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "queue_full");
    assert_eq!(error.detail.retry_after_ms, Some(7_123));
    assert_eq!(f.router.calls.load(Ordering::SeqCst), 0);
    assert_eq!(f.snapshot(), before);
}

#[tokio::test]
async fn sliding_provider_window_releases_interactive_before_older_long_work() {
    let mut f = Fixture::new(
        LaneOptions {
            interactive_max_s: 1,
            provider_rate_per_min: BTreeMap::from([("fixture".into(), 1)]),
            ..LaneOptions::default()
        },
        true,
    );
    // Seed admitted remote jobs directly so this test isolates lane scheduling.
    let first = f.submit("first", Kind::Transcribe, 2_000).await;
    f.jobs.finish(&first, Ok(output())).await.unwrap();
    let older = f.submit("older-long", Kind::Transcribe, 2_000).await;
    let short = f.submit("waiting-short", Kind::Transcribe, 100).await;
    {
        let store = f.store.lock().unwrap();
        let mut remote = f.engines[0].clone();
        remote.local = false;
        store
            .connection()
            .execute(
                "UPDATE jobs SET status='queued',lane_slot=NULL,engine=?1 WHERE id IN (?2,?3)",
                params![serde_json::to_string(&remote).unwrap(), older, short],
            )
            .unwrap();
        store
            .connection()
            .execute("INSERT INTO job_provider_sends VALUES ('fixture',0)", [])
            .unwrap();
    }
    f.jobs.shutdown().await.unwrap();
    f.runner = Arc::new(PausedRunner {
        store: Some(f.store.clone()),
        ..Default::default()
    });
    f.jobs = Jobs::new(
        f.store.clone(),
        f.clock.clone(),
        f.engines.clone(),
        f.options.clone(),
        f.objects.clone(),
        f.router.clone(),
        Some(f.runner.clone()),
    );
    assert_eq!(f.jobs.next_timer_ms().await.unwrap(), Some(60_000));
    f.now(59_999);
    f.jobs.settle().await.unwrap();
    assert_eq!(f.status(&short).await.status, JobStatus::Queued);
    f.now(60_000);
    f.jobs.fire_timer(60_000).await.unwrap();
    f.jobs.settle().await.unwrap();
    assert_eq!(f.status(&short).await.status, JobStatus::Running);
    assert_eq!(f.status(&older).await.status, JobStatus::Queued);
    assert_eq!(
        f.runner
            .started
            .lock()
            .unwrap()
            .iter()
            .map(|(_, client)| client.as_str())
            .collect::<Vec<_>>(),
        ["waiting-short"]
    );
    f.now(119_999);
    f.jobs.settle().await.unwrap();
    assert_eq!(f.status(&older).await.status, JobStatus::Queued);
    f.now(120_000);
    f.jobs.fire_timer(120_000).await.unwrap();
    f.jobs.settle().await.unwrap();
    assert_eq!(f.status(&older).await.status, JobStatus::Running);
    f.jobs.shutdown().await.unwrap();
}

#[tokio::test]
async fn provider_cap_counts_sends_under_the_declared_account_provider() {
    // The engine's catalog provider and the provider it is declared and
    // admitted under differ on live installs; caps use the declared one.
    for (cap, held) in [("openai-platform", true), ("openai", false)] {
        let f = Fixture::new(
            LaneOptions {
                interactive_max_s: 1,
                provider_rate_per_min: BTreeMap::from([(cap.into(), 1)]),
                ..LaneOptions::default()
            },
            false,
        );
        let long = f.submit("declared-long", Kind::Transcribe, 2_000).await;
        let short = f.submit("declared-short", Kind::Transcribe, 100).await;
        {
            let store = f.store.lock().unwrap();
            let mut remote = f.engines[0].clone();
            remote.local = false;
            remote.provider = "openai".into();
            store
                .connection()
                .execute(
                    "UPDATE jobs SET engine=?1,admission=?2 WHERE id IN (?3,?4)",
                    params![
                        serde_json::to_string(&remote).unwrap(),
                        json!({"account": {"provider": "openai-platform"}}).to_string(),
                        long,
                        short
                    ],
                )
                .unwrap();
        }
        let runner = Arc::new(PausedRunner {
            store: Some(f.store.clone()),
            ..Default::default()
        });
        let jobs = Jobs::new(
            f.store.clone(),
            f.clock.clone(),
            f.engines.clone(),
            f.options.clone(),
            f.objects.clone(),
            f.router.clone(),
            Some(runner.clone()),
        );
        jobs.settle().await.unwrap();
        let started = runner
            .started
            .lock()
            .unwrap()
            .iter()
            .map(|(_, client)| client.clone())
            .collect::<Vec<_>>();
        let sends = f.snapshot()[1].clone();
        if held {
            // The interactive job sends first; the recent send holds the other.
            assert_eq!(started, ["declared-short"]);
            assert_eq!(sends, ["'openai-platform'0"]);
            assert_eq!(jobs.next_timer_ms().await.unwrap(), Some(60_000));
        } else {
            assert_eq!(started, ["declared-short", "declared-long"], "{cap}");
            assert_eq!(sends, ["'openai-platform'0", "'openai-platform'0"]);
            assert_eq!(jobs.next_timer_ms().await.unwrap(), None);
        }
        jobs.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn restart_twice_changes_only_running_jobs_and_terminal_status_wins() {
    let f = Fixture::new(LaneOptions::default(), false);
    let running = f.submit("running", Kind::Transcribe, 10).await;
    let cancelled = f.submit("cancelled", Kind::Transcribe, 10).await;
    let queued = f.submit("queued", Kind::Transcribe, 10).await;
    let done = f.submit("done", Kind::Transcribe, 10).await;
    f.jobs
        .cancel("alice", CancelRequest::new(cancelled.clone()))
        .await
        .unwrap();
    f.jobs.finish(&cancelled, Ok(output())).await.unwrap();
    f.jobs.finish(&done, Ok(output())).await.unwrap();
    f.store
        .lock()
        .unwrap()
        .connection()
        .execute("UPDATE jobs SET status='running' WHERE id=?1", [&running])
        .unwrap();
    f.jobs.shutdown().await.unwrap();
    let replacement = f.replacement();
    replacement.startup().await.unwrap();
    assert_eq!(
        f.status(&running).await.failure.unwrap().code,
        "module_restarted"
    );
    assert_eq!(f.status(&cancelled).await.status, JobStatus::Cancelled);
    assert_eq!(f.status(&queued).await.status, JobStatus::Queued);
    assert_eq!(f.status(&done).await.status, JobStatus::Done);
    let once = f.snapshot();
    replacement.shutdown().await.unwrap();
    f.replacement().startup().await.unwrap();
    assert_eq!(f.snapshot(), once);
}

#[tokio::test]
async fn deadline_timer_includes_queue_time_and_is_consumed() {
    let f = Fixture::new(LaneOptions::default(), false);
    f.now(50);
    let id = f
        .jobs
        .submit(
            "alice",
            request("deadline", Kind::Transcribe, 10).with_deadline_ms(100),
        )
        .await
        .unwrap()
        .job_id;
    assert_eq!(f.jobs.next_timer_ms().await.unwrap(), Some(150));
    f.now(149);
    f.jobs.fire_timer(149).await.unwrap();
    assert_eq!(f.status(&id).await.status, JobStatus::Queued);
    f.now(150);
    f.jobs.fire_timer(150).await.unwrap();
    assert_eq!(
        f.status(&id).await.failure.unwrap().code,
        "deadline_exceeded"
    );
    // Only the ended job's own deletion is left.
    assert_eq!(f.jobs.next_timer_ms().await.unwrap(), Some(150 + DAY_MS));
}

#[tokio::test]
async fn a_result_that_comes_at_the_deadline_is_late_even_before_the_timer_fires() {
    for (now, expected) in [(99, None), (100, Some("deadline_exceeded"))] {
        let f = Fixture::new(LaneOptions::default(), false);
        let request = request("deadline", Kind::Transcribe, 10).with_deadline_ms(100);
        let id = f.jobs.submit("alice", request).await.unwrap().job_id;
        f.now(now);
        f.jobs.finish(&id, Ok(output())).await.unwrap();
        let failure = f.status(&id).await.failure;
        assert_eq!(failure.map(|failure| failure.code).as_deref(), expected);
        let result = f.jobs.result("alice", ResultRequest::new(id)).await;
        assert_eq!(result.is_ok(), expected.is_none());
    }
}

#[tokio::test]
async fn input_objects_are_pinned_at_acceptance_and_released_at_first_terminal_status() {
    let f = Fixture::new(LaneOptions::default(), false);
    let bytes = wav(10);
    let value = media(&bytes);
    let upload = f
        .objects
        .upload_begin(
            "alice",
            UploadBeginRequest::new(value.mime.clone(), value.bytes, value.sha256.clone()),
        )
        .await
        .unwrap()
        .upload_id;
    f.objects
        .upload_append_framed(
            "alice",
            UploadAppendHead {
                upload_id: upload.clone(),
                offset: 0,
            },
            &bytes,
        )
        .await
        .unwrap();
    f.objects
        .upload_commit("alice", UploadCommitRequest::new(upload.clone()))
        .await
        .unwrap();
    let mut req = request("object", Kind::Transcribe, 10);
    if let JobInput::Transcribe(input) = &mut req.input {
        input.audio.data = None;
        input.audio.object_id = Some(upload.clone());
    }
    let id = f.jobs.submit("alice", req).await.unwrap().job_id;
    f.now(3_600_000);
    f.objects.fire_timer(f.clock.now_ms()).await.unwrap();
    assert!(f
        .objects
        .resolve_input(
            "alice",
            &MediaValue::new(value.mime, value.bytes, value.sha256).with_object_id(upload),
            "input.audio"
        )
        .await
        .is_ok());
    f.jobs
        .cancel("alice", CancelRequest::new(id.clone()))
        .await
        .unwrap();
    let before = f.snapshot();
    f.now(3_601_000);
    f.jobs.finish(&id, Ok(output())).await.unwrap();
    assert_eq!(f.snapshot(), before);
    assert_eq!(f.objects.next_timer_ms().await.unwrap(), Some(7_200_000));
}

#[tokio::test]
async fn acceptance_rechecks_objects_after_admission_and_rolls_back_all_pins_on_refusal() {
    for changed_fact in [None, Some("mime"), Some("bytes"), Some("sha256")] {
        let mut f = Fixture::new(LaneOptions::default(), false);
        f.engines[2].local = false;
        let mut values = Vec::new();
        for bytes in [b"first".as_slice(), b"second".as_slice()] {
            let mut value = media(bytes);
            value.mime = "image/png".into();
            let id = f
                .objects
                .upload_begin(
                    "alice",
                    UploadBeginRequest::new(value.mime.clone(), value.bytes, value.sha256.clone()),
                )
                .await
                .unwrap()
                .upload_id;
            f.objects
                .upload_append_framed(
                    "alice",
                    UploadAppendHead {
                        upload_id: id.clone(),
                        offset: 0,
                    },
                    bytes,
                )
                .await
                .unwrap();
            f.objects
                .upload_commit("alice", UploadCommitRequest::new(id.clone()))
                .await
                .unwrap();
            value.data = None;
            value.object_id = Some(id);
            values.push(value);
        }
        // Keep the first object alive so pinning it succeeds before the second
        // object fails its post-admission check. Both pins must still roll back.
        f.objects
            .reference_for_job("alice", values[0].object_id.as_deref().unwrap(), "keeper")
            .await
            .unwrap();
        let router = Arc::new(MutatingRouter {
            store: f.store.clone(),
            objects: f.objects.clone(),
            clock: f.clock.clone(),
            object: values[1].clone(),
            changed_fact,
            admitted: Mutex::default(),
            releases: Mutex::default(),
        });
        let owner = Arc::new(concurrency::Tracking::default());
        f.jobs = Jobs::new(
            f.store.clone(),
            f.clock.clone(),
            f.engines.clone(),
            f.options.clone(),
            f.objects.clone(),
            router.clone(),
            None,
        )
        .with_budget(Budget::new(owner.clone()), owner.clone());
        let request = SubmitRequest::new(
            "post-admission-check".into(),
            Kind::Image,
            JobInput::Image(
                ImageInput::new("shape".into())
                    .with_size("small".into())
                    .with_references(values),
            ),
            "image".into(),
        )
        .with_decision_id("decision".into());
        let error = f.jobs.submit("alice", request).await.unwrap_err();
        assert_eq!(*owner.releases.lock().unwrap(), ["hold-0"]);
        assert_eq!(
            error.code,
            if changed_fact.is_some() {
                "object_mismatch"
            } else {
                "unknown_object"
            }
        );
        if changed_fact.is_some() {
            assert_eq!(error.detail.members["field"], "input.references[1]");
        }
        let store = f.store.lock().unwrap();
        assert_eq!(
            store
                .connection()
                .query_row("SELECT count(*) FROM jobs", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            0
        );
        assert_eq!(
            store
                .connection()
                .query_row("SELECT count(*) FROM object_job_references", [], |row| row
                    .get::<_, i64>(
                    0
                ))
                .unwrap(),
            1
        );
        let admitted = router.admitted.lock().unwrap();
        let releases = router.releases.lock().unwrap();
        assert_eq!(admitted.len(), 1);
        assert_eq!(releases.len(), 1);
        assert_eq!(releases[0].kind, ObserveKind::RunFinished);
        assert_eq!(
            releases[0].admission_id.as_deref(),
            Some(admitted[0].admission_id.as_str())
        );
        assert_eq!(
            releases[0].event_id,
            format!("{}/finished", admitted[0].admission_id)
        );
    }
}

#[tokio::test]
async fn admission_work_reports_lifecycle_and_lapse_stops_running_work_without_rewriting_terminal()
{
    let f = Fixture::new(LaneOptions::default(), true);
    assert_eq!(
        f.jobs.admission_state("missing").await.unwrap(),
        AdmissionState::Missing
    );
    let id = f.submit("lapse-running", Kind::Image, 0).await;
    f.jobs.settle().await.unwrap();
    assert_eq!(
        f.jobs.admission_state(&id).await.unwrap(),
        AdmissionState::Running
    );
    let lapsed = Failure::new(
        "routing_refused".into(),
        RefusalClass::Transient,
        "routing admission expired after a refusal".into(),
    )
    .with_detail([("routing_code".into(), "account_hold".into())].into());
    f.jobs.fail_admission(&id, lapsed.clone()).await.unwrap();
    assert_eq!(
        f.jobs.admission_state(&id).await.unwrap(),
        AdmissionState::Terminal
    );
    assert_eq!(f.status(&id).await.failure, Some(lapsed.clone()));
    assert!(f.jobs.0.tasks.lock().unwrap().is_empty());
    let cancelled = f.submit("lapse-cancelled", Kind::Image, 0).await;
    f.jobs
        .cancel("alice", CancelRequest::new(cancelled.clone()))
        .await
        .unwrap();
    f.jobs.fail_admission(&cancelled, lapsed).await.unwrap();
    assert_eq!(f.status(&cancelled).await.status.as_str(), "cancelled");
    assert!(f.status(&cancelled).await.failure.is_none());
    let queued = Fixture::new(LaneOptions::default(), false);
    let id = queued.submit("lapse-queued", Kind::Image, 0).await;
    assert_eq!(
        queued.jobs.admission_state(&id).await.unwrap(),
        AdmissionState::Queued
    );
    queued
        .jobs
        .fail_admission(
            &id,
            Failure::new(
                "admission_lapsed".into(),
                RefusalClass::Transient,
                "routing admission expired".into(),
            ),
        )
        .await
        .unwrap();
    assert_eq!(
        queued.status(&id).await.failure.unwrap().code,
        "admission_lapsed"
    );
}
