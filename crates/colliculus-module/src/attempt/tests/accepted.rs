//! Jobs that a provider has accepted go on after a restart, without routing's permission
//! and after a night in which the computer slept. All others end as they always did.

use super::*;
use colliculus_engines::engine::CancelSlot;
use std::{
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};
use tokio::sync::Notify;

const REFERENCE: &str = r#"{"id":"vendor-job","ask":"https://vendor.invalid/vendor-job"}"#;
const LIMIT_MS: u64 = 30 * 60 * 1_000;
/// Ten minutes, and one for the pause before the first question.
const AFTER_WAKING_MS: u64 = 11 * 60 * 1_000;

/// A provider that accepts a job and works on it until the test says how it ended.
struct Vendor {
    /// Whether the job can be asked about later.
    gives_reference: bool,
    orders: AtomicUsize,
    /// The saved reference and the size of the media of each attempt that went on.
    questions: Mutex<Vec<(String, usize)>>,
    cancels: Arc<AtomicUsize>,
    accepted: Notify,
    over: Notify,
    end: Mutex<Option<Result<JobOutput, EngineFailure>>>,
}

impl Vendor {
    fn new(gives_reference: bool) -> Arc<Self> {
        Arc::new(Self {
            gives_reference,
            orders: AtomicUsize::new(0),
            questions: Mutex::default(),
            cancels: Arc::default(),
            accepted: Notify::new(),
            over: Notify::new(),
            end: Mutex::default(),
        })
    }

    async fn has_the_job(&self) {
        tokio::time::timeout(Duration::from_secs(5), self.accepted.notified())
            .await
            .expect("the provider never got a request");
    }

    fn end(&self, end: Result<JobOutput, EngineFailure>) {
        *self.end.lock().unwrap() = Some(end);
        self.over.notify_one();
    }

    fn cancels(&self) -> usize {
        self.cancels.load(Ordering::SeqCst)
    }

    fn orders(&self) -> usize {
        self.orders.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Engine for Vendor {
    async fn decoded_duration_ms(&self, request: &EngineRequest) -> Result<u64, Refusal> {
        Ok(request.decoded_duration_ms)
    }

    fn time_limit(&self, _: &EngineRequest) -> Option<Duration> {
        Some(Duration::from_millis(LIMIT_MS))
    }

    async fn run_with_cancel(
        &self,
        request: EngineRequest,
        slot: &CancelSlot,
    ) -> Result<EngineReport, Refusal> {
        let job = request.vendor_job.as_ref().unwrap();
        match job.saved() {
            Some(saved) => {
                let question = (saved.to_owned(), request.media.len());
                self.questions.lock().unwrap().push(question);
            }
            None => {
                self.orders.fetch_add(1, Ordering::SeqCst);
            }
        }
        let cancels = self.cancels.clone();
        slot.register(async move {
            cancels.fetch_add(1, Ordering::SeqCst);
            Ok(())
        });
        if self.gives_reference && job.saved().is_none() {
            job.save(REFERENCE).unwrap();
        }
        self.accepted.notify_one();
        self.over.notified().await;
        let end = self.end.lock().unwrap().take().unwrap();
        if end.is_ok() {
            slot.take();
        }
        Ok(EngineReport::new(
            end,
            None,
            Some("vendor-job".into()),
            request.decoded_duration_ms,
        ))
    }
}

fn text() -> Result<JobOutput, EngineFailure> {
    Ok(serde_json::from_value(transcript("made meanwhile")).unwrap())
}

fn refused(outcome: ClassifiedOutcome) -> Result<JobOutput, EngineFailure> {
    Err(EngineFailure::Classified {
        outcome,
        message: "fixture".into(),
        provider_code: None,
        retry_after_ms: None,
    })
}

async fn started(vendor: &Arc<Vendor>) -> (Fixture, String) {
    let f = Fixture::new(vendor.clone(), "openai", false, Config::default()).await;
    let id = f.submit().await;
    vendor.has_the_job().await;
    (f, id)
}

/// Ends this process and starts the next one on the same store.
async fn restart(f: Fixture, vendor: &Arc<Vendor>, void: i64) -> Fixture {
    f.services.jobs.shutdown().await.unwrap();
    f.services.usage.shutdown().await.unwrap();
    f.services.routing.shutdown().await.unwrap();
    let Fixture {
        services,
        store,
        peer,
        vault,
        directory,
        routing_fake,
        inventory,
        trust,
    } = f;
    drop((services, store));
    let store = Store::open(directory.path().join("media.sqlite")).unwrap();
    store
        .connection()
        .execute("UPDATE usage_feed_identity SET unfinished_void=?1", [void])
        .unwrap();
    let store = Arc::new(Mutex::new(store));
    let config = Config::default();
    let clock: Arc<dyn Clock> = Arc::new(PeerClock(peer.clone()));
    let fact = Fact::new(
        Kind::Transcribe,
        "openai".into(),
        "fixture-model".into(),
        false,
        vec!["audio/wav".into()],
        LatencyClass::Batch,
    )
    .with_max_duration_ms(2_000);
    let (rows, bases) = colliculus_engines::rows::synthetic_inventory(std::slice::from_ref(&fact));
    let catalog = crate::service::fake::synthetic_catalog(store.clone(), &rows, bases.as_ref());
    let services = assemble(AssemblyInputs {
        voice_front: None,
        stream_engines: None,
        store: store.clone(),
        clock: clock.clone(),
        routing: Arc::new(routing_fake.clone().client()),
        vault: Arc::new(ScopedVault::new(vault.clone())),
        inventory: inventory.clone(),
        context: Arc::new(crate::context::with_inputs(
            Arc::new(RecordingContextInputs::new()),
            clock,
            &config,
        )),
        engines: [(
            (Kind::Transcribe, "openai".into(), "fixture-model".into()),
            vendor.clone() as Arc<dyn Engine>,
        )]
        .into(),
        rows,
        catalog,
        facts: vec![fact],
        config,
    })
    .unwrap();
    services.routing.role_describe().await.unwrap();
    services.jobs.startup().await.unwrap();
    services.usage.startup().await.unwrap();
    services.routing.startup().await.unwrap();
    services.objects.startup().await.unwrap();
    services.usage.recovery_finished().await.unwrap();
    Fixture {
        services,
        store,
        peer,
        vault,
        directory,
        routing_fake,
        inventory,
        trust,
    }
}

async fn ended(f: &Fixture, id: &str) -> StatusAnswer {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            f.settle().await;
            let status = f.status(id).await;
            if !matches!(status.status, JobStatus::Queued | JobStatus::Running) {
                return status;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the job never ended")
}

fn cap_database(db: &rusqlite::Connection, spare_pages: i64) {
    let pages: i64 = db
        .pragma_query_value(None, "page_count", |row| row.get(0))
        .unwrap();
    db.pragma_update(None, "max_page_count", pages + spare_pages)
        .unwrap();
}

fn disk_full_entry(started: cortexkit_causes::Started) -> Value {
    use rusqlite::{ffi, Error};
    let error = Error::SqliteFailure(ffi::Error::new(ffi::SQLITE_FULL), None);
    let mut cause = cortexkit_store::sqlite_error_cause(&error, "colliculus");
    cause.started = Some(started);
    json!(cause)
}

#[tokio::test]
async fn disk_full_refuses_a_submit_with_the_shared_cause() {
    let engine = Arc::new(ScriptedEngine::new());
    let f = Fixture::new(engine, "openai", true, Config::default()).await;
    let handler = crate::service::Handler::new(f.services.clone());
    handler.recover().await.unwrap();
    {
        let store = f.store.lock().unwrap();
        let db = store.connection();
        // Make even the first job insert need new pages, regardless of how much
        // room the migrations left inside the existing pages.
        db.execute_batch(
            "CREATE TABLE fill_on_submit (data BLOB);
             CREATE TRIGGER fill_on_submit BEFORE INSERT ON jobs BEGIN
                 INSERT INTO fill_on_submit VALUES (zeroblob(1048576));
             END;",
        )
        .unwrap();
        cap_database(db, 0);
    }
    let body = serde_json::to_vec(&json!({"method":"media.submit", "params":request()})).unwrap();
    let subc_client_rs::HandlerOutcome::ErrorWithDetail {
        code,
        message,
        detail,
    } = handler.request_as("alice", &body).await
    else {
        panic!("expected a storage refusal");
    };
    assert_eq!(code, "job_store_unavailable");
    assert_eq!(message, "job store unavailable");
    assert_eq!(detail["class"], "transient");
    assert_eq!(detail["reason"], "disk_full");
    let started = cortexkit_causes::Started::from(cortexkit_causes::Started::NO);
    assert_eq!(detail["causes"], json!([disk_full_entry(started)]));
    handler.shutdown().await.unwrap();
}

#[tokio::test]
async fn disk_full_storing_an_accepted_jobs_result_is_kept_in_the_failure() {
    let vendor = Vendor::new(true);
    let f = Fixture::new(vendor.clone(), "openai", false, Config::default()).await;
    let handler = crate::service::Handler::new(f.services.clone());
    handler.recover().await.unwrap();
    let id = f.submit().await;
    vendor.has_the_job().await;
    assert_eq!(f.status(&id).await.status, JobStatus::Running);
    {
        let store = f.store.lock().unwrap();
        // Leave room to write a small failure and usage entry, but not the
        // oversized transcript, which must be saved as an object.
        cap_database(store.connection(), 8);
    }
    let text = "a".repeat(cortexkit_role_media::MESSAGE_MAX);
    vendor.end(Ok(serde_json::from_value(transcript(&text)).unwrap()));
    let stored = ended(&f, &id).await;
    assert_eq!(stored.status, JobStatus::Failed);
    let failure = stored.failure.unwrap();
    assert_eq!(failure.code, "object_store_unavailable");
    assert_eq!(failure.detail.as_ref().unwrap()["reason"], "disk_full");

    let body =
        serde_json::to_vec(&json!({"method":"media.status", "params":{"job_id":id}})).unwrap();
    let subc_client_rs::HandlerOutcome::Response(reply) = handler.request_as("alice", &body).await
    else {
        panic!("expected the stored failure in the status answer");
    };
    let answer = &serde_json::from_slice::<Value>(&reply).unwrap()["result"];
    let started = cortexkit_causes::Started::from(cortexkit_causes::Started::UNKNOWN);
    assert_eq!(answer["failure"], json!(failure));
    assert_eq!(answer["causes"], json!([disk_full_entry(started)]));
    handler.shutdown().await.unwrap();
}

fn reports(f: &Fixture) -> Vec<String> {
    f.observations()
        .iter()
        .map(|report| report["kind"].as_str().unwrap().to_owned())
        .collect()
}

fn admissions(f: &Fixture) -> usize {
    let calls = f.peer.calls();
    calls
        .iter()
        .filter(|(method, _)| method == "route.account_for")
        .count()
}

#[tokio::test]
async fn an_accepted_job_goes_on_after_a_restart_an_update_and_in_an_older_copy() {
    // What the store says about its unfinished work: nothing, that it is an older copy,
    // or that an update raised it.
    for void in [0, 1, 2] {
        let vendor = Vendor::new(true);
        let (f, id) = started(&vendor).await;
        f.peer.advance_clock(1_000);
        let f = restart(f, &vendor, void).await;
        assert_eq!(vendor.cancels(), 0, "the next start needs the job");
        assert_eq!(f.status(&id).await.status, JobStatus::Running);

        f.settle().await;
        vendor.has_the_job().await;
        assert_eq!(f.status(&id).await.status, JobStatus::Running);
        assert_eq!(
            *vendor.questions.lock().unwrap(),
            [(REFERENCE.to_owned(), 0)],
            "the recording isn't sent again"
        );
        vendor.end(text());
        assert_eq!(ended(&f, &id).await.status, JobStatus::Done);
        assert_eq!(vendor.orders(), 1);
        assert_eq!(admissions(&f), 1);
        let kinds = reports(&f);
        assert_eq!(kinds.first().map(String::as_str), Some("admission_started"));
        assert_eq!(kinds.iter().filter(|k| *k == "run_finished").count(), 1);

        let entries = f.entries().await;
        assert_eq!(entries["entries"].as_array().unwrap().len(), 1);
        let record = &entries["entries"][0]["record"];
        assert_eq!(record["record_id"], format!("{id}/1"));
        assert_eq!(record["status"], "done");
        assert_eq!(record["started_at_ms"], 0);
        assert_eq!(record["finished_at_ms"], 1_000);
        assert_eq!(record["credential_ref"], "fixture-credential");
        assert_eq!(record["vendor_request_id"], "vendor-job");
    }
}

#[tokio::test]
async fn resumed_job_keeps_its_original_deadline_after_the_admission_lapses() {
    let vendor = Vendor::new(true);
    let f = Fixture::new(vendor.clone(), "openai", false, Config::default()).await;
    f.peer.set_admission_ttl_ms(50);
    let id = f
        .services
        .jobs
        .submit("alice", request().with_deadline_ms(100))
        .await
        .unwrap()
        .job_id;
    vendor.has_the_job().await;

    f.peer.advance_clock(60);
    let f = restart(f, &vendor, 0).await;
    f.settle().await;
    assert_eq!(f.status(&id).await.status, JobStatus::Running);
    assert_eq!(admissions(&f), 1);
    assert_eq!(reports(&f), ["admission_started"]);

    f.peer.advance_clock(40);
    f.services.jobs.fire_timer(100).await.unwrap();
    assert_eq!(
        ended(&f, &id).await.failure.unwrap().code,
        "deadline_exceeded"
    );
    assert_eq!(vendor.orders(), 1);
    assert_eq!(admissions(&f), 1);
    let entries = f.entries().await;
    assert_eq!(entries["entries"].as_array().unwrap().len(), 1);
    assert_eq!(
        entries["entries"][0]["record"]["record_id"],
        format!("{id}/1")
    );
    let reports = f.observations();
    assert_eq!(reports.len(), 2);
    assert_eq!(reports[1]["kind"], "run_finished");
    assert_eq!(reports[1]["admission_id"], format!("{id}/1"));
}

#[tokio::test]
async fn without_a_reference_a_restart_ends_the_job_and_tells_the_provider_to_stop() {
    let vendor = Vendor::new(false);
    let (f, id) = started(&vendor).await;
    let f = restart(f, &vendor, 0).await;
    assert_eq!(vendor.cancels(), 1);
    let failure = f.status(&id).await.failure.unwrap();
    assert_eq!(failure.code, "module_restarted");
    f.settle().await;
    assert!(vendor.questions.lock().unwrap().is_empty());
    assert_eq!(f.entries().await["entries"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn a_job_cancelled_right_after_the_start_still_gets_its_usage_entry() {
    let vendor = Vendor::new(true);
    let (f, id) = started(&vendor).await;
    let f = restart(f, &vendor, 0).await;
    let request = CancelRequest::new(id.clone());
    let answer = f.services.jobs.cancel("alice", request).await.unwrap();
    assert_eq!(answer.status, JobStatus::Cancelled);
    f.settle().await;
    assert!(vendor.questions.lock().unwrap().is_empty());
    let entries = f.entries().await;
    assert_eq!(entries["entries"].as_array().unwrap().len(), 1);
    assert_eq!(entries["entries"][0]["record"]["status"], "cancelled");
}

#[tokio::test]
async fn a_silent_vault_is_asked_again_after_the_start_and_a_missing_key_ends_the_job() {
    let vendor = Vendor::new(true);
    let (f, id) = started(&vendor).await;
    f.vault.script(
        "fixture-credential",
        vec![VaultReply::Error(CredentialErrorClass::Unavailable)],
    );
    let f = restart(f, &vendor, 0).await;
    f.settle().await;
    assert_eq!(f.status(&id).await.status, JobStatus::Running);
    // The script is used up, so the vault says now that it has no such key.
    f.advance_jobs(5_000).await;
    let failure = ended(&f, &id).await.failure.unwrap();
    assert_eq!(failure.code, "credential_unavailable");
    assert_eq!(failure.class, RefusalClass::Permanent);
    assert!(vendor.questions.lock().unwrap().is_empty());
    assert_eq!(f.entries().await["entries"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn a_permission_that_runs_out_ends_only_a_job_that_no_provider_has() {
    for accepted in [true, false] {
        let vendor = Vendor::new(accepted);
        let f = Fixture::new(vendor.clone(), "openai", false, Config::default()).await;
        f.peer.set_admission_ttl_ms(1_000);
        f.peer.refuse_renewals(true);
        let id = f.submit().await;
        vendor.has_the_job().await;
        for now in [500, 1_000] {
            f.peer.advance_clock(500);
            f.services.routing.fire_timer(now).await.unwrap();
        }
        f.settle().await;
        let asked = admissions(&f);
        assert_eq!(asked, 2, "one admission and one refused renewal");
        if !accepted {
            assert_eq!(f.status(&id).await.status, JobStatus::Failed);
            f.services.jobs.shutdown().await.unwrap();
            assert_eq!(vendor.cancels(), 1);
            continue;
        }
        assert_eq!(f.status(&id).await.status, JobStatus::Running);
        assert_eq!(reports(&f), ["admission_started"]);
        f.peer.advance_clock(60_000);
        f.settle().await;
        assert_eq!(admissions(&f), asked, "nothing renews it any more");

        vendor.end(text());
        assert_eq!(ended(&f, &id).await.status, JobStatus::Done);
        f.settle().await;
        let finished = reports(&f)
            .iter()
            .filter(|kind| *kind == "run_finished")
            .count();
        assert_eq!(finished, 1);
    }
}

#[tokio::test]
async fn routing_hears_of_a_refused_key_at_a_question_but_not_of_a_limit_for_questions() {
    for (outcome, code, kinds) in [
        (
            ClassifiedOutcome::CredentialInvalid,
            "credential_invalid",
            vec!["admission_started", "credential_refused", "run_finished"],
        ),
        (
            ClassifiedOutcome::RateLimited,
            "vendor_rate_limited",
            vec!["admission_started", "run_finished"],
        ),
    ] {
        let vendor = Vendor::new(true);
        let (f, id) = started(&vendor).await;
        let f = restart(f, &vendor, 0).await;
        f.settle().await;
        vendor.has_the_job().await;
        vendor.end(refused(outcome));
        assert_eq!(ended(&f, &id).await.failure.unwrap().code, code);
        f.settle().await;
        assert_eq!(reports(&f), kinds);
        for report in f.observations() {
            assert_eq!(report["admission_id"], format!("{id}/1"));
        }
        f.services.jobs.shutdown().await.unwrap();
        assert_eq!(vendor.cancels(), 1, "nobody waits for the work any more");
    }
}

#[tokio::test]
async fn an_engines_own_limit_holds_and_a_night_asleep_leaves_time_to_ask() {
    for sleeps in [false, true] {
        let vendor = Vendor::new(true);
        let (f, id) = started(&vendor).await;
        f.settle().await;
        let due = f.services.jobs.next_timer_ms().await.unwrap();
        assert_eq!(due, Some(LIMIT_MS));
        if sleeps {
            f.advance_jobs(8 * 60 * 60 * 1_000).await;
            assert_eq!(f.status(&id).await.status, JobStatus::Running);
            f.advance_jobs(AFTER_WAKING_MS - 1).await;
            assert_eq!(f.status(&id).await.status, JobStatus::Running);
            f.advance_jobs(1).await;
        } else {
            f.advance_jobs(LIMIT_MS).await;
        }
        let failure = f.status(&id).await.failure.unwrap();
        assert_eq!(failure.code, "vendor_unavailable");
        assert_eq!(failure.detail.unwrap()["reason"], "timed_out");
        f.services.jobs.shutdown().await.unwrap();
        assert_eq!(vendor.cancels(), 1);
    }
}

#[test]
fn a_job_says_whose_fault_a_failed_connection_was() {
    use colliculus_engines::engine::Fault;
    let error = EngineFailure::NoConnection(Fault::ProxyUnreachable);
    let failure = crate::attempt::outcome::job_failure(&error);
    assert_eq!(failure.code, "vendor_unavailable");
    assert_eq!(failure.detail.unwrap()["reason"], "proxy_unreachable");
}
