//! A job's money question is kept with the job, because the key that pays may be
//! known only after a restart.

use super::*;
use cortexkit_role_budget::{Period, ReleaseReply, Scope, SpendLimit, Verdict, VerdictRequest};
use std::time::Duration;

const HOUR_MS: u64 = 60 * 60 * 1000;

/// A Spending Tracker that gives these answers one after another.
#[derive(Default)]
struct Tracker {
    answers: Mutex<Vec<Result<Verdict, budget::Unanswered>>>,
    asked: Mutex<Vec<VerdictRequest>>,
    releases: Mutex<Vec<String>>,
    released: Notify,
    replaced: AtomicBool,
    verdict_answer: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    release_answer: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
}

impl Tracker {
    fn next(&self, answer: Result<Verdict, budget::Unanswered>) {
        self.answers.lock().unwrap().push(answer);
    }
}

#[async_trait]
impl budget::Owner for Tracker {
    async fn verdict(
        &self,
        request: VerdictRequest,
        _: Option<&Hold>,
    ) -> Result<budget::LimitVerdict<Verdict>, budget::Unanswered> {
        self.asked.lock().unwrap().push(request);
        let held = self.verdict_answer.lock().unwrap().take();
        if let Some(held) = held {
            held.await.unwrap();
        }
        self.answers
            .lock()
            .unwrap()
            .remove(0)
            .map(budget::LimitVerdict::legacy)
    }

    async fn verdict_for(
        &self,
        request: VerdictRequest,
        hold: Option<&Hold>,
        expected_owner: Option<&str>,
    ) -> Result<budget::LimitVerdict<Verdict>, budget::Unanswered> {
        if self.replaced.load(Ordering::SeqCst) {
            if expected_owner.is_some_and(|owner| owner != "replacement-tracker") {
                return Err(budget::Unanswered::OtherOwner);
            }
            let mut answer = self.verdict(request, hold).await?;
            answer.owner = "replacement-tracker".into();
            Ok(answer)
        } else {
            self.verdict(request, hold).await
        }
    }

    async fn release(
        &self,
        hold: &Hold,
        _: budget::ReleaseUse,
    ) -> Result<ReleaseReply, budget::Unanswered> {
        if self.replaced.load(Ordering::SeqCst) && hold.owner != "replacement-tracker" {
            return Err(budget::Unanswered::OtherOwner);
        }
        self.releases.lock().unwrap().push(hold.id.clone());
        self.released.notify_one();
        let held = self.release_answer.lock().unwrap().take();
        if let Some(held) = held {
            held.await.unwrap();
        }
        Ok(ReleaseReply::new(true))
    }
}

#[tokio::test(start_paused = true)]
async fn budget_owner_swap_job_key_check_stops_before_a_new_verdict() {
    for (first, bound) in [
        (Verdict::allow_with_hold("first-hold", HOUR_MS), true),
        (Verdict::allow(), false),
    ] {
        let f = Fixture::new(LaneOptions::default(), false);
        let folder = tempfile::tempdir().unwrap();
        let tracker = Arc::new(Tracker::default());
        tracker.next(Ok(first));
        let jobs = started(&f, &folder.path().join("media.sqlite"), &tracker);
        let id = submit(&jobs).await;

        tracker.replaced.store(true, Ordering::SeqCst);
        tracker.next(Ok(Verdict::allow_with_hold("new-hold", HOUR_MS)));
        let checked = check(&jobs, &id).check("chosen-key").await;
        if bound {
            let failure = checked.unwrap_err();
            assert_eq!(failure.code, "spend_check_unavailable");
            assert_eq!(money(&jobs, &id).1.as_deref(), Some("first-hold"));
            jobs.finish(&id, Err(failure)).await.unwrap();
            assert!(tracker.releases.lock().unwrap().is_empty());
            assert_eq!(tracker.asked.lock().unwrap().len(), 1);
        } else {
            assert!(
                checked.unwrap(),
                "an allowance without a hold binds nothing"
            );
            assert_eq!(tracker.asked.lock().unwrap().len(), 2);
        }
    }
}

/// What a job costs. It changes with every look.
#[derive(Default)]
struct RisingPrice(AtomicU64);
impl BatchEstimator for RisingPrice {
    fn estimate(
        &self,
        _: &Engine,
        _: &SubmitRequest,
        _: Option<u64>,
    ) -> Result<Option<u64>, Refusal> {
        Ok(Some(41 + self.0.fetch_add(1, Ordering::SeqCst)))
    }
}

struct Admitting;
#[async_trait]
impl RoutingService for Admitting {
    async fn account_for(&self, request: AccountForRequest) -> Result<AccountForAnswer, Refusal> {
        Ok(serde_json::from_value(json!({
            "admission":{"id":request.admission_id,"state":"active"},
            "account":{"provider":request.provider,"account_id":"fixture-account","credential_id":"chosen-key","method":"api_key"},
            "pin":{"id":"fixture-pin","generation":1,"affinity_expires_at_ms":HOUR_MS,"admission_valid_until_ms":HOUR_MS,"lease_valid_until_ms":HOUR_MS,"mode":"admit"},
            "reason":{"code":"headroom","decision_id":"fixture-decision","policy_version":"1","quota_age_band":"fresh"}
        }))
        .unwrap())
    }
}

/// A lane without a runner, so that its jobs stay queued.
fn started(f: &Fixture, path: &std::path::Path, tracker: &Arc<Tracker>) -> Jobs {
    let mut store = Store::open(path).unwrap();
    store.migrate(MIGRATIONS).unwrap();
    store.migrate(crate::objects::migrations()).unwrap();
    store.migrate(crate::routing::migrations()).unwrap();
    store.migrate(crate::usage::migrations()).unwrap();
    let store = Arc::new(Mutex::new(store));
    let engines = f.engines.iter().cloned().map(|mut engine| {
        engine.local = false;
        engine
    });
    Jobs::new(
        store.clone(),
        f.clock.clone(),
        engines.collect(),
        f.options.clone(),
        Arc::new(Objects::new(store, f.clock.clone())),
        Arc::new(Admitting),
        None,
    )
    .with_budget(
        Budget::new(tracker.clone()),
        Arc::new(RisingPrice::default()),
    )
}

async fn submit(jobs: &Jobs) -> String {
    let job =
        request("fixture-job", Kind::Transcribe, 10).with_decision_id("fixture-decision".into());
    let attribution = Attribution {
        agent_id: Some("stamped-agent".into()),
        project_id: Some("stamped-project".into()),
        caller: None,
    };
    let answer = jobs.submit_from_route("alice", job, None, attribution);
    answer.await.unwrap().job_id
}

fn check(jobs: &Jobs, id: &str) -> Arc<dyn KeyCheck> {
    let job = jobs.load(id).unwrap().unwrap();
    job.key_check.expect("a job with a question of its own")
}

fn money(jobs: &Jobs, id: &str) -> (Option<String>, Option<String>) {
    let row = jobs.row(
        "SELECT budget_request_id,budget_hold_id FROM jobs WHERE id=?1",
        [id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    );
    row.unwrap().unwrap()
}

#[tokio::test]
async fn the_question_of_a_queued_job_is_repeated_word_for_word_after_a_restart() {
    // The first answer may have brought no hold, or there was none at all.
    for first in [
        Ok(Verdict::allow()),
        Err(budget::Unanswered::Unavailable),
        Ok(Verdict::allow_with_hold("key-hold", HOUR_MS)),
    ] {
        let f = Fixture::new(LaneOptions::default(), false);
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("media.sqlite");
        let tracker = Arc::new(Tracker::default());
        tracker.next(first);
        let jobs = started(&f, &path, &tracker);
        let id = submit(&jobs).await;
        drop(jobs);

        let jobs = started(&f, &path, &tracker);
        tracker.next(Ok(Verdict::allow_with_hold("key-hold", HOUR_MS)));
        assert!(check(&jobs, &id).check("chosen-key").await.unwrap());
        let asked = tracker.asked.lock().unwrap().clone();
        assert_eq!(asked[0].credential_id, None);
        assert_eq!(asked[0].agent_id.as_deref(), Some("stamped-agent"));
        assert_eq!(
            asked[1],
            asked[0].clone().with_credential_id("chosen-key"),
            "nothing but the key is new"
        );
        assert_eq!(
            money(&jobs, &id),
            (Some(asked[0].request_id.clone()), Some("key-hold".into()))
        );
    }
}

#[tokio::test]
async fn a_refusal_for_the_chosen_key_ends_the_job_and_then_gives_its_hold_back() {
    let f = Fixture::new(LaneOptions::default(), false);
    let folder = tempfile::tempdir().unwrap();
    let tracker = Arc::new(Tracker::default());
    tracker.next(Ok(Verdict::allow_with_hold("first-hold", HOUR_MS)));
    let jobs = started(&f, &folder.path().join("media.sqlite"), &tracker);
    let id = submit(&jobs).await;
    let limit = SpendLimit::new(Scope::SignIn, Period::Month, 10, 10, HOUR_MS);
    tracker.next(Ok(Verdict::Refuse {
        limit: limit.with_id("chosen-key"),
    }));
    let failure = check(&jobs, &id).check("chosen-key").await.unwrap_err();
    assert_eq!(failure.code, "spend_limit_reached");
    assert_eq!(failure.message, budget::KEY_LIMIT_SENTENCE);
    assert_eq!(failure.detail.as_ref().unwrap()["id"], "chosen-key");
    assert_eq!(failure.detail.as_ref().unwrap()["reason"], "limit_reached");
    assert!(tracker.releases.lock().unwrap().is_empty());
    jobs.finish(&id, Err(failure)).await.unwrap();
    assert_eq!(*tracker.releases.lock().unwrap(), ["first-hold"]);
}

#[tokio::test(start_paused = true)]
async fn spend_unsettled_key_check_ends_when_the_admission_expires() {
    let f = Fixture::new(LaneOptions::default(), false);
    let folder = tempfile::tempdir().unwrap();
    let tracker = Arc::new(Tracker::default());
    tracker.next(Ok(Verdict::allow_with_hold("first-hold", HOUR_MS)));
    let jobs = started(&f, &folder.path().join("media.sqlite"), &tracker);
    let id = submit(&jobs).await;
    tracker.next(Ok(Verdict::wait(5_000)));
    let started = tokio::time::Instant::now();
    let failure = check(&jobs, &id)
        .check_until("chosen-key", started + Duration::from_secs(3))
        .await
        .unwrap_err();
    assert_eq!(started.elapsed(), Duration::from_secs(3));
    assert_eq!(failure.code, "spending_unsettled");
    assert_eq!(failure.retry_after_ms, Some(5000));
    assert_eq!(tracker.asked.lock().unwrap().len(), 2);
    assert!(tracker.releases.lock().unwrap().is_empty());
    jobs.finish(&id, Err(failure)).await.unwrap();
    assert_eq!(*tracker.releases.lock().unwrap(), ["first-hold"]);
}

#[tokio::test]
async fn a_hold_that_comes_after_the_jobs_end_is_given_back_at_once() {
    let f = Fixture::new(LaneOptions::default(), false);
    let folder = tempfile::tempdir().unwrap();
    let tracker = Arc::new(Tracker::default());
    tracker.next(Ok(Verdict::allow()));
    let jobs = started(&f, &folder.path().join("media.sqlite"), &tracker);
    let id = submit(&jobs).await;
    let check = check(&jobs, &id);
    jobs.cancel("alice", CancelRequest::new(id.clone()))
        .await
        .unwrap();
    tracker.next(Ok(Verdict::allow_with_hold("late-hold", HOUR_MS)));
    check.check("chosen-key").await.unwrap();
    tracker.released.notified().await;
    assert_eq!(*tracker.releases.lock().unwrap(), ["late-hold"]);
    assert_eq!(money(&jobs, &id).1, None);
}

#[tokio::test(start_paused = true)]
async fn cancellation_owns_the_release_when_a_key_verdict_repeats_the_hold() {
    let f = Fixture::new(LaneOptions::default(), false);
    let folder = tempfile::tempdir().unwrap();
    let tracker = Arc::new(Tracker::default());
    tracker.next(Ok(Verdict::allow_with_hold("first-hold", HOUR_MS)));
    let jobs = started(&f, &folder.path().join("media.sqlite"), &tracker);
    let id = submit(&jobs).await;
    let check = check(&jobs, &id);
    tracker.next(Ok(Verdict::allow_with_hold("first-hold", HOUR_MS)));
    let (respond, held) = tokio::sync::oneshot::channel();
    *tracker.verdict_answer.lock().unwrap() = Some(held);
    let mut asking = Box::pin(check.check("chosen-key"));
    super::tool::pending(asking.as_mut()).await;

    let (returned, held) = tokio::sync::oneshot::channel();
    *tracker.release_answer.lock().unwrap() = Some(held);
    let mut cancelling = Box::pin(jobs.cancel("alice", CancelRequest::new(id)));
    super::tool::pending(cancelling.as_mut()).await;
    assert_eq!(*tracker.releases.lock().unwrap(), ["first-hold"]);
    respond.send(()).unwrap();
    asking.await.unwrap();
    tokio::task::yield_now().await;
    assert_eq!(*tracker.releases.lock().unwrap(), ["first-hold"]);
    returned.send(()).unwrap();
    assert_eq!(cancelling.await.unwrap().status, JobStatus::Cancelled);
}

#[tokio::test]
async fn without_an_answer_about_the_key_the_job_goes_on() {
    let f = Fixture::new(LaneOptions::default(), false);
    let folder = tempfile::tempdir().unwrap();
    let tracker = Arc::new(Tracker::default());
    tracker.next(Ok(Verdict::allow_with_hold("first-hold", HOUR_MS)));
    let jobs = started(&f, &folder.path().join("media.sqlite"), &tracker);
    let id = submit(&jobs).await;
    tracker.next(Err(budget::Unanswered::Unavailable));
    assert!(!check(&jobs, &id).check("chosen-key").await.unwrap());
    assert_eq!(money(&jobs, &id).1.as_deref(), Some("first-hold"));
}
