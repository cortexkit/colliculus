//! A question that waits on an approval card is asked again as it was first
//! asked, whatever has become known about the price since.

use super::*;
use cortexkit_role_budget::{
    Period, ReleaseReply, Scope, SpendLimit, UnpricedVerdictRequest, Verdict, VerdictRequest,
};

/// Keeps a card open for every request, and like the Spending Tracker refuses
/// a repeat whose estimate differs from the first.
#[derive(Default)]
struct OpenCard {
    asked: Mutex<Vec<(String, Option<u64>)>>,
    replaced: AtomicBool,
    price: Mutex<Option<u64>>,
    approved: AtomicBool,
    silent: AtomicBool,
    hold_approval: AtomicBool,
    approval_entered: tokio::sync::Notify,
    approval_answer: tokio::sync::Notify,
    owner_check_delay: Mutex<Option<std::time::Duration>>,
    catalog: Mutex<Option<budget::CatalogStatus>>,
}

impl OpenCard {
    fn owner(&self) -> &str {
        if self.replaced.load(Ordering::SeqCst) {
            "replacement-tracker"
        } else {
            budget::LEGACY_OWNER
        }
    }

    fn answer(&self, id: String, estimate: Option<u64>) -> Result<Verdict, budget::Unanswered> {
        if self.silent.load(Ordering::SeqCst) {
            return Err(budget::Unanswered::Unavailable);
        }
        let mut asked = self.asked.lock().unwrap();
        let first = asked.iter().find(|(first, _)| *first == id).cloned();
        asked.push((id, estimate));
        if first.is_some_and(|(_, first)| first != estimate) {
            return Err(budget::Unanswered::Refused {
                code: "malformed".into(),
                causes: None,
            });
        }
        if self.approved.load(Ordering::SeqCst) {
            return Ok(Verdict::allow_with_hold("fixture-hold", 60_000));
        }
        Ok(Verdict::Pending {
            limit: SpendLimit::new(Scope::Overall, Period::Day, 10, 10, 60_000),
            card_id: "fixture-card".into(),
        })
    }

    fn estimates(&self) -> Vec<Option<u64>> {
        let asked = self.asked.lock().unwrap();
        assert!(asked.iter().all(|(id, _)| *id == asked[0].0));
        asked.iter().map(|(_, estimate)| *estimate).collect()
    }

    async fn allow_through(
        &self,
        answer: Result<Verdict, budget::Unanswered>,
    ) -> Result<Verdict, budget::Unanswered> {
        if matches!(answer, Ok(Verdict::Allow { .. })) && self.hold_approval.load(Ordering::SeqCst)
        {
            self.approval_entered.notify_one();
            self.approval_answer.notified().await;
        }
        answer
    }
}

#[async_trait]
impl budget::Owner for OpenCard {
    async fn limits_catalog(&self) -> Option<budget::CatalogStatus> {
        if let Some(catalog) = *self.catalog.lock().unwrap() {
            return Some(catalog);
        }
        let replacement = self.replaced.load(Ordering::SeqCst);
        Some(budget::CatalogStatus {
            has_provider: replacement,
            complete: replacement.then_some(true),
            running: replacement,
            no_enabled_owner: false,
        })
    }

    async fn verdict(
        &self,
        request: VerdictRequest,
        _: Option<&Hold>,
    ) -> Result<budget::LimitVerdict<Verdict>, budget::Unanswered> {
        self.verdict_for(request, None, None).await
    }

    async fn verdict_for(
        &self,
        request: VerdictRequest,
        _: Option<&Hold>,
        expected_owner: Option<&str>,
    ) -> Result<budget::LimitVerdict<Verdict>, budget::Unanswered> {
        let owner = self.owner().to_owned();
        if expected_owner.is_some_and(|expected| expected != owner) {
            let delay = *self.owner_check_delay.lock().unwrap();
            if let Some(delay) = delay {
                tokio::time::sleep(delay).await;
            }
            return Err(budget::Unanswered::OtherOwner);
        }
        self.allow_through(self.answer(request.request_id, Some(request.est_cost_nanos)))
            .await
            .map(|reply| budget::LimitVerdict {
                reply,
                owner,
                word: None,
            })
    }

    async fn unpriced_verdict(
        &self,
        request: UnpricedVerdictRequest,
        _: Option<&Hold>,
        _: Option<&str>,
    ) -> Result<budget::LimitVerdict<Verdict>, budget::Unanswered> {
        self.allow_through(self.answer(request.request_id, None))
            .await
            .map(budget::LimitVerdict::legacy)
    }

    async fn release(
        &self,
        _: &Hold,
        _: budget::ReleaseUse,
    ) -> Result<ReleaseReply, budget::Unanswered> {
        Ok(ReleaseReply::new(true))
    }
}

impl BatchEstimator for OpenCard {
    fn estimate(
        &self,
        _: &Engine,
        _: &SubmitRequest,
        _: Option<u64>,
    ) -> Result<Option<u64>, Refusal> {
        Ok(*self.price.lock().unwrap())
    }
}

/// A job service over `store` that has asked `owner` nothing yet, as after a start.
fn started(f: &Fixture, store: Arc<Mutex<Store>>, owner: &Arc<OpenCard>) -> Jobs {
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
        f.router.clone(),
        None,
    )
    .with_budget(Budget::new(owner.clone()), owner.clone())
}

fn open(path: &std::path::Path) -> Arc<Mutex<Store>> {
    let mut store = Store::open(path).unwrap();
    store.migrate(MIGRATIONS).unwrap();
    store.migrate(crate::objects::migrations()).unwrap();
    store.migrate(crate::usage::migrations()).unwrap();
    Arc::new(Mutex::new(store))
}

fn job() -> SubmitRequest {
    request("fixture-pending", Kind::Transcribe, 10).with_decision_id("fixture-decision".into())
}

async fn assert_blocked(jobs: &Jobs) {
    let error = jobs.submit("alice", job()).await.unwrap_err();
    assert_eq!(error.code, "spend_limit_reached");
    assert_eq!(error.detail.members["card_id"], "fixture-card");
}

#[tokio::test(start_paused = true)]
async fn budget_owner_swap_submit_replaces_the_card_and_keeps_legacy_ids_plain() {
    let f = Fixture::new(LaneOptions::default(), false);
    let owner = Arc::new(OpenCard::default());
    *owner.price.lock().unwrap() = Some(41);
    let jobs = started(&f, f.store.clone(), &owner);
    let row = || {
        let store = f.store.lock().unwrap();
        store
            .connection()
            .query_row(
                "SELECT job_id,budget_request_id FROM jobs_pending_budget",
                [],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            )
            .unwrap()
    };

    assert_blocked(&jobs).await;
    let legacy = row();
    assert_eq!(
        legacy.1.as_bytes(),
        owner.asked.lock().unwrap()[0].0.as_bytes()
    );
    assert_blocked(&jobs).await;
    assert_eq!(
        row(),
        legacy,
        "the repeat writes the legacy row back unchanged"
    );

    owner.replaced.store(true, Ordering::SeqCst);
    *owner.price.lock().unwrap() = Some(73);
    assert_blocked(&jobs).await;
    let replacement = row();
    let asked = owner.asked.lock().unwrap().clone();
    assert_eq!(asked.len(), 3);
    assert_ne!(replacement.0, legacy.0);
    assert_ne!(
        asked[2].0, legacy.1,
        "the old id must never reach the replacement"
    );
    assert_eq!(asked[2].1, Some(73), "new work uses the current estimate");
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&replacement.1).unwrap(),
        json!({"owner": "replacement-tracker", "id": asked[2].0}),
    );
    assert_blocked(&jobs).await;
    assert_eq!(
        row(),
        replacement,
        "the replacement can answer its own card"
    );
}

#[tokio::test(start_paused = true)]
async fn a_definitively_absent_owner_does_not_leave_its_approval_on_the_next_submit() {
    let f = Fixture::new(LaneOptions::default(), false);
    let owner = Arc::new(OpenCard::default());
    let jobs = started(&f, f.store.clone(), &owner);
    assert_blocked(&jobs).await;
    owner.silent.store(true, Ordering::SeqCst);

    for (complete, no_enabled_owner, code) in [
        (Some(false), false, "spend_check_unavailable"),
        (Some(true), true, "routing_refused"),
    ] {
        *owner.catalog.lock().unwrap() = Some(budget::CatalogStatus {
            has_provider: false,
            complete,
            running: false,
            no_enabled_owner,
        });
        let error = jobs.submit("alice", job()).await.unwrap_err();
        assert_eq!(error.code, code);
    }
    // If the owner comes back, the next submit asks a new question, not the old card.
    owner.silent.store(false, Ordering::SeqCst);
    assert_blocked(&jobs).await;
    let asked = owner.asked.lock().unwrap();
    assert_ne!(asked[0].0, asked[1].0);
}

#[tokio::test(start_paused = true)]
async fn live_start_forgets_the_card_only_after_the_catalog_confirms_the_owner_is_gone() {
    let f = Fixture::new(LaneOptions::default(), false);
    let owner = Arc::new(OpenCard::default());
    let budget = Budget::new(owner.clone());
    let key = PendingKey::live("realtime.token", "alice", Some("agent"), "live-model").unwrap();
    let start = || {
        key.start_live(
            &f.store,
            &*f.clock,
            &budget,
            Attribution::default().request(budget::mint_request_id(), Some(41), None),
            Instant::now() + budget::LIVE_START_WAIT,
        )
    };
    assert_eq!(start().await.err().unwrap().code, "spend_limit_reached");
    owner.silent.store(true, Ordering::SeqCst);
    assert_eq!(start().await.err().unwrap().code, "spend_check_unavailable");
    *owner.catalog.lock().unwrap() = Some(budget::CatalogStatus {
        has_provider: false,
        complete: Some(false),
        running: false,
        no_enabled_owner: false,
    });
    assert_eq!(start().await.err().unwrap().code, "spend_check_unavailable");
    {
        let store = f.store.lock().unwrap();
        assert!(key.load(&store).unwrap().is_some());
    }
    *owner.catalog.lock().unwrap() = Some(budget::CatalogStatus {
        has_provider: false,
        complete: Some(true),
        running: false,
        no_enabled_owner: true,
    });
    assert!(start().await.is_ok());
    {
        let store = f.store.lock().unwrap();
        assert!(key.load(&store).unwrap().is_none());
    }
    owner.silent.store(false, Ordering::SeqCst);
    assert_eq!(start().await.err().unwrap().code, "spend_limit_reached");
    let asked = owner.asked.lock().unwrap();
    assert_ne!(asked[0].0, asked[1].0);
}

#[tokio::test(start_paused = true)]
async fn budget_owner_swap_submit_shares_the_original_deadline() {
    let f = Fixture::new(LaneOptions::default(), false);
    let owner = Arc::new(OpenCard::default());
    *owner.price.lock().unwrap() = Some(41);
    let jobs = started(&f, f.store.clone(), &owner);
    assert_blocked(&jobs).await;

    *owner.owner_check_delay.lock().unwrap() = Some(std::time::Duration::from_millis(250));
    owner.replaced.store(true, Ordering::SeqCst);
    owner.silent.store(true, Ordering::SeqCst);
    let start = Instant::now();
    let error = jobs.submit("alice", job()).await.unwrap_err();
    assert_eq!(error.code, "spend_check_unavailable");
    assert_eq!(start.elapsed(), budget::SUBMIT_WAIT);
}

#[tokio::test(start_paused = true)]
async fn spend_limit_approved_job_keeps_its_place_while_the_owner_answers() {
    struct Admit;

    #[async_trait]
    impl RoutingService for Admit {
        async fn account_for(
            &self,
            request: AccountForRequest,
        ) -> Result<AccountForAnswer, Refusal> {
            Ok(AccountForAnswer::new(
                Admission {
                    id: request.admission_id,
                    state: "admitted".into(),
                },
                Account {
                    provider: "fixture".into(),
                    account_id: "fixture-account".into(),
                    credential_id: "fixture-key".into(),
                    method: "api_key".into(),
                },
                AccountPin::new("fixture-pin", 1, 60_000, 60_000, 60_000, AccountMode::Admit),
                AccountReason {
                    code: AccountReasonCode::Other("fixture".into()),
                    decision_id: "fixture-decision".into(),
                    policy_version: "1".into(),
                    quota_fetched_at_ms: None,
                    quota_age_band: "fresh".into(),
                },
            ))
        }
    }

    let f = Fixture::new(
        LaneOptions {
            queue_depth: 1,
            ..LaneOptions::default()
        },
        false,
    );
    let owner = Arc::new(OpenCard::default());
    let mut jobs = started(&f, f.store.clone(), &owner);
    Arc::get_mut(&mut jobs.0).unwrap().routing = Arc::new(Admit);
    assert_blocked(&jobs).await;
    owner.approved.store(true, Ordering::SeqCst);
    owner.hold_approval.store(true, Ordering::SeqCst);
    let mut approved = Box::pin(jobs.submit("alice", job()));
    tokio::select! {
        _ = &mut approved => panic!("the job completed before the owner gave its permission"),
        _ = owner.approval_entered.notified() => {},
    }
    let another = request("filled-the-queue", Kind::Transcribe, 10)
        .with_decision_id("fixture-decision".into());
    assert_eq!(
        jobs.submit("alice", another).await.unwrap_err().code,
        "queue_full"
    );
    assert_eq!(
        jobs.room_for(&Kind::Transcribe).unwrap_err().code,
        "queue_full"
    );
    owner.approval_answer.notify_one();
    approved.await.unwrap();
    assert_eq!(owner.estimates().len(), 2);
}

#[tokio::test(start_paused = true)]
async fn silence_after_an_open_card_approves_nothing_and_the_approval_still_counts() {
    let f = Fixture::new(LaneOptions::default(), false);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("media.sqlite");
    let owner = Arc::new(OpenCard::default());
    let jobs = started(&f, open(&path), &owner);
    // Nothing was ever refused, so the job goes on to routing, which refuses it.
    owner.silent.store(true, Ordering::SeqCst);
    let error = jobs.submit("alice", job()).await.unwrap_err();
    assert_eq!(error.code, "routing_refused");

    owner.silent.store(false, Ordering::SeqCst);
    assert_blocked(&jobs).await;
    owner.silent.store(true, Ordering::SeqCst);
    let error = jobs.submit("alice", job()).await.unwrap_err();
    assert_eq!(error.code, "spend_check_unavailable");
    assert_eq!(error.detail.class, RefusalClass::Transient);

    owner.silent.store(false, Ordering::SeqCst);
    owner.approved.store(true, Ordering::SeqCst);
    let error = jobs.submit("alice", job()).await.unwrap_err();
    assert_eq!(error.code, "routing_refused");
    // The same question each time it was heard, so the approval of its card counts.
    assert_eq!(owner.estimates().len(), 2);
}

#[tokio::test]
async fn an_approval_counts_once_for_the_same_job_under_a_new_routing_decision() {
    let f = Fixture::new(LaneOptions::default(), false);
    let owner = Arc::new(OpenCard::default());
    let jobs = started(&f, f.store.clone(), &owner);
    assert_blocked(&jobs).await;

    // Other work isn't what the card shows.
    let mut other = job();
    other.input = request("fixture-pending", Kind::Transcribe, 20).input;
    let error = jobs.submit("alice", other).await.unwrap_err();
    assert_eq!(error.code, "spend_limit_reached");

    // The person took longer than a routing decision is good for.
    owner.approved.store(true, Ordering::SeqCst);
    let later = job().with_decision_id("later-decision".into());
    let error = jobs.submit("alice", later).await.unwrap_err();
    assert_eq!(error.code, "routing_refused");
    owner.approved.store(false, Ordering::SeqCst);
    assert_blocked(&jobs).await;

    let asked = owner.asked.lock().unwrap();
    let ids: Vec<_> = asked.iter().map(|(id, _)| id).collect();
    assert_eq!(ids.len(), 4);
    assert_ne!(ids[1], ids[0]);
    assert_eq!(ids[2], ids[0]);
    assert!(!ids[..3].contains(&ids[3]));
}

#[tokio::test]
async fn an_open_card_still_blocks_a_job_whose_price_changed_since_it_was_asked() {
    for restart in [false, true] {
        for (first, later) in [(None, Some(41)), (Some(41), None), (Some(41), Some(42))] {
            let f = Fixture::new(LaneOptions::default(), false);
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("media.sqlite");
            let owner = Arc::new(OpenCard::default());
            *owner.price.lock().unwrap() = first;
            let mut jobs = started(&f, open(&path), &owner);
            assert_blocked(&jobs).await;

            *owner.price.lock().unwrap() = later;
            if restart {
                drop(jobs);
                jobs = started(&f, open(&path), &owner);
            }
            assert_blocked(&jobs).await;
            assert_blocked(&jobs).await;
            owner.approved.store(true, Ordering::SeqCst);
            // The fixture's routing refuses whatever gets past the spending check.
            let error = jobs.submit("alice", job()).await.unwrap_err();
            assert_eq!(error.code, "routing_refused");
            assert_eq!(
                owner.estimates(),
                [first; 4],
                "restart={restart} later={later:?}"
            );
        }
    }
}

#[tokio::test]
async fn a_pending_row_from_before_the_estimate_was_saved_is_asked_with_an_estimate() {
    // The earlier build sent 0 when it knew no price.
    for (sent, current) in [(41, Some(41)), (0, None)] {
        let f = Fixture::new(LaneOptions::default(), false);
        let owner = Arc::new(OpenCard::default());
        *owner.price.lock().unwrap() = Some(sent);
        let jobs = started(&f, f.store.clone(), &owner);
        assert_blocked(&jobs).await;
        {
            // Turn the row into one written before the column existed.
            let mut store = f.store.lock().unwrap();
            store
                .connection()
                .execute_batch(
                    "ALTER TABLE jobs_pending_budget DROP COLUMN est_cost_nanos;
                     DELETE FROM colliculus_migrations WHERE module='jobs' AND version=7;",
                )
                .unwrap();
            store.migrate(MIGRATIONS).unwrap();
        }
        *owner.price.lock().unwrap() = current;
        let jobs = started(&f, f.store.clone(), &owner);
        assert_blocked(&jobs).await;
        // The answer proved the estimate right, so it is now kept like any other.
        *owner.price.lock().unwrap() = Some(99);
        assert_blocked(&jobs).await;
        assert_eq!(owner.estimates(), [Some(sent); 3]);
    }
}

#[test]
fn the_previous_build_can_use_the_migrated_pending_rows() {
    let f = Fixture::new(LaneOptions::default(), false);
    let mut store = f.store.lock().unwrap();
    store.migrate(&MIGRATIONS[..6]).unwrap();
    // The statements of the build before the estimate was saved.
    store
        .connection()
        .execute(
            "INSERT OR IGNORE INTO jobs_pending_budget
             (operation,principal,client_job_id,digest,job_id,budget_request_id,expires_at_ms)
             VALUES ('media.submit','alice','fixture',x'00','fixture-job','fixture-request',5)",
            [],
        )
        .unwrap();
    let row: (Option<String>, String) = store
        .connection()
        .query_row(
            "SELECT job_id,budget_request_id FROM jobs_pending_budget",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(row, (Some("fixture-job".into()), "fixture-request".into()));
}
