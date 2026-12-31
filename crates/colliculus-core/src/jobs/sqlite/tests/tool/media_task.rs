use super::*;
use cortexkit_role_budget::{ReleaseReply, Verdict, VerdictRequest};
use cortexkit_role_media::usage::{ChargeBasis, UsageRecord, UsageStatus};
use uuid::Uuid;

const TASK_REQUEST_ID: &str = "fixture-task-budget-request";

#[derive(Default)]
struct BudgetPeer {
    verdicts: AtomicUsize,
    releases: Mutex<Vec<String>>,
    release_uses: Mutex<Vec<budget::ReleaseUse>>,
    release_timeout: AtomicBool,
    owner: Option<String>,
    released_holds: Mutex<Vec<Hold>>,
    verdict_answer: Mutex<Option<oneshot::Receiver<()>>>,
}

#[async_trait]
impl budget::Owner for BudgetPeer {
    async fn verdict(
        &self,
        _: VerdictRequest,
        _: Option<&Hold>,
    ) -> Result<budget::LimitVerdict<Verdict>, budget::Unanswered> {
        self.verdicts.fetch_add(1, Ordering::SeqCst);
        let held = self.verdict_answer.lock().unwrap().take();
        if let Some(held) = held {
            held.await.unwrap();
        }
        let mut answer =
            budget::LimitVerdict::legacy(Verdict::allow_with_hold("fixture-lane-hold", 60_000));
        if let Some(owner) = &self.owner {
            answer.owner.clone_from(owner);
        }
        Ok(answer)
    }

    async fn release(
        &self,
        hold: &Hold,
        usage: budget::ReleaseUse,
    ) -> Result<ReleaseReply, budget::Unanswered> {
        self.releases.lock().unwrap().push(hold.id.clone());
        self.released_holds.lock().unwrap().push(hold.clone());
        self.release_uses.lock().unwrap().push(usage);
        if self.release_timeout.swap(false, Ordering::SeqCst) {
            return std::future::pending().await;
        }
        Ok(ReleaseReply::new(false))
    }
}

impl BatchEstimator for BudgetPeer {
    fn estimate(
        &self,
        _: &Engine,
        _: &SubmitRequest,
        _: Option<u64>,
    ) -> Result<Option<u64>, Refusal> {
        Ok(Some(41))
    }
}

fn budgeted_lane(f: &Fixture, owner: &Arc<BudgetPeer>, runner: Option<Arc<dyn JobRunner>>) -> Jobs {
    lane(f, f.router.clone(), runner).with_budget(Budget::new(owner.clone()), owner.clone())
}

fn task_call() -> Call {
    Call::with_budget_request_id("fixture-call", Some(TASK_REQUEST_ID))
}

fn task_image(f: &Fixture) -> ToolSubmission {
    ToolSubmission::from_input(
        Uuid::new_v4(),
        "fixture-agent".into(),
        Some("fixture-decision".into()),
        binding(f),
        JobInput::Image(ImageInput::new("a fox".into()).with_size("small".into())),
    )
}

fn budget_fields(f: &Fixture, id: &str) -> (Option<String>, Option<String>) {
    f.store
        .lock()
        .unwrap()
        .connection()
        .query_row(
            "SELECT budget_request_id,budget_hold_id FROM jobs WHERE id=?1",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap()
}

fn assert_lookup(jobs: &Jobs, client_id: Uuid, job: &str, status: JobStatus, code: Option<&str>) {
    let (found, answer) = jobs.lookup_tool_job(client_id).unwrap().unwrap();
    assert_eq!(found, job);
    assert_eq!(answer.status, status);
    assert_eq!(answer.failure.as_ref().map(|f| f.code.as_str()), code);
}

fn image_output() -> JobOutput {
    let mut image = media(b"fixture image").with_width(8).with_height(8);
    image.mime = "image/png".into();
    JobOutput::Image(ImageOutput::new(vec![image]))
}

#[tokio::test(start_paused = true)]
async fn overlapping_tool_submits_refuse_reuse_without_asking_again() {
    for (enabled, hold_verdict) in [(false, false), (true, false), (true, true)] {
        let f = Fixture::new(LaneOptions::default(), false);
        let owner = Arc::new(BudgetPeer::default());
        let (dispatch, mut dispatched) = mpsc::unbounded_channel();
        let runner = Arc::new(Runner(dispatch));
        let jobs = if enabled {
            budgeted_lane(&f, &owner, Some(runner))
        } else {
            lane(&f, f.router.clone(), Some(runner))
        };
        let verdict = hold_verdict.then(|| {
            let (send, receive) = oneshot::channel();
            *owner.verdict_answer.lock().unwrap() = Some(receive);
            send
        });
        let mut call = Call::new("repeat-call");
        let first = submission(&f);
        let mut second = submission(&f);
        second.client_job_id = first.client_job_id;
        let mut first = Box::pin(jobs.submit_tool(&call.call, first));
        let mut second = Box::pin(jobs.submit_tool(&call.call, second));
        pending(first.as_mut()).await;
        if let Some(verdict) = verdict {
            pending(second.as_mut()).await;
            assert!(call.admits.try_recv().is_err());
            assert_eq!(owner.verdicts.load(Ordering::SeqCst), 1);
            verdict.send(()).unwrap();
            pending(first.as_mut()).await;
        }
        let (request, answer) = call.admits.try_recv().unwrap();
        pending(second.as_mut()).await;
        assert!(call.admits.try_recv().is_err());
        let grant = grant(request);
        answer.send(Ok(grant.clone())).unwrap();
        let (first, second) = tokio::join!(first, second);
        let id = first.unwrap().job_id;
        assert_eq!(second.unwrap_err().code, "client_job_id_reuse");
        let (job, task, _resume) = next_dispatch(&mut dispatched).await;
        assert_eq!(job.job_id, id);
        usage(&f)
            .attempt_started_tool(task.as_ref().unwrap(), 1, 25, Some(&grant))
            .unwrap();
        assert!(dispatched.try_recv().is_err());
        assert!(call.admits.try_recv().is_err());
        assert_eq!(jobs.live().unwrap().len(), 1);
        assert_eq!(owner.verdicts.load(Ordering::SeqCst), usize::from(enabled));
        assert_eq!(budget_fields(&f, &id).1.is_some(), enabled);
        jobs.cancel(TOOL_PRINCIPAL, CancelRequest::new(id))
            .await
            .unwrap();
        assert_eq!(owner.releases.lock().unwrap().len(), usize::from(enabled));
    }
}

#[tokio::test(start_paused = true)]
async fn tool_cancellation_takes_the_current_admission_while_another_hold_is_returned() {
    for replaced_before_cancel in [false, true] {
        let f = Fixture::new(LaneOptions::default(), false);
        let owner = Arc::new(super::super::concurrency::Tracking::default());
        let (dispatch, mut dispatched) = mpsc::unbounded_channel();
        let jobs = lane(&f, f.router.clone(), Some(Arc::new(Runner(dispatch))))
            .with_budget(Budget::new(owner.clone()), owner.clone());
        let mut first_call = Call::new("first-call");
        let (first, _) = first_call.submit(&jobs, submission(&f)).await;
        let (_first_job, _first_task, _first_reply) = next_dispatch(&mut dispatched).await;
        let (returned, held) = oneshot::channel();
        *owner.hold_release.lock().unwrap() = Some(held);
        let mut finish = Box::pin(jobs.finish(&first, Ok(image_output())));
        pending(finish.as_mut()).await;
        assert_eq!(*owner.releases.lock().unwrap(), ["hold-0"]);

        let mut second_call = Call::new("second-call");
        let (second, admission) = second_call.submit(&jobs, submission(&f)).await;
        let (_, task, _reply) = next_dispatch(&mut dispatched).await;
        let task = task.unwrap();
        let mut replacement = admission.clone();
        replacement.admission.id = format!("{}/other", admission.admission.id);
        if replaced_before_cancel {
            assert!(task.replace_admission(&admission.admission.id, &replacement));
        }
        assert_eq!(
            jobs.cancel(TOOL_PRINCIPAL, CancelRequest::new(second))
                .await
                .unwrap()
                .status,
            JobStatus::Cancelled
        );
        let (released, complete) = second_call.releases.try_recv().unwrap();
        let expected = if replaced_before_cancel {
            &replacement
        } else {
            &admission
        };
        assert_eq!(
            released.admission_id.as_deref(),
            Some(expected.admission.id.as_str())
        );
        assert!(!task.replace_admission(&admission.admission.id, &replacement));
        assert!(second_call.releases.try_recv().is_err());
        assert_eq!(*owner.releases.lock().unwrap(), ["hold-0", "hold-1"]);
        complete.send(()).unwrap();
        returned.send(()).unwrap();
        finish.await.unwrap();
        jobs.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn task_submissions_accept_all_four_media_inputs() {
    let f = Fixture::new(LaneOptions::default(), false);
    let call = task_call();
    for engine in &f.engines {
        let client_id = Uuid::new_v4();
        let input = match engine.kind {
            Kind::Image => JobInput::Image(
                ImageInput::new("shape".into())
                    .with_aspect_ratio("1:1".into())
                    .with_resolution("720p".into()),
            ),
            Kind::Video => JobInput::Video(
                VideoInput::new("clip".into(), 5)
                    .with_aspect_ratio("16:9".into())
                    .with_resolution("720p".into())
                    .with_audio(false),
            ),
            _ => request("fixture-job", engine.kind.clone(), 32).input,
        };
        let id = f
            .jobs
            .submit_tool(
                &call.call,
                ToolSubmission::from_input(
                    client_id,
                    "fixture-agent".into(),
                    None,
                    engine.clone().into(),
                    input.clone(),
                ),
            )
            .await
            .unwrap()
            .job_id;
        let job = f.jobs.load(&id).unwrap().unwrap();
        assert_eq!(job.request.kind, engine.kind);
        assert_eq!(job.request.input, input);
        if engine.kind == Kind::Transcribe {
            assert_eq!(job.decoded_duration_ms, Some(32));
        }
        // These engines are local, so the job belongs to no spending decision, although
        // its call carries the task's id.
        assert_eq!(budget_fields(&f, &id), (None, None));
        assert_lookup(&f.jobs, client_id, &id, JobStatus::Queued, None);
    }
}

#[tokio::test]
async fn media_task_cannot_fall_back_to_the_legacy_verdict_path() {
    let f = Fixture::new(LaneOptions::default(), false);
    let owner = Arc::new(BudgetPeer::default());
    let jobs = budgeted_lane(&f, &owner, None);
    for request_id in [None, Some("")] {
        let mut call = Call::with_budget_request_id("no-task-budget", request_id);
        let refusal = jobs
            .submit_tool(&call.call, task_image(&f))
            .await
            .unwrap_err();
        assert_eq!(refusal.code, "invalid_params");
        assert_eq!(refusal.detail.members["field"], "budget_request_id");
        assert!(call.admits.try_recv().is_err());
    }
    assert_eq!(owner.verdicts.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn both_task_positions_publish_usage_under_the_task_request_id() {
    let f = Fixture::new(LaneOptions::default(), false);
    let usage = usage(&f);
    let owner = Arc::new(BudgetPeer::default());
    let (dispatch, mut dispatched) = mpsc::unbounded_channel();
    let jobs = budgeted_lane(&f, &owner, Some(Arc::new(Runner(dispatch))));
    let mut call = task_call();
    let mut positions = Vec::new();
    for outcome in [Ok(image_output()), Err(failure("engine_unavailable"))] {
        let submission = task_image(&f);
        let client_id = submission.client_job_id;
        let (id, grant) = call.submit(&jobs, submission).await;
        assert_eq!(budget_fields(&f, &id), (Some(TASK_REQUEST_ID.into()), None));
        assert_lookup(&jobs, client_id, &id, JobStatus::Queued, None);
        positions.push((client_id, id, grant, outcome));
    }
    let mut expected = Vec::new();
    for (client_id, id, grant, outcome) in positions {
        let (job, task, resume) = next_dispatch(&mut dispatched).await;
        let task = task.unwrap();
        assert_eq!(job.job_id, id);
        assert_eq!(job.budget_request_id.as_deref(), Some(TASK_REQUEST_ID));
        usage
            .attempt_started_tool(&task, 1, 25, Some(&grant))
            .unwrap();
        assert_lookup(&jobs, client_id, &id, JobStatus::Running, None);
        usage.mark_attempt_sent(&id, true).unwrap();
        let proposal = UsageRecord::new(
            format!("{id}/1"),
            TOOL_PRINCIPAL.into(),
            "fixture".into(),
            "image".into(),
            ChargeBasis::Vendor,
            UsageStatus::Done,
        )
        .with_job_id(id.clone())
        .with_times(25, 30);
        usage
            .finalize_attempt(proposal, outcome.clone())
            .await
            .unwrap();
        let (status, code, usage_status) = if outcome.is_ok() {
            (JobStatus::Done, None, UsageStatus::Done)
        } else {
            (
                JobStatus::Failed,
                Some("engine_unavailable"),
                UsageStatus::Failed,
            )
        };
        resume.send(outcome).unwrap();
        assert_lookup(&jobs, client_id, &id, status, code);
        expected.push((id, usage_status));
        let (release, completion) =
            tokio::time::timeout(Duration::from_secs(2), call.releases.recv())
                .await
                .unwrap()
                .unwrap();
        assert_eq!(
            release.admission_id.as_deref(),
            Some(grant.admission.id.as_str())
        );
        completion.send(()).unwrap();
    }
    jobs.settle().await.unwrap();

    let records = usage
        .read("reader", UsageReadRequest::new(100))
        .await
        .unwrap()
        .entries;
    assert_eq!(records.len(), 2);
    for (entry, (id, status)) in records.into_iter().zip(expected) {
        let record = entry.record.unwrap();
        assert_eq!(record.job_id.as_deref(), Some(id.as_str()));
        assert_eq!(record.status, status);
        assert_eq!(record.budget_request_id.as_deref(), Some(TASK_REQUEST_ID));
    }
    assert_eq!(owner.verdicts.load(Ordering::SeqCst), 0);
    assert!(owner.releases.lock().unwrap().is_empty());
}

#[tokio::test]
async fn media_task_failed_insert_and_dropped_submit_do_not_release_spend() {
    let f = Fixture::new(LaneOptions::default(), false);
    let owner = Arc::new(BudgetPeer::default());
    let jobs = budgeted_lane(&f, &owner, None);
    let mut call = task_call();
    let (first, _) = call.submit(&jobs, task_image(&f)).await;
    f.store
        .lock()
        .unwrap()
        .connection()
        .execute_batch(
            "CREATE TRIGGER reject_later_tool_marker BEFORE INSERT ON tool_jobs
         BEGIN SELECT RAISE(ABORT, 'fixture'); END;",
        )
        .unwrap();
    let second = task_image(&f);
    let second_id = second.client_job_id;
    let mut submit = std::pin::pin!(jobs.submit_tool(&call.call, second));
    pending(submit.as_mut()).await;
    let (request, answer) = call.admits.try_recv().unwrap();
    let admission_id = request.admission_id.clone();
    answer.send(Ok(grant(request))).unwrap();
    assert_eq!(submit.await.unwrap_err().code, "job_store_unavailable");
    assert!(jobs.lookup_tool_job(second_id).unwrap().is_none());
    assert!(owner.releases.lock().unwrap().is_empty());
    // The failed insert still returns the routing admission; it is not a spending hold.
    let (release, _) = call.releases.try_recv().unwrap();
    assert_eq!(release.admission_id.as_deref(), Some(admission_id.as_str()));

    let dropped = task_image(&f);
    let dropped_id = dropped.client_job_id;
    {
        let mut submit = std::pin::pin!(jobs.submit_tool(&call.call, dropped));
        pending(submit.as_mut()).await;
        let (_request, _reply) = call.admits.try_recv().unwrap();
        // Drop while routing is still pending, when a lane-owned hold would
        // already be in the submit future's reservation.
    }
    tokio::task::yield_now().await;
    assert!(jobs.lookup_tool_job(dropped_id).unwrap().is_none());
    assert_eq!(jobs.live().unwrap().len(), 1);
    assert_eq!(
        budget_fields(&f, &first),
        (Some(TASK_REQUEST_ID.into()), None)
    );
    assert_eq!(owner.verdicts.load(Ordering::SeqCst), 0);
    assert!(owner.releases.lock().unwrap().is_empty());
}

#[tokio::test]
async fn startup_releases_only_a_lane_owned_hold_and_keeps_task_job_outcomes() {
    let f = Fixture::new(LaneOptions::default(), false);
    let owner = Arc::new(BudgetPeer::default());
    let jobs = budgeted_lane(&f, &owner, None);
    let mut call = task_call();
    let completed = task_image(&f);
    let completed_id = completed.client_job_id;
    let (done, _) = call.submit(&jobs, completed).await;
    jobs.finish(&done, Ok(image_output())).await.unwrap();
    let in_flight = task_image(&f);
    let in_flight_id = in_flight.client_job_id;
    let (unfinished, _) = call.submit(&jobs, in_flight).await;
    assert_eq!(owner.verdicts.load(Ordering::SeqCst), 0);
    assert!(owner.releases.lock().unwrap().is_empty());

    // The ordinary sweep must still run after a crash between a terminal
    // write and release of a lane-owned hold.
    let mut legacy = Call::new("legacy-image-call");
    let (held, _) = legacy.submit(&jobs, submission(&f)).await;
    assert_eq!(owner.verdicts.load(Ordering::SeqCst), 1);
    assert_eq!(
        budget_fields(&f, &held).1.as_deref(),
        Some("fixture-lane-hold")
    );
    f.store
        .lock()
        .unwrap()
        .connection()
        .execute(
            "UPDATE jobs SET status='cancelled', ended_at_ms=1 WHERE id=?1",
            [&held],
        )
        .unwrap();
    jobs.shutdown().await.unwrap();

    let replacement = budgeted_lane(&f, &owner, None);
    replacement.startup().await.unwrap();
    assert!(replacement.tool_call(&done).is_none());
    assert_lookup(&replacement, completed_id, &done, JobStatus::Done, None);
    assert_lookup(
        &replacement,
        in_flight_id,
        &unfinished,
        JobStatus::Failed,
        Some("module_restarted"),
    );
    for id in [&done, &unfinished] {
        assert_eq!(budget_fields(&f, id), (Some(TASK_REQUEST_ID.into()), None));
    }
    assert_eq!(*owner.releases.lock().unwrap(), ["fixture-lane-hold"]);
    assert_eq!(owner.verdicts.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn budget_hold_owner_round_trips_the_job_column() {
    for (owner, stored) in [
        ("astrocyte", "fixture-lane-hold"),
        (
            "other-tracker",
            r#"{"owner":"other-tracker","id":"fixture-lane-hold"}"#,
        ),
    ] {
        let f = Fixture::new(LaneOptions::default(), false);
        let peer = Arc::new(BudgetPeer {
            owner: Some(owner.into()),
            ..BudgetPeer::default()
        });
        let jobs = budgeted_lane(&f, &peer, None);
        let mut caller = Call::new("legacy-image-call");
        let (id, _) = caller.submit(&jobs, submission(&f)).await;
        assert_eq!(budget_fields(&f, &id).1.as_deref(), Some(stored));
        jobs.finish(&id, Ok(image_output())).await.unwrap();
        assert_eq!(
            *peer.released_holds.lock().unwrap(),
            [Hold {
                owner: owner.into(),
                id: "fixture-lane-hold".into()
            }]
        );
        assert!(budget_fields(&f, &id).1.is_none());
    }
}

#[tokio::test(start_paused = true)]
async fn lane_hold_release_distinguishes_queued_started_and_recovered_jobs() {
    use budget::ReleaseUse::{MayHaveBeenSent, NothingSent};
    for (started, recovery, expected) in [
        (false, false, NothingSent),
        (true, false, MayHaveBeenSent),
        (true, true, MayHaveBeenSent),
    ] {
        let f = Fixture::new(LaneOptions::default(), false);
        let owner = Arc::new(BudgetPeer::default());
        let (dispatch, mut dispatched) = mpsc::unbounded_channel();
        let runner = started.then(|| Arc::new(Runner(dispatch)) as Arc<dyn JobRunner>);
        let jobs = budgeted_lane(&f, &owner, runner);
        let mut call = Call::new("legacy-image-call");
        let (id, grant) = call.submit(&jobs, submission(&f)).await;
        let _running_attempt = if started {
            let (_, task, reply) = next_dispatch(&mut dispatched).await;
            usage(&f)
                .attempt_started_tool(task.as_ref().unwrap(), 1, 25, Some(&grant))
                .unwrap();
            assert_eq!(
                jobs.status_of(TOOL_PRINCIPAL, &id).unwrap().status,
                JobStatus::Running
            );
            if recovery {
                // Recovery can see the attempt even without an in-memory runner
                // or its slot; neither absence makes the hold unused.
                f.store
                    .lock()
                    .unwrap()
                    .connection()
                    .execute("UPDATE jobs SET lane_slot=NULL WHERE id=?1", [&id])
                    .unwrap();
            }
            Some(reply)
        } else {
            None
        };
        if recovery {
            let replacement = budgeted_lane(&f, &owner, None);
            replacement.startup().await.unwrap();
        } else {
            jobs.cancel(TOOL_PRINCIPAL, CancelRequest::new(id.clone()))
                .await
                .unwrap();
        }
        assert_eq!(*owner.release_uses.lock().unwrap(), [expected]);
        assert!(budget_fields(&f, &id).1.is_none());
        jobs.shutdown().await.unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn lane_owned_hold_survives_timeout_until_a_release_reply() {
    let f = Fixture::new(LaneOptions::default(), false);
    let owner = Arc::new(BudgetPeer::default());
    owner.release_timeout.store(true, Ordering::SeqCst);
    let jobs = budgeted_lane(&f, &owner, None);
    let mut legacy = Call::new("legacy-image-call");
    let (id, _) = legacy.submit(&jobs, submission(&f)).await;
    jobs.finish(&id, Ok(image_output())).await.unwrap();
    assert_eq!(
        budget_fields(&f, &id).1.as_deref(),
        Some("fixture-lane-hold")
    );
    assert_eq!(
        jobs.next_timer_ms().await.unwrap(),
        Some(BUDGET_RELEASE_RETRY_MS)
    );
    f.clock
        .0
        .store(BUDGET_RELEASE_RETRY_MS - 1, Ordering::SeqCst);
    jobs.fire_timer(f.clock.now_ms()).await.unwrap();
    assert_eq!(owner.releases.lock().unwrap().len(), 1);
    f.clock.0.store(BUDGET_RELEASE_RETRY_MS, Ordering::SeqCst);
    jobs.fire_timer(f.clock.now_ms()).await.unwrap();
    assert_eq!(owner.releases.lock().unwrap().len(), 2);
    assert!(budget_fields(&f, &id).1.is_none());
}

#[tokio::test]
async fn lookup_distinguishes_absent_and_cancelled_without_adopting_another_principals_job() {
    let f = Fixture::new(LaneOptions::default(), false);
    let mut call = task_call();
    let submission = ToolSubmission::from_input(
        Uuid::new_v4(),
        "fixture-agent".into(),
        None,
        f.engines[0].clone().into(),
        request("fixture-job", Kind::Transcribe, 32).input,
    );
    let client_id = submission.client_job_id;
    f.jobs
        .submit(
            "another-principal",
            request(&client_id.to_string(), Kind::Transcribe, 32),
        )
        .await
        .unwrap();
    assert!(f.jobs.lookup_tool_job(client_id).unwrap().is_none());
    let id = f
        .jobs
        .submit_tool(&call.call, submission)
        .await
        .unwrap()
        .job_id;
    assert!(call.admits.try_recv().is_err());
    f.jobs
        .cancel(TOOL_PRINCIPAL, CancelRequest::new(id.clone()))
        .await
        .unwrap();
    assert_lookup(&f.jobs, client_id, &id, JobStatus::Cancelled, None);
}
