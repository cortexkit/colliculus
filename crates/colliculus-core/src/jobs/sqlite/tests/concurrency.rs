use super::{tool::pending, *};
use cortexkit_role_budget::{ReleaseReply, Verdict, VerdictRequest};
use tokio::sync::{mpsc, oneshot};

type Grant = oneshot::Sender<Result<AccountForAnswer, Refusal>>;

struct HeldRouting {
    questions: mpsc::UnboundedSender<(AccountForRequest, Grant)>,
    released: Mutex<Vec<String>>,
    release_seen: Notify,
}

#[async_trait]
impl RoutingService for HeldRouting {
    async fn account_for(&self, request: AccountForRequest) -> Result<AccountForAnswer, Refusal> {
        let (send, receive) = oneshot::channel();
        self.questions.send((request, send)).unwrap();
        receive.await.unwrap()
    }

    async fn account_observe(
        &self,
        request: AccountObserveRequest,
    ) -> Result<crate::routing::ObserveDelivery, Refusal> {
        assert_eq!(request.kind, ObserveKind::RunFinished);
        self.released
            .lock()
            .unwrap()
            .push(request.admission_id.unwrap());
        self.release_seen.notify_one();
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

fn grant(request: AccountForRequest, until: u64) -> AccountForAnswer {
    AccountForAnswer::new(
        Admission {
            id: request.admission_id,
            state: "admitted".into(),
        },
        Account {
            provider: request.provider,
            account_id: "fixture-account".into(),
            credential_id: "fixture-credential".into(),
            method: "api_key".into(),
        },
        AccountPin::new("fixture-pin", 1, until, until, until, AccountMode::Admit),
        AccountReason {
            code: AccountReasonCode::Other("fixture".into()),
            decision_id: request.decision_id.unwrap(),
            policy_version: "1".into(),
            quota_fetched_at_ms: None,
            quota_age_band: "fresh".into(),
        },
    )
}

struct Lane {
    fixture: Fixture,
    jobs: Jobs,
    peer: Arc<HeldRouting>,
    questions: mpsc::UnboundedReceiver<(AccountForRequest, Grant)>,
    runner: Arc<ControlledRunner>,
}

impl Lane {
    fn new(queue_depth: usize) -> Self {
        let f = Fixture::new(
            LaneOptions {
                queue_depth,
                ..LaneOptions::default()
            },
            false,
        );
        let (send, questions) = mpsc::unbounded_channel();
        let peer = Arc::new(HeldRouting {
            questions: send,
            released: Mutex::default(),
            release_seen: Notify::new(),
        });
        let runner = Arc::new(ControlledRunner {
            store: Some(f.store.clone()),
            ..Default::default()
        });
        let mut engines = f.engines.clone();
        engines
            .iter_mut()
            .find(|engine| engine.kind == Kind::Image)
            .unwrap()
            .local = false;
        let jobs = Jobs::new(
            f.store.clone(),
            f.clock.clone(),
            engines,
            f.options.clone(),
            f.objects.clone(),
            peer.clone(),
            Some(runner.clone()),
        );
        Self {
            fixture: f,
            jobs,
            peer,
            questions,
            runner,
        }
    }
}

fn image(id: &str) -> SubmitRequest {
    request(id, Kind::Image, 0).with_decision_id("fixture-decision".into())
}

#[derive(Default)]
pub(super) struct Tracking {
    asked: AtomicUsize,
    pub(super) releases: Mutex<Vec<String>>,
    pub(super) hold_release: Mutex<Option<oneshot::Receiver<()>>>,
    hold_verdict: Mutex<Option<oneshot::Receiver<()>>>,
    release_seen: Notify,
}

#[async_trait]
impl budget::Owner for Tracking {
    async fn verdict(
        &self,
        _: VerdictRequest,
        _: Option<&Hold>,
    ) -> Result<budget::LimitVerdict<Verdict>, Unanswered> {
        let n = self.asked.fetch_add(1, Ordering::SeqCst);
        let held = self.hold_verdict.lock().unwrap().take();
        if let Some(held) = held {
            held.await.unwrap();
        }
        Ok(budget::LimitVerdict::legacy(Verdict::allow_with_hold(
            format!("hold-{n}"),
            60_000,
        )))
    }

    async fn release(
        &self,
        hold: &Hold,
        _: budget::ReleaseUse,
    ) -> Result<ReleaseReply, Unanswered> {
        self.releases.lock().unwrap().push(hold.id.clone());
        self.release_seen.notify_one();
        let held = self.hold_release.lock().unwrap().take();
        if let Some(held) = held {
            held.await.unwrap();
        }
        Ok(ReleaseReply::new(true))
    }
}

impl BatchEstimator for Tracking {
    fn estimate(
        &self,
        _: &Engine,
        _: &SubmitRequest,
        _: Option<u64>,
    ) -> Result<Option<u64>, Refusal> {
        Ok(Some(1))
    }
}

#[tokio::test]
async fn a_second_remote_voice_job_overtakes_the_first_at_the_routing_peer() {
    let mut lane = Lane::new(4);
    let routed = Arc::new(crate::routing::Routing::new(
        lane.fixture.store.clone(),
        lane.fixture.clock.clone(),
        lane.peer.clone(),
        10,
    ));
    let inner = Arc::get_mut(&mut lane.jobs.0).unwrap();
    inner.routing = routed.clone();
    inner
        .engines
        .write()
        .unwrap()
        .iter_mut()
        .find(|binding| binding.engine.kind == Kind::Transcribe)
        .unwrap()
        .engine
        .local = false;
    let work: Arc<dyn AdmissionWork> = Arc::new(lane.jobs.clone());
    routed.bind_work(Arc::downgrade(&work)).unwrap();
    let voice = |id| request(id, Kind::Transcribe, 20).with_decision_id("fixture-decision".into());
    let jobs = &lane.jobs;
    let mut first = Box::pin(jobs.submit("alice", voice("first-voice")));
    let (a_question, a_reply) = tokio::select! {
        question = lane.questions.recv() => question.unwrap(),
        _ = &mut first => panic!("the first voice job completed before its admission"),
    };
    let mut timers = Box::pin(async {
        (
            routed.next_timer_ms().await.unwrap(),
            routed.settle().await.unwrap(),
        )
    });
    std::future::poll_fn(|cx| {
        assert_eq!(timers.as_mut().poll(cx), std::task::Poll::Ready((None, ())));
        std::task::Poll::Ready(())
    })
    .await;

    let mut second = Box::pin(jobs.submit("alice", voice("second-voice")));
    let (b_question, b_reply) = tokio::select! {
        question = lane.questions.recv() => question.unwrap(),
        _ = &mut second => panic!("the second voice job completed before its admission"),
    };
    b_reply.send(Ok(grant(b_question, 1000))).unwrap();
    let id = second.await.unwrap().job_id;
    lane.runner.wait_started(&id).await;
    lane.runner.release(&id);
    jobs.settle().await.unwrap();
    assert_eq!(
        jobs.status_of("alice", &id).unwrap().status,
        JobStatus::Done
    );
    assert_eq!(
        jobs.admission_state(&a_question.conversation_key)
            .await
            .unwrap(),
        AdmissionState::Missing
    );
    a_reply.send(Ok(grant(a_question, 1000))).unwrap();
    let id = first.await.unwrap().job_id;
    lane.runner.wait_started(&id).await;

    lane.runner.release(&id);
    jobs.settle().await.unwrap();
}

#[tokio::test]
async fn held_admission_does_not_hold_up_start_finish_cancel_or_timer() {
    let mut lane = Lane::new(4);
    let jobs = &lane.jobs;
    let mut waiting = Box::pin(jobs.submit("alice", image("waiting-for-routing")));
    pending(waiting.as_mut()).await;
    let (question, answer) = lane.questions.try_recv().unwrap();
    assert!(jobs.0.gate.try_lock().is_ok(), "routing owns the lane gate");

    let next = jobs
        .submit("alice", request("next", Kind::Synthesize, 0))
        .await
        .unwrap()
        .job_id;
    lane.runner.wait_started(&next).await;
    lane.runner.release(&next);
    jobs.settle().await.unwrap();
    assert_eq!(
        jobs.status_of("alice", &next).unwrap().status,
        JobStatus::Done
    );

    let cancelled = jobs
        .submit("alice", request("cancelled", Kind::Video, 0))
        .await
        .unwrap()
        .job_id;
    let status = jobs
        .cancel("alice", CancelRequest::new(cancelled))
        .await
        .unwrap()
        .status;
    assert_eq!(status, JobStatus::Cancelled);
    jobs.fire_timer(0).await.unwrap();

    answer.send(Ok(grant(question, 1000))).unwrap();
    let id = waiting.await.unwrap().job_id;
    lane.runner.wait_started(&id).await;
    lane.runner.release(&id);
    jobs.settle().await.unwrap();
    assert_eq!(
        jobs.status_of("alice", &id).unwrap().status,
        JobStatus::Done
    );
}

#[tokio::test]
async fn callers_in_routing_take_places_until_refusal_or_drop() {
    let mut lane = Lane::new(1);
    for leave in [false, true] {
        let jobs = &lane.jobs;
        let mut waiting = Box::pin(jobs.submit("alice", image("waiting-for-routing")));
        pending(waiting.as_mut()).await;
        let (_question, answer) = lane.questions.try_recv().unwrap();
        assert_eq!(jobs.room_for(&Kind::Image).unwrap_err().code, "queue_full");
        let refused = jobs.submit("alice", image("overtaking")).await.unwrap_err();
        assert_eq!(refused.code, "queue_full");
        assert!(lane.questions.try_recv().is_err());

        if leave {
            drop(waiting);
            assert!(answer.is_closed());
        } else {
            answer
                .send(Err(refusal("route_unavailable", true)))
                .unwrap();
            assert_eq!(waiting.await.unwrap_err().code, "route_unavailable");
        }
        jobs.room_for(&Kind::Image).unwrap();
        assert!(jobs.live().unwrap().is_empty());
    }
}

#[tokio::test]
async fn a_grant_that_expires_before_commit_is_released_without_a_job() {
    let mut lane = Lane::new(1);
    let jobs = &lane.jobs;
    let mut waiting = Box::pin(jobs.submit("alice", image("expiring")));
    pending(waiting.as_mut()).await;
    let (question, answer) = lane.questions.try_recv().unwrap();
    let admission = question.admission_id.clone();
    lane.fixture.now(1_000);
    answer.send(Ok(grant(question, 1_000))).unwrap();
    let error = waiting.await.unwrap_err();
    assert_eq!(error.code, "admission_lapsed");
    assert!(jobs.live().unwrap().is_empty());
    assert_eq!(*lane.peer.released.lock().unwrap(), [admission]);
    jobs.room_for(&Kind::Image).unwrap();
}

#[tokio::test(start_paused = true)]
async fn held_budget_release_does_not_hold_up_dispatch_finish_or_cancel() {
    let mut lane = Lane::new(4);
    let owner = Arc::new(Tracking::default());
    lane.jobs = lane
        .jobs
        .with_budget(Budget::new(owner.clone()), owner.clone());
    let jobs = &lane.jobs;
    let mut first = Box::pin(jobs.submit("alice", image("has-a-hold")));
    pending(first.as_mut()).await;
    let (question, answer) = lane.questions.try_recv().unwrap();
    answer.send(Ok(grant(question, 1000))).unwrap();
    let id = first.await.unwrap().job_id;
    lane.runner.wait_started(&id).await;

    let mut queued = Box::pin(jobs.submit("alice", image("queued-behind-hold")));
    pending(queued.as_mut()).await;
    let (question, answer) = lane.questions.try_recv().unwrap();
    answer.send(Ok(grant(question, 1000))).unwrap();
    let queued = queued.await.unwrap().job_id;
    assert_eq!(
        jobs.status_of("alice", &queued).unwrap().status,
        JobStatus::Queued
    );

    let next = jobs
        .submit("alice", request("next", Kind::Synthesize, 0))
        .await
        .unwrap()
        .job_id;
    lane.runner.wait_started(&next).await;
    let after_next = jobs
        .submit("alice", request("after-next", Kind::Synthesize, 0))
        .await
        .unwrap()
        .job_id;
    let (release, held) = oneshot::channel();
    *owner.hold_release.lock().unwrap() = Some(held);
    let mut finished = Box::pin(jobs.finish(&id, Ok(output())));
    pending(finished.as_mut()).await;
    assert_eq!(*owner.releases.lock().unwrap(), ["hold-0"]);
    assert!(
        jobs.0.gate.try_lock().is_ok(),
        "a release owns the lane gate"
    );
    lane.runner.wait_started(&queued).await;
    jobs.fire_timer(0).await.unwrap();

    jobs.finish(&next, Ok(output())).await.unwrap();
    lane.runner.wait_started(&after_next).await;
    let status = jobs
        .cancel("alice", CancelRequest::new(after_next))
        .await
        .unwrap()
        .status;
    assert_eq!(status, JobStatus::Cancelled);
    release.send(()).unwrap();
    finished.await.unwrap();
    assert_eq!(*owner.releases.lock().unwrap(), ["hold-0"]);
    jobs.cancel("alice", CancelRequest::new(queued))
        .await
        .unwrap();
    assert_eq!(*owner.releases.lock().unwrap(), ["hold-0", "hold-1"]);
    jobs.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn overlapping_ordinary_submits_share_one_answer_with_or_without_budget() {
    for (enabled, hold_verdict) in [(false, false), (true, false), (true, true)] {
        let mut lane = Lane::new(4);
        let owner = Arc::new(Tracking::default());
        if enabled {
            lane.jobs = lane
                .jobs
                .with_budget(Budget::new(owner.clone()), owner.clone());
        }
        let verdict = hold_verdict.then(|| {
            let (send, receive) = oneshot::channel();
            *owner.hold_verdict.lock().unwrap() = Some(receive);
            send
        });
        let jobs = &lane.jobs;
        let mut first = Box::pin(jobs.submit("alice", image("same")));
        let mut second = Box::pin(jobs.submit("alice", image("same")));
        pending(first.as_mut()).await;
        if let Some(verdict) = verdict {
            pending(second.as_mut()).await;
            assert!(lane.questions.try_recv().is_err());
            assert_eq!(owner.asked.load(Ordering::SeqCst), 1);
            verdict.send(()).unwrap();
            pending(first.as_mut()).await;
        }
        let (question, answer) = lane.questions.try_recv().unwrap();
        pending(second.as_mut()).await;
        assert!(lane.questions.try_recv().is_err());
        answer.send(Ok(grant(question, 1000))).unwrap();
        let (first, second) = tokio::join!(first, second);
        let first = first.unwrap().job_id;
        assert_eq!(second.unwrap().job_id, first);
        lane.runner.wait_started(&first).await;
        assert_eq!(jobs.live().unwrap().len(), 1);
        assert_eq!(owner.asked.load(Ordering::SeqCst), usize::from(enabled));
        assert!(lane.questions.try_recv().is_err());
        assert_eq!(lane.runner.calls.load(Ordering::SeqCst), 1);
        jobs.cancel("alice", CancelRequest::new(first))
            .await
            .unwrap();
        assert_eq!(owner.releases.lock().unwrap().len(), usize::from(enabled));
    }
}

#[tokio::test(start_paused = true)]
async fn changed_submit_facts_release_the_grant_and_hold_before_refusing() {
    use cortexkit_role_media::bias::{MediaPrivacy, PrivacyRule};
    for (change, code) in [
        ("engine removed", "unsupported"),
        ("engine switched off", "engine_unavailable"),
        ("account changed", "unsupported"),
        ("privacy changed", "privacy_local_only"),
        ("admission expired", "admission_lapsed"),
        ("shutdown", "lane_paused"),
    ] {
        let mut lane = Lane::new(1);
        let owner = Arc::new(Tracking::default());
        lane.jobs = lane
            .jobs
            .with_budget(Budget::new(owner.clone()), owner.clone());
        let jobs = &lane.jobs;
        let mut submit = Box::pin(jobs.submit("alice", image("change")));
        pending(submit.as_mut()).await;
        let (question, answer) = lane.questions.try_recv().unwrap();
        let admission = question.admission_id.clone();
        match change {
            "engine removed" => jobs
                .0
                .engines
                .write()
                .unwrap()
                .retain(|b| b.engine.kind != Kind::Image),
            "engine switched off" => {
                lane.fixture
                    .store
                    .lock()
                    .unwrap()
                    .connection()
                    .execute(
                        "INSERT INTO engine_trials(provider,model,proven,unreadable_in,off_until)
                     VALUES ('fixture','image',0,?1,unixepoch()+86400)",
                        [env!("CARGO_PKG_VERSION")],
                    )
                    .unwrap();
            }
            "account changed" => {
                jobs.0
                    .engines
                    .write()
                    .unwrap()
                    .iter_mut()
                    .find(|b| b.engine.kind == Kind::Image)
                    .unwrap()
                    .account_provider = "replacement".into();
            }
            "privacy changed" => jobs.0.options.privacy.set(
                Kind::Image,
                Some(PrivacyRule::new(MediaPrivacy::LocalOnly, false)),
            ),
            "admission expired" => lane.fixture.now(1000),
            "shutdown" => {
                assert!(
                    jobs.0.gate.try_lock().is_ok(),
                    "shutdown would have to wait for routing"
                );
                jobs.shutdown().await.unwrap();
            }
            _ => unreachable!(),
        }
        answer.send(Ok(grant(question, 1000))).unwrap();
        assert_eq!(submit.await.unwrap_err().code, code, "{change}");
        assert!(jobs.live().unwrap().is_empty(), "{change}");
        assert_eq!(*lane.peer.released.lock().unwrap(), [admission], "{change}");
        assert_eq!(*owner.releases.lock().unwrap(), ["hold-0"], "{change}");
    }
}

#[tokio::test(start_paused = true)]
async fn dropped_submits_return_resources_before_they_have_a_row() {
    for grant_arrived in [false, true] {
        let mut lane = Lane::new(1);
        let owner = Arc::new(Tracking::default());
        lane.jobs = lane
            .jobs
            .with_budget(Budget::new(owner.clone()), owner.clone());
        let jobs = &lane.jobs;
        let mut submit = Box::pin(jobs.submit("alice", image("dropped")));
        pending(submit.as_mut()).await;
        let (question, answer) = lane.questions.try_recv().unwrap();
        if grant_arrived {
            let gate = jobs.0.gate.lock().await;
            let id = question.admission_id.clone();
            answer.send(Ok(grant(question, 1000))).unwrap();
            pending(submit.as_mut()).await;
            drop(submit);
            drop(gate);
            lane.peer.release_seen.notified().await;
            assert_eq!(*lane.peer.released.lock().unwrap(), [id]);
        } else {
            drop(submit);
            assert!(answer.is_closed());
        }
        owner.release_seen.notified().await;
        assert_eq!(*owner.releases.lock().unwrap(), ["hold-0"]);
        assert!(jobs.live().unwrap().is_empty());
        jobs.room_for(&Kind::Image).unwrap();
    }
}

#[tokio::test]
async fn committed_terminal_hold_survives_an_interrupted_release() {
    let mut lane = Lane::new(1);
    let owner = Arc::new(Tracking::default());
    lane.jobs = lane
        .jobs
        .with_budget(Budget::new(owner.clone()), owner.clone());
    let jobs = &lane.jobs;
    let mut submit = Box::pin(jobs.submit("alice", image("restart")));
    pending(submit.as_mut()).await;
    let (question, answer) = lane.questions.try_recv().unwrap();
    answer.send(Ok(grant(question, 1_000))).unwrap();
    let id = submit.await.unwrap().job_id;
    lane.runner.wait_started(&id).await;
    let (never_answered, held) = oneshot::channel();
    *owner.hold_release.lock().unwrap() = Some(held);
    let mut finish = Box::pin(jobs.finish(&id, Ok(output())));
    pending(finish.as_mut()).await;
    drop(finish);
    assert!(never_answered.is_closed());
    assert_eq!(
        jobs.status_of("alice", &id).unwrap().status,
        JobStatus::Done
    );
    assert_eq!(*owner.releases.lock().unwrap(), ["hold-0"]);
    jobs.shutdown().await.unwrap();

    let replacement = lane
        .fixture
        .replacement()
        .with_budget(Budget::new(owner.clone()), owner.clone());
    replacement.startup().await.unwrap();
    replacement.settle().await.unwrap();
    assert_eq!(
        replacement.status_of("alice", &id).unwrap().status,
        JobStatus::Done
    );
    assert_eq!(*owner.releases.lock().unwrap(), ["hold-0", "hold-0"]);
    assert_eq!(lane.runner.calls.load(Ordering::SeqCst), 1);
    let held = replacement
        .row(
            "SELECT budget_hold_id FROM jobs WHERE id=?1",
            [&id],
            |row| row.get::<_, Option<String>>(0),
        )
        .unwrap();
    assert_eq!(held, Some(None));
}

#[tokio::test]
async fn seeded_voice_and_media_admission_orders_balance_every_hold() {
    let mut lane = Lane::new(1);
    let owner = Arc::new(Tracking::default());
    lane.jobs = lane
        .jobs
        .with_budget(Budget::new(owner.clone()), owner.clone());
    for binding in lane.jobs.0.engines.write().unwrap().iter_mut() {
        binding.engine.local = false;
    }
    let mut seed = 0x7d35_680c_u32;
    let mut random = || {
        seed ^= seed << 13;
        seed ^= seed >> 17;
        seed ^= seed << 5;
        seed as usize
    };
    let mut used = BTreeSet::new();
    let kinds = [Kind::Image, Kind::Video, Kind::Transcribe];
    for round in 0..200 {
        let mut submissions = Vec::new();
        for kind in &kinds {
            let request = request(&format!("{round}-{}", kind.as_str()), kind.clone(), 20)
                .with_decision_id("fixture-decision".into());
            let jobs = lane.jobs.clone();
            let delay = random() % 8;
            submissions.push(tokio::spawn(async move {
                for _ in 0..delay {
                    tokio::task::yield_now().await;
                }
                jobs.submit("alice", request).await.unwrap().job_id
            }));
        }
        let mut waiting = Vec::new();
        for _ in &kinds {
            waiting.push(lane.questions.recv().await.unwrap());
        }
        while !waiting.is_empty() {
            let index = random() % waiting.len();
            let (question, answer) = waiting.swap_remove(index);
            answer.send(Ok(grant(question, 1000))).unwrap();
            tokio::task::yield_now().await;
        }
        for job in submissions {
            let id = job.await.unwrap();
            lane.runner.wait_started(&id).await;
            if random().is_multiple_of(2) {
                let store = lane.fixture.store.lock().unwrap();
                let hold: String = store
                    .connection()
                    .query_row(
                        "SELECT budget_hold_id FROM jobs WHERE id=?1",
                        [&id],
                        |row| row.get(0),
                    )
                    .unwrap();
                assert!(used.insert(Hold::from_stored(hold).id));
                accounting::mark_budget_sent(store.connection(), &id).unwrap();
            }
            lane.runner.release(&id);
        }
        lane.jobs.settle().await.unwrap();
        assert_eq!(lane.runner.calls.load(Ordering::SeqCst), (round + 1) * 3);
        assert!(lane.jobs.live().unwrap().is_empty());
        for kind in &kinds {
            lane.jobs.room_for(kind).unwrap();
        }
    }
    let released = owner.releases.lock().unwrap();
    let asked = owner.asked.load(Ordering::SeqCst);
    assert_eq!(asked, 600);
    assert_eq!(asked, used.len() + released.len());
    for hold in released.iter() {
        assert!(
            used.insert(hold.clone()),
            "hold was spent or released twice"
        );
    }
}
