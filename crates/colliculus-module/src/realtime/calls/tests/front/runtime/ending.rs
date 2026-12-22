use super::*;
use crate::realtime::calls::front;

#[tokio::test(start_paused = true)]
async fn served_voice_front_reports_one_success_before_finish() {
    let f = FrontFixture::new();
    f.f.peers.success.store(true, Ordering::SeqCst);
    let _updates = f.attach_runtime().await;
    f.end_runtime().await;
    until(|| f.f.releases() == 1).await;
    let facts = f.f.peers.observations.lock().unwrap().clone();
    assert_eq!(
        facts
            .iter()
            .map(|v| v["kind"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["admission_started", "attempt", "run_finished"]
    );
    assert_eq!(facts[1]["attempt_outcome"], json!({"status":"served"}));
    assert!(f.f.row().admission_served);
    f.f.calls.shutdown().await;
}

fn live(f: &FrontFixture) -> Arc<Live> {
    f.f.calls
        .live
        .lock()
        .unwrap()
        .get(&("reader".into(), f.request().call_id))
        .unwrap()
        .clone()
}

fn spoken(updates: &mpsc::UnboundedSender<CallUpdate>) {
    updates
        .send(CallUpdate::ItemOpened("spoken".into()))
        .unwrap();
    updates
        .send(CallUpdate::InputTranscript {
            item_id: "spoken".into(),
            text: "Invented spoken turn".into(),
        })
        .unwrap();
    updates
        .send(CallUpdate::ItemClosed("spoken".into()))
        .unwrap();
}

fn held(reply: RunnerReply) -> (RunnerReply, Arc<Notify>, Arc<Notify>) {
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    (
        RunnerReply::Held {
            entered: entered.clone(),
            release: release.clone(),
            reply: Box::new(reply),
        },
        entered,
        release,
    )
}

#[tokio::test(start_paused = true)]
async fn restart_during_fork_cleanup_does_not_release_an_acknowledged_admission_again() {
    let f = FrontFixture::new();
    let (end, entered, _) = held(RunnerReply::Answer(
        json!({"fork_id":"fork-1","ended":true}),
    ));
    f.runner.script("session.fork_end", vec![end]);
    let _updates = f.attach_runtime().await;
    f.end_runtime().await;
    entered.notified().await;
    until(|| f.f.releases() == 1).await;
    assert!(f.f.row().cleanup_pending);
    assert_eq!(f.f.row().forks.len(), 1);
    f.f.calls.shutdown().await;
    f.f.calls.recover().await.unwrap();
    assert_eq!(
        f.f.releases(),
        1,
        "fork cleanup must not replay an acknowledged admission release"
    );
    f.f.calls.settled();
    turns().await;
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn restart_before_release_marker_write_retries_the_same_event_id() {
    let f = FrontFixture::new();
    let _updates = f.attach_runtime().await;
    f.f.sql("CREATE TRIGGER fail_release_marker BEFORE UPDATE ON realtime_records WHEN json_extract(NEW.body, '$.admission_released') = 1 BEGIN SELECT RAISE(FAIL, 'injected release marker failure'); END;");
    f.end_runtime().await;
    until(|| f.f.releases() == 1).await;
    turns().await;
    assert!(!f.f.row().admission_released);
    assert!(f.f.row().cleanup_pending);
    assert!(
        f.ends().is_empty(),
        "fork cleanup must wait for the durable release marker"
    );
    f.f.calls.shutdown().await;
    f.f.sql("DROP TRIGGER fail_release_marker");
    f.f.calls.recover().await.unwrap();
    turns().await;
    assert_eq!(f.f.releases(), 2);
    assert!(f.f.row().admission_released);
    let ids: Vec<_> =
        f.f.peers
            .observations
            .lock()
            .unwrap()
            .iter()
            .filter(|value| value["kind"] == "run_finished")
            .map(|value| value["event_id"].clone())
            .collect();
    assert_eq!(
        ids[0], ids[1],
        "recovery retries an uncommitted release under its stable id"
    );
    f.f.calls.settled();
    turns().await;
    f.f.calls.shutdown().await;
}

/// A runner's refusal. A transcript is refused twice: at the next step, then for
/// the next turn.
fn refused() -> RunnerReply {
    RunnerReply::Refused(json!({"code":"invented-final-refusal"}))
}

#[tokio::test(start_paused = true)]
async fn answer_waits_for_final_read_but_cleanup_never_blocks_transcript_or_lease() {
    let f = FrontFixture::new();
    f.adapter.hangup_blocked.store(true, Ordering::SeqCst);
    let (end, end_entered, end_release) = held(RunnerReply::Answer(
        json!({"fork_id":"fork-1","ended":true}),
    ));
    f.runner.script("session.fork_end", vec![end]);
    let (send, send_entered, send_release) = held(RunnerReply::Refused(
        json!({"code":"invented-final-refusal"}),
    ));
    f.runner.script("session.send", vec![send, refused()]);
    f.leases.script(
        "head_reader.end",
        vec![Ok(json!({"result":{"outcome":"not_current_call"}}))],
    );
    let updates = f.attach_runtime().await;
    let current = live(&f);
    spoken(&updates);
    updates
        .send(CallUpdate::ResponseCreated {
            response_id: "final-response".into(),
        })
        .unwrap();
    updates
        .send(CallUpdate::ItemOpened("final-item".into()))
        .unwrap();
    turns().await;
    let calls = f.f.calls.clone();
    let ending = tokio::spawn(async move {
        calls
            .ended("reader", CallEndedRequest::new("invented-call".into()))
            .await
    });
    until(|| current.closing.load(Ordering::SeqCst)).await;
    assert!(!ending.is_finished());
    assert!(!f.f.row().terminal);
    updates.send(usage()).unwrap();
    updates
        .send(CallUpdate::ItemClosed("final-item".into()))
        .unwrap();
    turns().await;
    assert!(
        !ending.is_finished(),
        "active response is still owed after item closure"
    );
    updates
        .send(CallUpdate::ResponseDone {
            response_id: "final-response".into(),
            usage: None,
        })
        .unwrap();
    assert_eq!(ending.await.unwrap().unwrap().status, CallStatus::Ended);
    end_entered.notified().await;
    send_entered.notified().await;
    until(|| f.f.releases() == 1 && f.adapter.hangups.load(Ordering::SeqCst) == 1).await;
    assert!(f.f.row().cleanup_pending);
    assert_eq!(f.f.row().usage.measurements[0].quantity, "1.25");
    assert!(
        f.leases.calls().is_empty(),
        "lease must outlast the transcript step"
    );
    send_release.notify_one();
    until(|| !f.leases.calls().is_empty()).await;
    assert_eq!(
        f.leases.calls()[0].params,
        json!({"agent_id":"invented-agent","purpose":"voice_front","call_id":"invented-call"})
    );
    end_release.notify_one();
    until(|| f.f.row().forks.is_empty()).await;
    assert!(f.f.row().cleanup_pending, "hang-up has not completed");
    f.adapter.hangup_gate.notify_one();
    until(|| !f.f.row().cleanup_pending).await;
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn failed_end_write_does_not_hold_transcript_or_lease_and_emits_no_ended() {
    let f = FrontFixture::new();
    f.runner.script("session.send", vec![refused(), refused()]);
    let updates = f.attach_runtime().await;
    let mut watch =
        f.f.calls
            .watch("reader", WatchRequest::new(f.request().call_id))
            .unwrap();
    f.f.sql("CREATE TRIGGER fail_end BEFORE INSERT ON realtime_ended_calls BEGIN SELECT RAISE(FAIL, 'invented failure'); END;");
    spoken(&updates);
    turns().await;
    f.end_runtime_result().await.unwrap_err();
    until(|| {
        f.runner
            .calls()
            .iter()
            .any(|call| call.method == "session.send")
            && !f.leases.calls().is_empty()
    })
    .await;
    assert!(!f.f.row().terminal);
    assert_eq!(f.f.releases(), 1);
    assert!(
        watch.events.try_recv().is_err(),
        "failed commit cannot announce ended"
    );
    f.f.sql("DROP TRIGGER fail_end;");
    tokio::time::advance(Duration::from_millis(1000)).await;
    until(|| f.f.row().terminal).await;
    assert_eq!(
        watch.events.recv().await.unwrap().event_type,
        WatchType::Ended
    );
    assert_eq!(f.leases.calls().len(), 1);
    f.f.calls.shutdown().await;
}

impl FrontFixture {
    async fn end_runtime_result(&self) -> Result<CallEndedAnswer, Refusal> {
        self.f
            .calls
            .ended("reader", CallEndedRequest::new(self.request().call_id))
            .await
    }
}

#[tokio::test(start_paused = true)]
async fn lease_end_names_each_call_even_with_another_unattached_token() {
    let f = FrontFixture::new();
    let _updates = f.attach_runtime().await;
    let mut second = f.request();
    second.call_id = "invented-redial".into();
    let token = f.token("reader", second).await.unwrap();
    f.end_runtime().await;
    until(|| f.leases.calls().len() == 1).await;
    assert_eq!(f.leases.calls()[0].params["call_id"], "invented-call");
    f.f.calls
        .started(
            "reader",
            CallStartedRequest::new(
                "invented-redial".into(),
                token.token_ref,
                "invented-redial-vendor".into(),
            ),
        )
        .await
        .unwrap();
    f.f.calls
        .ended("reader", CallEndedRequest::new("invented-redial".into()))
        .await
        .unwrap();
    until(|| f.leases.calls().len() == 2).await;
    assert_eq!(f.leases.calls()[1].params["call_id"], "invented-redial");
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn final_response_deadline_drops_late_usage_without_delaying_answer() {
    let f = FrontFixture::new();
    let updates = f.attach_runtime().await;
    let current = live(&f);
    updates
        .send(CallUpdate::ResponseCreated {
            response_id: "late-response".into(),
        })
        .unwrap();
    turns().await;
    let calls = f.f.calls.clone();
    let ending = tokio::spawn(async move {
        calls
            .ended("reader", CallEndedRequest::new("invented-call".into()))
            .await
    });
    until(|| current.closing.load(Ordering::SeqCst)).await;
    tokio::time::advance(Duration::from_millis(4999)).await;
    assert!(!ending.is_finished());
    tokio::time::advance(Duration::from_millis(1)).await;
    assert_eq!(ending.await.unwrap().unwrap().status, CallStatus::Ended);
    assert!(f.f.row().usage.measurements.is_empty());
    assert!(
        updates.send(usage()).is_err(),
        "the final read has dropped its socket"
    );
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn failed_fork_list_write_closes_without_installing_new_fork() {
    let f = FrontFixture::new();
    let _updates = f.attach_runtime().await;
    let current = live(&f);
    f.f.sql("CREATE TRIGGER fail_forks BEFORE UPDATE ON realtime_records BEGIN SELECT RAISE(FAIL, 'invented failure'); END;");
    assert!(
        front::refresh(f.f.calls.clone(), current.clone(), "invented-agent".into())
            .await
            .is_none()
    );
    until(|| current.closing.load(Ordering::SeqCst)).await;
    assert!(current
        .target
        .lock()
        .unwrap()
        .as_ref()
        .is_some_and(|fork| fork.id == "fork-1"));
    assert_eq!(
        f.end_runtime_result().await.unwrap_err().code,
        "storage_unavailable"
    );
    assert!(f.ends().contains(&"fork-2".into()));
    assert_eq!(f.f.row().forks.len(), 1);
    f.f.sql("DROP TRIGGER fail_forks;");
    tokio::time::advance(Duration::from_millis(1000)).await;
    until(|| f.f.row().terminal).await;
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn prepare_returning_at_closing_is_recorded_and_transport_failure_survives_for_settled() {
    let f = FrontFixture::new();
    let _updates = f.attach_runtime().await;
    let current = live(&f);
    let (prepare, entered, release) = held(RunnerReply::Answer(json!({"fork_id":"late-fork"})));
    f.runner.script("session.fork_prepare", vec![prepare]);
    f.runner.script(
        "session.fork_end",
        vec![
            RunnerReply::Refused(json!({"code":"unknown_fork"})),
            RunnerReply::Delayed(Duration::from_secs(10), Box::new(RunnerReply::Unavailable)),
        ],
    );
    let calls = f.f.calls.clone();
    let preparing_live = current.clone();
    let preparing = tokio::spawn(async move {
        front::refresh(calls, preparing_live, "invented-agent".into()).await
    });
    entered.notified().await;
    f.end_runtime().await;
    until(|| !f.leases.calls().is_empty() && f.f.row().forks.is_empty()).await;
    assert!(
        f.f.row().cleanup_pending,
        "an in-flight prepare still owns cleanup"
    );
    release.notify_one();
    until(|| f.f.row().forks.len() == 1).await;
    assert_eq!(f.f.row().forks[0].fork_id, "late-fork");
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(preparing.await.unwrap().is_none());
    assert!(f.f.row().cleanup_pending);
    assert_eq!(f.f.row().forks[0].fork_id, "late-fork");
    f.f.calls.shutdown().await;
    f.runner.script(
        "session.fork_end",
        vec![RunnerReply::Refused(json!({"code":"unknown_fork"}))],
    );
    f.f.calls.recover().await.unwrap();
    f.f.calls.settled();
    until(|| !f.f.row().cleanup_pending).await;
    assert_eq!(f.ends(), vec!["fork-1", "late-fork", "late-fork"]);
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn restart_tries_every_recorded_target_once_and_does_not_wait_in_recover() {
    let b = RunnerFake::new();
    let f = FrontFixture::with_relocation(Some(b.clone()));
    f.describe(true);
    let updates = f.attach_runtime().await;
    let current = live(&f);
    let old = current.fork.lock().unwrap().clone().unwrap();
    *current.asking.lock().unwrap() = Some(old.record());
    f.directory.locate.store(4, Ordering::SeqCst);
    handoffs::describe_runner(&b, true);
    b.script(
        "session.fork_prepare",
        vec![RunnerReply::Answer(json!({"fork_id":"fork-b"}))],
    );
    front::refresh(f.f.calls.clone(), current.clone(), "invented-agent".into())
        .await
        .unwrap();
    let forks = f.f.row().forks;
    assert_eq!(forks.len(), 2);
    assert_eq!(forks[0].target.session, "invented-head");
    assert_eq!(forks[1].target.session, "relocated-head");
    drop(updates);
    f.f.calls.shutdown().await;
    let (end, entered, release) = held(RunnerReply::Unavailable);
    f.runner.script("session.fork_end", vec![end]);
    b.script(
        "session.fork_end",
        vec![RunnerReply::Refused(json!({"code":"unknown_fork"}))],
    );
    f.f.calls.recover().await.unwrap();
    assert!(f.ends().is_empty());
    assert!(f
        .runner
        .calls()
        .iter()
        .all(|call| call.method != "session.send"));
    f.f.calls.settled();
    entered.notified().await;
    until(|| f.f.row().forks.len() == 1).await;
    assert!(f.f.row().cleanup_pending);
    assert_eq!(
        b.calls()
            .iter()
            .filter(|call| call.method == "session.fork_end")
            .count(),
        1
    );
    release.notify_one();
    until(|| !f.f.row().cleanup_pending).await;
    assert!(f.f.row().forks.is_empty());
    f.f.calls.settled();
    turns().await;
    assert_eq!(f.ends(), vec!["fork-1"]);
    f.f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn runner_ended_retiring_fork_keeps_same_id_on_relocated_target() {
    let b = RunnerFake::new();
    let f = FrontFixture::with_relocation(Some(b.clone()));
    let (ask, entered, release) = held(answer("Invented answer", "tool_call_refused"));
    f.runner.script("session.fork_ask", vec![ask]);
    let updates = f.attach_runtime().await;
    updates
        .send(function(
            "ask",
            "ask",
            r#"{"question":"Invented question"}"#,
        ))
        .unwrap();
    entered.notified().await;
    let current = live(&f);
    f.directory.locate.store(4, Ordering::SeqCst);
    handoffs::describe_runner(&b, true);
    b.script(
        "session.fork_prepare",
        vec![RunnerReply::Answer(json!({"fork_id":"fork-1"}))],
    );
    b.script(
        "session.fork_end",
        vec![RunnerReply::Refused(json!({"code":"unknown_fork"}))],
    );
    front::refresh(f.f.calls.clone(), current.clone(), "invented-agent".into())
        .await
        .unwrap();
    assert_eq!(f.f.row().forks.len(), 2);
    release.notify_one();
    until(|| !f.outputs().is_empty()).await;
    assert!(current
        .fork
        .lock()
        .unwrap()
        .as_ref()
        .is_some_and(|fork| fork.target.session == "relocated-head"));
    assert_eq!(f.f.row().forks.len(), 1);
    assert_eq!(f.f.row().forks[0].target.session, "relocated-head");
    f.end_runtime().await;
    until(|| f.f.row().forks.is_empty()).await;
    assert!(
        f.ends().is_empty(),
        "the runner already ended the old target's fork"
    );
    assert_eq!(
        b.calls()
            .iter()
            .filter(|call| call.method == "session.fork_end")
            .count(),
        1
    );
    f.f.calls.shutdown().await;
}
