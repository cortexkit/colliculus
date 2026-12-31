//! How a GPT-Live call ends, driven through the fake server connection:
//! `session.close` and the final `session.closed` with its usage
//! (live-conv.md, "Usage and graceful close": `usage` with `active_seconds`,
//! `paused_seconds` and `seconds`, and the `reason` table), the cumulative
//! `session.usage.updated`, silence and its holds, a lost connection joined
//! again with its 3 s replay (live-server-controls.md, "Replay on
//! attachment"), admission renewal and lapse, the per-minute spend hold, and
//! recovery after a restart. Ids, words and numbers are invented.

use super::super::*;
use super::delegation::{
    answer, commentary, delegation, heard, join, joined, never_got_in, receipt, reply,
    runner_params, send_event, send_raw, sent, thinking, vendor_closed, voice_said, watch, Sent,
};
use super::token::{
    allow, request, script_describe, LiveFixture, AGENT, CALL, HOLD, OFFER, PRINCIPAL, TTL,
};
use crate::{
    budget::tests::Fake as BudgetFake,
    peers::{fake::RunnerReply, PeerError},
};
use colliculus_core::realtime::OpenaiLiveBinding;
use colliculus_engines::openai_live::LiveUsage;
use cortexkit_role_budget::Verdict;
use cortexkit_role_media::{
    handoff::hand_off_send_id,
    usage::{Measure, Source, UsageRecord},
};

mod checkpoint;
mod coordination;

const MISSED: &str =
    "Part of the conversation was missed. If the caller asked for something, ask them to say it again.";
const LOST: &str = "The call transcript was lost when Voice and Media restarted.";

fn final_usage(active: &str) -> Option<LiveUsage> {
    Some(LiveUsage {
        active_seconds: Some(active.into()),
        paused_seconds: Some("0".into()),
        seconds: Some("999".into()),
    })
}

pub(super) fn closes(f: &LiveFixture) -> usize {
    sent(f).iter().filter(|sent| **sent == Sent::Close).count()
}

fn live(record: &Record) -> &OpenaiLiveBinding {
    match &record.work {
        Work::OpenaiLive(binding) => binding,
        _ => panic!("not an openai_live record"),
    }
}

/// The one usage record's active seconds, billed from the vendor's reply,
/// and whether the record is incomplete. Besides them the record may carry
/// only the camera time; the vendor's total is never recorded.
fn audio_seconds(f: &LiveFixture) -> (String, bool) {
    let usage: Vec<UsageRecord> = f.usage();
    assert_eq!(usage.len(), 1);
    let record = &usage[0];
    let roles: Vec<_> = record
        .measurements
        .iter()
        .map(|m| m.role.as_str())
        .collect();
    assert!(
        roles == ["input_audio"] || roles == ["input_audio", "input_video"],
        "{roles:?}"
    );
    let audio = &record.measurements[0];
    assert_eq!(audio.unit.as_str(), "second");
    assert_eq!(
        (audio.measure, audio.source),
        (Measure::Billed, Source::VendorReply)
    );
    (audio.quantity.clone(), record.incomplete)
}

/// The camera time on the one usage record, if it has one: seconds the
/// phone reported, billed as reported.
fn camera_seconds(f: &LiveFixture) -> Option<String> {
    let usage: Vec<UsageRecord> = f.usage();
    assert_eq!(usage.len(), 1);
    let video: Vec<_> = usage[0]
        .measurements
        .iter()
        .filter(|m| m.role.as_str() == "input_video")
        .collect();
    assert!(video.len() <= 1, "{video:?}");
    let video = video.first()?;
    assert_eq!(video.unit.as_str(), "second");
    assert_eq!(
        (video.measure, video.source),
        (Measure::Billed, Source::CallerReported)
    );
    Some(video.quantity.clone())
}

fn ended_event(watch: &mut CallWatch) -> Option<WatchEvent> {
    while let Ok(event) = watch.events.try_recv() {
        if event.event_type == WatchType::Ended {
            return Some(event);
        }
    }
    None
}

fn failure_code(event: &WatchEvent) -> Option<&str> {
    event.failure.as_ref().map(|failure| failure.code.as_str())
}

fn spawn_end(f: &LiveFixture, video_ms: Option<u64>) -> tokio::task::JoinHandle<CallEndedAnswer> {
    let calls = f.calls.clone();
    let mut request = CallEndedRequest::new(CALL.into());
    if let Some(video_ms) = video_ms {
        request = request.with_video_ms(video_ms);
    }
    tokio::spawn(async move { calls.ended(PRINCIPAL, request).await.unwrap() })
}

fn transcripts(f: &LiveFixture) -> Vec<Value> {
    let end = format!(
        "{}-end",
        hand_off_send_id(CALL, PRINCIPAL, 0)
            .rsplit_once('-')
            .unwrap()
            .0
    );
    runner_params(f, "session.send")
        .into_iter()
        .filter(|params| params["send_id"] == end)
        .collect()
}

/// The call card records written so far, each beside its send id.
fn cards(f: &LiveFixture) -> Vec<(String, Value)> {
    f.display
        .calls()
        .into_iter()
        .filter(|call| call.params["body"]["view"] == "call:1")
        .map(|call| {
            assert_eq!(call.method, "display.write");
            assert_eq!(call.params["kind"], "notice");
            assert_eq!(call.params["session"], "invented-head");
            (
                call.params["send_id"].as_str().unwrap().to_owned(),
                call.params["body"]["data"].clone(),
            )
        })
        .collect()
}

#[tokio::test(start_paused = true)]
async fn the_call_card_is_written_before_the_transcript_under_the_same_id() {
    let f = joined().await;
    f.runner.script(
        "session.fork_ask",
        vec![answer("The deploy is green."), answer("NEEDS_FONSO")],
    );
    // The hand-off is withdrawn once and arrives under its second id.
    f.runner.script(
        "session.send",
        vec![
            RunnerReply::Answer(json!({"state": "not_delivered", "reason": "withdrawn"})),
            receipt("active"),
            receipt("pending"),
        ],
    );
    heard(&f, "is the deploy green", 0, 900);
    delegation(&f, "item_q", 900);
    until(|| sent(&f).len() == 1).await;
    voice_said(&f, "It is green.", 1_000, 1_400);
    heard(&f, " restart the build ", 2_000, 2_900);
    delegation(&f, "item_h", 2_900);
    until(|| {
        sent(&f).contains(&thinking(
            Some("item_h"),
            "Passed on to Aster. Not done yet.",
        ))
    })
    .await;

    let (entered, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    f.display.script(
        "display.write",
        vec![RunnerReply::Held {
            entered: entered.clone(),
            release: release.clone(),
            reply: Box::new(RunnerReply::Raw(br#"{"result":"stored"}"#.to_vec())),
        }],
    );
    f.advance(65_000);
    spawn_end(&f, Some(1_000)).await.unwrap();
    entered.notified().await;
    assert!(
        transcripts(&f).is_empty(),
        "the record precedes the message"
    );
    release.notify_one();
    until(|| transcripts(&f).len() == 1).await;
    let record = f.record().unwrap();
    assert_eq!(
        cards(&f),
        [(
            transcripts(&f)[0]["send_id"].as_str().unwrap().to_owned(),
            json!({
                "call_id": CALL,
                "started_at_ms": record.usage.started_at_ms,
                "duration_ms": 65_000,
                "camera": true,
                "lines": [
                    {"who": "person", "text": "is the deploy green"},
                    {"who": "fonso", "text": "It is green."},
                    {"who": "person", "text": "restart the build"},
                ],
                "omitted_lines": 0,
                "passed_on": [format!("{}-r2", hand_off_send_id(CALL, PRINCIPAL, 1))],
            })
        )]
    );
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_failed_or_slow_card_write_neither_stops_nor_shortens_the_transcript_send() {
    for hangs in [false, true] {
        let f = joined().await;
        let refusal = RunnerReply::Refused(json!({"code": "module_warming"}));
        f.display.script(
            "display.write",
            vec![if hangs {
                RunnerReply::Held {
                    entered: Arc::new(Notify::new()),
                    release: Arc::new(Notify::new()),
                    reply: Box::new(refusal),
                }
            } else {
                refusal
            }],
        );
        // The fallback for a refused delivery keeps the id and its one record.
        f.runner.script(
            "session.send",
            vec![
                RunnerReply::Refused(json!({"code": "invalid_params"})),
                receipt("pending"),
            ],
        );
        heard(&f, "restart the build", 1_000, 1_400);
        spawn_end(&f, Some(0)).await.unwrap();
        tokio::time::timeout(Duration::from_secs(1), until(|| transcripts(&f).len() == 2))
            .await
            .unwrap();
        let cards = cards(&f);
        assert_eq!(cards.len(), 1);
        assert_eq!(cards[0].1["camera"], false);
        f.torn_down().await;
        f.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn an_end_that_was_not_saved_is_saved_a_second_later_whatever_the_renewal_wait_is() {
    let mut f = LiveFixture::new(BudgetFake::new([allow()]));
    let calls = Arc::get_mut(&mut f.calls).unwrap();
    calls.inputs.config.renewal_retry_ms = 600_000;
    f.token(request(Some(OFFER))).await.unwrap();
    let sql = |statement| {
        let store = f.calls.inputs.store.lock().unwrap();
        store.connection().execute_batch(statement).unwrap();
    };
    sql("CREATE TRIGGER fail_end BEFORE INSERT ON usage_entries BEGIN SELECT RAISE(ABORT, 'invented failure'); END;");
    let end = spawn_end(&f, None);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(closes(&f), 1);
    assert!(!end.is_finished());
    assert_eq!(f.lane.in_use(), 1);
    sql("DROP TRIGGER fail_end");
    let answer = tokio::time::timeout(Duration::from_secs(1), end)
        .await
        .expect("the end waits for the store alone")
        .unwrap();
    assert_eq!(answer.failure, None);
    f.torn_down().await;
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_call_without_a_word_leaves_neither_card_nor_message() {
    let f = joined().await;
    heard(&f, "  ", 0, 400);
    spawn_end(&f, None).await.unwrap();
    f.torn_down().await;
    assert!(transcripts(&f).is_empty());
    assert!(cards(&f).is_empty());
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_transcript_reaches_a_busy_fonso_at_its_next_step_or_waits_when_refused() {
    let next_step = json!(["steer", "idle_start"]);
    for (first, deliveries) in [
        (receipt("pending"), vec![next_step.clone()]),
        (
            RunnerReply::Refused(
                json!({"code": "invalid_params", "detail": {"field": "delivery"}}),
            ),
            vec![next_step.clone(), json!("queue")],
        ),
    ] {
        let f = joined().await;
        f.runner
            .script("session.send", vec![first, receipt("pending")]);
        heard(&f, "restart the build", 1_000, 1_400);
        spawn_end(&f, None).await.unwrap();
        until(|| transcripts(&f).len() == deliveries.len()).await;
        tokio::time::sleep(Duration::from_secs(5)).await;
        // Both sends carry the call's one transcript id, which `transcripts` filters by.
        let sent: Vec<_> = transcripts(&f)
            .iter()
            .map(|send| send["delivery"].clone())
            .collect();
        assert_eq!(sent, deliveries);
        f.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn the_phone_end_closes_once_and_records_the_final_usage_and_transcript() {
    let f = joined().await;
    let mut watch = watch(&f);
    *f.vendor.close_usage.lock().unwrap() = final_usage("111.5");
    f.runner.script("session.send", vec![receipt("active")]);
    heard(&f, "restart the", 1_000, 1_400);
    heard(&f, " build", 1_400, 1_800);
    voice_said(&f, "On it.", 2_000, 2_400);
    send_event(
        &f,
        json!({"type": "session.usage.updated", "event_id": "invented-usage",
            "usage": {"active_seconds": 45, "paused_seconds": 0, "seconds": 45},
            "context_window": {"usage_ratio": 0.1}}),
    );
    until(|| {
        f.record()
            .is_some_and(|record| live(&record).usage.is_some())
    })
    .await;

    let answer = spawn_end(&f, Some(90_400)).await.unwrap();
    assert_eq!(answer, CallEndedAnswer::new(CALL.into(), CallStatus::Ended));
    assert_eq!(closes(&f), 1);
    let ended = ended_event(&mut watch).unwrap();
    assert_eq!(failure_code(&ended), None);
    // Values from `session.closed`, not the earlier update, and complete.
    assert_eq!(audio_seconds(&f), ("111.5".into(), false));
    let record = f.record().unwrap();
    assert_eq!(live(&record).video_ms, Some(90_400));
    // A later end returns the same answer and keeps the first camera time.
    let again = f
        .calls
        .ended(
            PRINCIPAL,
            CallEndedRequest::new(CALL.into()).with_video_ms(5),
        )
        .await
        .unwrap();
    assert_eq!(again, answer);
    assert_eq!(live(&f.record().unwrap()).video_ms, Some(90_400));

    until(|| transcripts(&f).len() == 1).await;
    let message = transcripts(&f)[0].to_string();
    assert!(
        message.contains("the person [not passed]: restart the build"),
        "{message}"
    );
    assert!(message.contains("voice front: On it."), "{message}");
    f.torn_down().await;
    until(|| !f.record().unwrap().cleanup_pending).await;
    assert!(!live(&f.record().unwrap()).transcript_pending);
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn camera_time_is_the_reported_time_capped_at_the_attached_duration() {
    // Attached at t=0; the minute mark extends the spend hold once.
    let f = LiveFixture::new(BudgetFake::new([allow(), allow()]));
    f.token(request(Some(OFFER))).await.unwrap();
    *f.vendor.close_usage.lock().unwrap() = final_usage("90");
    f.advance(90_400);
    f.budget.wait_for_calls(2).await;
    // The phone reports more camera time than the call lasted.
    spawn_end(&f, Some(120_000)).await.unwrap();
    assert_eq!(audio_seconds(&f), ("90".into(), false));
    assert_eq!(camera_seconds(&f).as_deref(), Some("90.4"));
    f.calls.shutdown().await;

    // Less camera time than the call lasted is recorded as reported.
    let f = joined().await;
    *f.vendor.close_usage.lock().unwrap() = final_usage("2");
    f.advance(2_000);
    spawn_end(&f, Some(1_250)).await.unwrap();
    assert_eq!(audio_seconds(&f), ("2".into(), false));
    assert_eq!(camera_seconds(&f).as_deref(), Some("1.25"));
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn camera_time_stops_when_the_vendor_closes_the_session() {
    let f = joined().await;
    f.advance(5_000);
    vendor_closed(&f, "remote_hangup", final_usage("5"));
    tokio::time::sleep(Duration::from_secs(1)).await;
    // The phone reports in later; the time after the close is not counted.
    f.advance(10_000);
    spawn_end(&f, Some(120_000)).await.unwrap();
    assert_eq!(audio_seconds(&f), ("5".into(), false));
    assert_eq!(camera_seconds(&f).as_deref(), Some("5"));
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn without_reported_camera_time_the_record_has_none_and_is_incomplete() {
    let f = joined().await;
    *f.vendor.close_usage.lock().unwrap() = final_usage("7");
    f.advance(7_000);
    spawn_end(&f, None).await.unwrap();
    assert_eq!(audio_seconds(&f), ("7".into(), true));
    assert_eq!(camera_seconds(&f), None);
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn without_session_closed_the_last_update_is_recorded_incomplete() {
    let f = joined().await;
    f.vendor.quiet_close.store(true, Ordering::SeqCst);
    send_event(
        &f,
        json!({"type": "session.usage.updated", "event_id": "invented-usage",
            "usage": {"active_seconds": 30, "paused_seconds": 0, "seconds": 30}}),
    );
    until(|| {
        f.record()
            .is_some_and(|record| live(&record).usage.is_some())
    })
    .await;
    let started = tokio::time::Instant::now();
    let answer = spawn_end(&f, None).await.unwrap();
    assert_eq!(answer.failure, None);
    // The phone's own end waits 10 s for `session.closed`, not 30 s.
    let waited = started.elapsed();
    assert!(
        waited >= Duration::from_secs(10) && waited < Duration::from_secs(11),
        "{waited:?}"
    );
    assert_eq!(closes(&f), 1);
    assert_eq!(audio_seconds(&f), ("30".into(), true));
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn silence_ends_the_call_after_a_minute_and_waits_for_the_phone() {
    let f = joined().await;
    let mut watch = watch(&f);
    *f.vendor.close_usage.lock().unwrap() = final_usage("61");
    heard(&f, "hello", 0, 400);
    tokio::time::sleep(Duration::from_secs(59)).await;
    assert_eq!(closes(&f), 0);
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(closes(&f), 1);
    // Ended by Voice and Media: nothing is written until the phone reports
    // in (or 30 s pass), so its camera time can be kept.
    tokio::time::sleep(Duration::from_secs(20)).await;
    assert!(!f.record().unwrap().terminal);
    let answer = spawn_end(&f, Some(1_000)).await.unwrap();
    assert_eq!(answer.failure, None);
    assert_eq!(failure_code(&ended_event(&mut watch).unwrap()), None);
    assert_eq!(audio_seconds(&f), ("61".into(), false));
    assert_eq!(live(&f.record().unwrap()).video_ms, Some(1_000));
    assert_eq!(closes(&f), 1);
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_lookup_in_progress_holds_silence_until_it_ends() {
    let f = joined().await;
    let (entered, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    f.runner.script(
        "session.fork_ask",
        vec![RunnerReply::Held {
            entered: entered.clone(),
            release: release.clone(),
            reply: Box::new(answer("It is green.")),
        }],
    );
    heard(&f, "is the deploy green", 0, 900);
    tokio::time::sleep(Duration::from_secs(50)).await;
    delegation(&f, "item_s", 900);
    entered.notified().await;
    // Past the minute of silence, but the lookup is still running.
    tokio::time::sleep(Duration::from_secs(20)).await;
    assert_eq!(closes(&f), 0);
    release.notify_one();
    until(|| closes(&f) == 1).await;
    assert_eq!(sent(&f)[0], commentary("item_s", "It is green."));
    f.calls.shutdown().await;
}

/// A request the quick copy passes on, accepted by the runner.
async fn handed_off(f: &LiveFixture) -> String {
    f.runner
        .script("session.fork_ask", vec![answer("NEEDS_FONSO")]);
    f.runner.script("session.send", vec![receipt("active")]);
    heard(f, "please restart the build", 0, 1_000);
    delegation(f, "item_h", 1_000);
    until(|| {
        sent(f).contains(&thinking(
            Some("item_h"),
            "Passed on to Aster. Not done yet.",
        ))
    })
    .await;
    hand_off_send_id(CALL, PRINCIPAL, 1)
}

#[tokio::test(start_paused = true)]
async fn an_unanswered_hand_off_holds_silence_for_three_minutes_and_progress_does_not_release_it() {
    let f = joined().await;
    let send_id = handed_off(&f).await;
    tokio::time::sleep(Duration::from_secs(70)).await;
    assert_eq!(
        f.calls
            .voice_reply(reply(&send_id, "key-1", true, "Working on it.")),
        "accepted"
    );
    tokio::time::sleep(Duration::from_secs(100)).await;
    assert_eq!(closes(&f), 0);
    // 180 s after the last delta, the call ends anyway.
    tokio::time::sleep(Duration::from_secs(15)).await;
    assert_eq!(closes(&f), 1);
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_final_reply_releases_the_hold_and_a_failed_delivery_holds_nothing() {
    let f = joined().await;
    let send_id = handed_off(&f).await;
    tokio::time::sleep(Duration::from_secs(90)).await;
    assert_eq!(closes(&f), 0);
    assert_eq!(
        f.calls
            .voice_reply(reply(&send_id, "key-2", false, "Restarted.")),
        "accepted"
    );
    // Past the minute already, so the call ends once the answer is said.
    until(|| closes(&f) == 1).await;
    assert!(sent(&f).contains(&commentary("item_h", "Restarted.")));
    f.calls.shutdown().await;

    let f = joined().await;
    f.runner
        .script("session.fork_ask", vec![answer("NEEDS_FONSO")]);
    f.runner.script(
        "session.send",
        vec![RunnerReply::Refused(json!({"code": "not_allowed"}))],
    );
    heard(&f, "please restart the build", 0, 1_000);
    delegation(&f, "item_f", 1_000);
    until(|| sent(&f).contains(&commentary("item_f", "I couldn't pass that on just now."))).await;
    tokio::time::sleep(Duration::from_secs(61)).await;
    assert_eq!(closes(&f), 1);
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_lost_connection_is_joined_again_and_replays_are_acted_on_once() {
    let f = joined().await;
    f.runner
        .script("session.fork_ask", vec![answer("The deploy is green.")]);
    f.runner.script("session.send", vec![receipt("pending")]);
    let words = json!({"type": "session.input_transcript.delta", "event_id": "invented-words",
        "delta": "check the deploy", "start_ms": 0, "end_ms": 900});
    let request = json!({"type": "session.delegation.created", "event_id": "invented-request",
        "offset_ms": 900, "delegation": {"id": "item_r", "type": "delegation", "target": "client"}});
    send_raw(&f, words.clone());
    send_raw(&f, request.clone());
    until(|| sent(&f).len() == 1).await;
    assert_eq!(
        f.record().map(|record| live(&record).delegations.clone()),
        Some(vec!["item_r".to_owned()])
    );

    // A short gap: the replay covers it, so nothing is said about it.
    f.vendor.disconnect.notify_one();
    until(|| f.vendor.joins.load(Ordering::SeqCst) == 2).await;
    send_raw(&f, words.clone());
    send_raw(&f, request.clone());
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(sent(&f).len(), 1);

    // A 5 s gap is longer than the replay: the voice is told.
    *f.vendor.join_delay.lock().unwrap() = Duration::from_secs(5);
    f.vendor.disconnect.notify_one();
    tokio::time::sleep(Duration::from_secs(6)).await;
    assert_eq!(sent(&f).len(), 2);
    assert_eq!(sent(&f)[1], thinking(None, MISSED));
    send_raw(&f, words);
    send_raw(&f, request);
    tokio::time::sleep(Duration::from_secs(1)).await;
    // Acted on once: one question, one answer, and one line of words.
    assert_eq!(runner_params(&f, "session.fork_ask").len(), 1);
    assert_eq!(sent(&f).len(), 2);
    assert_eq!(f.vendor.joins.load(Ordering::SeqCst), 3);

    spawn_end(&f, None).await.unwrap();
    until(|| !transcripts(&f).is_empty()).await;
    let message = transcripts(&f)[0].to_string();
    assert_eq!(message.matches("check the deploy").count(), 1, "{message}");
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_connection_that_cannot_be_joined_again_ends_the_call() {
    let f = joined().await;
    let mut watch = watch(&f);
    f.vendor.join_failures.store(usize::MAX, Ordering::SeqCst);
    f.vendor.disconnect.notify_one();
    let started = tokio::time::Instant::now();
    until(|| f.vendor.joins.load(Ordering::SeqCst) > 2).await;
    // Rejoin for up to 10 s, then the 30 s wait for the phone.
    tokio::time::sleep(Duration::from_secs(45)).await;
    let ended = ended_event(&mut watch).unwrap();
    assert_eq!(failure_code(&ended), Some("vendor_unavailable"));
    assert!(started.elapsed() >= Duration::from_secs(40));
    // No connection to close, and no final usage.
    assert_eq!(closes(&f), 0);
    assert!(f.usage()[0].incomplete);
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn session_closed_first_sends_no_close_and_maps_its_reason() {
    for (reason, failure) in [
        ("remote_hangup", None),
        ("connection_lost", Some("vendor_unavailable")),
        ("expired", Some("vendor_unavailable")),
        ("content", Some("vendor_unavailable")),
    ] {
        let f = joined().await;
        let mut watch = watch(&f);
        vendor_closed(&f, reason, final_usage("12"));
        tokio::time::sleep(Duration::from_secs(29)).await;
        assert!(!f.record().unwrap().terminal, "{reason}");
        tokio::time::sleep(Duration::from_secs(2)).await;
        let ended = ended_event(&mut watch).unwrap();
        assert_eq!(failure_code(&ended), failure, "{reason}");
        // The phone never reported its camera time within the 30 s wait, so
        // the record has none and is incomplete despite the final usage.
        assert_eq!(audio_seconds(&f), ("12".into(), true));
        assert_eq!(camera_seconds(&f), None);
        assert_eq!(closes(&f), 0, "{reason}");
        f.calls.shutdown().await;
    }
}

/// OpenAI's `error` event about the session itself, naming none of our commands.
fn vendor_error(f: &LiveFixture, code: &str) {
    send_event(
        f,
        json!({"type": "error", "event_id": "invented-error", "error": {
            "type": "invented_type", "code": code, "message": "invented"}}),
    );
}

/// What routing was told about the call, in order.
fn observed(f: &LiveFixture) -> Vec<Value> {
    f.routing
        .calls()
        .into_iter()
        .filter(|(method, _)| method == "route.account_observe")
        .map(|(_, body)| body)
        .filter(|body| body["kind"] != "admission_started")
        .collect()
}

#[tokio::test(start_paused = true)]
async fn a_call_that_ends_after_the_credit_ran_out_says_so_and_tells_routing_once() {
    #[derive(Debug)]
    enum End {
        Closed(&'static str),
        Lost,
        Silence,
    }
    for (code, end) in [
        ("credit_balance_exhausted", End::Closed("remote_hangup")),
        ("insufficient_quota", End::Closed("connection_lost")),
        ("insufficient_quota", End::Lost),
        ("credit_balance_exhausted", End::Silence),
    ] {
        let f = joined().await;
        let mut watch = watch(&f);
        voice_said(&f, "Let me see", 0, 400);
        vendor_error(&f, code);
        // What the person says into the silence doesn't show that the voice works.
        heard(&f, "are you there", 500, 900);
        // A lost connection drops the events that nobody has read yet.
        tokio::time::sleep(Duration::from_secs(1)).await;
        match end {
            End::Closed(reason) => vendor_closed(&f, reason, final_usage("12")),
            End::Lost => {
                f.vendor.join_failures.store(usize::MAX, Ordering::SeqCst);
                f.vendor.disconnect.notify_one();
            }
            End::Silence => {}
        }
        // A minute of silence at most, then the 30 s wait for the phone.
        tokio::time::sleep(Duration::from_secs(100)).await;
        let ended = ended_event(&mut watch).unwrap();
        let failure = ended.failure.clone().unwrap();
        assert_eq!(failure.code, "vendor_billing", "{end:?}");
        assert_eq!(failure.class, RefusalClass::Permanent);
        assert_eq!(failure.detail.unwrap()["provider_code"], code);
        // A phone that reports its end later hears the same reason.
        let answer = spawn_end(&f, None).await.unwrap();
        assert_eq!(answer.failure, ended.failure);
        // The usage stays, and the record itself carries no failure.
        assert!(f.usage()[0].failure.is_none());

        f.torn_down().await;
        let observed = observed(&f);
        let kinds: Vec<_> = observed.iter().map(|body| &body["kind"]).collect();
        assert_eq!(kinds, ["credential_refused", "run_finished"], "{end:?}");
        assert_eq!(observed[0]["provider_code"], code);
        assert_eq!(
            observed[0]["admission_id"],
            json!(f.record().unwrap().admission.admission.id)
        );
        f.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn an_error_the_voice_talks_past_or_another_error_is_not_the_reason_of_the_end() {
    for (code, voice_goes_on) in [
        ("insufficient_quota", true),
        ("credit_balance_exhausted", true),
        ("rate_limit_exceeded", false),
        ("invented_code", false),
    ] {
        let f = joined().await;
        let mut watch = watch(&f);
        vendor_error(&f, code);
        if voice_goes_on {
            voice_said(&f, "Here I am", 500, 900);
        }
        vendor_closed(&f, "remote_hangup", final_usage("12"));
        tokio::time::sleep(Duration::from_secs(31)).await;
        assert_eq!(
            failure_code(&ended_event(&mut watch).unwrap()),
            None,
            "{code}"
        );
        f.torn_down().await;
        assert_eq!(f.routes("credential_refused"), 0, "{code}");
        f.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn hanging_up_after_the_credit_ran_out_is_an_ordinary_end() {
    let f = joined().await;
    vendor_error(&f, "insufficient_quota");
    // Lets the call's task read the error before the person hangs up.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let answer = spawn_end(&f, None).await.unwrap();
    assert_eq!(answer.failure, None);
    f.torn_down().await;
    assert_eq!(f.routes("credential_refused"), 0);
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn the_admission_is_renewed_at_half_its_lease_and_a_lapse_ends_the_call() {
    // Every minute of the call also extends the spend hold.
    let f = LiveFixture::new(BudgetFake::new([allow(), allow(), allow()]));
    f.token(request(Some(OFFER))).await.unwrap();
    let mut watch = watch(&f);
    let lease = |f: &LiveFixture| f.record().unwrap().admission.pin.lease_valid_until_ms;
    let first = lease(&f);
    f.advance(TTL / 2 + 1);
    until(|| lease(&f) > first).await;
    assert_eq!(f.record().unwrap().renewal_sequence, 1);
    let (renewals, admissions): (Vec<_>, Vec<_>) = f
        .routing
        .calls()
        .into_iter()
        .filter(|(method, _)| method == "route.account_for")
        .map(|(_, params)| params)
        .partition(|params| params["mode"] == "renew");
    assert_eq!((renewals.len(), admissions.len()), (1, 1));
    assert_eq!(
        renewals[0]["conversation_key"],
        admissions[0]["conversation_key"]
    );

    // Routing stops renewing; the call ends when the lease runs out.
    f.routing.refuse_renewals(true);
    let renewed = lease(&f);
    f.advance(renewed - f.calls.now() - 1);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(closes(&f), 0);
    f.advance(1);
    until(|| closes(&f) == 1).await;
    let answer = spawn_end(&f, None).await.unwrap();
    let failure = answer.failure.clone().unwrap();
    assert_eq!(failure.code, "routing_refused");
    assert_eq!(failure.detail.unwrap()["routing_code"], "account_hold");
    // The event and every later answer say the same; the usage record doesn't.
    assert_eq!(ended_event(&mut watch).unwrap().failure, answer.failure);
    assert_eq!(spawn_end(&f, None).await.unwrap(), answer);
    assert!(f.usage()[0].failure.is_none());
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_lapse_that_routing_said_nothing_about_ends_the_call_with_admission_lapsed() {
    let f = LiveFixture::new(BudgetFake::new([allow(), allow(), allow()]));
    f.token(request(Some(OFFER))).await.unwrap();
    let mut watch = watch(&f);
    // The computer slept through the whole lease, so no renewal was asked for.
    f.advance(TTL);
    until(|| closes(&f) == 1).await;
    let answer = spawn_end(&f, None).await.unwrap();
    assert_eq!(answer.failure.as_ref().unwrap().code, "admission_lapsed");
    assert_eq!(ended_event(&mut watch).unwrap().failure, answer.failure);
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn each_minute_extends_the_hold_and_a_refused_extension_ends_with_the_spend_limit() {
    let f = LiveFixture::new(BudgetFake::new([
        allow(),
        allow(),
        Verdict::Pending {
            limit: crate::budget::tests::limit(),
            card_id: "fixture-card".into(),
        },
    ]));
    f.token(request(Some(OFFER))).await.unwrap();
    let mut watch = watch(&f);
    heard(&f, "hello", 0, 400);
    f.advance(60_000);
    f.budget.wait_for_calls(2).await;
    let extension = f.budget.requests.lock().unwrap()[1].clone();
    assert!(extension.request_id.ends_with(":minute-1"));
    assert_eq!(extension.hold_id.as_deref(), Some(HOLD));
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(closes(&f), 0);

    f.advance(60_000);
    until(|| closes(&f) == 1).await;
    let answer = spawn_end(&f, None).await.unwrap();
    let failure = answer.failure.unwrap();
    assert_eq!(failure.code, "spend_limit_reached");
    assert_eq!(
        failure_code(&ended_event(&mut watch).unwrap()),
        Some("spend_limit_reached")
    );
    // The failure is on the answer; the usage record itself has none.
    assert!(f.usage()[0].failure.is_none());
    f.torn_down().await;
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn after_a_restart_a_running_call_is_closed_and_ended_with_module_restarted() {
    let f = joined().await;
    *f.vendor.close_usage.lock().unwrap() = final_usage("20");
    f.runner.script("session.send", vec![receipt("pending")]);
    f.calls.shutdown().await;
    assert!(!f.record().unwrap().terminal);
    // The lease has passed by the time Voice and Media is back: the join
    // still reads the key with the record's own admission credential.
    f.advance(TTL + 1);
    f.calls.recover().await.unwrap();
    until(|| closes(&f) == 1).await;
    assert_eq!(f.vendor.joins.load(Ordering::SeqCst), 2);
    let answer = spawn_end(&f, Some(3_000)).await.unwrap();
    assert_eq!(answer.failure.as_ref().unwrap().code, "module_restarted");
    assert_eq!(audio_seconds(&f), ("20".into(), false));
    // The call stayed attached across the restart, longer than the camera ran.
    assert_eq!(camera_seconds(&f).as_deref(), Some("3"));
    until(|| transcripts(&f).len() == 1).await;
    let message = &transcripts(&f)[0];
    assert!(message.to_string().contains(LOST));
    // Even without any recorded words the card goes with the message.
    let cards = cards(&f);
    assert_eq!(cards.len(), 1);
    assert_eq!(cards[0].0, message["send_id"]);
    assert_eq!(cards[0].1["lines"], json!([]));
    assert_eq!(cards[0].1["camera"], true);
    f.torn_down().await;
    // Asking again changes nothing: the same answer, no second session or
    // connection, and still one usage record.
    let repeated = spawn_end(&f, None).await.unwrap();
    assert_eq!(repeated, answer);
    assert_eq!(
        f.token(request(Some(OFFER))).await.unwrap_err().code,
        "call_id_reuse"
    );
    assert_eq!(f.vendor.joins.load(Ordering::SeqCst), 2);
    assert_eq!(closes(&f), 1);
    assert_eq!(f.usage().len(), 1);
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn after_a_restart_a_call_without_a_session_ends_at_once() {
    let f = LiveFixture::new(BudgetFake::new([allow()]));
    f.vendor.hold_create.store(true, Ordering::SeqCst);
    // The module stops while the create is in flight.
    tokio::select! {
        _ = f.token(request(Some(OFFER))) => panic!("the create was held"),
        _ = f.vendor.create_entered.notified() => {}
    }
    f.calls.shutdown().await;
    let record = f.record().unwrap();
    assert!(!record.terminal && live(&record).attached.is_none());
    f.calls.recover().await.unwrap();
    let record = f.record().unwrap();
    assert!(record.terminal);
    let answer = f
        .calls
        .store
        .call_ended_answer(PRINCIPAL, CALL)
        .unwrap()
        .unwrap();
    assert_eq!(answer.failure.unwrap().code, "module_restarted");
    // Nothing was joined, so there is nothing to close, record or report.
    assert_eq!(closes(&f), 0);
    assert!(f.usage().is_empty());
    until(|| *f.budget.releases.lock().unwrap() == [HOLD]).await;
    assert_eq!(
        f.token(request(Some(OFFER))).await.unwrap_err().code,
        "call_id_reuse"
    );
    f.calls.shutdown().await;
}

fn key_reads(f: &LiveFixture) -> usize {
    use crate::peers::fake::VaultCall;
    f.vault
        .calls()
        .iter()
        .filter(|call| matches!(call, VaultCall::GetScoped { .. }))
        .count()
}

#[tokio::test(start_paused = true)]
async fn a_withdrawal_refuses_a_gpt_live_call_before_its_session_is_created() {
    let f = LiveFixture::new(BudgetFake::new([allow()]));
    f.trust.withdraw();
    let error = f.token(request(Some(OFFER))).await.unwrap_err();
    assert_eq!(error.detail.members["reason"], "catalog_withdrawn");
    assert!(f.budget.requests.lock().unwrap().is_empty());
    assert_eq!(key_reads(&f), 0);

    let f = LiveFixture::new(BudgetFake::new([allow()]));
    let trust = f.trust.clone();
    f.vault.on_read(move || trust.withdraw());
    let error = f.token(request(Some(OFFER))).await.unwrap_err();
    assert_eq!(error.code, "engine_unavailable");
    assert_eq!(error.detail.members["reason"], "catalog_withdrawn");
    assert_eq!(key_reads(&f), 1);
    assert_eq!(f.vendor.created(), 0);
    f.torn_down().await;
    assert!(f.usage().is_empty());
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_withdrawal_after_the_create_joins_nothing_and_ends_the_call() {
    let f = LiveFixture::new(BudgetFake::new([allow()]));
    f.vendor.hold_create.store(true, Ordering::SeqCst);
    let calls = (f.calls.clone(), f.trust.clone(), f.vendor.clone());
    let withdraw = async {
        calls.2.create_entered.notified().await;
        calls.1.withdraw();
        // Past the second a look at the trust file may be used for.
        tokio::time::sleep(Duration::from_secs(1)).await;
        calls.2.create_release.notify_one();
    };
    let (answer, ()) = tokio::join!(f.token(request(Some(OFFER))), withdraw);
    let error = answer.unwrap_err();
    assert_eq!(error.detail.members["reason"], "catalog_withdrawn");
    assert_eq!(key_reads(&f), 1);
    assert_eq!(f.vendor.joins.load(Ordering::SeqCst), 0);
    let ended = f
        .calls
        .store
        .call_ended_answer(PRINCIPAL, CALL)
        .unwrap()
        .unwrap();
    assert_eq!(
        ended.failure.unwrap().detail.unwrap()["reason"],
        "catalog_withdrawn"
    );
    f.torn_down().await;
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn catalog_trust_sample_a_withdrawal_ends_a_gpt_live_call_once_with_its_usage_and_transcript()
{
    let f = LiveFixture::new(BudgetFake::new([allow()]));
    f.runner.script("session.send", vec![receipt("pending")]);
    f.token(request(Some(OFFER))).await.unwrap();
    *f.vendor.close_usage.lock().unwrap() = final_usage("20");
    let mut watch = watch(&f);
    heard(&f, "hello", 0, 400);
    f.trust.set_file(Err(std::io::ErrorKind::PermissionDenied));
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(closes(&f), 0, "an unchecked catalog ends nothing");

    f.trust.withdraw();
    until(|| closes(&f) == 1).await;
    let answer = spawn_end(&f, None).await.unwrap();
    let ended = ended_event(&mut watch).unwrap();
    assert_eq!(answer.failure, ended.failure);
    let ended = crate::service::Handler::watch_answer(&watch, ended);
    crate::catalog::samples::sample(
        "gpt-live-call-ended.json",
        serde_json::json!({"frame":"stream_data","event":ended,"ended_answer":answer}),
    );
    let failure = answer.failure.unwrap();
    assert_eq!(failure.code, "engine_unavailable");
    assert_eq!(failure.detail.unwrap()["reason"], "catalog_withdrawn");
    assert_eq!(audio_seconds(&f).0, "20");
    until(|| transcripts(&f).len() == 1).await;
    assert!(transcripts(&f)[0].to_string().contains("hello"));
    f.torn_down().await;
    assert_eq!(closes(&f), 1);
    f.calls.shutdown().await;
}

const DAY: u64 = 24 * 60 * 60_000;
const SAID: &str = "restart the build";

/// Every send of the end-of-call message, whatever its id.
fn messages(f: &LiveFixture) -> Vec<Value> {
    runner_params(f, "session.send")
}

fn asked(f: &LiveFixture) -> usize {
    f.runner_calls("session.send_status")
}

/// The ids of the first `count` sends.
fn end_ids(count: usize) -> Vec<String> {
    let base = hand_off_send_id(CALL, PRINCIPAL, 0);
    let prefix = base.rsplit_once('-').unwrap().0;
    let more = (2..=count).map(|n| format!("{prefix}-end-{n}"));
    std::iter::once(format!("{prefix}-end"))
        .chain(more)
        .collect()
}

fn ids(sends: &[Value]) -> Vec<&str> {
    let ids = sends.iter().map(|send| send["send_id"].as_str().unwrap());
    ids.collect()
}

/// What the record still holds of the conversation.
fn keeps_words(f: &LiveFixture) -> bool {
    let record = serde_json::to_string(&f.record().unwrap()).unwrap();
    record.contains(SAID)
}

/// Moves the clock on and lets everything that is due by then happen.
async fn later(f: &LiveFixture, ms: u64) {
    f.advance(ms);
    tokio::time::sleep(Duration::from_secs(2)).await;
}

/// Ends a call with one spoken line, up to the first try to send its message.
async fn hung_up(f: &LiveFixture, sends: Vec<RunnerReply>) {
    f.runner.script("session.send", sends);
    heard(f, SAID, 1_000, 1_400);
    spawn_end(f, None).await.unwrap();
    f.torn_down().await;
    later(f, 0).await;
}

/// Stops the module and starts it again.
async fn restarted(f: &LiveFixture) {
    f.calls.shutdown().await;
    f.calls.recover().await.unwrap();
    later(f, 0).await;
}

/// What the directory was asked for the leases, with the call each was for: a grant
/// for each read of the board, and each end.
fn leases(f: &LiveFixture) -> Vec<(&'static str, String)> {
    let calls = f.inputs.calls().into_iter();
    calls
        .filter_map(|call| {
            let what = match call.method.as_str() {
                "head_reader.board" => "grant",
                "head_reader.end" => "end",
                _ => return None,
            };
            assert_eq!(call.params["agent_id"], AGENT);
            Some((what, call.params["call_id"].as_str().unwrap().to_owned()))
        })
        .collect()
}

/// The message is under way, within the call's own lease.
fn under_way(f: &LiveFixture) {
    assert!(keeps_words(f) && f.record().unwrap().cleanup_pending);
    assert_eq!(leases(f), [("grant", CALL.to_owned())]);
}

/// Nothing is left to do: the words are deleted and the call's one lease is over.
fn finished(f: &LiveFixture) {
    assert!(!keeps_words(f) && !f.record().unwrap().cleanup_pending);
    assert_eq!(
        leases(f),
        [("grant", CALL.to_owned()), ("end", CALL.to_owned())]
    );
}

/// The message was never handed to a host, for example because it restarted.
fn dropped() -> RunnerReply {
    RunnerReply::Answer(json!({"state": "not_delivered", "reason": "handover_failed"}))
}

#[tokio::test(start_paused = true)]
async fn a_message_the_account_has_no_room_for_is_not_sent_again() {
    for (status, run, _) in never_got_in() {
        for restart in [false, true] {
            let f = LiveFixture::new(BudgetFake::new([allow()]));
            script_describe(&f.runner, &["run_ops", "run_status"]);
            let f = join(f).await;
            hung_up(&f, vec![receipt("pending"), receipt("active")]).await;
            f.runner.script(
                "session.send_status",
                vec![receipt("pending"), RunnerReply::Answer(status.clone())],
            );
            let runs = run.iter().cloned().map(RunnerReply::Answer);
            f.runner.script("run.status", runs.collect());

            later(&f, 4_999).await;
            assert_eq!(asked(&f), 0);
            later(&f, 1).await;
            assert_eq!(asked(&f), 1);
            // A pending message isn't there yet.
            under_way(&f);
            if restart {
                restarted(&f).await;
            } else {
                later(&f, 9_999).await;
                assert_eq!(asked(&f), 1);
                later(&f, 1).await;
            }
            assert_eq!((messages(&f).len(), asked(&f)), (1, 2));
            finished(&f);

            later(&f, DAY).await;
            assert_eq!((messages(&f).len(), asked(&f)), (1, 2));
            f.calls.shutdown().await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_moved_end_message_is_not_repeated_to_the_stale_head() {
    let f = joined().await;
    let moved = RunnerReply::Answer(json!({"state": "not_delivered", "reason": "session_moved"}));
    hung_up(&f, vec![receipt("pending"), receipt("active")]).await;
    f.runner.script("session.send_status", vec![moved]);

    later(&f, 5_000).await;
    assert_eq!(asked(&f), 1);
    later(&f, 5_000).await;
    assert_eq!(messages(&f).len(), 1);
    under_way(&f);
    later(&f, DAY).await;
    finished(&f);
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_message_that_a_restarting_host_dropped_is_sent_once_more_under_a_new_id() {
    for dropped_again in [false, true] {
        for restart in [false, true] {
            let f = joined().await;
            let second = if dropped_again {
                dropped()
            } else {
                receipt("active")
            };
            hung_up(&f, vec![receipt("pending"), second, receipt("active")]).await;
            f.runner
                .script("session.send_status", vec![dropped(), dropped()]);
            later(&f, 5_000).await;
            assert_eq!(asked(&f), 1);
            if restart {
                restarted(&f).await;
                assert_eq!(asked(&f), 2);
            }
            later(&f, 4_999).await;
            assert_eq!(messages(&f).len(), 1, "the host gets a moment");
            under_way(&f);
            later(&f, 1).await;

            let sent = messages(&f);
            assert_eq!(ids(&sent), end_ids(2));
            assert_eq!(sent[0]["prompt"], sent[1]["prompt"]);
            assert!(sent[1].to_string().contains(SAID));
            // The card is shown for the message that arrived, too.
            let cards = cards(&f);
            assert_eq!(cards.len(), 2);
            assert_eq!([&cards[0].0, &cards[1].0], [&end_ids(2)[0], &end_ids(2)[1]]);
            assert_eq!(cards[0].1, cards[1].1);
            finished(&f);

            later(&f, DAY).await;
            assert_eq!(messages(&f).len(), 2);
            f.calls.shutdown().await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_message_that_may_have_arrived_or_that_the_host_refuses_is_never_repeated() {
    for reply in [
        json!({"state": "active", "delivered": {"as": "unknown"}}),
        json!({"state": "invented"}),
        json!({"state": "not_delivered", "reason": "host_refused"}),
    ] {
        let f = joined().await;
        hung_up(&f, vec![RunnerReply::Answer(reply), receipt("active")]).await;
        finished(&f);
        later(&f, DAY).await;
        assert_eq!((messages(&f).len(), asked(&f)), (1, 0));
        f.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_lost_answer_is_asked_for_by_the_same_id_before_anything_is_sent_again() {
    // The runner has the message.
    let f = joined().await;
    hung_up(&f, vec![RunnerReply::Unavailable]).await;
    f.runner
        .script("session.send_status", vec![receipt("active")]);
    restarted(&f).await;
    assert_eq!((messages(&f).len(), asked(&f)), (1, 1));
    finished(&f);
    f.calls.shutdown().await;

    // It never got one, so the id is still free.
    let f = joined().await;
    hung_up(&f, vec![RunnerReply::Unavailable, receipt("active")]).await;
    f.runner.script(
        "session.send_status",
        vec![RunnerReply::Refused(json!({"code": "unknown_send"}))],
    );
    later(&f, 5_000).await;
    let sent = messages(&f);
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[0], sent[1]);
    finished(&f);
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_message_that_the_runner_took_before_a_restore_is_never_sent_again() {
    let took = || RunnerReply::Refused(json!({"code": "outcome_unknown"}));

    let f = joined().await;
    hung_up(&f, vec![took()]).await;
    later(&f, DAY).await;
    assert_eq!((messages(&f).len(), asked(&f)), (1, 0));
    finished(&f);
    f.calls.shutdown().await;

    let f = joined().await;
    hung_up(&f, vec![RunnerReply::Unavailable]).await;
    f.runner.script("session.send_status", vec![took()]);
    later(&f, 5_000).await;
    finished(&f);
    later(&f, DAY).await;
    assert_eq!((messages(&f).len(), asked(&f)), (1, 1));
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_message_that_stays_on_its_way_is_asked_about_four_times_and_then_deleted() {
    let f = joined().await;
    hung_up(&f, vec![receipt("pending")]).await;
    let pending = || receipt("pending");
    f.runner
        .script("session.send_status", (0..9).map(|_| pending()).collect());
    for (before, pause) in [5_000, 10_000, 20_000, 40_000].into_iter().enumerate() {
        under_way(&f);
        later(&f, pause - 1).await;
        assert_eq!(asked(&f), before);
        later(&f, 1).await;
        assert_eq!(asked(&f), before + 1);
    }
    finished(&f);
    later(&f, DAY).await;
    assert_eq!((messages(&f).len(), asked(&f)), (1, 4));
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_minute_and_a_half_after_the_call_nothing_is_asked_or_sent_and_the_words_are_deleted() {
    // The computer sleeps, or the module is away.
    for restart in [false, true] {
        let f = joined().await;
        hung_up(&f, vec![receipt("pending"), receipt("active")]).await;
        f.runner.script("session.send_status", vec![dropped()]);
        if restart {
            f.calls.shutdown().await;
            f.advance(90_000);
            assert!(keeps_words(&f));
            f.calls.recover().await.unwrap();
        } else {
            f.advance(90_000);
        }
        later(&f, 0).await;
        assert_eq!((messages(&f).len(), asked(&f)), (1, 0));
        finished(&f);
        f.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn without_the_calls_permission_the_message_is_given_up() {
    let stranger = || RunnerReply::Refused(json!({"code": "scope_owner_mismatch"}));
    // Refused at once, or when the runner is asked about it.
    for (sent, questions) in [(stranger(), 0), (receipt("pending"), 1)] {
        let f = joined().await;
        hung_up(&f, vec![sent, receipt("active")]).await;
        f.runner
            .script("session.send_status", vec![stranger(), receipt("active")]);
        later(&f, 5_000).await;
        finished(&f);
        later(&f, DAY).await;
        assert_eq!((messages(&f).len(), asked(&f)), (1, questions));
        finished(&f);
        f.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn the_lease_lasts_until_the_message_is_done_and_its_end_spares_a_newer_call() {
    const NEXT: &str = "invented-next-call";
    let f = join(LiveFixture::new(
        BudgetFake::new([allow()]).with_unused_release(),
    ))
    .await;
    let (entered, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    f.runner.script(
        "session.send",
        vec![RunnerReply::Held {
            entered: entered.clone(),
            release: release.clone(),
            reply: Box::new(receipt("pending")),
        }],
    );
    heard(&f, SAID, 1_000, 1_400);
    spawn_end(&f, None).await.unwrap();
    entered.notified().await;
    until(|| *f.budget.releases.lock().unwrap() == [HOLD]).await;
    assert_eq!(f.budget.release_params(), [json!({"hold_id":HOLD})]);
    under_way(&f);
    release.notify_one();
    later(&f, 0).await;
    under_way(&f);

    // The next call with the same Fonso takes the lease as it reads its context.
    let agent = colliculus_core::context::RegisteredAgent {
        agent_id: AGENT.into(),
        display_name: "Aster".into(),
        workspace_id: None,
    };
    f.calls
        .front_context(PRINCIPAL, &agent, NEXT)
        .await
        .unwrap();
    let not_current = json!({"result": {"outcome": "not_current_call"}});
    f.inputs.script("head_reader.end", vec![Ok(not_current)]);
    f.runner
        .script("session.send_status", vec![receipt("active")]);
    later(&f, 5_000).await;
    assert_eq!((messages(&f).len(), asked(&f)), (1, 1));
    assert!(!keeps_words(&f) && !f.record().unwrap().cleanup_pending);
    // Agent Coordination ends a lease only for the call that holds it.
    let expected = [("grant", CALL), ("grant", NEXT), ("end", CALL)];
    assert_eq!(
        leases(&f),
        expected.map(|(what, call)| (what, call.to_owned()))
    );
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn without_a_head_the_message_waits_and_goes_to_the_next_one() {
    let f = joined().await;
    let head = |session: &str| {
        Ok(
            json!({"result": {"runner_module": "invented-runner", "harness": "invented-harness",
            "session": session, "residence_epoch": 2}}),
        )
    };
    let gone = Err(PeerError::Refused(json!({"code": "no_head"})));
    f.inputs
        .script("runner_head.locate", vec![gone, head("next-head")]);
    hung_up(&f, vec![receipt("active")]).await;
    assert!(messages(&f).is_empty());
    later(&f, 5_000).await;
    // Nothing was sent before, so no id was used up.
    assert_eq!(ids(&messages(&f)), end_ids(1));
    let card = f.display.calls().pop().unwrap();
    assert_eq!(card.params["session"], "next-head");
    finished(&f);
    f.calls.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_card_that_failed_alone_is_written_once_more() {
    for second_fails in [false, true] {
        let f = joined().await;
        let refusal = || RunnerReply::Refused(json!({"code": "module_warming"}));
        let stored = RunnerReply::Raw(br#"{"result":"stored"}"#.to_vec());
        let second = if second_fails { refusal() } else { stored };
        f.display.script("display.write", vec![refusal(), second]);
        hung_up(&f, vec![receipt("active")]).await;
        assert_eq!(cards(&f).len(), 1);
        f.runner
            .script("session.send_status", vec![receipt("active")]);
        later(&f, 5_000).await;
        let cards = cards(&f);
        assert_eq!(cards.len(), 2);
        assert_eq!(cards[0], cards[1]);
        assert_eq!(messages(&f).len(), 1);
        finished(&f);
        f.calls.shutdown().await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_message_that_did_not_arrive_leaves_one_log_line_with_the_reason_and_no_words() {
    use crate::logging::tests::{in_fresh_process, Capture};
    use tracing_subscriber::prelude::*;

    if !in_fresh_process(&format!(
        "{}::a_message_that_did_not_arrive_leaves_one_log_line_with_the_reason_and_no_words",
        module_path!().split_once("::").unwrap().1
    )) {
        return;
    }
    let capture = Capture::default();
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(capture.clone()))
        .unwrap();
    let f = joined().await;
    let refused = json!({"state": "not_delivered", "reason": "routing_refused"});
    hung_up(&f, vec![RunnerReply::Answer(refused)]).await;
    finished(&f);
    f.calls.shutdown().await;
    let logs = std::mem::take(&mut *capture.0.lock().unwrap());
    let failed: Vec<_> = logs
        .iter()
        .filter(|entry| {
            entry
                .get("message")
                .is_some_and(|message| message == "voice call message not known to have arrived")
        })
        .collect();
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0]["code"], "routing_refused");
    assert_eq!(failed[0]["call_id"], CALL);
    let mut values = logs.iter().flat_map(|entry| entry.values());
    assert!(values.all(|value| !value.contains(SAID)));
}
