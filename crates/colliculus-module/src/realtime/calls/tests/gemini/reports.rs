use super::{
    attach::start,
    binding::binding,
    front::{LiveFixture, AGENT, CALL, PRINCIPAL},
    token::{allow, TokenFixture},
};
use crate::{
    budget::tests::Fake as BudgetFake,
    realtime::calls::{gemini::applied_lines, *},
};
use colliculus_core::store::Store;
use serde_json::json;
use subc_client_rs::HandlerOutcome;

pub(in crate::realtime::calls::tests) async fn attach(f: &TokenFixture) {
    let pass = f.token(f.request()).await.unwrap();
    let interaction = pass.interaction_id.as_deref().unwrap();
    f.f.calls
        .started(PRINCIPAL, start(&pass, interaction))
        .await
        .unwrap();
}

fn report(f: &TokenFixture, body: CallReportBody) -> Result<CallReportAnswer, Refusal> {
    f.f.calls.gemini_call_report(
        PRINCIPAL,
        CallReportRequest::new(
            CALL.into(),
            body.seq,
            body.usage,
            body.transcript,
            body.said,
        ),
    )
}

fn watch(f: &TokenFixture) -> CallWatch {
    f.f.calls
        .watch(PRINCIPAL, WatchRequest::new(CALL.into()))
        .unwrap()
}

fn line(speaker: TranscriptSpeaker, text: &str) -> TranscriptLine {
    TranscriptLine::new("line-a".into(), speaker, text.into())
}

#[tokio::test]
async fn gemini_report_keeps_first_applied_line_and_usage_from_each_seq() {
    std::fs::create_dir_all("target/scratch").unwrap();
    let directory = tempfile::tempdir_in("target/scratch").unwrap();
    let path = directory.path().join("relay.sqlite");
    let budget = BudgetFake::new([allow()]);
    let live = LiveFixture::with_store(Some(13), budget.client(), Store::open(&path).unwrap());
    let f = TokenFixture::from_live(1, budget, live);
    attach(&f).await;

    let delta = |tokens| json!({"event_type":"usage_update","usage":{"total_input_tokens":tokens}});
    let third = CallReportBody::new(
        3,
        vec![delta(7)],
        vec![line(TranscriptSpeaker::Person, "first")],
        vec!["say-x".into()],
    );
    let first = CallReportBody::new(
        1,
        vec![delta(3)],
        vec![line(TranscriptSpeaker::Voice, "later")],
        vec!["say-x".into()],
    );
    for body in [&third, &first, &third] {
        assert_eq!(report(&f, body.clone()).unwrap().acked_seq, body.seq);
    }
    let mut conflicting = third.clone();
    conflicting.usage = vec![delta(80)];
    let err = report(&f, conflicting.clone()).unwrap_err();
    assert_eq!(err.code, "invalid_params");
    assert_eq!(err.detail.members["field"], "seq");

    let reopened = RealtimeStore::new(Arc::new(Mutex::new(Store::open(&path).unwrap())));
    let load = || reopened.gemini_binding(PRINCIPAL, CALL).unwrap().unwrap();
    assert_eq!(binding(&load()).reports, [third.clone(), first.clone()]);
    assert_eq!(
        applied_lines(&binding(&load()).reports)
            .cloned()
            .collect::<Vec<_>>(),
        third.transcript
    );

    let mut conflicting_first = first.clone();
    conflicting_first.usage = vec![delta(90)];
    let second = CallReportBody::new(2, vec![delta(11)], vec![], vec![]);
    let end = CallEndedRequest::new(CALL.into())
        .with_final_report(FinalReport::new(vec![second.clone(), conflicting_first]));
    let answer = f.f.calls.ended(PRINCIPAL, end.clone()).await.unwrap();
    let committed = load();
    assert_eq!(
        binding(&committed).reports,
        [third.clone(), first.clone(), second.clone()]
    );
    assert_eq!(committed.usage.measurements[0].quantity, "21");
    assert!(committed.usage.incomplete);
    assert_eq!(report(&f, conflicting).unwrap().acked_seq, 3);
    assert_eq!(
        report(&f, CallReportBody::new(0, vec![], vec![], vec![]))
            .unwrap()
            .acked_seq,
        0
    );
    assert_eq!(f.f.calls.ended(PRINCIPAL, end).await.unwrap(), answer);
    assert_eq!(binding(&load()).reports, [third, first, second]);
    assert!(watch(&f).replay.is_empty());
    assert_eq!(f.usage_count(), 1);
    f.f.calls.shutdown().await;
}

#[tokio::test]
async fn gemini_reply_replays_until_a_durable_report_acknowledges_it() {
    let f = TokenFixture::new(1, BudgetFake::new([allow()]));
    attach(&f).await;
    // A reply is admissible only after an outgoing attempt registered its exact target.
    let live =
        f.f.calls
            .gemini_live
            .lock()
            .unwrap()
            .values()
            .next()
            .unwrap()
            .clone();
    live.reports.lock().unwrap().reply_targets.insert(
        "invented-send".into(),
        (AGENT.into(), "invented-head".into()),
    );
    let reply = |session: &str| {
        serde_json::from_value(json!({
        "agent_id":AGENT, "session":session, "send_id":"invented-send", "mid":"invented-mid",
        "call_key":"invented-reply", "text":"Here is the answer.", "has_media":false,"level":"chat"
    })).unwrap()
    };
    let mut original = watch(&f);
    assert_eq!(f.f.calls.voice_reply(reply("another-head")), "no_call");
    assert!(original.events.try_recv().is_err());
    assert_eq!(f.f.calls.voice_reply(reply("invented-head")), "accepted");
    let say = original.events.try_recv().unwrap();
    assert_eq!(say.event_type, WatchType::Say);
    assert_eq!(
        say.text.as_deref(),
        Some(
            "[your full self answered the request you passed on; the person didn't say this \
             and hasn't heard it: tell them now]\nHere is the answer."
        )
    );
    assert_eq!(watch(&f).replay, std::slice::from_ref(&say));
    assert_eq!(f.f.calls.voice_reply(reply("invented-head")), "duplicate");
    assert!(original.events.try_recv().is_err());

    let id = say.say_id.unwrap();
    report(
        &f,
        CallReportBody::new(3, vec![], vec![], vec![id.clone(), id.clone()]),
    )
    .unwrap();
    report(&f, CallReportBody::new(1, vec![], vec![], vec![id])).unwrap();
    assert!(watch(&f).replay.is_empty());
    assert_eq!(f.f.calls.voice_reply(reply("invented-head")), "duplicate");
    assert!(original.events.try_recv().is_err());
    f.f.calls
        .ended(PRINCIPAL, CallEndedRequest::new(CALL.into()))
        .await
        .unwrap();
    assert_eq!(f.f.calls.voice_reply(reply("invented-head")), "no_call");
    f.f.calls.shutdown().await;
}

#[tokio::test]
async fn gemini_replays_only_the_newest_progress_and_none_after_the_answer() {
    let f = TokenFixture::new(1, BudgetFake::new([allow()]));
    attach(&f).await;
    let live =
        f.f.calls
            .gemini_live
            .lock()
            .unwrap()
            .values()
            .next()
            .unwrap()
            .clone();
    // The agent answers the first send and its resend alike.
    let sends = ["invented-send", "invented-send-r2"];
    for send in sends {
        let mut reports = live.reports.lock().unwrap();
        let target = (AGENT.into(), "invented-head".into());
        reports.reply_targets.insert(send.into(), target);
        reports.requests.insert(send.into(), sends[0].into());
    }
    let say = |send: &str, key: &str, progress: bool, text: &str| {
        let mut reply = json!({
            "agent_id": AGENT, "session": "invented-head", "send_id": send, "mid": "invented-mid",
            "call_key": key, "text": text, "has_media": false, "level": "chat"
        });
        if progress {
            reply["key"] = json!("invented-key");
        }
        let reply = serde_json::from_value(reply).unwrap();
        assert_eq!(f.f.calls.voice_reply(reply), "accepted");
    };
    let waiting = || {
        let replay = watch(&f).replay.into_iter();
        let texts = replay.map(|event| event.text.unwrap().split_once('\n').unwrap().1.to_owned());
        texts.collect::<Vec<_>>()
    };
    say(sends[0], "key-1", true, "Starting.");
    say(sends[1], "key-2", true, "Half done.");
    assert_eq!(waiting(), ["Half done."]);
    say(sends[1], "key-3", false, "Done.");
    say(sends[0], "key-4", true, "Too late.");
    assert_eq!(waiting(), ["Done."]);
    f.f.calls.shutdown().await;
}

#[tokio::test]
async fn gemini_final_accepts_the_maximum_encoded_request_at_the_handler() {
    const LIMIT: usize = 1_048_576;
    let f = TokenFixture::new(1, BudgetFake::new([allow()]));
    let handler = f.handler(60_000).await;
    attach(&f).await;
    let mut request = json!({"call_id":CALL,"final":{"reports": (1..=5).map(|seq| json!({
        "seq":seq,"usage":[{"padding":"x".repeat(200_000)}],"transcript":[],"said":[]
    })).collect::<Vec<_>>()}});
    let missing = LIMIT - serde_json::to_vec(&request).unwrap().len();
    request["final"]["reports"][0]["usage"][0]["padding"] = json!("x".repeat(200_000 + missing));
    assert_eq!(serde_json::to_vec(&request).unwrap().len(), LIMIT);
    let raw =
        serde_json::to_vec(&json!({"method":"realtime.call_ended", "params":request})).unwrap();
    let outcome = handler.request_as(PRINCIPAL, &raw).await;
    assert!(matches!(outcome, HandlerOutcome::Response(_)));
    assert_eq!(binding(&f.vendor.row()).reports.len(), 5);
    handler.shutdown().await.unwrap();
}
