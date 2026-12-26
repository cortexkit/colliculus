//! Start-up with dictation and calls assembled together, as the module runs them.

use super::openai_live::token::{allow, LiveFixture, PRINCIPAL, TTL};
use super::*;
use crate::{
    budget::tests::Fake as BudgetFake,
    logging::tests::{in_fresh_process, Capture},
};

const OLD_CALL: &str = "invented-old-call";
const DICTATION: &str = "invented-dictation";

/// A dictation that was running when the module stopped, admitted like `call`.
fn insert_running_dictation(calls: &Calls, call: &Record) {
    let mut admission = call.admission.clone();
    admission.admission.id = "invented-dictation-admission".into();
    let now = calls.now();
    let usage = UsageRecord::new(
        "invented-dictation-record".into(),
        PRINCIPAL.into(),
        "openai".into(),
        "gpt-live-transcribe".into(),
        ChargeBasis::Vendor,
        UsageStatus::Cancelled,
    )
    .with_stream_id(DICTATION.into())
    .with_credential_ref(admission.account.credential_id.clone())
    .with_times(now, now);
    let record = calls
        .store
        .begin_stream(usage, admission, call.base_url.clone())
        .unwrap();
    calls
        .store
        .mark_stream_started(&record.usage.record_id)
        .unwrap();
}

#[tokio::test]
async fn startup_reads_the_records_of_dictation_and_calls_once_and_repeats_nothing() {
    use tracing_subscriber::prelude::*;

    if !in_fresh_process(&format!(
        "{}::startup_reads_the_records_of_dictation_and_calls_once_and_repeats_nothing",
        module_path!().split_once("::").unwrap().1
    )) {
        return;
    }
    let capture = Capture::default();
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(capture.clone()))
        .unwrap();
    // How many records each read of the store found, and how many had work left.
    let reads = || -> Vec<(u64, u64)> {
        let logs = capture.0.lock().unwrap();
        logs.iter()
            .filter(|entry| {
                entry
                    .get("message")
                    .is_some_and(|message| message == "live records read at start-up")
            })
            .map(|entry| {
                let count = |field: &str| entry[field].parse().unwrap();
                (count("read"), count("unfinished"))
            })
            .collect()
    };

    let f = LiveFixture::new(BudgetFake::new([allow()]));
    let store = &f.calls.store;
    // The old call started at 61,000, and its record can't end before that.
    f.advance(61_000);
    retired::insert(&f.calls, PRINCIPAL, OLD_CALL);
    let call = || store.retired_call(PRINCIPAL, OLD_CALL).unwrap().unwrap();
    let dictation = || store.stream(PRINCIPAL, DICTATION).unwrap().unwrap();
    insert_running_dictation(&f.calls, &call());

    let first = serve(&f.calls, &f.routing, &f.lane, PRINCIPAL, TTL).await;
    assert_eq!(reads(), [(2, 2)]);
    assert!(call().terminal);
    assert_eq!(dictation().usage.failure.unwrap().code, "module_restarted");
    until(|| !call().cleanup_pending && !dictation().cleanup_pending).await;
    assert_eq!(f.routes("run_finished"), 2);
    let ended = (call(), dictation());

    let _second = serve(&f.calls, &f.routing, &f.lane, PRINCIPAL, TTL).await;
    assert_eq!(reads(), [(2, 2), (2, 0)]);
    assert_eq!((call(), dictation()), ended);
    assert_eq!(f.routes("run_finished"), 2);
    drop(first);
    f.calls.shutdown().await;
}
