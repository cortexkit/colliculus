//! How a GPT-Live call ends once it has a server connection: one end
//! decision, `session.close` sent at most once, up to 10 s for the vendor's
//! final `session.closed`, and up to 30 s for the phone's `call_ended` when
//! Voice and Media ended the call itself (the two waits run together). Then
//! one committed end with its usage record, and the teardown.

use super::{super::gemini::STORE_RETRY, binding, end::EndTranscript, token::close, *};
use colliculus_core::realtime::{OpenaiLiveChange, OpenaiLiveEnd, OpenaiLiveUsage};
use colliculus_engines::{
    engine::EngineFailure,
    openai_live::{LiveConnection, LiveEvent, LiveUsage},
};
use cortexkit_role_media::{
    errors::Failure,
    usage::{Measure, Measurement, MeasurementRole, Source, Unit},
};
use serde_json::Value;
use tokio::time::Instant;

/// After `session.close`, how long the vendor's `session.closed` is awaited.
pub(super) const CLOSE_WAIT: Duration = Duration::from_secs(10);
/// How long a call that Voice and Media ended itself waits for the phone's
/// `call_ended`, which carries the camera time.
pub(super) const PHONE_WAIT: Duration = Duration::from_secs(30);
/// The whole end-of-call transcript of a call that a restart ended: until the
/// end, transcript lines are kept in memory only.
pub(super) const TRANSCRIPT_LOST: &str =
    "The call transcript was lost when Voice and Media restarted.";

/// Why a call ends. The first decision wins; later ones change nothing.
#[derive(Clone, Debug)]
pub(super) enum EndCause {
    /// The phone's `call_ended`.
    Phone,
    /// A token repeat with another offer: the phone lost the call's media
    /// connection, and there is no renegotiation.
    Replaced,
    /// No transcript delta from either side for too long.
    Silence,
    /// The routing admission's lease ran out, with what to say about it.
    Lapse(Failure),
    /// The spending check didn't allow the next minute.
    SpendLimit(Failure),
    /// Model Catalog withdrew the data the call was opened with.
    CatalogWithdrawn,
    /// `session.closed` arrived before any end was decided, with its reason.
    VendorClosed(Option<String>),
    /// The server connection was lost and could not be joined again.
    ConnectionLost,
    /// OpenAI said that the account's credit is used up, and the voice hasn't
    /// spoken since. It stands in for the cause that then ended the call,
    /// because OpenAI's own end of the session doesn't name money.
    Billing(EngineFailure),
    /// A progress write for the call failed.
    Storage(Failure),
    /// Startup found the call still running from before a restart.
    Restart,
}

impl EndCause {
    pub(super) fn storage(error: Refusal) -> Self {
        let mut failure = failure_of(storage());
        if let Some(reason) = error.detail.members.get("reason").and_then(Value::as_str) {
            failure = failure.with_detail([("reason".into(), reason.into())].into());
        }
        Self::Storage(failure)
    }

    /// Voice and Media ended the call, so the phone may not know yet.
    fn self_ended(&self) -> bool {
        !matches!(self, Self::Phone | Self::Replaced)
    }

    pub(super) fn failure(&self) -> Option<Failure> {
        match self {
            Self::Phone | Self::Replaced | Self::Silence => None,
            Self::VendorClosed(reason) => matches!(
                reason.as_deref(),
                Some("connection_lost" | "expired" | "content")
            )
            .then(|| failure_of(unavailable())),
            Self::Lapse(failure) | Self::SpendLimit(failure) | Self::Storage(failure) => {
                Some(failure.clone())
            }
            Self::CatalogWithdrawn => Some(crate::realtime::withdrawn_failure()),
            Self::ConnectionLost => Some(failure_of(unavailable())),
            Self::Billing(error) => Some(outcome::failure(error)),
            Self::Restart => Some(Failure::new(
                "module_restarted".into(),
                RefusalClass::Transient,
                "module restarted during call".into(),
            )),
        }
    }

    /// What routing has to know about the account before the call's admission is
    /// released, so that it stops choosing a key without credit.
    fn observation(&self, record: &Record, now_ms: u64) -> Option<AccountObserveRequest> {
        match self {
            Self::Billing(error) => {
                outcome::account_failure(error, &record.admission.admission.id, now_ms)
            }
            _ => None,
        }
    }

    /// The cause as logged: a code, never content.
    fn code(&self) -> &str {
        match self {
            Self::Phone => "call_ended",
            Self::Replaced => "offer_changed",
            Self::Silence => "silence",
            Self::Lapse(_) => "admission_lapsed",
            Self::SpendLimit(failure) => &failure.code,
            Self::CatalogWithdrawn => crate::catalog::WITHDRAWN_REASON,
            Self::VendorClosed(_) => "session_closed",
            Self::ConnectionLost => "connection_lost",
            Self::Billing(_) => "vendor_billing",
            Self::Storage(failure) => &failure.code,
            Self::Restart => "module_restarted",
        }
    }
}

/// A refusal as the `failure` of an ended call.
pub(super) fn failure_of(error: Refusal) -> Failure {
    let mut failure = Failure::new(error.code, error.detail.class, error.message);
    failure.retry_after_ms = error.detail.retry_after_ms;
    failure
}

/// The end of a call whose connection is owned by a running task: that task
/// settles and commits the end, and every caller waits for its answer.
pub(in crate::realtime::calls) struct Ending {
    cause: watch::Sender<Option<EndCause>>,
    /// The phone's `call_ended` has arrived.
    phone: watch::Sender<bool>,
    answer: watch::Sender<Option<Result<CallEndedAnswer, Refusal>>>,
}

impl Ending {
    pub(super) fn new() -> Self {
        Self {
            cause: watch::channel(None).0,
            phone: watch::channel(false).0,
            answer: watch::channel(None).0,
        }
    }

    /// Decides the end, unless one was already decided.
    pub(super) fn request(&self, cause: EndCause) {
        self.cause.send_if_modified(|current| {
            current.is_none().then(|| *current = Some(cause)).is_some()
        });
    }

    pub(super) fn causes(&self) -> watch::Receiver<Option<EndCause>> {
        self.cause.subscribe()
    }

    pub(super) fn decided(&self) -> bool {
        self.cause.borrow().is_some()
    }

    async fn answer(&self) -> Result<CallEndedAnswer, Refusal> {
        let mut answer = self.answer.subscribe();
        loop {
            if let Some(result) = answer.borrow_and_update().clone() {
                return result;
            }
            answer.changed().await.map_err(|_| storage())?;
        }
    }
}

impl Calls {
    /// Ends a call: through the task that owns its server connection when
    /// one does, otherwise at once.
    pub(super) async fn end_openai_live_call(
        self: &Arc<Self>,
        record: &Record,
        cause: EndCause,
    ) -> Result<CallEndedAnswer, Refusal> {
        let ending = self
            .openai_live_ends
            .lock()
            .unwrap()
            .get(&record.usage.record_id)
            .cloned();
        let Some(ending) = ending else {
            let end = OpenaiLiveEnd {
                failure: cause.failure(),
                ..Default::default()
            };
            return self.end_openai_live(record, end).await;
        };
        if matches!(cause, EndCause::Phone) {
            ending.phone.send_replace(true);
        }
        ending.request(cause);
        ending.answer().await
    }

    /// Sends `session.close` unless `session.closed` already came, then
    /// reads the connection until it comes (at most [`CLOSE_WAIT`]) and, for
    /// a call Voice and Media ended itself, waits for the phone's
    /// `call_ended` (at most [`PHONE_WAIT`]). Returns what `session.closed`
    /// carried, if it came, and the module time the call stopped being
    /// attached: when `session.closed` arrived, or else when the end was
    /// decided. Other events are passed to `heard`; newer usage is kept on
    /// the record.
    pub(super) async fn settle_openai_live(
        &self,
        record: &Record,
        ending: &Ending,
        cause: &EndCause,
        mut connection: Option<Box<dyn LiveConnection>>,
        mut closed: Option<Option<LiveUsage>>,
        heard: &mut (dyn FnMut(&str, &Value) + Send),
    ) -> (Option<Option<LiveUsage>>, u64) {
        let started = Instant::now();
        let mut detached_ms = self.now();
        if closed.is_none() {
            if let Some(connection) = &connection {
                close(connection.sender().as_ref(), record).await;
            }
        }
        let mut phone = ending.phone.subscribe();
        let wait_phone = cause.self_ended();
        loop {
            let now = Instant::now();
            let reading = closed.is_none() && connection.is_some() && now < started + CLOSE_WAIT;
            let waiting = wait_phone && !*phone.borrow_and_update() && now < started + PHONE_WAIT;
            if !reading && !waiting {
                break;
            }
            let until = if reading {
                started + CLOSE_WAIT
            } else {
                started + PHONE_WAIT
            };
            tokio::select! {
                event = next_event(&mut connection), if reading => match event {
                    Some(LiveEvent::Closed { usage, .. }) => {
                        closed = Some(usage);
                        detached_ms = self.now();
                    }
                    Some(LiveEvent::Other { kind, event }) => {
                        if kind == "session.usage.updated" {
                            self.keep_late_openai_live_usage(record, &event);
                        }
                        heard(&kind, &event);
                    }
                    None => connection = None,
                },
                _ = phone.changed(), if waiting => {},
                _ = tokio::time::sleep_until(until) => {},
            }
        }
        (closed, detached_ms)
    }

    /// Usage that arrives while the call is closing: a failed write is only
    /// logged, since the call is ending anyway.
    fn keep_late_openai_live_usage(&self, record: &Record, event: &Value) {
        if self.keep_openai_live_usage(record, event).is_err() {
            tracing::warn!(
                call_id = record.usage.call_id.as_deref().unwrap_or_default(),
                code = "storage_unavailable",
                "GPT-Live usage not saved"
            );
        }
    }

    /// Keeps the newest `session.usage.updated` values on the record.
    pub(super) fn keep_openai_live_usage(
        &self,
        record: &Record,
        event: &Value,
    ) -> Result<(), Refusal> {
        let Some(usage) = event.get("usage") else {
            return Ok(());
        };
        let usage = LiveUsage::read(usage);
        let usage = OpenaiLiveUsage {
            active_seconds: usage.active_seconds,
            paused_seconds: usage.paused_seconds,
        };
        match self
            .store
            .change_openai_live(&record.usage.record_id, OpenaiLiveChange::Usage(usage))
        {
            // The call ended meanwhile; its record no longer changes.
            Err(error) if error.code == "call_id_reuse" => Ok(()),
            result => result.map(|_| ()),
        }
    }

    /// Commits the end (retrying while storage fails), answers everyone
    /// waiting for it, sends `ended` on the watch and starts the teardown.
    /// `detached_ms` is the module time the call stopped being attached,
    /// which caps the camera time.
    pub(super) async fn commit_openai_live_end(
        self: &Arc<Self>,
        record: &Record,
        ending: &Ending,
        cause: &EndCause,
        (closed, detached_ms): (Option<Option<LiveUsage>>, u64),
        transcript: Option<EndTranscript>,
    ) {
        let id = &record.usage.record_id;
        let call_id = record.usage.call_id.as_deref().unwrap_or_default();
        let (ended, first, live) = loop {
            let committed = (|| {
                let mut calls = self.openai_live.lock().unwrap();
                let current = self
                    .store
                    .openai_live_binding(&record.usage.principal, call_id)?
                    .ok_or_else(storage)?;
                let now = self.now();
                let live = binding(&current)?;
                let (measurements, incomplete) = measurements(closed.as_ref(), live.usage.as_ref());
                let mut usage = current.usage.clone();
                usage.finished_at_ms = now;
                let mut end = OpenaiLiveEnd {
                    failure: cause.failure(),
                    measurements,
                    incomplete,
                    observation: cause.observation(record, detached_ms),
                    message: transcript
                        .as_ref()
                        .map(|transcript| transcript.keep(&usage, live.video_ms)),
                };
                add_camera_time(&mut end, &current, detached_ms)?;
                let (ended, first) = self.store.end_openai_live(id, end, now)?;
                Ok::<_, Refusal>((ended, first, first.then(|| calls.remove(id)).flatten()))
            })();
            match committed {
                Ok(committed) => break committed,
                Err(_) => {
                    tracing::warn!(
                        call_id,
                        code = "storage_unavailable",
                        "GPT-Live end not saved"
                    );
                    tokio::time::sleep(STORE_RETRY).await;
                }
            }
        };
        let answer = binding(&ended)
            .ok()
            .and_then(|binding| binding.ended_answer.clone())
            .ok_or_else(storage);
        if let (Some(live), Ok(answer)) = (&live, &answer) {
            let _ = live
                .events
                .send(ended_event(answer, ended.usage.finished_at_ms));
        }
        if let Some(live) = &live {
            drop(live.permit.lock().unwrap().take());
            live.sender.lock().unwrap().take();
            live.outbox.lock().unwrap().take();
        }
        ending.answer.send_replace(Some(answer));
        self.openai_live_ends.lock().unwrap().remove(id);
        tracing::info!(
            call_id,
            cause = cause.code(),
            outcome = if closed.is_some() {
                "closed"
            } else {
                "unconfirmed"
            },
            "GPT-Live call ended"
        );
        if first {
            let started = live.as_ref().map(|live| live.started.clone());
            self.resume_openai_live_teardown(ended, started);
        }
    }
}

/// The usage record's measurements, and whether they are incomplete. They
/// come from `session.closed`; without it (or without its active seconds),
/// from the newest `session.usage.updated`, marked incomplete. The total
/// `seconds` is never recorded: standby has its own role.
fn measurements(
    closed: Option<&Option<LiveUsage>>,
    kept: Option<&OpenaiLiveUsage>,
) -> (Vec<Measurement>, bool) {
    let (active, paused, incomplete) = match closed {
        Some(Some(usage)) if usage.active_seconds.is_some() => (
            usage.active_seconds.clone(),
            usage.paused_seconds.clone(),
            false,
        ),
        _ => (
            kept.and_then(|usage| usage.active_seconds.clone()),
            kept.and_then(|usage| usage.paused_seconds.clone()),
            true,
        ),
    };
    let second = |role, quantity| {
        Measurement::new(
            role,
            Unit::Second,
            quantity,
            Measure::Billed,
            Source::VendorReply,
        )
    };
    let mut measurements = Vec::new();
    if let Some(active) = active {
        measurements.push(second(MeasurementRole::InputAudio, active));
    }
    if let Some(paused) = paused.filter(|paused| paused.bytes().any(|b| matches!(b, b'1'..=b'9'))) {
        measurements.push(second(MeasurementRole::new("standby"), paused));
    }
    (measurements, incomplete)
}

/// Adds the camera time the phone reported in `call_ended` to an attached
/// call's end, as billed `input_video` seconds that are never more than the
/// call was attached (from the attach commit to `detached_ms`). Without a
/// report the camera may still have been on, so the record is marked
/// incomplete instead. A call that was never attached writes no record.
pub(super) fn add_camera_time(
    end: &mut OpenaiLiveEnd,
    record: &Record,
    detached_ms: u64,
) -> Result<(), Refusal> {
    let live = binding(record)?;
    if live.attached.is_none() {
        return Ok(());
    }
    match live.video_ms {
        Some(video_ms) => {
            let attached_ms = detached_ms.saturating_sub(record.usage.started_at_ms);
            end.measurements.push(Measurement::new(
                MeasurementRole::InputVideo,
                Unit::Second,
                seconds(video_ms.min(attached_ms)),
                Measure::Billed,
                Source::CallerReported,
            ));
        }
        None => end.incomplete = true,
    }
    Ok(())
}

/// Milliseconds as a plain decimal count of seconds, with no trailing zeros
/// after the point: 90400 is "90.4" and 2000 is "2".
fn seconds(ms: u64) -> String {
    let (whole, fraction) = (ms / 1_000, ms % 1_000);
    if fraction == 0 {
        return whole.to_string();
    }
    format!("{whole}.{fraction:03}")
        .trim_end_matches('0')
        .to_owned()
}

pub(super) async fn next_event(
    connection: &mut Option<Box<dyn LiveConnection>>,
) -> Option<LiveEvent> {
    match connection {
        Some(connection) => connection.next_event().await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn usage(active: Option<&str>, paused: Option<&str>) -> LiveUsage {
        LiveUsage {
            active_seconds: active.map(str::to_owned),
            paused_seconds: paused.map(str::to_owned),
            seconds: Some("999".into()),
        }
    }

    #[test]
    fn usage_comes_from_the_close_or_else_from_the_last_update_marked_incomplete() {
        let kept = OpenaiLiveUsage {
            active_seconds: Some("45".into()),
            paused_seconds: Some("0".into()),
        };
        let (closed, incomplete) =
            measurements(Some(&Some(usage(Some("111.5"), Some("0")))), Some(&kept));
        assert!(!incomplete);
        assert_eq!(closed.len(), 1);
        assert_eq!(closed[0].role, MeasurementRole::InputAudio);
        assert_eq!(
            (closed[0].unit.as_str(), closed[0].quantity.as_str()),
            ("second", "111.5")
        );
        assert_eq!(
            (closed[0].measure, closed[0].source),
            (Measure::Billed, Source::VendorReply)
        );
        for closed in [None, Some(&None), Some(&Some(usage(None, None)))] {
            let (kept, incomplete) = measurements(closed, Some(&kept));
            assert!(incomplete);
            assert_eq!(kept.len(), 1);
            assert_eq!(kept[0].quantity, "45");
        }
        assert_eq!(measurements(None, None), (Vec::new(), true));
        // Standby appears only when it is not zero, and the total never does.
        let (both, _) = measurements(Some(&Some(usage(Some("10"), Some("2.5")))), None);
        assert_eq!(
            both.iter()
                .map(|m| (m.role.as_str(), m.quantity.as_str()))
                .collect::<Vec<_>>(),
            [("input_audio", "10"), ("standby", "2.5")]
        );
    }

    #[test]
    fn end_failures_follow_the_cause() {
        let code = |cause: EndCause| cause.failure().map(|failure| failure.code);
        for cause in [
            EndCause::Phone,
            EndCause::Replaced,
            EndCause::Silence,
            EndCause::VendorClosed(Some("remote_hangup".into())),
            EndCause::VendorClosed(None),
        ] {
            assert_eq!(code(cause), None);
        }
        for reason in ["connection_lost", "expired", "content"] {
            assert_eq!(
                code(EndCause::VendorClosed(Some(reason.into()))).as_deref(),
                Some("vendor_unavailable")
            );
        }
        assert_eq!(
            code(EndCause::ConnectionLost).as_deref(),
            Some("vendor_unavailable")
        );
        assert_eq!(
            code(EndCause::storage(storage())).as_deref(),
            Some("storage_unavailable")
        );
        let billing = EndCause::Billing(EngineFailure::Classified {
            outcome: colliculus_engines::engine::ClassifiedOutcome::Billing,
            message: String::new(),
            provider_code: Some("insufficient_quota".into()),
            retry_after_ms: None,
        });
        let failure = billing.failure().unwrap();
        cortexkit_role_media::errors::check_failure(&failure).unwrap();
        assert_eq!(
            (failure.code.as_str(), failure.class),
            ("vendor_billing", RefusalClass::Permanent)
        );
        for (routing_code, expected, class) in [
            (None, "admission_lapsed", RefusalClass::Transient),
            (
                Some("account_hold"),
                "routing_refused",
                RefusalClass::Transient,
            ),
            (
                Some("policy_denied"),
                "routing_refused",
                RefusalClass::Permanent,
            ),
        ] {
            let lapse = crate::realtime::lapse_failure(routing_code);
            cortexkit_role_media::errors::check_failure(&lapse).unwrap();
            let failure = EndCause::Lapse(lapse).failure().unwrap();
            assert_eq!((failure.code.as_str(), failure.class), (expected, class));
            let named = failure
                .detail
                .as_ref()
                .and_then(|detail| detail.get("routing_code"));
            assert_eq!(named.map(String::as_str), routing_code);
        }
        let restarted = EndCause::Restart.failure().unwrap();
        assert_eq!(
            (restarted.code.as_str(), restarted.class),
            ("module_restarted", RefusalClass::Transient)
        );
    }

    #[test]
    fn end_failures_keep_a_database_reason_from_a_progress_write() {
        use crate::causes::{for_failure, Context, Progress, Work};
        use cortexkit_causes::Started;
        use rusqlite::{ffi, Error};

        let error = Error::SqliteFailure(ffi::Error::new(ffi::SQLITE_FULL), None);
        let refusal = colliculus_core::store::sqlite_refusal(storage(), &error);
        let failure = EndCause::storage(refusal).failure().unwrap();
        assert_eq!(failure.code, "storage_unavailable");
        assert_eq!(failure.detail.as_ref().unwrap()["reason"], "disk_full");
        let causes = for_failure(
            &failure,
            Context {
                work: Some(Work::Call),
                progress: Progress::Running,
                ..Context::default()
            },
        )
        .unwrap();
        let mut expected = cortexkit_store::sqlite_error_cause(&error, "colliculus");
        expected.started = Some(Started::from(Started::YES));
        assert_eq!(causes.as_slice(), &[expected]);
    }

    #[tokio::test(start_paused = true)]
    async fn spend_limit_end_logs_the_spending_failures_own_code() {
        use colliculus_core::budget;

        for (error, code) in [
            (budget::CheckRefusal::Unavailable, "spend_check_unavailable"),
            (
                budget::CheckRefusal::SpendingUnsettled,
                "spending_unsettled",
            ),
        ] {
            assert_eq!(
                EndCause::SpendLimit(budget::failure(&error, 0)).code(),
                code
            );
        }
    }

    #[test]
    fn camera_seconds_are_plain_decimals() {
        for (ms, text) in [
            (0, "0"),
            (2_000, "2"),
            (1_250, "1.25"),
            (90_400, "90.4"),
            (7, "0.007"),
            (86_400_000, "86400"),
        ] {
            assert_eq!(seconds(ms), text);
        }
    }
}
