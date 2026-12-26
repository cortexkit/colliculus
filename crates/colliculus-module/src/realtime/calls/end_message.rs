//! Brings the message about an ended call to its agent, for both kinds of calls.
//! The runner may take a message long before the agent's session has it, and may
//! still refuse it then, for example while the agent's account has no room. So
//! the message stays on the call's record, and is asked about and sent again
//! until it has arrived or a day has passed. Its texts are deleted then.

use super::{
    gemini::STORE_RETRY,
    handoffs::{send_transcript, write_call_record},
    *,
};
use crate::peers::runner::{Arrival, RunnerClient};
use colliculus_core::realtime::{EndMessage, EndSend, GeminiDuty, OpenaiLiveDuty};
use cortexkit_role_llm_runner::{errors, send::REASON_HOST_REFUSED};
use cortexkit_role_media::handoff::hand_off_send_id;
use cortexkit_role_tool_display::NoticeBody;

/// The pause before the runner is asked what became of a send. It doubles with
/// every question.
const ASK_FIRST_MS: u64 = 5_000;
const ASK_LAST_MS: u64 = 5 * 60_000;
/// The pause before a message that did not arrive is sent again. It doubles with
/// every failure.
const RESEND_FIRST_MS: u64 = 60_000;
const RESEND_LAST_MS: u64 = 30 * 60_000;
/// How long after the call its message is worth sending.
const TRY_FOR_MS: u64 = 24 * 60 * 60_000;
/// How often a pause looks at the clock, so a computer that slept goes on soon
/// after it wakes.
const TICK: Duration = Duration::from_secs(1);

/// What one try told about the message.
enum Step {
    /// Nothing more to do, for the reason named here.
    Done(&'static str),
    /// The newest send may still arrive, or may have arrived.
    Waiting,
    NotArrived(String),
    /// The module may not send into the agent's session now, which says nothing
    /// about the message.
    NoPermission,
}

/// The message of a call that ended when `usage` says, ready to be sent.
pub(super) fn end_message(usage: &UsageRecord, text: String, card: &NoticeBody) -> EndMessage {
    EndMessage {
        text,
        card: serde_json::to_value(card).unwrap_or_default(),
        card_due: true,
        sends: Vec::new(),
        asks: 0,
        failures: 0,
        next_at_ms: usage.finished_at_ms,
        until_ms: usage.finished_at_ms.saturating_add(TRY_FOR_MS),
    }
}

/// The id of the message's `number`th send, counted from 1. The first one is the
/// same for every version and after every restart.
pub(super) fn end_send_id(record: &Record, number: usize) -> String {
    let base = hand_off_send_id(call_id(record), &record.usage.principal, 0);
    let prefix = base
        .rsplit_once('-')
        .map_or(base.as_str(), |(prefix, _)| prefix);
    if number == 1 {
        format!("{prefix}-end")
    } else {
        format!("{prefix}-end-{number}")
    }
}

fn call_id(record: &Record) -> &str {
    record.usage.call_id.as_deref().unwrap_or_default()
}

fn agent_id(record: &Record) -> &str {
    match &record.work {
        Work::Gemini(binding) => &binding.agent_id,
        Work::OpenaiLive(binding) => &binding.agent_id,
        _ => "",
    }
}

fn doubled(first_ms: u64, last_ms: u64, times: u32) -> u64 {
    let factor = 1_u64.checked_shl(times).unwrap_or(u64::MAX);
    first_ms.saturating_mul(factor).min(last_ms)
}

fn step(arrival: Arrival) -> Step {
    match arrival {
        Arrival::Arrived => Step::Done("arrived"),
        Arrival::OnItsWay => Step::Waiting,
        // The same words would be refused again.
        Arrival::NotArrived(reason) if reason == REASON_HOST_REFUSED => Step::Done("host_refused"),
        Arrival::NotArrived(reason) => Step::NotArrived(reason),
        // It may have arrived, and must not arrive twice.
        Arrival::Unknown => Step::Done("delivery_unknown"),
    }
}

impl Calls {
    /// One try: asks what became of the newest send, or sends the message. While
    /// the call's own permission to send lasts, `renew` is false; later each try
    /// takes a new one. Answers the message as long as it has to be followed.
    pub(super) async fn try_end_message(
        &self,
        record: &Record,
        mut message: EndMessage,
        renew: bool,
    ) -> Option<EndMessage> {
        let step = if self.now() >= message.until_ms {
            Step::Done("given_up")
        } else if renew {
            let work = self.end_message_step(record, &mut message);
            self.with_permission(agent_id(record), call_id(record), work)
                .await
                .unwrap_or(Step::NoPermission)
        } else {
            self.end_message_step(record, &mut message).await
        };
        let code: &str = match &step {
            Step::Done(code) => code,
            Step::Waiting => "waiting",
            Step::NotArrived(reason) => reason,
            Step::NoPermission => "no_permission",
        };
        tracing::info!(
            call_id = call_id(record),
            agent_id = agent_id(record),
            send_id = message.sends.last().map(|send| send.send_id.as_str()),
            code,
            "voice call message"
        );
        let now = self.now();
        match step {
            Step::Done(_) => {
                self.finish_end_message(record).await;
                return None;
            }
            // The permission of the call ran out before the call's end was handled.
            Step::NoPermission if !renew => message.next_at_ms = now,
            Step::Waiting | Step::NoPermission if message.outstanding().is_some() => {
                let pause = doubled(ASK_FIRST_MS, ASK_LAST_MS, message.asks);
                message.next_at_ms = now.saturating_add(pause);
                message.asks = message.asks.saturating_add(1);
            }
            Step::NotArrived(reason) => {
                if message.outstanding().is_some() {
                    fail_newest(&mut message, &reason);
                }
                send_later(&mut message, now);
            }
            Step::Waiting | Step::NoPermission => send_later(&mut message, now),
        }
        self.save_end_message(record, &message)
            .await
            .then_some(message)
    }

    /// Tries again until the message has arrived or its day is over.
    pub(super) async fn follow_end_message(&self, record: &Record, mut message: EndMessage) {
        loop {
            let at = message.next_at_ms.min(message.until_ms);
            loop {
                let left = at.saturating_sub(self.now());
                if left == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(left).min(TICK)).await;
            }
            match self.try_end_message(record, message, true).await {
                Some(next) => message = next,
                None => return,
            }
        }
    }

    async fn end_message_step(&self, record: &Record, message: &mut EndMessage) -> Step {
        let Some(front) = &self.front else {
            return Step::Done("no_front");
        };
        if let Some(send) = message.outstanding().cloned() {
            let runner = (front.runner)(&send.target);
            let asked = runner.send_status(&send.send_id);
            return match tokio::time::timeout(self.timeout(), asked).await {
                Ok(Ok(reply)) => {
                    let arrival = runner.arrival(&reply, None).await;
                    if message.card_due && matches!(arrival, Arrival::Arrived | Arrival::OnItsWay) {
                        // The message got through where its card didn't. One more try.
                        self.write_end_card(front, record, &send, message).await;
                        message.card_due = false;
                    }
                    step(arrival)
                }
                Ok(Err(error)) => match error.refusal_code() {
                    // It was lost on the way out, so its id is still free.
                    Some(errors::UNKNOWN_SEND) => {
                        self.send_end_message(front, record, message, &send, &runner)
                            .await
                    }
                    Some(errors::SCOPE_OWNER_MISMATCH) => Step::NoPermission,
                    _ => Step::Waiting,
                },
                Err(_) => Step::Waiting,
            };
        }
        // The agent may have moved since the last try.
        let located = front.directory.locate_head(agent_id(record));
        let Ok(Ok(Some(target))) = tokio::time::timeout(self.timeout(), located).await else {
            return Step::NotArrived("no_head".into());
        };
        let send = EndSend {
            send_id: end_send_id(record, message.sends.len() + 1),
            target,
            failure: None,
        };
        message.sends.push(send.clone());
        message.asks = 0;
        // On the record before it goes out, so a restart asks about it first.
        if !self.save_end_message(record, message).await {
            return Step::Done("not_recorded");
        }
        let runner = (front.runner)(&send.target);
        self.send_end_message(front, record, message, &send, &runner)
            .await
    }

    async fn send_end_message(
        &self,
        front: &VoiceFrontInputs,
        record: &Record,
        message: &mut EndMessage,
        send: &EndSend,
        runner: &RunnerClient,
    ) -> Step {
        message.card_due = !self.write_end_card(front, record, send, message).await;
        let sent = send_transcript(runner, &message.text, &send.send_id);
        match tokio::time::timeout(self.timeout(), sent).await {
            Ok(Ok(reply)) => match runner.arrival(&reply, None).await {
                // The next question about it tries the card once more.
                Arrival::Arrived if message.card_due => Step::Waiting,
                arrival => step(arrival),
            },
            Ok(Err(error)) => match error.refusal_code() {
                Some(errors::SCOPE_OWNER_MISMATCH) => {
                    fail_newest(message, errors::SCOPE_OWNER_MISMATCH);
                    Step::NoPermission
                }
                // The runner has a message under this id, or its answer was lost.
                Some(errors::SEND_ID_REUSE) | None => Step::Waiting,
                Some(code) => Step::NotArrived(code.to_owned()),
            },
            Err(_) => Step::Waiting,
        }
    }

    /// Writes the call's card under the id of `send`, because it is shown for the
    /// message with that id. False when it wasn't written.
    async fn write_end_card(
        &self,
        front: &VoiceFrontInputs,
        record: &Record,
        send: &EndSend,
        message: &EndMessage,
    ) -> bool {
        let Ok(card) = serde_json::from_value::<NoticeBody>(message.card.clone()) else {
            return true; // Trying again can't mend it.
        };
        let display = Some(&front.notice_display);
        write_call_record(display, &send.target, call_id(record), &send.send_id, &card).await
    }

    /// False when the record has no message to keep any more.
    pub(super) async fn save_end_message(&self, record: &Record, message: &EndMessage) -> bool {
        let id = &record.usage.record_id;
        self.until_stored(|| self.store.save_end_message(id, message, self.now()))
            .await
    }

    /// Ends the message's duty and deletes its texts, however it ended.
    pub(super) async fn finish_end_message(&self, record: &Record) {
        let id = &record.usage.record_id;
        self.until_stored(|| {
            if matches!(record.work, Work::OpenaiLive(_)) {
                let duty = OpenaiLiveDuty::Transcript;
                return self.store.complete_openai_live_duty(id, duty).map(drop);
            }
            for duty in [GeminiDuty::Transcript, GeminiDuty::Purge] {
                self.store.complete_gemini_duty(id, duty, self.now())?;
            }
            Ok(())
        })
        .await;
    }

    /// Repeats `write` while the store is unavailable. False when it was refused.
    async fn until_stored(&self, write: impl Fn() -> Result<(), Refusal>) -> bool {
        loop {
            match write() {
                Ok(()) => return true,
                Err(error) if error.code == "storage_unavailable" => {
                    tracing::warn!(code = %error.code, "voice call message not saved");
                }
                Err(_) => return false,
            }
            tokio::time::sleep(STORE_RETRY).await;
        }
    }
}

fn fail_newest(message: &mut EndMessage, reason: &str) {
    if let Some(send) = message.sends.last_mut() {
        send.failure = Some(reason.to_owned());
    }
}

fn send_later(message: &mut EndMessage, now_ms: u64) {
    let pause = doubled(RESEND_FIRST_MS, RESEND_LAST_MS, message.failures);
    message.next_at_ms = now_ms.saturating_add(pause);
    message.failures = message.failures.saturating_add(1);
}
