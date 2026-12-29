//! Brings the message about an ended call to its agent, for both kinds of calls.
//! Direct runner writes require the live call's permission. With newer peers,
//! Agent Coordination can instead take ownership and deliver the message later.

mod coordination;

use super::{
    gemini::STORE_RETRY,
    handoffs::{send_transcript, write_call_record},
    *,
};
use crate::peers::{
    runner::{Arrival, RUN_FAILED},
    voice_call_delivery::Route,
};
use colliculus_core::realtime::{EndDelivery, EndMessage, EndSend, GeminiDuty, OpenaiLiveDuty};
use cortexkit_role_llm_runner::{
    errors,
    send::{REASON_HOST_REFUSED, REASON_ROUTING_REFUSED, REASON_SESSION_MOVED},
    user_commands::OUTCOME_UNKNOWN,
};
use cortexkit_role_media::handoff::hand_off_send_id;
use cortexkit_role_tool_display::NoticeBody;

/// How long after the call its message is worth trying.
const TRY_FOR_MS: u64 = 90_000;
/// The pauses before the runner is asked what became of a send. They start again
/// after a send that did not arrive: the first one then precedes the second send,
/// and gives a host that restarts a moment.
const PAUSES_MS: [u64; 4] = [5_000, 10_000, 20_000, 40_000];
/// How often the message is sent at most, each time under an id of its own.
const SENDS_MAX: usize = 2;
/// How long one step may take, so a runner that doesn't answer leaves time to ask
/// it what became of the message.
const STEP_MAX: Duration = Duration::from_secs(15);
/// How long the message waits for the requests that were still being passed on when
/// the call ended. More would take the time that the message itself needs.
pub(super) const REQUESTS_MAX: Duration = Duration::from_secs(10);
/// How often a pause looks at the clock, so a computer that slept goes on soon
/// after it wakes.
const TICK: Duration = Duration::from_secs(1);

/// What one step told about the message.
enum Step {
    Arrived,
    /// The newest send may still arrive, or none could go out yet, for this reason.
    Waiting(&'static str),
    /// The newest send certainly did not arrive, and another one may.
    NotArrived(String),
    /// Nothing more can be done, for this reason.
    Over(String),
}

/// The message of a call that ended when `usage` says, ready to be sent.
pub(super) fn end_message(usage: &UsageRecord, text: String, card: &NoticeBody) -> EndMessage {
    EndMessage {
        text,
        card: serde_json::to_value(card).unwrap_or_default(),
        sends: Vec::new(),
        until_ms: until_ms(usage),
        delivery: EndDelivery::Undecided,
    }
}

/// From when on nobody tries to bring the message of this ended call any more.
pub(super) fn until_ms(usage: &UsageRecord) -> u64 {
    usage.finished_at_ms.saturating_add(TRY_FOR_MS)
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

fn step(arrival: Arrival) -> Step {
    match arrival {
        Arrival::Arrived => Step::Arrived,
        Arrival::OnItsWay => Step::Waiting("pending"),
        Arrival::NotArrived(reason) => not_arrived(reason),
        // It may have arrived, and must not arrive twice.
        Arrival::Unknown => Step::Over("delivery_unknown".into()),
    }
}

fn not_arrived(reason: String) -> Step {
    match reason.as_str() {
        // The host would refuse the same words again, and an account without room
        // or sign-in stays so for longer than there is time.
        REASON_HOST_REFUSED | REASON_ROUTING_REFUSED | RUN_FAILED | errors::SPEND_LIMIT_REACHED => {
            Step::Over(reason)
        }
        _ => Step::NotArrived(reason),
    }
}

impl Calls {
    /// Picks one way to deliver the call and keeps that choice on its record.
    pub(super) async fn finish_end_message(&self, record: &Record, mut message: EndMessage) {
        let route = match &message.delivery {
            EndDelivery::Direct => Route::Direct,
            // A restart must not send through the runner, even if a neighbour
            // no longer advertises the capability or the last reply was lost.
            EndDelivery::Coordinated(_) => Route::Wait,
            EndDelivery::Undecided if !message.sends.is_empty() => Route::Direct,
            EndDelivery::Undecided => self.call_delivery_route().await,
        };
        if route != Route::Direct {
            self.coordinate_end_message(record, message, route).await;
            return;
        }
        let (call_id, agent_id) = (call_id(record), agent_id(record));
        let result =
            if matches!(message.delivery, EndDelivery::Undecided) && message.sends.is_empty() {
                message.delivery = EndDelivery::Direct;
                if self.save_end_message(record, &message).await {
                    self.bring_to_agent(record, message).await
                } else {
                    Err("not_recorded".into())
                }
            } else {
                self.bring_to_agent(record, message).await
            };
        match result {
            Ok(()) => tracing::info!(call_id, agent_id, "voice call message arrived"),
            Err(code) => {
                tracing::warn!(
                    call_id,
                    agent_id,
                    code,
                    "voice call message not known to have arrived"
                );
            }
        }
        self.delete_end_message(record).await;
        self.finish_end_lease(record).await;
    }

    /// Uses the legacy direct send while the call's permission lasts. An error
    /// says why nobody can tell that it arrived.
    async fn bring_to_agent(&self, record: &Record, mut message: EndMessage) -> Result<(), String> {
        let Some(front) = &self.front else {
            return Err("no_front".into());
        };
        let mut pauses = PAUSES_MS.iter();
        let mut card_due = true;
        let mut reason = "too_late".to_owned();
        loop {
            let left = Duration::from_millis(message.until_ms.saturating_sub(self.now()));
            if left.is_zero() {
                return Err(reason);
            }
            let step = self.end_message_step(front, record, &mut message, &mut card_due);
            let step = tokio::time::timeout(left.min(STEP_MAX), step).await;
            reason = match step.unwrap_or(Step::Waiting("timeout")) {
                Step::Arrived => return Ok(()),
                Step::Over(reason) => return Err(reason),
                Step::Waiting(reason) => reason.to_owned(),
                Step::NotArrived(reason) if message.sends.len() >= SENDS_MAX => {
                    return Err(reason);
                }
                Step::NotArrived(reason) => {
                    // The next send saves this with it. A restart before that asks
                    // about this send again and hears the same.
                    if let Some(send) = message.sends.last_mut() {
                        send.failure = Some(reason.clone());
                    }
                    pauses = PAUSES_MS.iter();
                    reason
                }
            };
            let Some(pause) = pauses.next() else {
                return Err(reason);
            };
            let at = self.now().saturating_add(*pause);
            if at >= message.until_ms {
                // The permission isn't held only to wait out the time.
                return Err(reason);
            }
            loop {
                let left = at.saturating_sub(self.now());
                if left == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(left).min(TICK)).await;
            }
        }
    }

    /// Asks what became of the newest send, or sends the message. `card_due` while
    /// the call's card still has to be written for the newest send.
    async fn end_message_step(
        &self,
        front: &VoiceFrontInputs,
        record: &Record,
        message: &mut EndMessage,
        card_due: &mut bool,
    ) -> Step {
        if let Some(send) = message.outstanding().cloned() {
            let runner = (front.runner)(&send.target);
            return match runner.send_status(&send.send_id).await {
                Ok(reply) => {
                    let arrival = runner.arrival(&reply, None).await;
                    if *card_due && matches!(arrival, Arrival::Arrived | Arrival::OnItsWay) {
                        // The message got through where its card didn't. One more try.
                        self.write_end_card(front, record, &send, message).await;
                        *card_due = false;
                    }
                    step(arrival)
                }
                Err(error) => match error.refusal_code() {
                    // It was lost on the way out, so its id is still free.
                    Some(errors::UNKNOWN_SEND) => {
                        self.send_end_message(front, record, message, &send, card_due)
                            .await
                    }
                    Some(code @ (errors::SCOPE_OWNER_MISMATCH | OUTCOME_UNKNOWN)) => {
                        Step::Over(code.to_owned())
                    }
                    _ => Step::Waiting("no_answer"),
                },
            };
        }
        // The agent may have moved since the last send.
        let Ok(Some(target)) = front.directory.locate_head(agent_id(record)).await else {
            return Step::Waiting("no_head");
        };
        // The directory may still report the old head while the move settles.
        if message.sends.last().is_some_and(|send| {
            send.failure.as_deref() == Some(REASON_SESSION_MOVED) && send.target == target
        }) {
            return Step::Waiting(REASON_SESSION_MOVED);
        }
        let send = EndSend {
            send_id: end_send_id(record, message.sends.len() + 1),
            target,
            failure: None,
        };
        message.sends.push(send.clone());
        // On the record before it goes out, so a restart asks about it first.
        if !self.save_end_message(record, message).await {
            return Step::Over("not_recorded".into());
        }
        self.send_end_message(front, record, message, &send, card_due)
            .await
    }

    async fn send_end_message(
        &self,
        front: &VoiceFrontInputs,
        record: &Record,
        message: &EndMessage,
        send: &EndSend,
        card_due: &mut bool,
    ) -> Step {
        *card_due = !self.write_end_card(front, record, send, message).await;
        let runner = (front.runner)(&send.target);
        match send_transcript(&runner, &message.text, &send.send_id).await {
            Ok(reply) => match runner.arrival(&reply, None).await {
                // The next question about it tries the card once more.
                Arrival::Arrived if *card_due => Step::Waiting("card_not_written"),
                arrival => step(arrival),
            },
            Err(error) => match error.refusal_code() {
                // The call's permission is over, and nothing brings it back.
                Some(code @ errors::SCOPE_OWNER_MISMATCH) => Step::Over(code.to_owned()),
                // The runner took this id before a restore. Another id could bring it twice.
                Some(OUTCOME_UNKNOWN) => Step::Over(OUTCOME_UNKNOWN.to_owned()),
                // The runner has a message under this id, or its answer was lost.
                Some(errors::SEND_ID_REUSE) | None => Step::Waiting("no_answer"),
                Some(code) => not_arrived(code.to_owned()),
            },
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
    pub(super) async fn delete_end_message(&self, record: &Record) {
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

    pub(super) async fn finish_end_lease(&self, record: &Record) {
        if !lease_pending(record) {
            return;
        }
        self.end_lease(agent_id(record), call_id(record)).await;
        let id = &record.usage.record_id;
        self.until_stored(|| {
            match &record.work {
                Work::OpenaiLive(_) => self
                    .store
                    .complete_openai_live_duty(id, OpenaiLiveDuty::LeaseEnd),
                _ => self
                    .store
                    .complete_gemini_duty(id, GeminiDuty::LeaseEnd, self.now()),
            }
            .map(drop)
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

fn lease_pending(record: &Record) -> bool {
    match &record.work {
        Work::OpenaiLive(binding) => binding.lease_end_pending,
        Work::Gemini(binding) => binding
            .voice_cleanup
            .as_ref()
            .is_some_and(|cleanup| cleanup.lease_end_pending),
        _ => false,
    }
}
