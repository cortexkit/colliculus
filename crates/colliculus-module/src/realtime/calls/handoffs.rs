use super::*;
use crate::{
    peers::{
        runner::{RunnerClient, RunnerError},
        PeerError,
    },
    realtime::notice,
    service::routing_transport::ROUTE_OPEN_BUDGET,
};
use colliculus_core::context::HeadSession;
use cortexkit_role_llm_runner::{
    capabilities,
    delivery_order::{DeliveryOrder, Mode},
    errors,
    run::RunState,
    send::{Delivery, SendReply, SendRequest, REASON_HOST_REFUSED},
};
use cortexkit_role_media::handoff::{hand_off_message, hand_off_send_id};
use cortexkit_role_tool_display::NoticeBody;
use futures_util::{stream::FuturesUnordered, StreamExt};
use std::{
    collections::{HashSet, VecDeque},
    sync::atomic::Ordering::Relaxed,
};
use tokio::time::Instant;

const FRAMING: &str = "The person is on a live call with your voice and hears your reply. Answer with say, reply_to this message, in one to three sentences, then carry on. These are their spoken words, transcribed. Talking something over is not approval for something hard to undo: ask first. If these words correct or cancel something they asked earlier on this call, follow the latest. Put links, commands and anything long in the chat, and keep the spoken answer short. If it will take more than a minute, first send a short say with a key saying what you're doing, then answer with the same key and done: true.";
const ORDER: [Mode; 2] = [Mode::Steer, Mode::IdleStart];

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum State {
    Sending,
    Pending,
    Delivered,
    Failed,
    Unknown,
}
pub(super) enum Outcome {
    Clean,
    Unobservable,
    Failed,
    Unknown,
}
struct Window {
    call: String,
    opened: Vec<String>,
    at: Instant,
}
struct Sent {
    call: String,
    items: Vec<String>,
    state: watch::Receiver<State>,
    /// The send id the runner accepted last: a resend goes out under a new one.
    accepted: Arc<Mutex<Option<String>>>,
    at: Instant,
    answered: bool,
}
type Task = std::pin::Pin<Box<dyn std::future::Future<Output = (String, Outcome)> + Send>>;

#[derive(Default)]
pub(super) struct HandOffs {
    windows: VecDeque<Window>,
    claimed: HashSet<String>,
    sent: Vec<Sent>,
    next: u64,
    changed: Arc<Notify>,
    pub tasks: FuturesUnordered<Task>,
}

impl HandOffs {
    pub fn dispatch(&mut self, call: String, transcript: &transcript::Transcript) {
        self.windows.push_back(Window {
            call,
            opened: transcript.open(),
            at: Instant::now(),
        });
    }

    pub fn advance(
        &mut self,
        live: &Arc<Live>,
        record: &Record,
        transcript: &mut transcript::Transcript,
    ) -> Vec<(String, &'static str)> {
        let now = Instant::now();
        let mut outputs = Vec::new();
        // Resolve windows in tool-call order, even when an earlier item closes late.
        while self.windows.front().is_some_and(|window| {
            now.duration_since(window.at) >= Duration::from_secs(5)
                || window
                    .opened
                    .iter()
                    .all(|id| !transcript.open().contains(id))
        }) {
            let window = self.windows.pop_front().unwrap();
            let turns = transcript.window(&self.claimed);
            if turns.is_empty() {
                outputs.push((window.call, "nothing new to pass on"));
                continue;
            }
            self.next += 1;
            let id = hand_off_send_id(
                record.usage.call_id.as_deref().unwrap(),
                &record.usage.principal,
                self.next,
            );
            let (items, words): (Vec<_>, Vec<_>) = turns.into_iter().unzip();
            let message = hand_off_message(FRAMING, &words);
            let notice = notice::from_words(&words);
            self.claimed.extend(items.iter().cloned());
            let (state, receiver) = watch::channel(State::Sending);
            let accepted = Arc::new(Mutex::new(None));
            let state = Progress {
                state,
                accepted: accepted.clone(),
                changed: self.changed.clone(),
            };
            let call = window.call.clone();
            let live = live.clone();
            self.tasks.push(Box::pin(async move {
                (
                    call,
                    deliver(
                        DeliveryCall::OpenAi(&live),
                        id,
                        message,
                        VoiceSend::HandOff(&notice),
                        Some(state),
                    )
                    .await,
                )
            }));
            self.sent.push(Sent {
                call: window.call,
                items,
                state: receiver,
                accepted,
                at: window.at,
                answered: false,
            });
        }
        for send in &mut self.sent {
            if send.answered {
                continue;
            }
            let state = *send.state.borrow();
            let output = match state {
                State::Pending | State::Delivered => Some("passed on"),
                State::Failed => Some("could not pass it on"),
                _ if now.duration_since(send.at) >= Duration::from_secs(10) => {
                    Some("still passing it on")
                }
                _ => None,
            };
            if let Some(output) = output {
                send.answered = true;
                outputs.push((send.call.clone(), output));
            }
        }
        outputs
    }

    pub fn finished(&mut self, call: &str, outcome: &Outcome) {
        if matches!(outcome, Outcome::Failed) {
            if let Some(send) = self.sent.iter().find(|send| send.call == call) {
                for id in &send.items {
                    self.claimed.remove(id);
                }
            }
        }
    }

    /// The tool calls whose words reached the Fonso.
    pub fn passed(&self) -> HashSet<String> {
        self.delivered().map(|send| send.call.clone()).collect()
    }

    /// The send ids of the messages that carried those words, in order.
    pub fn passed_on(&self) -> Vec<String> {
        self.delivered()
            .filter_map(|send| send.accepted.lock().unwrap().clone())
            .collect()
    }

    fn delivered(&self) -> impl Iterator<Item = &Sent> {
        self.sent
            .iter()
            .filter(|send| matches!(*send.state.borrow(), State::Pending | State::Delivered))
    }

    pub async fn next(&mut self) -> Option<(String, Outcome)> {
        tokio::select! {
            _ = self.changed.notified() => None,
            result = self.tasks.next(), if !self.tasks.is_empty() => result,
        }
    }

    pub fn close(&mut self) {
        self.tasks = FuturesUnordered::new();
        self.windows.clear();
    }
}

struct Progress {
    state: watch::Sender<State>,
    accepted: Arc<Mutex<Option<String>>>,
    changed: Arc<Notify>,
}
impl Progress {
    fn send_replace(&self, state: State) {
        self.state.send_replace(state);
        self.changed.notify_one();
    }
}

fn code(error: &RunnerError) -> Option<&str> {
    super::runtime::refusal_code(error)
}

fn yield_refused(error: &RunnerError) -> bool {
    let RunnerError::Peer(PeerError::Refused(refusal)) = error else {
        return false;
    };
    code(error) == Some(errors::INVALID_PARAMS)
        && errors::refused_field(errors::INVALID_PARAMS, refusal.get("detail")) == Some("yield")
}

enum VoiceSend<'a> {
    HandOff(&'a NoticeBody),
    EndTranscript(&'a NoticeBody),
}

/// Writes the display record of a message about to be sent, within its own
/// short deadline. An error is the code to log; the message goes out anyway.
async fn write_notice(
    display: Option<&Arc<dyn crate::peers::PeerTransport>>,
    target: &HeadSession,
    id: &str,
    body: &NoticeBody,
) -> Result<(), &'static str> {
    let result = async {
        let peer = display.ok_or(PeerError::Unavailable)?;
        notice::write(peer.as_ref(), target, id, body.clone()).await
    };
    match tokio::time::timeout(ROUTE_OPEN_BUDGET, result).await {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(PeerError::Unavailable)) => Err("peer_unavailable"),
        Ok(Err(PeerError::InvalidReply)) => Err("invalid_reply"),
        Ok(Err(PeerError::Refused(_))) => Err("peer_refused"),
        Err(_) => Err("timeout"),
    }
}

/// Writes an ended call's card record under the id its end-of-call message
/// is about to be sent with.
pub(super) async fn write_call_record(
    display: Option<&Arc<dyn crate::peers::PeerTransport>>,
    target: &HeadSession,
    call_id: &str,
    send_id: &str,
    record: &NoticeBody,
) {
    if let Err(code) = write_notice(display, target, send_id, record).await {
        tracing::warn!(call_id, send_id, code, "voice call record write failed");
    }
}

enum DeliveryCall<'a> {
    OpenAi(&'a Live),
    Gemini(&'a gemini::handoff::Delivery),
    OpenaiLive(&'a openai_live::Delivery),
}

pub(super) async fn deliver_gemini(
    delivery: &gemini::handoff::Delivery,
    id: String,
    words: &[String],
) -> Outcome {
    let message = hand_off_message(FRAMING, words);
    let notice = notice::from_words(words);
    deliver(
        DeliveryCall::Gemini(delivery),
        id,
        message,
        VoiceSend::HandOff(&notice),
        None,
    )
    .await
}

pub(super) async fn deliver_openai_live(
    delivery: &openai_live::Delivery,
    id: String,
    words: &[String],
) -> Outcome {
    let message = hand_off_message(FRAMING, words);
    let notice = notice::from_words(words);
    deliver(
        DeliveryCall::OpenaiLive(delivery),
        id,
        message,
        VoiceSend::HandOff(&notice),
        None,
    )
    .await
}

/// At the running turn's next step; a new turn when the agent is idle.
fn next_step() -> DeliveryOrder {
    DeliveryOrder::new(ORDER.to_vec())
}

/// Sends an ended call's transcript so that a busy agent has it at its next
/// step. A runner that refuses that delivery gets the transcript for the turn
/// after the running one. A refusal writes nothing, so the send id is still free,
/// and the record written under it serves either send.
pub(super) async fn send_transcript(
    runner: &RunnerClient,
    message: &str,
    send_id: &str,
) -> Result<SendReply, RunnerError> {
    let request = || SendRequest::new(message, send_id);
    match runner
        .send(request().with_delivery_order(&next_step()))
        .await
    {
        Err(error) if code(&error).is_some() => {
            runner.send(request().with_delivery(Delivery::Queue)).await
        }
        answer => answer,
    }
}

// Each outer iteration has a new send id and notice. Retries and polls
// inside it keep the original client, prompt and delivery mode after relocation.
async fn deliver(
    call: DeliveryCall<'_>,
    id: String,
    message: String,
    mode: VoiceSend<'_>,
    progress: Option<Progress>,
) -> Outcome {
    let (call_id, agent_id, yield_refused_flag, display) = match call {
        DeliveryCall::OpenAi(live) => (
            live.log.call_id.as_str(),
            live.log.agent_id.as_str(),
            &live.yield_refused,
            live.notice_display.as_ref(),
        ),
        DeliveryCall::Gemini(delivery) => (
            delivery.call_id(),
            delivery.agent_id(),
            delivery.yield_refused(),
            delivery.notice_display(),
        ),
        DeliveryCall::OpenaiLive(delivery) => (
            delivery.call_id(),
            delivery.agent_id(),
            delivery.yield_refused(),
            delivery.notice_display(),
        ),
    };
    let state = |state| {
        if let Some(progress) = &progress {
            progress.send_replace(state);
        }
    };
    let accepted = |id: &str, delivered: State| {
        if let Some(progress) = &progress {
            *progress.accepted.lock().unwrap() = Some(id.to_owned());
        }
        state(delivered);
        match &call {
            DeliveryCall::OpenAi(_) => {}
            DeliveryCall::Gemini(delivery) => delivery.accepted(id),
            DeliveryCall::OpenaiLive(delivery) => delivery.accepted(id),
        }
    };
    // Whether the failure could be recorded.
    let failed = |id: &str, reason: &str| match &call {
        DeliveryCall::OpenAi(_) => true,
        DeliveryCall::Gemini(delivery) => delivery.attempt_failed(id, reason),
        DeliveryCall::OpenaiLive(delivery) => {
            delivery.attempt_failed();
            true
        }
    };
    let terminal = |send_id: &str, agent_id: &str, outcome: Outcome, reason: &str| {
        let outcome_name = match outcome {
            Outcome::Clean => "Clean",
            Outcome::Unobservable => "Unobservable",
            Outcome::Unknown => "Unknown",
            Outcome::Failed => "Failed",
        };
        tracing::info!(
            call_id,
            agent_id,
            send_id,
            outcome = outcome_name,
            reason,
            "voice handoff terminal"
        );
        outcome
    };
    let mut delivery_resend_used = false;
    let mut transcript_waits = false;
    // At most one ordinary delivery resend and one fallback: a hand-off without
    // yield, or a transcript that waits for the next turn.
    'send: for attempt in 1..=3 {
        state(State::Sending);
        let target = match call {
            DeliveryCall::OpenAi(live) => live.target.lock().unwrap().clone(),
            DeliveryCall::Gemini(delivery) => delivery.target(),
            DeliveryCall::OpenaiLive(delivery) => delivery.target(),
        };
        let Some(target) = target else {
            state(State::Failed);
            return terminal(&id, agent_id, Outcome::Failed, "no_target");
        };
        let original = &id;
        let id = if attempt == 1 {
            id.clone()
        } else {
            format!("{id}-r{attempt}")
        };
        let request = SendRequest::new(&message, &id);
        let request = match mode {
            VoiceSend::HandOff(notice) => {
                if !target.description.declares(capabilities::DELIVERY_ORDER)
                    || !ORDER
                        .iter()
                        .all(|mode| target.description.delivery_order_modes.contains(mode))
                {
                    state(State::Failed);
                    return terminal(
                        &id,
                        &target.agent,
                        Outcome::Failed,
                        "delivery_order_unsupported",
                    );
                }
                if let Err(code) = write_notice(display, &target.target, &id, notice).await {
                    tracing::warn!(code, "voice handoff notice write failed");
                }
                request.with_delivery_order(&next_step())
            }
            VoiceSend::EndTranscript(record) => {
                write_call_record(display, &target.target, call_id, &id, record).await;
                if transcript_waits {
                    request.with_delivery(Delivery::Queue)
                } else {
                    request.with_delivery_order(&next_step())
                }
            }
        };
        tracing::info!(
            call_id,
            agent_id = target.agent,
            send_id = id,
            "voice handoff sent"
        );
        if matches!(mode, VoiceSend::HandOff(_)) {
            // The agent can see the hand-off before the runner's send receipt
            // reaches us, so register the id before putting the send on the wire.
            match call {
                DeliveryCall::OpenAi(live) => {
                    live.replies.lock().unwrap().sent(&id, original, &target);
                }
                DeliveryCall::Gemini(delivery) if !delivery.register(&id, &target) => {
                    return terminal(
                        &id,
                        &target.agent,
                        Outcome::Failed,
                        "attempt_not_registered",
                    );
                }
                DeliveryCall::Gemini(_) => {}
                DeliveryCall::OpenaiLive(delivery) => delivery.register(&id, original, &target),
            }
        }
        let request_yield = matches!(mode, VoiceSend::HandOff(_))
            && target.description.declares(capabilities::NOTICE_YIELD)
            && !yield_refused_flag.load(Relaxed);
        let request = request.with_yield(request_yield);
        let deadline = Instant::now() + Duration::from_secs(120);
        let mut unknown = false;
        let mut receipt: Option<SendReply> = None;
        loop {
            match tokio::time::timeout_at(deadline, target.runner.send(request.clone())).await {
                Ok(Ok(reply)) => {
                    receipt = Some(reply);
                    break;
                }
                Ok(Err(error)) if request_yield && !unknown && yield_refused(&error) => {
                    // The runner can advertise yield before the agent's plan allows it.
                    // A direct refusal wrote nothing, but changing the flag requires a new id.
                    if !failed(&id, "yield_refused") {
                        return terminal(
                            &id,
                            &target.agent,
                            Outcome::Unknown,
                            "attempt_failure_not_saved",
                        );
                    }
                    if !yield_refused_flag.swap(true, Relaxed) {
                        tracing::info!(
                            code = errors::INVALID_PARAMS,
                            field = "yield",
                            "voice handoff falling back without yield"
                        );
                    }
                    continue 'send;
                }
                Ok(Err(error)) if code(&error) == Some("scope_owner_mismatch") => {}
                Ok(Err(error))
                    if code(&error).is_some()
                        && !unknown
                        && matches!(mode, VoiceSend::EndTranscript(_))
                        && !transcript_waits =>
                {
                    transcript_waits = true;
                    continue 'send;
                }
                Ok(Err(error)) if code(&error).is_some() && !unknown => {
                    failed(&id, runtime::error_kind(&error));
                    state(State::Failed);
                    return terminal(
                        &id,
                        &target.agent,
                        Outcome::Failed,
                        runtime::error_kind(&error),
                    );
                }
                Ok(Err(error)) if code(&error).is_some() => {
                    match tokio::time::timeout_at(deadline, target.runner.send_status(&id)).await {
                        Ok(Ok(reply)) => {
                            receipt = Some(reply);
                            break;
                        }
                        Ok(Err(error)) if code(&error) == Some("unknown_send") => {
                            failed(&id, "unknown_send");
                            state(State::Failed);
                            return terminal(&id, &target.agent, Outcome::Failed, "unknown_send");
                        }
                        _ => {}
                    }
                }
                _ => {
                    unknown = true;
                }
            }
            if Instant::now() >= deadline {
                break;
            }
            tokio::time::sleep_until(deadline.min(Instant::now() + Duration::from_secs(5))).await;
            if Instant::now() >= deadline {
                break;
            }
        }
        let Some(mut receipt) = receipt else {
            state(if unknown {
                State::Unknown
            } else {
                State::Failed
            });
            let outcome = if unknown {
                Outcome::Unknown
            } else {
                failed(&id, "timeout");
                Outcome::Failed
            };
            return terminal(&id, &target.agent, outcome, "timeout");
        };
        loop {
            if receipt
                .delivered
                .as_ref()
                .is_some_and(|delivery| delivery.r#as == "unknown")
            {
                state(State::Unknown);
                return terminal(&id, &target.agent, Outcome::Unknown, "delivery_unknown");
            }
            match receipt.state.as_str() {
                "not_delivered" if receipt.reason.as_deref() == Some(REASON_HOST_REFUSED) => {
                    // A proven host refusal cannot succeed under a new send identity.
                    failed(&id, REASON_HOST_REFUSED);
                    state(State::Failed);
                    return terminal(&id, &target.agent, Outcome::Failed, REASON_HOST_REFUSED);
                }
                "not_delivered" => {
                    let reason = receipt.reason.as_deref().unwrap_or("not_delivered");
                    if !failed(&id, reason) {
                        return terminal(
                            &id,
                            &target.agent,
                            Outcome::Unknown,
                            "attempt_failure_not_saved",
                        );
                    }
                    terminal(&id, &target.agent, Outcome::Failed, reason);
                    break;
                }
                "active" | "finished" | "paused" => {
                    accepted(&id, State::Delivered);
                    if !target.description.can_read_run_status() || receipt.run_id.is_none() {
                        return terminal(&id, &target.agent, Outcome::Unobservable, &receipt.state);
                    }
                    if let Ok(run) = target
                        .runner
                        .run_status(&target.description, receipt.run_id.as_deref().unwrap())
                        .await
                    {
                        if RunState::parse(&run.state).is_terminal() {
                            if run
                                .error
                                .as_ref()
                                .is_some_and(|error| error.class == "handover_failed")
                            {
                                if !failed(&id, "handover_failed") {
                                    return terminal(
                                        &id,
                                        &target.agent,
                                        Outcome::Unknown,
                                        "attempt_failure_not_saved",
                                    );
                                }
                                terminal(&id, &target.agent, Outcome::Failed, "handover_failed");
                                break;
                            }
                            return terminal(&id, &target.agent, Outcome::Clean, &run.state);
                        }
                    }
                }
                "pending" => {
                    accepted(&id, State::Pending);
                }
                _ => {
                    state(State::Unknown);
                    return terminal(&id, &target.agent, Outcome::Unknown, &receipt.state);
                }
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
            if let Ok(reply) = target.runner.send_status(&id).await {
                receipt = reply;
            }
        }
        if delivery_resend_used {
            break;
        }
        delivery_resend_used = true;
        // Clear the earlier pending/delivered marker before starting the resend.
        state(State::Sending);
    }
    state(State::Failed);
    Outcome::Failed
}

/// Sends an ended call's transcript, with `record` for its card.
pub(super) async fn end(
    live: Arc<Live>,
    call: String,
    principal: String,
    message: String,
    record: NoticeBody,
) {
    let prefix = hand_off_send_id(&call, &principal, 0);
    let prefix = prefix.rsplit_once('-').unwrap().0;
    let send_id = format!("{prefix}-end");
    let result = tokio::time::timeout(
        Duration::from_secs(90),
        deliver(
            DeliveryCall::OpenAi(&live),
            send_id.clone(),
            message,
            VoiceSend::EndTranscript(&record),
            None,
        ),
    )
    .await;
    let outcome = match result {
        Ok(Outcome::Clean) => "Clean",
        Ok(Outcome::Unobservable) => "Unobservable",
        Ok(Outcome::Unknown) | Err(_) => "Unknown",
        Ok(Outcome::Failed) => "Failed",
    };
    tracing::info!(
        call_id = call,
        agent_id = live
            .target
            .lock()
            .unwrap()
            .as_ref()
            .map(|fork| fork.agent.as_str())
            .unwrap_or_default(),
        send_id,
        outcome,
        "voice transcript sent"
    );
}
