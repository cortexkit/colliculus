//! Passes the person's words on to the agent during a call, and brings the
//! ended call's record and transcript to it.

use super::*;
use crate::{
    peers::{
        runner::{Arrival, RunnerClient, RunnerError, RUN_FAILED},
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
    send::{
        states, Delivery, SendReply, SendRequest, REASON_HOST_REFUSED, REASON_ROUTING_REFUSED,
        REASON_SESSION_MOVED, REASON_SPEND_LIMIT_REACHED,
    },
    user_commands::OUTCOME_UNKNOWN,
};
use cortexkit_role_media::handoff::hand_off_message;
use cortexkit_role_tool_display::NoticeBody;
use std::sync::atomic::Ordering::Relaxed;
use tokio::time::Instant;

const FRAMING: &str = "The person is on a live call with your voice and hears your reply. Answer with say, reply_to this message, in one to three sentences, then carry on. These are their spoken words, transcribed. Talking something over is not approval for something hard to undo: ask first. If these words correct or cancel something they asked earlier on this call, follow the latest. Put links, commands and anything long in the chat, and keep the spoken answer short. If it will take more than a minute, first send a short say with a key saying what you're doing, then answer with the same key and done: true.";
const ORDER: [Mode; 2] = [Mode::Steer, Mode::IdleStart];

pub(super) enum Outcome {
    Clean,
    Unobservable,
    Failed,
    /// The runner ended the message before the agent's session had it, and would
    /// end a repeat right after it in the same way. `no_room` when the reason is
    /// that the agent's account has no room.
    NotReached {
        no_room: bool,
    },
    Unknown,
}

fn yield_refused(error: &RunnerError) -> bool {
    let RunnerError::Peer(PeerError::Refused(refusal)) = error else {
        return false;
    };
    error.refusal_code() == Some(errors::INVALID_PARAMS)
        && errors::refused_field(errors::INVALID_PARAMS, refusal.get("detail")) == Some("yield")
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

/// Writes an ended call's card record under the id its end-of-call message is sent
/// with. False when that failed.
pub(super) async fn write_call_record(
    display: Option<&Arc<dyn crate::peers::PeerTransport>>,
    target: &HeadSession,
    call_id: &str,
    send_id: &str,
    record: &NoticeBody,
) -> bool {
    let written = write_notice(display, target, send_id, record).await;
    if let Err(code) = written {
        tracing::warn!(call_id, send_id, code, "voice call record write failed");
    }
    written.is_ok()
}

enum DeliveryCall<'a> {
    Gemini(&'a gemini::handoff::Delivery),
    OpenaiLive(&'a openai_live::Delivery),
}

pub(super) async fn deliver_gemini(
    delivery: &gemini::handoff::Delivery,
    id: String,
    words: &[String],
) -> Outcome {
    deliver(DeliveryCall::Gemini(delivery), id, words).await
}

pub(super) async fn deliver_openai_live(
    delivery: &openai_live::Delivery,
    id: String,
    words: &[String],
) -> Outcome {
    deliver(DeliveryCall::OpenaiLive(delivery), id, words).await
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
        Err(error)
            if error.refusal_code().is_some_and(|code| {
                // Changing the delivery mode cannot resolve these refusals.
                !matches!(
                    code,
                    errors::SCOPE_OWNER_MISMATCH
                        | errors::SEND_ID_REUSE
                        | errors::SPEND_LIMIT_REACHED
                        | OUTCOME_UNKNOWN
                )
            }) =>
        {
            runner.send(request().with_delivery(Delivery::Queue)).await
        }
        answer => answer,
    }
}

// Each outer iteration has a new send id and notice. Retries and polls
// inside it keep the original client, prompt and delivery mode after relocation.
async fn deliver(call: DeliveryCall<'_>, id: String, words: &[String]) -> Outcome {
    let message = hand_off_message(FRAMING, words);
    let notice = notice::from_words(words);
    let (service, fork) = match call {
        DeliveryCall::Gemini(delivery) => delivery.fork(),
        DeliveryCall::OpenaiLive(delivery) => delivery.fork(),
    };
    let agent_id = fork.agent.as_str();
    let (call_id, yield_refused_flag, display) = match call {
        DeliveryCall::Gemini(delivery) => (
            delivery.call_id(),
            delivery.yield_refused(),
            delivery.notice_display(),
        ),
        DeliveryCall::OpenaiLive(delivery) => (
            delivery.call_id(),
            delivery.yield_refused(),
            delivery.notice_display(),
        ),
    };
    let accepted = async |id: &str, arrived: bool| match &call {
        DeliveryCall::Gemini(delivery) => delivery.accepted(id, arrived),
        DeliveryCall::OpenaiLive(delivery) => delivery.accepted(id, arrived).await,
    };
    // Whether the failure could be recorded.
    let failed = async |id: &str, reason: &str| match &call {
        DeliveryCall::Gemini(delivery) => delivery.attempt_failed(id, reason),
        DeliveryCall::OpenaiLive(delivery) => delivery.attempt_failed().await,
    };
    let terminal = |send_id: &str, agent_id: &str, outcome: Outcome, reason: &str| {
        let outcome_name = match outcome {
            Outcome::Clean => "Clean",
            Outcome::Unobservable => "Unobservable",
            Outcome::Unknown => "Unknown",
            Outcome::Failed => "Failed",
            Outcome::NotReached { .. } => "NotReached",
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
    let mut followed = false;
    // At most one ordinary delivery resend, one without yield and one to the
    // session the agent has moved to.
    'send: for attempt in 1..=4 {
        let target = match call {
            DeliveryCall::Gemini(delivery) => delivery.target(),
            DeliveryCall::OpenaiLive(delivery) => delivery.target(),
        };
        let Some(target) = target else {
            return terminal(&id, agent_id, Outcome::Failed, "no_target");
        };
        let original = &id;
        let id = if attempt == 1 {
            id.clone()
        } else {
            format!("{id}-r{attempt}")
        };
        if !target.description.declares(capabilities::DELIVERY_ORDER)
            || !ORDER
                .iter()
                .all(|mode| target.description.delivery_order_modes.contains(mode))
        {
            return terminal(
                &id,
                &target.agent,
                Outcome::Failed,
                "delivery_order_unsupported",
            );
        }
        // Register before the Fonso can see the hand-off and reply to it.
        if let DeliveryCall::OpenaiLive(delivery) = call {
            if !delivery.register(&id, original, &target).await {
                return terminal(
                    &id,
                    &target.agent,
                    Outcome::Failed,
                    "attempt_not_registered",
                );
            }
        }
        if let Err(code) = write_notice(display, &target.target, &id, &notice).await {
            tracing::warn!(code, "voice handoff notice write failed");
        }
        tracing::info!(
            call_id,
            agent_id = target.agent,
            send_id = id,
            "voice handoff sent"
        );
        // The agent can see the hand-off before the runner's send receipt
        // reaches us, so register the id before putting the send on the wire.
        match call {
            DeliveryCall::Gemini(delivery) => {
                if !delivery.register(&id, &target) {
                    return terminal(
                        &id,
                        &target.agent,
                        Outcome::Failed,
                        "attempt_not_registered",
                    );
                }
            }
            DeliveryCall::OpenaiLive(_) => {}
        }
        let request_yield = target.description.declares(capabilities::NOTICE_YIELD)
            && !yield_refused_flag.load(Relaxed);
        let request = SendRequest::new(&message, &id)
            .with_delivery_order(&next_step())
            .with_yield(request_yield);
        let deadline = Instant::now() + Duration::from_secs(120);
        let mut unknown = false;
        let mut receipt: Option<SendReply> = None;
        loop {
            let sent = tokio::time::timeout_at(deadline, target.runner.send(request.clone())).await;
            // The runner took this id before its store was exchanged by a restore, and can't
            // say what became of it. Under a new id the agent could get the words twice.
            if matches!(&sent, Ok(Err(error)) if error.refusal_code() == Some(OUTCOME_UNKNOWN)) {
                return terminal(&id, &target.agent, Outcome::Unknown, OUTCOME_UNKNOWN);
            }
            // A session that is no longer the agent's head may refuse its messages.
            // The new head then gets the words, unless an earlier try whose reply
            // was lost has left them in the old one.
            if let Ok(Err(error)) = &sent {
                let without_yield = request_yield && !unknown && yield_refused(error);
                if error.refusal_code().is_some()
                    && !without_yield
                    && !followed
                    && fork.follow_head(service, &target.target).await
                {
                    let absent = !unknown
                        || match tokio::time::timeout_at(deadline, target.runner.send_status(&id))
                            .await
                        {
                            Ok(Ok(reply)) => {
                                receipt = Some(reply);
                                break;
                            }
                            Ok(Err(error)) => error.refusal_code() == Some(errors::UNKNOWN_SEND),
                            Err(_) => false,
                        };
                    if absent {
                        if !failed(&id, error.kind()).await {
                            return terminal(
                                &id,
                                &target.agent,
                                Outcome::Unknown,
                                "attempt_failure_not_saved",
                            );
                        }
                        followed = true;
                        tracing::info!(
                            call_id,
                            agent_id,
                            send_id = id,
                            code = error.kind(),
                            "voice handoff follows the moved head"
                        );
                        continue 'send;
                    }
                }
            }
            match sent {
                Ok(Ok(reply)) => {
                    receipt = Some(reply);
                    break;
                }
                Ok(Err(error)) if request_yield && !unknown && yield_refused(&error) => {
                    // The runner can advertise yield before the agent's plan allows it.
                    // A direct refusal wrote nothing, but changing the flag requires a new id.
                    if !failed(&id, "yield_refused").await {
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
                // The permission to send can come back, and a session that is being
                // moved has a new place soon.
                Ok(Err(error))
                    if matches!(
                        error.refusal_code(),
                        Some(errors::SCOPE_OWNER_MISMATCH | errors::SESSION_MOVING)
                    ) => {}
                Ok(Err(error)) if error.refusal_code().is_some() && !unknown => {
                    failed(&id, error.kind()).await;
                    return terminal(&id, &target.agent, Outcome::Failed, error.kind());
                }
                Ok(Err(error)) if error.refusal_code().is_some() => {
                    match tokio::time::timeout_at(deadline, target.runner.send_status(&id)).await {
                        Ok(Ok(reply)) => {
                            receipt = Some(reply);
                            break;
                        }
                        Ok(Err(error)) if error.refusal_code() == Some("unknown_send") => {
                            failed(&id, "unknown_send").await;
                            return terminal(&id, &target.agent, Outcome::Failed, "unknown_send");
                        }
                        Ok(Err(error)) if error.refusal_code() == Some(OUTCOME_UNKNOWN) => {
                            return terminal(&id, &target.agent, Outcome::Unknown, OUTCOME_UNKNOWN);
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
            let outcome = if unknown {
                Outcome::Unknown
            } else {
                failed(&id, "timeout").await;
                Outcome::Failed
            };
            return terminal(&id, &target.agent, outcome, "timeout");
        };
        loop {
            match target
                .runner
                .arrival(&receipt, Some(&target.description))
                .await
            {
                Arrival::Unknown => {
                    return terminal(&id, &target.agent, Outcome::Unknown, "delivery_unknown");
                }
                Arrival::NotArrived(reason) => {
                    let saved = failed(&id, &reason).await;
                    match reason.as_str() {
                        // The same account would be refused again at once.
                        REASON_ROUTING_REFUSED | RUN_FAILED | REASON_SPEND_LIMIT_REACHED => {
                            let no_room = reason == REASON_ROUTING_REFUSED;
                            let outcome = Outcome::NotReached { no_room };
                            return terminal(&id, &target.agent, outcome, &reason);
                        }
                        // A proven host refusal cannot succeed under a new send identity.
                        REASON_HOST_REFUSED => {
                            return terminal(&id, &target.agent, Outcome::Failed, &reason);
                        }
                        _ if !saved => {
                            return terminal(
                                &id,
                                &target.agent,
                                Outcome::Unknown,
                                "attempt_failure_not_saved",
                            );
                        }
                        REASON_SESSION_MOVED => {
                            // The old head never got the words. A new send is only
                            // useful if the directory can tell us where they belong.
                            if !followed && fork.follow_head(service, &target.target).await {
                                followed = true;
                                continue 'send;
                            }
                            return terminal(&id, &target.agent, Outcome::Failed, &reason);
                        }
                        _ => {}
                    }
                    terminal(&id, &target.agent, Outcome::Failed, &reason);
                    break;
                }
                Arrival::OnItsWay => accepted(&id, false).await,
                Arrival::Arrived => {
                    accepted(&id, true).await;
                    if !target.description.can_read_run_status() || receipt.run_id.is_none() {
                        return terminal(&id, &target.agent, Outcome::Unobservable, &receipt.state);
                    }
                    if let Ok(run) = target
                        .runner
                        .run_status(&target.description, receipt.run_id.as_deref().unwrap())
                        .await
                    {
                        let state = RunState::parse(&run.state);
                        if run
                            .error
                            .as_ref()
                            .is_some_and(|error| error.class == "handover_failed")
                            && state.is_terminal()
                        {
                            if !failed(&id, "handover_failed").await {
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
                        // A run that ended in an error may never have started. The
                        // send's own state says so once it has caught up.
                        let settled = receipt.delivered.is_some()
                            || receipt.state == states::FINISHED
                            || state != RunState::Error;
                        if state.is_terminal() && settled {
                            return terminal(&id, &target.agent, Outcome::Clean, &run.state);
                        }
                    }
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
    }
    Outcome::Failed
}
