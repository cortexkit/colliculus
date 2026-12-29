//! A request for help on a GPT-Live call: the Fonso's quick-question copy
//! answers it, or the Fonso gets the person's words through the usual hand-off:
//! when the copy says it needs the Fonso, and when it can't answer. Replies to a hand-off come back here and are
//! said on the request they answer.

use super::{
    checkpoint::{Checkpoint, Progress as CheckpointProgress},
    driver::{Append, Request},
    ending::EndCause,
    LiveCall, Outbound,
};
use crate::{
    peers::{bus::wakes::Wake, PeerTransport},
    realtime::calls::{
        call_fork::CallFork, front, handoffs, quick_question::quick_question, reply::VoiceReply,
        Calls,
    },
};
use cortexkit_role_llm_runner::fork_answer::ForkFinish;
use cortexkit_role_media::handoff::hand_off_send_id;
use std::{
    collections::{HashMap, HashSet},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::{sync::mpsc::UnboundedSender, time::Instant};

/// The quick copy's whole reply when the request needs the Fonso itself.
const NEEDS_FONSO: &str = "NEEDS_FONSO";
/// Added to the quick question's framing, so the copy answers or passes on.
const NEEDS_FONSO_FRAMING: &str = "These are the person's own words on the call. Answer them for your voice to say, or reply with exactly NEEDS_FONSO if they ask you to do something or need more than a lookup.";
/// The quick question's whole budget, a new copy and every retry included.
const LOOKUP_WINDOW: Duration = Duration::from_secs(45);
/// The longest answer kept from the quick copy.
const ANSWER_MAX: usize = 16_384;

pub(super) const NOT_PASSED: &str = "I couldn't pass that on just now.";
pub(super) const NOT_CONFIRMED: &str = "Not confirmed as passed on. Don't say it has started.";

/// Said when a request's run ended before the request got in, also after
/// "Passed on".
fn not_reached(agent: &str, no_room: bool) -> String {
    let why = if no_room {
        ", because its account has no room right now"
    } else {
        ""
    };
    format!("That request didn't reach {agent}{why}. Please ask again later.")
}

/// Said after "Passed on" when it can't be found out whether the request arrived.
fn not_certain(agent: &str) -> String {
    format!("That request may not have reached {agent}. I can't tell for certain.")
}

pub(super) enum Lookup {
    Answer(String),
    NeedsFonso,
    Failed,
}

/// Asks the quick-question copy about the person's words.
pub(super) async fn lookup(
    service: &Arc<Calls>,
    fork: &Arc<CallFork>,
    ask_id: &str,
    words: &str,
) -> Lookup {
    let request = |fork: &front::Fork| {
        let mut request = quick_question(fork, ask_id, words);
        match request.framing.as_mut() {
            Some(framing) => {
                framing.push('\n');
                framing.push_str(NEEDS_FONSO_FRAMING);
            }
            None => request.question = format!("{NEEDS_FONSO_FRAMING}\n{}", request.question),
        }
        request
    };
    let deadline = Instant::now() + LOOKUP_WINDOW;
    let reply = tokio::time::timeout_at(deadline, fork.ask(service, deadline, request)).await;
    let Ok(Some(reply)) = reply else {
        return Lookup::Failed;
    };
    if !matches!(
        reply.finish,
        ForkFinish::EndTurn
            | ForkFinish::MaxTokens
            | ForkFinish::ToolCallRefused
            | ForkFinish::StepLimit
    ) {
        return Lookup::Failed;
    }
    classify(&reply.answer)
}

/// A reply that holds the marker passes the request on, however the copy dressed
/// it up. Such a reply is not fit to be said.
fn classify(answer: &str) -> Lookup {
    let answer = answer.trim();
    if answer.contains(NEEDS_FONSO) {
        Lookup::NeedsFonso
    } else if answer.is_empty() {
        Lookup::Failed
    } else {
        Lookup::Answer(answer[..answer.floor_char_boundary(ANSWER_MAX)].to_owned())
    }
}

/// Starts passing the request's lines to the Fonso. It runs beside the
/// connection's task, which goes on with later requests meanwhile.
pub(super) fn hand_off(
    service: &Arc<Calls>,
    live: &Arc<LiveCall>,
    outbox: &UnboundedSender<Outbound>,
    request: Request,
) {
    let number = live.sends.fetch_add(1, Ordering::AcqRel) + 1;
    let send_id = hand_off_send_id(&live.call_id, &live.principal, number);
    let delivery = Delivery {
        service: service.clone(),
        live: live.clone(),
        outbox: outbox.clone(),
        delegation_id: request.id,
        number,
        accepted: AtomicBool::new(false),
    };
    service.spawn(async move {
        let mut stop = delivery.live.stop.subscribe();
        tokio::select! {
            _ = async {
                let outcome = handoffs::deliver_openai_live(&delivery, send_id.clone(), &request.lines).await;
                delivery.finished(&send_id, outcome).await;
            } => {},
            _ = async { let _ = stop.wait_for(|stopped| *stopped).await; } => {},
        }
    });
}

/// One hand-off from a GPT-Live call, as the shared delivery sees it.
pub(in crate::realtime::calls) struct Delivery {
    service: Arc<Calls>,
    live: Arc<LiveCall>,
    outbox: UnboundedSender<Outbound>,
    delegation_id: String,
    /// The hand-off's position among this call's hand-offs.
    number: u64,
    accepted: AtomicBool,
}

impl Delivery {
    pub(in crate::realtime::calls) fn call_id(&self) -> &str {
        &self.live.call_id
    }

    pub(in crate::realtime::calls) fn fork(&self) -> (&Calls, &CallFork) {
        (&self.service, &self.live.fork)
    }

    pub(in crate::realtime::calls) fn yield_refused(&self) -> &AtomicBool {
        &self.live.yield_refused
    }

    pub(in crate::realtime::calls) fn notice_display(&self) -> Option<&Arc<dyn PeerTransport>> {
        self.service
            .front
            .as_ref()
            .map(|front| &front.notice_display)
    }

    pub(in crate::realtime::calls) fn target(&self) -> Option<front::Head> {
        (!*self.live.stop.borrow()).then(|| self.live.fork.head())
    }

    /// Registers each send id before it goes on the wire, since the Fonso
    /// can reply before the runner's receipt arrives. A resend shares its
    /// original's replies.
    pub(in crate::realtime::calls) async fn register(
        &self,
        id: &str,
        original: &str,
        target: &front::Head,
    ) -> bool {
        if let Err(error) = self.save_progress(CheckpointProgress::BeforeSend).await {
            if error.code != "call_id_reuse" {
                self.live.ending.request(EndCause::storage(error));
            }
            return false;
        }
        self.live.replies.lock().unwrap().sends.insert(
            id.to_owned(),
            SentHandOff {
                original: original.to_owned(),
                delegation_id: self.delegation_id.clone(),
                agent: target.agent.clone(),
                session: target.target.session.clone(),
            },
        );
        true
    }

    /// The runner accepted the send `id`: the voice may now say it was passed
    /// on, and the request holds off the end for silence until it is answered.
    /// `arrived` once the Fonso's session has it.
    pub(in crate::realtime::calls) async fn accepted(&self, id: &str, arrived: bool) {
        // A later status that says less doesn't undo the arrival.
        let _ = self
            .save_progress(CheckpointProgress::Accepted {
                send_id: id.to_owned(),
                arrived,
            })
            .await;
        if !self.accepted.swap(true, Ordering::AcqRel) {
            self.live
                .unanswered
                .lock()
                .unwrap()
                .insert(self.delegation_id.clone());
            self.append(
                false,
                format!("Passed on to {}. Not done yet.", self.live.agent_name),
            );
        }
    }

    /// The send accepted last did not reach the Fonso after all.
    pub(in crate::realtime::calls) async fn attempt_failed(&self) -> bool {
        self.save_progress(CheckpointProgress::Failed).await.is_ok()
    }

    /// `send_id` is the id of the hand-off's first send.
    async fn finished(&self, send_id: &str, outcome: handoffs::Outcome) {
        match outcome {
            handoffs::Outcome::Failed | handoffs::Outcome::NotReached { .. } => {
                self.attempt_failed().await;
                // A failed delivery holds nothing, even after an acceptance.
                self.live
                    .unanswered
                    .lock()
                    .unwrap()
                    .remove(&self.delegation_id);
                if let Some(deferred) = self
                    .service
                    .deferred_call_words(&self.live.agent_name)
                    .await
                {
                    self.append(true, deferred);
                } else if let handoffs::Outcome::NotReached { no_room } = outcome {
                    self.append(true, not_reached(&self.live.agent_name, no_room));
                } else {
                    self.append(true, NOT_PASSED);
                }
            }
            handoffs::Outcome::Unknown if !self.accepted.load(Ordering::Acquire) => {
                self.append(false, NOT_CONFIRMED);
            }
            handoffs::Outcome::Unknown => self.doubt(send_id),
            handoffs::Outcome::Clean | handoffs::Outcome::Unobservable => {}
        }
    }

    /// Tells the voice that a request it called passed on may not have arrived,
    /// unless it is known to have. Any reply, a progress note too, proves that
    /// the Fonso has it. The Fonso may still answer, so the request goes on
    /// holding off the end for silence.
    fn doubt(&self, send_id: &str) {
        let arrived = self.live.checkpoint.passed(&self.delegation_id);
        // Held until the line is queued, so no reply can be queued ahead of it.
        let replies = self.live.replies.lock().unwrap();
        if !arrived && !replies.count.contains_key(send_id) {
            self.append(true, not_certain(&self.live.agent_name));
        }
    }

    async fn save_progress(
        &self,
        progress: CheckpointProgress,
    ) -> Result<(), cortexkit_role_media::errors::Refusal> {
        Checkpoint::save_progress(
            self.service.clone(),
            self.live.clone(),
            self.delegation_id.clone(),
            self.number,
            progress,
        )
        .await
    }

    fn append(&self, commentary: bool, text: impl Into<String>) {
        let _ = self.outbox.send(Outbound::Append(Append::fixed(
            commentary,
            &self.delegation_id,
            text,
        )));
    }
}

/// Hand-offs sent from one call, so the Fonso's replies find their request.
#[derive(Default)]
pub(in crate::realtime::calls) struct HandOffReplies {
    sends: HashMap<String, SentHandOff>,
    /// (original send id, reply key) pairs already said.
    seen: HashSet<(String, String)>,
    /// How many replies each hand-off got, by its original send id.
    count: HashMap<String, u64>,
    /// The hand-offs whose final answer came, by their original send ids.
    answered: HashSet<String>,
}

/// A progress note: the hand-off it is about and its position among that
/// hand-off's replies.
pub(in crate::realtime::calls) struct Progress {
    original: String,
    number: u64,
}

impl HandOffReplies {
    /// Whether a newer reply came for the same hand-off.
    pub(super) fn is_out_of_date(&self, note: &Progress) -> bool {
        self.count.get(&note.original) != Some(&note.number)
    }
}

struct SentHandOff {
    original: String,
    delegation_id: String,
    agent: String,
    session: String,
}

impl Calls {
    /// A `voice_front.reply` for a GPT-Live hand-off, matched by its send id
    /// and the head it was sent to. Progress and final replies are both said, but
    /// no progress after the final one.
    pub(in crate::realtime::calls) fn openai_live_voice_reply(
        &self,
        reply: &VoiceReply,
        received: impl Fn(&'static str, Option<&str>, Option<&str>) -> &'static str,
    ) -> Option<&'static str> {
        let calls = self.openai_live.lock().unwrap();
        for live in calls.values() {
            let mut replies = live.replies.lock().unwrap();
            let Some(send) = replies.sends.get(&reply.send_id) else {
                continue;
            };
            if send.agent != reply.agent_id || send.session != reply.session {
                continue;
            }
            let (original, delegation_id) = (send.original.clone(), send.delegation_id.clone());
            if !replies
                .seen
                .insert((original.clone(), reply.call_key.clone()))
            {
                return Some(received("duplicate", Some(&live.call_id), None));
            }
            if !reply.is_final() && replies.answered.contains(&original) {
                return Some(received(
                    "accepted",
                    Some(&live.call_id),
                    Some("already_answered"),
                ));
            }
            let count = replies.count.entry(original.clone()).or_default();
            *count += 1;
            let number = *count;
            // A final reply answers the request; a progress note does not.
            let progress = if reply.is_final() {
                live.unanswered.lock().unwrap().remove(&delegation_id);
                replies.answered.insert(original);
                None
            } else {
                Some(Progress { original, number })
            };
            if let Some(outbox) = live.outbox.lock().unwrap().as_ref() {
                let _ = outbox.send(Outbound::Reply {
                    delegation_id,
                    text: reply.text.clone(),
                    said: reply.gpt_live_text(),
                    progress,
                });
            }
            return Some(received("accepted", Some(&live.call_id), None));
        }
        None
    }

    /// A turn or board change of a call's agent. A finished turn makes every
    /// call's quick-question fork of that session outdated. On a GPT-Live call the
    /// connection task also reads what is new and sends it as a background note.
    pub(crate) fn bus_wake(&self, wake: &Wake) {
        // The voice holds no memories, so a memory change needs no read.
        if matches!(wake, Wake::Memory | Wake::Catalog | Wake::CatalogTrust) {
            return;
        }
        self.note_turn(wake);
        for live in self.openai_live.lock().unwrap().values() {
            if *live.stop.borrow() || !wake.matches(&live.fork.agent, &live.fork.head().target) {
                continue;
            }
            match wake {
                Wake::Board { seq, .. } => {
                    live.board_wake.fetch_max(*seq, Ordering::AcqRel);
                }
                _ => live.turn_dirty.store(true, Ordering::Release),
            }
            live.context_wake.notify_one();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_reply_with_the_marker_passes_the_request_on_and_is_never_said() {
        for reply in [
            "  NEEDS_FONSO\n",
            "NEEDS_FONSO.",
            "\"NEEDS_FONSO\"",
            "**NEEDS_FONSO**",
            "It's running. NEEDS_FONSO",
        ] {
            assert!(matches!(classify(reply), Lookup::NeedsFonso), "{reply}");
        }
        assert!(matches!(classify("  "), Lookup::Failed));
        assert!(matches!(
            classify(" The build passed. "),
            Lookup::Answer(answer) if answer == "The build passed."
        ));
    }
}
