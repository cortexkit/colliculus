use super::*;
use std::{
    collections::{HashSet, VecDeque},
    sync::atomic::Ordering,
};

#[derive(serde::Deserialize)]
pub(crate) struct VoiceReply {
    pub(super) agent_id: String,
    pub(super) session: String,
    pub(super) send_id: String,
    #[serde(rename = "mid")]
    _mid: String,
    pub(super) call_key: String,
    #[serde(default)]
    key: Option<String>,
    #[serde(default)]
    done: Option<bool>,
    pub(super) text: String,
    has_media: bool,
    #[serde(rename = "level")]
    _level: String,
}

#[derive(Clone)]
pub(super) struct Speech {
    pub text: String,
    pub retried: bool,
    progress: Option<ProgressId>,
}

#[derive(Clone)]
struct ProgressId {
    original: String,
    call_key: String,
}

#[derive(Default)]
struct ProgressReplies {
    seen: HashSet<String>,
    latest: Option<String>,
}

#[derive(Default)]
pub(super) struct Replies {
    sends: HashMap<String, SentHandOff>,
    answered: HashSet<String>,
    progress: HashMap<String, ProgressReplies>,
    pub pending: VecDeque<Speech>,
}

struct SentHandOff {
    original: String,
    agent: String,
    session: String,
}

impl Replies {
    pub fn sent(&mut self, id: &str, original: &str, target: &front::Fork) {
        self.sends.insert(
            id.into(),
            SentHandOff {
                original: original.into(),
                agent: target.agent.clone(),
                session: target.target.session.clone(),
            },
        );
    }

    fn enqueue(&mut self, original: String, reply: &VoiceReply, is_progress: bool) -> bool {
        // The original send and its resend share one final answer.
        if self.answered.contains(&original) {
            return false;
        }
        if is_progress {
            let progress = self.progress.entry(original.clone()).or_default();
            if !progress.seen.insert(reply.call_key.clone()) {
                return false;
            }
            progress.latest = Some(reply.call_key.clone());

            let pending = self.pending.iter_mut().find(|speech| {
                speech
                    .progress
                    .as_ref()
                    .is_some_and(|id| id.original == original)
            });
            let speech = Speech {
                text: reply.item_text(is_progress),
                retried: false,
                progress: Some(ProgressId {
                    original,
                    call_key: reply.call_key.clone(),
                }),
            };
            if let Some(pending) = pending {
                *pending = speech;
            } else {
                self.pending.push_back(speech);
            }
        } else {
            self.progress.remove(&original);
            self.answered.insert(original);
            self.pending.push_back(Speech {
                text: reply.item_text(is_progress),
                retried: false,
                progress: None,
            });
        }
        true
    }

    pub fn superseded(&self, speech: &Speech) -> bool {
        speech.progress.as_ref().is_some_and(|id| {
            self.progress
                .get(&id.original)
                .and_then(|progress| progress.latest.as_deref())
                != Some(id.call_key.as_str())
        })
    }
}

impl Calls {
    pub(crate) fn voice_reply(&self, reply: VoiceReply) -> &'static str {
        let is_progress = reply.key.is_some() && reply.done != Some(true);
        let kind = if is_progress { "progress" } else { "final" };
        let received = |outcome, call_id: Option<&str>, reason: Option<&str>| {
            tracing::info!(
                send_id = %reply.send_id,
                agent_id = %reply.agent_id,
                kind,
                outcome,
                call_id,
                reason,
                "voice reply received"
            );
            outcome
        };
        let mut closing = false;
        let mut mismatch = false;
        for live in self.live.lock().unwrap().values() {
            let mut replies = live.replies.lock().unwrap();
            let Some(send) = replies.sends.get(&reply.send_id) else {
                continue;
            };
            if send.agent != reply.agent_id || send.session != reply.session {
                mismatch = true;
                continue;
            }
            if live.closing.load(Ordering::Acquire) || *live.end.borrow() {
                closing = true;
                continue;
            }
            let original = send.original.clone();
            if !replies.enqueue(original, &reply, is_progress) {
                return received("duplicate", Some(&live.log.call_id), None);
            }
            let outcome = received("accepted", Some(&live.log.call_id), None);
            live.context_wake.notify_one();
            return outcome;
        }
        if let Some(outcome) = self.gemini_voice_reply(&reply, received) {
            return outcome;
        }
        if let Some(outcome) = self.openai_live_voice_reply(&reply, received) {
            return outcome;
        }
        let reason = if closing {
            "call_closing"
        } else if mismatch {
            "agent_or_session_mismatch"
        } else {
            "send_not_found"
        };
        received("no_call", None, Some(reason))
    }
}

/// Completes the label of an answer on a Gemini call.
const GEMINI_NOT_THE_PERSON: &str =
    "; the person didn't say this and hasn't heard it: tell them now";

impl VoiceReply {
    /// A final reply answers the hand-off; a keyed reply not marked done is
    /// a progress note.
    pub(super) fn is_final(&self) -> bool {
        self.key.is_none() || self.done == Some(true)
    }

    fn item_text(&self, is_progress: bool) -> String {
        self.labelled(is_progress, "", usize::MAX)
    }

    /// For Gemini, which takes every text sent into a call for the person
    /// speaking. Without the label the voice thanked the person for the
    /// agent's answer. At most `max_bytes` long; a longer answer is cut.
    pub(super) fn gemini_text(&self, max_bytes: usize) -> String {
        self.labelled(!self.is_final(), GEMINI_NOT_THE_PERSON, max_bytes)
    }

    fn labelled(&self, is_progress: bool, note: &str, max_bytes: usize) -> String {
        let header = if is_progress {
            "[your full self sent progress on the request you passed on"
        } else {
            "[your full self answered the request you passed on"
        };
        let rest = if !is_progress && (self.has_media || markdown_table(&self.text)) {
            "\nThe rest of the answer is in the chat; say so briefly."
        } else {
            ""
        };
        let room = max_bytes.saturating_sub(header.len() + note.len() + "]\n".len() + rest.len());
        let text = &self.text[..self.text.floor_char_boundary(room)];
        format!("{header}{note}]\n{text}{rest}")
    }
}

fn markdown_table(text: &str) -> bool {
    fn cells(line: &str) -> impl Iterator<Item = &str> {
        line.trim()
            .trim_start_matches('|')
            .trim_end_matches('|')
            .split('|')
            .map(str::trim)
    }
    text.lines()
        .zip(text.lines().skip(1))
        .any(|(header, separator)| {
            let cols = cells(header).count();
            header.contains('|')
                && separator.contains('|')
                && cells(header).any(|cell| !cell.is_empty())
                && cells(separator).count() == cols
                && cells(separator).all(|cell| {
                    let dashes = cell.strip_prefix(':').unwrap_or(cell);
                    let dashes = dashes.strip_suffix(':').unwrap_or(dashes);
                    dashes.len() >= 3 && dashes.bytes().all(|b| b == b'-')
                })
        })
}
