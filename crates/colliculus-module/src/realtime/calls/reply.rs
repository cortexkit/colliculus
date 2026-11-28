use super::*;
use std::{
    collections::{HashSet, VecDeque},
    sync::atomic::Ordering,
};

#[derive(serde::Deserialize)]
pub(crate) struct VoiceReply {
    agent_id: String,
    session: String,
    send_id: String,
    #[serde(rename = "mid")]
    _mid: String,
    #[serde(rename = "call_key")]
    _call_key: String,
    text: String,
    has_media: bool,
    #[serde(rename = "level")]
    _level: String,
}

#[derive(Clone)]
pub(super) struct Speech {
    pub text: String,
    pub retried: bool,
}

#[derive(Default)]
pub(super) struct Replies {
    sends: HashMap<String, SentHandOff>,
    answered: HashSet<String>,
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
}

impl Calls {
    pub(crate) fn voice_reply(&self, reply: VoiceReply) -> &'static str {
        let received = |outcome, call_id: Option<&str>, reason: Option<&str>| {
            tracing::info!(
                send_id = %reply.send_id,
                agent_id = %reply.agent_id,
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
            // The original send and its resend share one spoken answer, even
            // when a second say has a different call key.
            if !replies.answered.insert(original) {
                return received("duplicate", Some(&live.log.call_id), None);
            }
            replies.pending.push_back(Speech {
                text: reply.item_text(),
                retried: false,
            });
            let outcome = received("accepted", Some(&live.log.call_id), None);
            live.context_wake.notify_one();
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

impl VoiceReply {
    fn item_text(&self) -> String {
        let mut item = format!(
            "[your full self answered the request you passed on]\n{}",
            self.text
        );
        if self.has_media || markdown_table(&self.text) {
            item.push_str("\nThe rest of the answer is in the chat; say so briefly.");
        }
        item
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
