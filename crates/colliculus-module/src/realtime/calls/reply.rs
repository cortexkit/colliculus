//! The agent's spoken answers to requests passed on during a call.

use super::Calls;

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

impl Calls {
    pub(crate) fn voice_reply(&self, reply: VoiceReply) -> &'static str {
        let kind = if reply.is_final() {
            "final"
        } else {
            "progress"
        };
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
        if let Some(outcome) = self.gemini_voice_reply(&reply, received) {
            return outcome;
        }
        if let Some(outcome) = self.openai_live_voice_reply(&reply, received) {
            return outcome;
        }
        received("no_call", None, Some("send_not_found"))
    }
}

/// Starts the label of a progress note.
const PROGRESS: &str = "[your full self sent progress on the request you passed on";
/// Completes the label of every text that is sent into a Gemini call.
const GEMINI_NOT_THE_PERSON: &str =
    "; the person didn't say this and hasn't heard it: tell them now";

/// Takes back what a Gemini voice was told about a request.
pub(super) fn gemini_correction(text: &str) -> String {
    format!("[your full self didn't get the request you passed on{GEMINI_NOT_THE_PERSON}]\n{text}")
}

/// Tells a Gemini voice that nobody can say whether a request arrived.
pub(super) fn gemini_doubt(text: &str) -> String {
    format!(
        "[your full self may not have got the request you passed on{GEMINI_NOT_THE_PERSON}]\n{text}"
    )
}

impl VoiceReply {
    /// A final reply answers the hand-off; a keyed reply not marked done is
    /// a progress note.
    pub(super) fn is_final(&self) -> bool {
        self.key.is_none() || self.done == Some(true)
    }

    /// What tells the voice that the rest of an answer is only in the chat.
    fn rest(&self) -> &'static str {
        if self.is_final() && (self.has_media || markdown_table(&self.text)) {
            "\nThe rest of the answer is in the chat; say so briefly."
        } else {
            ""
        }
    }

    /// For GPT-Live, which says these texts on the request they answer. An answer
    /// speaks for itself; a progress note could be taken for one.
    pub(super) fn gpt_live_text(&self) -> String {
        if self.is_final() {
            format!("{}{}", self.text, self.rest())
        } else {
            format!("{PROGRESS}]\n{}", self.text)
        }
    }

    /// For Gemini, which takes every text sent into a call for the person
    /// speaking. Without the label the voice thanked the person for the
    /// agent's answer. At most `max_bytes` long; a longer answer is cut.
    pub(super) fn gemini_text(&self, max_bytes: usize) -> String {
        let header = if !self.is_final() {
            PROGRESS
        } else {
            "[your full self answered the request you passed on"
        };
        let rest = self.rest();
        let room = max_bytes
            .saturating_sub(header.len() + GEMINI_NOT_THE_PERSON.len() + "]\n".len() + rest.len());
        let text = &self.text[..self.text.floor_char_boundary(room)];
        format!("{header}{GEMINI_NOT_THE_PERSON}]\n{text}{rest}")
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
