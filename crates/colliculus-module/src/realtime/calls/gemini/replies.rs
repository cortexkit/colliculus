//! Holds the agent's messages on a call whose model takes nothing into a
//! running call, until the voice asks for them with `check_replies`.

use super::super::*;
use colliculus_core::realtime::GeminiCheck;
use tokio::time::Instant;

pub(super) const CHECK_REPLIES: &str = "check_replies";

/// The most bytes a tool result may have under the media role contract
/// (`media.realtime.tool_call`).
const RESULT_MAX_BYTES: usize = 16_384;
/// Kept free for the facts that follow the messages in a result.
const FACTS_MAX_BYTES: usize = 384;
const MESSAGES_MAX_BYTES: usize = RESULT_MAX_BYTES - FACTS_MAX_BYTES;
const SEPARATOR: &str = "\n\n";

const CHECK_FAILED: &str = "The check failed. The answer will also be in the chat.";
const CHECK_TIMED_OUT: &str = "The check took too long. Call check_replies again.";

impl Calls {
    /// The caller holds the commit lock, so the call can't end meanwhile.
    pub(super) fn hold_gemini_reply(
        &self,
        record_id: &str,
        reply: &reply::VoiceReply,
    ) -> Result<(), Refusal> {
        self.store.hold_gemini_reply(
            record_id,
            &reply.send_id,
            reply.is_final(),
            // Cut so that any single message fits into a result.
            reply.gemini_text(MESSAGES_MAX_BYTES),
            self.now(),
        )
    }

    /// The caller holds the commit lock, so the call can't end meanwhile.
    pub(super) fn check_gemini_replies(
        &self,
        record_id: &str,
        deadline: Instant,
    ) -> ToolCallAnswer {
        if Instant::now() >= deadline {
            // The phone has already told the voice that the check timed out, so
            // giving messages out now would lose them.
            return ToolCallAnswer::new(CHECK_TIMED_OUT.into(), true);
        }
        match self
            .store
            .take_gemini_replies(record_id, SEPARATOR, MESSAGES_MAX_BYTES, self.now())
        {
            Ok(check) => ToolCallAnswer::new(result_text(check), false),
            Err(_) => ToolCallAnswer::new(CHECK_FAILED.into(), true),
        }
    }
}

fn result_text(check: GeminiCheck) -> String {
    let facts = facts(&check);
    let mut parts = check.texts;
    parts.extend(facts);
    parts.join(SEPARATOR)
}

/// What the voice may say about the requests beyond the messages themselves.
fn facts(check: &GeminiCheck) -> Option<String> {
    let GeminiCheck {
        answered,
        open,
        unconfirmed,
        ..
    } = *check;
    let nothing_new = check.texts.is_empty();
    if check.more {
        return Some("More is waiting: call check_replies again.".into());
    }
    let waiting = open + unconfirmed;
    if waiting == 0 {
        return nothing_new.then(|| {
            if answered == 0 {
                "Nothing was passed on during this call."
            } else {
                "Nothing new. Every request passed on has been answered."
            }
            .into()
        });
    }
    let mut facts = if answered == 0 {
        "No answer yet.".to_owned()
    } else {
        format!(
            "{}Requests answered: {answered}. Requests without an answer yet: {waiting}.",
            if nothing_new { "Nothing new. " } else { "" }
        )
    };
    if unconfirmed > 0 {
        facts.push_str(&if waiting == 1 && answered == 0 {
            " It isn't confirmed that the request was passed on.".to_owned()
        } else {
            format!(" Requests not confirmed as passed on: {unconfirmed}.")
        });
    }
    Some(facts)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_facts_never_sound_surer_than_the_record_and_fit_their_room() {
        let facts = |texts: usize, more, answered, open, unconfirmed| {
            facts(&GeminiCheck {
                texts: vec!["Invented.".into(); texts],
                more,
                answered,
                open,
                unconfirmed,
            })
        };
        for (fact, expected) in [
            (
                facts(0, false, 0, 0, 0),
                Some("Nothing was passed on during this call."),
            ),
            (facts(0, false, 0, 1, 0), Some("No answer yet.")),
            (
                facts(0, false, 0, 0, 1),
                Some("No answer yet. It isn't confirmed that the request was passed on."),
            ),
            (
                facts(0, false, 0, 1, 1),
                Some("No answer yet. Requests not confirmed as passed on: 1."),
            ),
            (
                facts(0, false, 2, 0, 0),
                Some("Nothing new. Every request passed on has been answered."),
            ),
            (
                facts(0, false, 1, 2, 0),
                Some("Nothing new. Requests answered: 1. Requests without an answer yet: 2."),
            ),
            (facts(1, false, 1, 0, 0), None),
            // A progress note is no answer.
            (facts(1, false, 0, 1, 0), Some("No answer yet.")),
            (
                facts(1, false, 1, 0, 1),
                Some(
                    "Requests answered: 1. Requests without an answer yet: 1. \
                     Requests not confirmed as passed on: 1.",
                ),
            ),
            (
                facts(1, true, 2, 1, 0),
                Some("More is waiting: call check_replies again."),
            ),
        ] {
            assert_eq!(fact.as_deref(), expected);
        }
        let longest = facts(0, false, usize::MAX / 4, usize::MAX / 4, usize::MAX / 4).unwrap();
        assert!(SEPARATOR.len() + longest.len() <= FACTS_MAX_BYTES);
    }
}
