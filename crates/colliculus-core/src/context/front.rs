//! What the voice front holds of its agent: Magic Context's newest summaries
//! and chunk lines, and prefrontal's board, in the shape the front pack carries.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// How many of the session's newest summaries the voice front holds at full
/// text. These are the same summaries the agent sees in its own history.
pub const FRONT_SUMMARIES: u32 = 4;
/// Magic Context's token budget for those summaries, unless the call model has a
/// limit of its own. A model that bills its whole context again for each spoken
/// reply shouldn't get more; with the chunk lines below, this is about 18,000 tokens.
pub const FRONT_SUMMARY_TOKENS: u64 = 8_192;
/// Magic Context's token budget for the session's newest chunk lines, read at
/// call start and again for each update appended during the call.
pub const FRONT_RECENT_TOKENS: u64 = 10_000;

/// One `context.recent` answer: the session's newest messages as the
/// summarizer's chunk lines, oldest first.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct RecentLines {
    pub text: String,
    pub from_message: Option<u64>,
    pub through_message: Option<u64>,
    pub tokens: u64,
    /// The last message the session's newest summary covers.
    pub summarized_through: Option<u64>,
    /// Magic Context cut the newest line to fit the budget; `text` is then that
    /// line's header, an ellipsis, and the end of its text.
    #[serde(default)]
    pub cut: bool,
}

impl RecentLines {
    /// The lines that reach past message `after`, joined as Magic Context wrote
    /// them. A line that starts at or before `after` but ends after it is kept
    /// whole: a stretch of one role's messages can grow as the agent works.
    pub fn after(&self, after: Option<u64>) -> String {
        let mut kept = Vec::new();
        for (last, line) in lines(&self.text) {
            let newer = match (after, last) {
                (None, _) => true,
                (Some(after), Some(last)) => last > after,
                // Text before any line header has no message range. Magic Context
                // does not write it; it is kept only when nothing is held yet.
                (Some(_), None) => false,
            };
            if newer {
                kept.push(line);
            }
        }
        kept.join("\n")
    }
}

/// Split chunk text into lines, each with the last message its header names.
/// A message's own text may hold line breaks, so a physical line without a
/// `[N]` or `[N-M]` header continues the line before it.
fn lines(text: &str) -> Vec<(Option<u64>, &str)> {
    let mut lines: Vec<(Option<u64>, usize, usize)> = Vec::new();
    let mut offset = 0;
    for physical in text.split('\n') {
        let end = offset + physical.len();
        match (header(physical), lines.last_mut()) {
            (None, Some(line)) => line.2 = end,
            (last, _) => lines.push((last, offset, end)),
        }
        offset = end + 1;
    }
    lines
        .into_iter()
        .filter(|(_, start, end)| start < end)
        .map(|(last, start, end)| (last, &text[start..end]))
        .collect()
}

fn header(line: &str) -> Option<u64> {
    let range = line.strip_prefix('[')?.split_once(']')?.0;
    let (first, last) = range.split_once('-').unwrap_or((range, range));
    let number = |text: &str| {
        (!text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit()))
            .then(|| text.parse::<u64>().ok())
            .flatten()
    };
    number(first)?;
    number(last)
}

/// One `head_reader.board` answer: the agent's live lanes and their open items.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Board {
    /// The counter prefrontal's `board_changed` events carry as `seq`.
    pub board_seq: u64,
    pub lanes: Vec<BoardLane>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BoardLane {
    pub title: String,
    pub status: String,
    pub items: Vec<BoardItem>,
    /// How many of the lane's items are done; done items are not listed.
    pub done: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BoardItem {
    pub text: String,
    pub state: String,
    // Kept as given: prefrontal names their shape only loosely, and the voice
    // reads them as text either way.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting_on: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eta: Option<Value>,
}

impl Board {
    /// The board as short indented lines for a spoken model to read. Items name what
    /// will be true, "0.2 is public", and a voice took that for what is true already.
    pub fn render(&self) -> String {
        let text = |value: &Value| match value {
            Value::String(text) => text.clone(),
            other => other.to_string(),
        };
        let mut out = Vec::new();
        for lane in &self.lanes {
            out.push(format!(
                "- {} ({}, {} done)",
                lane.title, lane.status, lane.done
            ));
            for item in &lane.items {
                let mut line = format!("  - [{}] {}", item.state, item.text);
                if let Some(waiting) = &item.waiting_on {
                    line.push_str(&format!(" (waiting on {})", text(waiting)));
                }
                if let Some(eta) = &item.eta {
                    line.push_str(&format!(" (eta {})", text(eta)));
                }
                out.push(line);
            }
        }
        if out.is_empty() {
            "(no open lanes)".into()
        } else {
            format!(
                "Each item names a goal. None of them is reached yet, also where it reads like a fact.\n{}",
                out.join("\n")
            )
        }
    }
}

/// The front pack's `recent` member. Each part is absent when its read failed
/// or was refused, so a reader can tell "nothing" from "not known".
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrontRecent {
    /// The newest summaries at full text, oldest first.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summaries: Option<Vec<String>>,
    /// Chunk lines newer than the newest summary, oldest first.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lines: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub through_message: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summarized_through: Option<u64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub cut: bool,
}

/// What the front pack builder was able to read. `None` is a failed or refused read.
#[derive(Debug, Clone, Default)]
pub struct FrontParts {
    /// Newest first, as Magic Context answers.
    pub summaries: Option<Vec<super::Summary>>,
    pub recent: Option<RecentLines>,
    pub board: Option<Board>,
}

impl FrontParts {
    pub fn recent(&self) -> FrontRecent {
        FrontRecent {
            summaries: self.summaries.as_ref().map(|summaries| {
                summaries
                    .iter()
                    .rev()
                    .map(|summary| summary.text.clone())
                    .collect()
            }),
            lines: self
                .recent
                .as_ref()
                .map(|recent| recent.after(recent.summarized_through)),
            through_message: self
                .recent
                .as_ref()
                .and_then(|recent| recent.through_message),
            summarized_through: self
                .recent
                .as_ref()
                .and_then(|recent| recent.summarized_through),
            cut: self.recent.as_ref().is_some_and(|recent| recent.cut),
        }
    }
}
