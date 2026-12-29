//! The call's speaker-labelled lines for the end-of-call transcript, built
//! from both sides' transcript deltas and timed by their `start_ms` and
//! `end_ms`. A bounded snapshot survives a module restart.

use super::end::EndTranscript;
use crate::realtime::{
    calls::transcript::{self, Mark},
    notice::{CallLine, Conversation},
};
use colliculus_core::realtime::{OpenaiLiveLine, OpenaiLiveTranscript};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, VecDeque};

/// A line ends when nothing more is heard from its speaker for this long.
const LINE_GAP_MS: u64 = 1_500;
/// The most text kept; older lines give way. The sent transcript is capped
/// lower still.
const KEPT_MAX: usize = 400_000;

struct Line {
    voice: bool,
    text: String,
    end_ms: u64,
    /// When each part of a line of the person's started that no request for help
    /// has taken yet.
    unclaimed: Vec<u64>,
    /// The requests for help this line belongs to.
    requests: Vec<String>,
}

#[derive(Default)]
pub(super) struct Lines {
    lines: VecDeque<Line>,
    size: usize,
    /// Lines with words that gave way to newer ones.
    dropped: u64,
    newest: [Option<u64>; 2],
}

pub(super) fn speaker(kind: &str) -> Option<bool> {
    match kind {
        "session.input_transcript.delta" => Some(false),
        "session.output_transcript.delta" => Some(true),
        _ => None,
    }
}

fn delta_words(event: &Value) -> Option<(&str, u64, u64)> {
    let text = event.get("delta")?.as_str()?;
    let start_ms = event.get("start_ms").and_then(Value::as_u64).unwrap_or(0);
    let end_ms = event
        .get("end_ms")
        .and_then(Value::as_u64)
        .unwrap_or(start_ms);
    (!text.is_empty()).then_some((text, start_ms, end_ms))
}

impl Lines {
    /// A valid delta changed the lines; `true` means the speaker changed.
    pub(super) fn heard(&mut self, voice: bool, event: &Value) -> Option<bool> {
        let (text, start_ms, end_ms) = delta_words(event)?;
        Some(self.delta(voice, text, start_ms, end_ms))
    }

    /// Recovery has no event ids from before the restart. OpenAI may replay
    /// either speaker, so compare against the checkpoint for that speaker.
    pub(super) fn heard_after(
        &mut self,
        checkpoint: &OpenaiLiveTranscript,
        kind: &str,
        event: &Value,
    ) {
        let Some(voice) = speaker(kind) else { return };
        let Some((text, start_ms, end_ms)) = delta_words(event) else {
            return;
        };
        let newest = if voice {
            checkpoint.voice_start_ms
        } else {
            checkpoint.person_start_ms
        };
        if newest.is_none_or(|newest| start_ms > newest) {
            self.delta(voice, text, start_ms, end_ms);
        }
    }

    /// One delta: it continues the last line when the same speaker goes on
    /// within [`LINE_GAP_MS`] of that line's end, and starts a line otherwise,
    /// including whenever the other speaker's text came in between.
    fn delta(&mut self, voice: bool, text: &str, start_ms: u64, end_ms: u64) -> bool {
        let switched = self.lines.back().is_some_and(|last| last.voice != voice);
        let newest = &mut self.newest[usize::from(voice)];
        *newest = Some(newest.map_or(start_ms, |ms| ms.max(start_ms)));
        match self.lines.back_mut() {
            Some(line)
                if line.voice == voice && start_ms < line.end_ms.saturating_add(LINE_GAP_MS) =>
            {
                line.text.push_str(text);
                line.end_ms = line.end_ms.max(end_ms);
                line.unclaimed.push(start_ms);
            }
            _ => self.lines.push_back(Line {
                voice,
                text: text.to_owned(),
                end_ms,
                unclaimed: vec![start_ms],
                requests: Vec::new(),
            }),
        }
        self.size += text.len();
        while self.size > KEPT_MAX && self.lines.len() > 1 {
            if let Some(line) = self.lines.pop_front() {
                self.size -= line.text.len();
                self.dropped += u64::from(!line.text.trim().is_empty());
            }
        }
        switched
    }

    /// The request for help takes what the person started to say by `offset_ms`
    /// and no earlier request took.
    pub(super) fn claim(&mut self, request: &str, offset_ms: u64) -> bool {
        let mut claimed = false;
        for line in self.lines.iter_mut().filter(|line| !line.voice) {
            let before = line.unclaimed.len();
            line.unclaimed.retain(|start_ms| *start_ms > offset_ms);
            if line.unclaimed.len() < before {
                line.requests.push(request.to_owned());
                claimed = true;
            }
        }
        claimed
    }

    pub(super) fn checkpoint(
        &self,
        marks: &HashMap<String, Mark>,
        passed_on: &BTreeMap<u64, String>,
    ) -> OpenaiLiveTranscript {
        let mut remaining = transcript::CAP;
        let mut lines = Vec::new();
        let mut omitted = self.dropped;
        let mut full = false;
        for line in self
            .lines
            .iter()
            .rev()
            .filter(|line| !line.text.trim().is_empty())
        {
            let text = if !full && line.text.len() <= remaining {
                line.text.as_str()
            } else if lines.is_empty() {
                // Only an oversized newest line may be split. Keep its tail
                // without splitting a UTF-8 character.
                let start = line.text.ceil_char_boundary(line.text.len() - remaining);
                &line.text[start..]
            } else {
                full = true;
                omitted += 1;
                continue;
            };
            remaining -= text.len();
            lines.push(OpenaiLiveLine {
                voice: line.voice,
                text: text.to_owned(),
                end_ms: line.end_ms,
                requests: line.requests.clone(),
            });
        }
        lines.reverse();
        OpenaiLiveTranscript {
            lines,
            omitted,
            marks: marks
                .iter()
                .map(|(id, mark)| (id.clone(), (*mark).into()))
                .collect(),
            passed_on: passed_on.clone(),
            person_start_ms: self.newest[0],
            voice_start_ms: self.newest[1],
        }
    }

    pub(super) fn restore(checkpoint: &OpenaiLiveTranscript) -> Self {
        Self {
            lines: checkpoint
                .lines
                .iter()
                .map(|line| Line {
                    voice: line.voice,
                    text: line.text.clone(),
                    end_ms: line.end_ms,
                    unclaimed: Vec::new(),
                    requests: line.requests.clone(),
                })
                .collect(),
            size: checkpoint.lines.iter().map(|line| line.text.len()).sum(),
            dropped: checkpoint.omitted,
            newest: [checkpoint.person_start_ms, checkpoint.voice_start_ms],
        }
    }

    /// The kept lines that have words, and how many earlier ones were dropped.
    pub(super) fn spoken(&self) -> (Vec<CallLine>, u64) {
        let lines = self
            .lines
            .iter()
            .filter(|line| !line.text.trim().is_empty())
            .map(|line| CallLine {
                voice: line.voice,
                text: line.text.trim().to_owned(),
            })
            .collect();
        (lines, self.dropped)
    }

    /// The transcript message, or `None` when nobody said anything. `marks` tells
    /// how far the requests got that were handed off. A line of the person's that
    /// belongs to several gets the least certain mark, so nothing is left undone.
    fn message(&self, marks: &HashMap<String, Mark>, preface: &str) -> Option<String> {
        let mark = |line: &Line| {
            let of = |request: &String| marks.get(request).copied().unwrap_or(Mark::NotPassed);
            let found: Vec<Mark> = line.requests.iter().map(of).collect();
            [Mark::NotPassed, Mark::NotConfirmed, Mark::Passed]
                .into_iter()
                .find(|mark| found.contains(mark))
                .unwrap_or(Mark::NotPassed)
        };
        let entries: Vec<String> = self
            .lines
            .iter()
            .filter(|line| !line.text.trim().is_empty())
            .map(|line| {
                let text = line.text.trim();
                if line.voice {
                    format!("voice front: {text}")
                } else {
                    format!("the person{}: {text}", mark(line).as_str())
                }
            })
            .collect();
        (!entries.is_empty()).then(|| transcript::quoted(&entries, self.dropped, preface))
    }

    pub(super) fn end_transcript(
        &self,
        marks: &HashMap<String, Mark>,
        passed_on: &BTreeMap<u64, String>,
        preface: &str,
    ) -> Option<EndTranscript> {
        let message = self.message(marks, preface)?;
        let (lines, omitted) = self.spoken();
        Some(EndTranscript {
            message,
            conversation: Conversation {
                lines,
                omitted,
                passed_on: passed_on.values().cloned().collect(),
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn said(lines: &Lines) -> Vec<String> {
        lines
            .lines
            .iter()
            .map(|line| format!("{}|{}", line.voice, line.text))
            .collect()
    }

    #[test]
    fn a_line_ends_on_the_other_speaker_or_after_a_pause() {
        let mut lines = Lines::default();
        lines.delta(false, "restart", 1_000, 1_200);
        lines.delta(false, " the build", 1_200, 1_500);
        // 1.4 s after the last end still belongs to the line.
        lines.delta(false, " please", 2_900, 3_000);
        // 1.5 s after it starts a new one.
        lines.delta(false, "Also", 4_500, 4_600);
        lines.delta(true, "On it.", 4_700, 5_000);
        lines.delta(false, " the tests", 5_100, 5_300);
        assert_eq!(
            said(&lines),
            [
                "false|restart the build please",
                "false|Also",
                "true|On it.",
                "false| the tests",
            ]
        );
        let message = lines.message(&HashMap::new(), "").unwrap();
        assert!(message.contains("the person [not passed]: restart the build please"));
        assert!(message.contains("voice front: On it."));
        assert!(Lines::default().message(&HashMap::new(), "").is_none());
        assert_eq!(lines.spoken().1, 0);
    }

    #[test]
    fn a_line_is_marked_with_how_far_its_requests_got() {
        let mut lines = Lines::default();
        lines.delta(false, "restart it", 0, 400);
        lines.claim("passed", 400);
        lines.delta(true, "On it.", 500, 700);
        lines.delta(false, "tag it", 800, 1_000);
        lines.claim("queued", 1_000);
        lines.delta(true, "Yes.", 1_100, 1_200);
        // One breath, two requests, and only the first of them got through.
        lines.delta(false, "ship it", 1_300, 1_500);
        lines.delta(false, " and tell Bo", 1_600, 1_900);
        lines.claim("passed", 1_550);
        lines.claim("refused", 1_900);
        lines.delta(true, "Okay.", 2_000, 2_100);
        lines.delta(false, "bye", 2_200, 2_300);
        let marks = HashMap::from([
            ("passed".to_owned(), Mark::Passed),
            ("queued".to_owned(), Mark::NotConfirmed),
            ("refused".to_owned(), Mark::NotPassed),
        ]);
        let message = lines.message(&marks, "").unwrap();
        for line in [
            "the person [passed]: restart it",
            "the person [not confirmed]: tag it",
            "the person [not passed]: ship it and tell Bo",
            "the person [not passed]: bye",
        ] {
            assert!(message.contains(line), "{message}");
        }
    }

    #[test]
    fn lines_that_give_way_are_counted_unless_they_were_blank() {
        let mut lines = Lines::default();
        lines.delta(false, " ", 0, 100);
        lines.delta(true, "Hello.", 200, 400);
        lines.delta(false, &"a".repeat(KEPT_MAX), 500, 900);
        let (kept, dropped) = lines.spoken();
        assert_eq!((kept.len(), dropped), (1, 1));
    }

    #[test]
    fn a_checkpoint_keeps_the_newest_whole_lines_and_counts_the_rest() {
        let mut lines = Lines::default();
        lines.delta(false, "x", 0, 100);
        lines.delta(true, &"🌳".repeat(10_001), 200, 300);
        lines.delta(false, &"é".repeat(20_000), 400, 500);
        lines.delta(true, &"猫".repeat(13_333), 600, 700);
        let saved = lines.checkpoint(&HashMap::new(), &BTreeMap::new());
        assert_eq!(saved.omitted, 2);
        assert_eq!(saved.lines.len(), 2);
        assert_eq!(saved.lines[0].text, "é".repeat(20_000));
        assert_eq!(saved.lines[1].text, "猫".repeat(13_333));
        assert_eq!(
            (saved.person_start_ms, saved.voice_start_ms),
            (Some(400), Some(600))
        );
        assert_eq!(Lines::restore(&saved).spoken().1, 2);
    }

    #[test]
    fn an_oversized_checkpoint_line_keeps_its_suffix_at_a_character_boundary() {
        let mut lines = Lines::default();
        lines.delta(false, "earlier line", 0, 100);
        lines.delta(true, &format!("start{}end", "猫".repeat(30_000)), 200, 300);
        let saved = lines.checkpoint(&HashMap::new(), &BTreeMap::new());
        assert_eq!(saved.omitted, 1);
        assert_eq!(saved.lines.len(), 1);
        assert_eq!(saved.lines[0].text, format!("{}end", "猫".repeat(26_665)));
        let message = Lines::restore(&saved)
            .message(&HashMap::new(), "Restarted.\n")
            .unwrap();
        assert!(message.len() <= 80_000);
        assert!(message.contains("[1 earlier entries left out]\n> voice front: 猫"));
        assert!(message.ends_with("end\n"));
    }
}
