//! The call's speaker-labelled lines for the end-of-call transcript, built
//! from both sides' transcript deltas and timed by their `start_ms` and
//! `end_ms`. They are kept in memory only.

use crate::realtime::{
    calls::transcript::{self, Mark},
    notice::CallLine,
};
use std::collections::HashMap;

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
    lines: std::collections::VecDeque<Line>,
    size: usize,
    /// Lines with words that gave way to newer ones.
    dropped: u64,
}

impl Lines {
    /// One delta: it continues the last line when the same speaker goes on
    /// within [`LINE_GAP_MS`] of that line's end, and starts a line otherwise,
    /// including whenever the other speaker's text came in between.
    pub(super) fn delta(&mut self, voice: bool, text: &str, start_ms: u64, end_ms: u64) {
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
    }

    /// The request for help takes what the person started to say by `offset_ms`
    /// and no earlier request took.
    pub(super) fn claim(&mut self, request: &str, offset_ms: u64) {
        for line in self.lines.iter_mut().filter(|line| !line.voice) {
            let before = line.unclaimed.len();
            line.unclaimed.retain(|start_ms| *start_ms > offset_ms);
            if line.unclaimed.len() < before {
                line.requests.push(request.to_owned());
            }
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
    pub(super) fn message(&self, marks: &HashMap<String, Mark>) -> Option<String> {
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
        (!entries.is_empty()).then(|| transcript::quoted(&entries))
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
        let message = lines.message(&HashMap::new()).unwrap();
        assert!(message.contains("the person [not passed]: restart the build please"));
        assert!(message.contains("voice front: On it."));
        assert!(Lines::default().message(&HashMap::new()).is_none());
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
        let message = lines.message(&marks).unwrap();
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
}
