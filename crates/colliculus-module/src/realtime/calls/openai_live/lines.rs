//! The call's speaker-labelled lines for the end-of-call transcript, built
//! from both sides' transcript deltas and timed by their `start_ms` and
//! `end_ms`. They are kept in memory only.

use crate::realtime::calls::transcript;

/// A line ends when nothing more is heard from its speaker for this long.
const LINE_GAP_MS: u64 = 1_500;
/// The most text kept; older lines give way. The sent transcript is capped
/// lower still.
const KEPT_MAX: usize = 400_000;

struct Line {
    voice: bool,
    text: String,
    end_ms: u64,
}

#[derive(Default)]
pub(super) struct Lines {
    lines: std::collections::VecDeque<Line>,
    size: usize,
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
            }
            _ => self.lines.push_back(Line {
                voice,
                text: text.to_owned(),
                end_ms,
            }),
        }
        self.size += text.len();
        while self.size > KEPT_MAX && self.lines.len() > 1 {
            if let Some(line) = self.lines.pop_front() {
                self.size -= line.text.len();
            }
        }
    }

    /// The transcript message, or `None` when nobody said anything.
    pub(super) fn message(&self) -> Option<String> {
        let entries: Vec<String> = self
            .lines
            .iter()
            .filter(|line| !line.text.trim().is_empty())
            .map(|line| {
                let speaker = if line.voice {
                    "voice front"
                } else {
                    "the person"
                };
                format!("{speaker}: {}", line.text.trim())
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
        let message = lines.message().unwrap();
        assert!(message.contains("the person: restart the build please"));
        assert!(message.contains("voice front: On it."));
        assert!(Lines::default().message().is_none());
    }
}
