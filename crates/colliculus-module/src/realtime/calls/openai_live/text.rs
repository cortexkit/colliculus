//! Fitting text into GPT-Live's appends. Each append holds at most
//! [`APPEND_MAX`] tokens by the local count in [`tokens`], so longer text is
//! split into several appends, or cut with a pointer to the chat.

use super::context::tokens;

/// OpenAI's limit on the `content` of one thinking or commentary append.
pub(super) const APPEND_MAX: u64 = 500;
/// Ends a background note that was cut to fit one append.
const MORE: &str = "(more in the chat)";

/// The end of the longest start of `text` within `limit` tokens: at the last
/// line break that fits, else the last whitespace, else a character
/// boundary. Never 0 for non-empty text, so splitting always moves on.
fn cut_point(text: &str, limit: u64) -> usize {
    if tokens(text) <= limit {
        return text.len();
    }
    let fits = |end: usize| end > 0 && tokens(&text[..end]) <= limit;
    if let Some((end, _)) = text.rmatch_indices('\n').find(|(end, _)| fits(*end)) {
        return end;
    }
    if let Some((end, _)) = text
        .char_indices()
        .rev()
        .find(|(end, c)| c.is_whitespace() && fits(*end))
    {
        return end;
    }
    // The count only grows with the text, so the fitting ends form a prefix.
    let ends: Vec<usize> = text
        .char_indices()
        .map(|(index, _)| index)
        .skip(1)
        .collect();
    let fitting = ends.partition_point(|&end| tokens(&text[..end]) <= limit);
    match fitting {
        0 => text.chars().next().map_or(0, char::len_utf8),
        n => ends[n - 1],
    }
}

/// Splits text for the voice into appends of at most [`APPEND_MAX`] tokens,
/// in order, each cut at a line break when one fits.
pub(super) fn split(text: &str) -> Vec<String> {
    let mut pieces = Vec::new();
    let mut rest = text.trim();
    while !rest.is_empty() {
        let end = cut_point(rest, APPEND_MAX);
        let piece = rest[..end].trim();
        if !piece.is_empty() {
            pieces.push(piece.to_owned());
        }
        rest = rest[end..].trim_start();
    }
    pieces
}

/// A background note within one append: a longer note is cut where
/// [`split`] would cut it and ends with a pointer to the chat.
pub(super) fn fit_note(text: &str) -> String {
    let text = text.trim();
    if tokens(text) <= APPEND_MAX {
        return text.to_owned();
    }
    let room = APPEND_MAX - tokens(&format!("\n{MORE}"));
    let kept = text[..cut_point(text, room)].trim_end();
    format!("{kept}\n{MORE}")
}

/// The two halves a rejected append is sent again as, split at the
/// whitespace nearest the middle (else the middle character boundary).
/// `None` when the text can't be split into two non-empty parts.
pub(super) fn halve(text: &str) -> Option<(String, String)> {
    let middle = text.floor_char_boundary(text.len() / 2);
    let split = text
        .char_indices()
        .filter(|(_, c)| c.is_whitespace())
        .map(|(index, _)| index)
        .min_by_key(|index| index.abs_diff(middle))
        .unwrap_or(middle);
    let (first, second) = (text[..split].trim(), text[split..].trim());
    (!first.is_empty() && !second.is_empty()).then(|| (first.to_owned(), second.to_owned()))
}

/// Text with every run of whitespace made one space, so the same words
/// match whatever line breaks or spacing they were written with.
pub(super) fn normalized(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Drops each stretch of the agent's recent lines that holds a reply the
/// voice already said as hand-off commentary, so a note never repeats it.
/// A stretch starts at a line with a `[N]` or `[N-M]` header; a physical
/// line without one continues the stretch before it. `spoken` holds
/// normalized replies.
pub(super) fn drop_spoken(lines: &str, spoken: &[String]) -> String {
    let mut stretches: Vec<Vec<&str>> = Vec::new();
    for physical in lines.split('\n') {
        match stretches.last_mut() {
            Some(stretch) if !header(physical) => stretch.push(physical),
            _ => stretches.push(vec![physical]),
        }
    }
    stretches
        .into_iter()
        .map(|stretch| stretch.join("\n"))
        .filter(|stretch| {
            let text = normalized(stretch);
            !spoken.iter().any(|reply| text.contains(reply.as_str()))
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn header(line: &str) -> bool {
    line.strip_prefix('[')
        .and_then(|rest| rest.split_once(']'))
        .is_some_and(|(range, _)| {
            !range.is_empty() && range.bytes().all(|b| b.is_ascii_digit() || b == b'-')
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn short_text_is_one_append_and_long_text_splits_at_line_breaks() {
        assert_eq!(split("  Restart the build.  "), ["Restart the build."]);
        assert!(split(" \n ").is_empty());
        let line = "x".repeat(900);
        let text = format!("{line}\n{line}\n{line}");
        let pieces = split(&text);
        // Each line is 300 tokens, so only one fits per append.
        assert_eq!(pieces, [line.clone(), line.clone(), line]);
    }

    #[test]
    fn a_long_line_splits_at_whitespace_then_at_a_character() {
        let words = "word ".repeat(600);
        let pieces = split(&words);
        assert!(pieces.len() > 1);
        assert!(pieces.iter().all(|piece| tokens(piece) <= APPEND_MAX));
        assert!(pieces.iter().all(|piece| piece.ends_with("word")));
        assert_eq!(normalized(&pieces.join(" ")), normalized(&words));

        let unbroken = "語".repeat(400);
        let pieces = split(&unbroken);
        assert_eq!(pieces.len(), 2);
        assert!(pieces.iter().all(|piece| tokens(piece) <= APPEND_MAX));
        assert_eq!(pieces.concat(), unbroken);
    }

    #[test]
    fn a_long_note_is_cut_and_points_to_the_chat() {
        assert_eq!(fit_note("The build passed."), "The build passed.");
        let text = (1..=200)
            .map(|n| format!("[{n}] A: line number {n}"))
            .collect::<Vec<_>>()
            .join("\n");
        let note = fit_note(&text);
        assert!(tokens(&note) <= APPEND_MAX);
        assert!(note.ends_with("\n(more in the chat)"));
        let kept = note.strip_suffix("\n(more in the chat)").unwrap();
        assert!(text.starts_with(kept));
        assert!(text[kept.len()..].starts_with('\n'), "cut inside a line");
    }

    #[test]
    fn halves_split_near_the_middle() {
        assert_eq!(
            halve("one two three four"),
            Some(("one two".into(), "three four".into()))
        );
        assert_eq!(halve("abcd"), Some(("ab".into(), "cd".into())));
        assert_eq!(halve("a"), None);
        assert_eq!(halve(""), None);
    }

    #[test]
    fn stretches_holding_a_spoken_reply_are_dropped() {
        let lines = "[10] U: Restart the build.\n[11-12] A: I restarted\nthe build;   it passed.\n[13] U: Thanks.";
        let spoken = [normalized("I restarted the build; it passed.")];
        assert_eq!(
            drop_spoken(lines, &spoken),
            "[10] U: Restart the build.\n[13] U: Thanks."
        );
        assert_eq!(drop_spoken(lines, &[]), lines);
    }
}
