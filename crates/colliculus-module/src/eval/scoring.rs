use std::collections::BTreeMap;

/// Match score.py's ASCII-only normalization, including its four digit expansions.
pub(super) fn norm(text: &str) -> String {
    let clean: String = text
        .to_lowercase()
        .chars()
        .map(|ch| {
            if ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == ' ' {
                ch
            } else {
                ' '
            }
        })
        .collect();
    clean
        .split_whitespace()
        .map(|word| match word {
            "1" => "one",
            "4" => "four",
            "28" => "twenty eight",
            "20" => "twenty",
            _ => word,
        })
        .collect::<Vec<_>>()
        .join(" ")
}

pub(super) fn wer(reference: &str, hypothesis: &str) -> (usize, usize) {
    let reference = norm(reference);
    let hypothesis = norm(hypothesis);
    let r: Vec<_> = reference.split_whitespace().collect();
    let h: Vec<_> = hypothesis.split_whitespace().collect();
    let mut d: Vec<_> = (0..=h.len()).collect();
    for (i, word) in r.iter().enumerate() {
        let mut previous = d[0];
        d[0] = i + 1;
        for (j, hypothesis) in h.iter().enumerate() {
            let current = d[j + 1];
            d[j + 1] = (d[j + 1] + 1)
                .min(d[j] + 1)
                .min(previous + usize::from(word != hypothesis));
            previous = current;
        }
    }
    (d[h.len()], r.len())
}

pub(super) fn phrases(tsv: &str) -> Result<BTreeMap<String, String>, String> {
    let mut lines = tsv.lines();
    if lines.next() != Some("id\ttext") {
        return Err("expected phrases.tsv columns id and text".into());
    }
    let mut phrases = BTreeMap::new();
    for line in lines {
        let (id, text) = line.split_once('\t').ok_or("invalid phrase row")?;
        if id.is_empty()
            || norm(text).is_empty()
            || phrases.insert(id.into(), text.into()).is_some()
        {
            return Err("empty or duplicate reference phrase".into());
        }
    }
    if phrases.is_empty() {
        return Err("empty reference set".into());
    }
    Ok(phrases)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalization_matches_python_ascii_and_digit_rules() {
        assert_eq!(
            norm("AFT's ck-motor: 1, 4, 28, 20; 2! İ K café\nEND"),
            "aft s ck motor one four twenty eight twenty 2 i k caf end"
        );
        assert_eq!(wer("one two three", "one four"), (2, 3));
        assert_eq!(wer("", "extra words"), (2, 0));
        assert_eq!(wer("one two", ""), (2, 2));
    }

    #[test]
    fn reference_results_match_score_py_numbers() {
        let phrases = phrases(include_str!("fixtures/phrases.tsv")).unwrap();
        let mut totals: BTreeMap<(&str, &str), (usize, usize)> = BTreeMap::new();
        for line in include_str!("fixtures/results.tsv").lines().skip(1) {
            let columns: Vec<_> = line.splitn(5, '\t').collect();
            assert_eq!(columns.len(), 5);
            let (errors, words) = wer(&phrases[columns[2]], columns[4]);
            let total = totals.entry((columns[0], columns[1])).or_default();
            total.0 += errors;
            total.1 += words;
        }
        let expected: BTreeMap<_, _> = include_str!("fixtures/score-py-counts.tsv")
            .lines()
            .skip(1)
            .map(|line| {
                let columns: Vec<_> = line.split('\t').collect();
                (
                    (columns[0], columns[1]),
                    (
                        columns[2].parse::<usize>().unwrap(),
                        columns[3].parse::<usize>().unwrap(),
                    ),
                )
            })
            .collect();
        assert!(!expected.is_empty());
        assert_eq!(totals, expected);
    }
}
