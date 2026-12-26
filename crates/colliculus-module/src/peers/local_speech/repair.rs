//! Spelling repair for a local recognizer that cannot take names at decode time.

use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    ops::Range,
};

const MAX_NAMES: usize = 200;
// A contractual name is at most 256 characters. Bound the raw text inspected
// for each window as well, even if a transcript contains unusual spacing.
const MAX_WINDOW_BYTES: usize = 1024;
const MAX_PAIRS: usize = 50_000;
const MAX_CELLS: usize = 4_000_000;

#[derive(Clone, Copy)]
struct Word {
    start: usize,
    end: usize,
    sentence_start: bool,
    joined: bool,
    marked: bool,
}

fn words(text: &str) -> Vec<Word> {
    let mut spans = Vec::new();
    let mut chars = text.char_indices().peekable();
    let mut previous = 0;
    while let Some((start, first)) = chars.next() {
        if !first.is_alphanumeric() {
            continue;
        }
        while chars
            .next_if(|&(_, c)| c.is_alphanumeric() || matches!(c, '\'' | '’') || hyphen(c))
            .is_some()
        {}
        let raw_end = chars.peek().map_or(text.len(), |&(i, _)| i);
        let token = text[start..raw_end].trim_end_matches(|c| matches!(c, '\'' | '’') || hyphen(c));
        let end = start + token.len();
        let gap = &text[previous..start];
        spans.push(Word {
            start,
            end,
            sentence_start: spans.is_empty() || gap.trim_end().ends_with(['.', '!', '?', ':']),
            joined: !spans.is_empty() && gap.chars().all(char::is_whitespace),
            marked: possessive(token)
                .0
                .chars()
                .any(|c| c.is_uppercase() || c.is_numeric()),
        });
        previous = end;
    }
    spans
}

fn hyphen(c: char) -> bool {
    matches!(c, '-' | '‐' | '‑')
}

fn pieces(text: &str) -> impl Iterator<Item = &str> {
    text.split(|c: char| c.is_whitespace() || hyphen(c))
        .filter(|s| !s.is_empty())
}

fn spelling(text: &str) -> String {
    pieces(text)
        .map(str::to_lowercase)
        .collect::<Vec<_>>()
        .join(" ")
}

fn possessive(text: &str) -> (&str, &str) {
    for ending in ["'s", "’s", "'S", "’S"] {
        if let Some(base) = text.strip_suffix(ending) {
            return (base, &text[base.len()..]);
        }
    }
    (text, "")
}

fn sound(spelling: &str) -> Vec<char> {
    let mut key: String = spelling.chars().filter(|c| c.is_alphanumeric()).collect();
    for (from, to) in [
        ("ph", "f"),
        ("th", "t"),
        ("ck", "k"),
        ("sch", "s"),
        ("ce", "se"),
        ("ci", "si"),
        ("cy", "si"),
        ("qu", "kv"),
        ("x", "ks"),
        ("c", "k"),
        ("q", "k"),
        ("z", "s"),
        ("w", "v"),
        ("y", "i"),
        ("h", ""),
    ] {
        if key.contains(from) {
            key = key.replace(from, to);
        }
    }
    let mut sound = Vec::new();
    for c in key.chars() {
        if sound.last() != Some(&c) {
            sound.push(c);
        }
    }
    sound
}

fn vowel(c: char) -> bool {
    matches!(c, 'a' | 'e' | 'i' | 'o' | 'u')
}

// Use tenths to compare the cutoff and rank matches without rounding.
fn cost(c: char) -> u32 {
    if vowel(c) {
        5
    } else {
        10
    }
}

fn weight(key: &[char]) -> u32 {
    key.iter().map(|&c| cost(c)).sum()
}

fn substitution(a: char, b: char) -> u32 {
    match (a.min(b), a.max(b)) {
        _ if a == b => 0,
        _ if vowel(a) && vowel(b) => 5,
        ('k', 's')
        | ('b', 'p')
        | ('d', 't')
        | ('g', 'k')
        | ('f', 'v')
        | ('m', 'n')
        | ('g', 's')
        | ('b', 'v') => 6,
        _ => 10,
    }
}

#[derive(Default)]
struct Distance {
    prior: Vec<u32>,
    row: Vec<u32>,
}

impl Distance {
    fn within(&mut self, a: &[char], b: &[char], limit: u32) -> Option<u32> {
        self.prior.clear();
        self.prior.push(0);
        for &c in b {
            self.prior
                .push(self.prior.last().copied().unwrap_or_default() + cost(c));
        }
        self.row.resize(b.len() + 1, 0);
        for &x in a {
            let cx = cost(x);
            self.row[0] = self.prior[0] + cx;
            let mut smallest = self.row[0];
            for (j, &y) in b.iter().enumerate() {
                let val = (self.prior[j] + substitution(x, y))
                    .min(self.prior[j + 1] + cx)
                    .min(self.row[j] + cost(y));
                self.row[j + 1] = val;
                smallest = smallest.min(val);
            }
            if smallest > limit {
                return None;
            }
            std::mem::swap(&mut self.prior, &mut self.row);
        }
        let distance = self.prior[b.len()];
        (distance <= limit).then_some(distance)
    }
}

struct Name<'a> {
    text: &'a str,
    key: Vec<char>,
    weight: u32,
    windows: usize,
    rank: usize,
}

#[derive(Clone, Copy)]
struct Match<'a> {
    name: &'a str,
    distance: u32,
    weight: u32,
    rank: usize,
}

impl Match<'_> {
    fn by_distance(self, other: Self) -> std::cmp::Ordering {
        (self.distance * other.weight).cmp(&(other.distance * self.weight))
    }
}

struct Search {
    distance: Distance,
    pairs: usize,
    cells: usize,
}

impl Search {
    fn nearest<'a>(&mut self, names: &[Name<'a>], key: &[char], words: usize) -> Option<Match<'a>> {
        let current = weight(key);
        let low = names.partition_point(|n| n.weight * 5 < current * 4);
        let mut best: Option<Match<'a>> = None;
        for n in &names[low..] {
            if n.weight * 4 > current * 5 || self.pairs == MAX_PAIRS {
                break;
            }
            if words > n.windows {
                continue;
            }
            let weight = n.weight.max(current);
            let limit = weight / 5;
            // Each insertion or deletion costs at least half a consonant.
            if key.len().abs_diff(n.key.len()) * 5 > limit as usize {
                continue;
            }
            let distance = if key == n.key.as_slice() {
                0
            } else {
                let cells = key.len() * n.key.len();
                if cells > self.cells {
                    continue;
                }
                self.cells -= cells;
                self.pairs += 1;
                let Some(distance) = self.distance.within(key, &n.key, limit) else {
                    continue;
                };
                distance
            };
            let found = Match {
                name: n.text,
                distance,
                weight,
                rank: n.rank,
            };
            if best.is_none_or(|old| {
                found
                    .by_distance(old)
                    .then(found.rank.cmp(&old.rank))
                    .is_lt()
            }) {
                best = Some(found);
            }
        }
        best
    }
}

struct Replacement<'a> {
    words: Range<usize>,
    bytes: Range<usize>,
    suffix: &'a str,
    matched: Match<'a>,
}

pub(super) fn repair<'a>(text: &'a str, names: impl IntoIterator<Item = &'a str>) -> Cow<'a, str> {
    repair_inner(text, names).0
}

fn repair_inner<'a>(
    text: &'a str,
    names: impl IntoIterator<Item = &'a str>,
) -> (Cow<'a, str>, usize) {
    let mut exact = HashSet::new();
    let mut nearest = Vec::new();
    let mut max_windows = 0;
    for (rank, name) in names.into_iter().take(MAX_NAMES).enumerate() {
        let exact_name = spelling(name);
        if exact_name.is_empty() || name.len() > MAX_WINDOW_BYTES {
            continue;
        }
        let windows = pieces(&exact_name).count() + 1;
        max_windows = max_windows.max(windows);
        let key = sound(&exact_name);
        let weight = weight(&key);
        // Even a short name that we would not insert can protect the text.
        exact.insert(exact_name);
        if weight >= 30 {
            nearest.push(Name {
                text: name,
                key,
                weight,
                windows,
                rank,
            });
        }
    }
    if nearest.is_empty() {
        return (Cow::Borrowed(text), 0);
    }
    nearest.sort_unstable_by_key(|n| n.weight);
    let words = words(text);
    let mut used = vec![false; words.len()];
    let mut candidates = Vec::new();
    let mut memo = HashMap::new();
    let mut search = Search {
        distance: Distance::default(),
        pairs: 0,
        cells: MAX_CELLS,
    };
    for (start, first) in words.iter().enumerate() {
        let mut later_marked = false;
        for (offset, last) in words[start..].iter().take(max_windows).enumerate() {
            let len = offset + 1;
            if len > 1 && (!last.joined || last.end - first.start > MAX_WINDOW_BYTES) {
                break;
            }
            let bytes = first.start..last.end;
            if bytes.len() > MAX_WINDOW_BYTES {
                break;
            }
            later_marked |= len > 1 && last.marked;
            let (base, suffix) = possessive(&text[bytes.clone()]);
            let base = spelling(base);
            let span = start..start + len;
            if exact.contains(&base)
                || base
                    .strip_suffix('s')
                    .is_some_and(|stem| exact.contains(stem))
            {
                used[span].fill(true);
                continue;
            }
            // A name starts at a marked word, not at a lowercase lead-in. At a
            // sentence start, ordinary initial capitalization is not enough for a phrase.
            let marked = first.marked && (!first.sentence_start || len == 1 || later_marked);
            if !marked || used[span.clone()].iter().any(|&taken| taken) {
                continue;
            }
            let key = sound(&base);
            let matched = *memo
                .entry((key, len))
                .or_insert_with_key(|(key, len)| search.nearest(&nearest, key, *len));
            if let Some(matched) = matched {
                candidates.push(Replacement {
                    words: span,
                    bytes,
                    suffix,
                    matched,
                });
            }
        }
    }
    candidates.sort_unstable_by(|a, b| {
        a.matched
            .by_distance(b.matched)
            .then_with(|| b.words.len().cmp(&a.words.len()))
            .then_with(|| a.matched.rank.cmp(&b.matched.rank))
            .then_with(|| a.words.start.cmp(&b.words.start))
    });
    candidates.retain(|candidate| {
        let span = &mut used[candidate.words.clone()];
        if span.iter().any(|&taken| taken) {
            return false;
        }
        span.fill(true);
        true
    });
    if candidates.is_empty() {
        return (Cow::Borrowed(text), search.pairs);
    }
    candidates.sort_unstable_by_key(|candidate| candidate.bytes.start);
    let mut repaired = String::with_capacity(text.len());
    let mut end = 0;
    for candidate in candidates {
        repaired.push_str(&text[end..candidate.bytes.start]);
        repaired.push_str(candidate.matched.name);
        repaired.push_str(candidate.suffix);
        end = candidate.bytes.end;
    }
    repaired.push_str(&text[end..]);
    (Cow::Owned(repaired), search.pairs)
}

#[cfg(test)]
mod tests;
