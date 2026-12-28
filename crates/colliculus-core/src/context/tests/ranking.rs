//! The served list must equal, byte for byte, what this plain reading of the
//! rules gives: look for every name on its own in every text, then take terms
//! off the end until the answer fits.

use super::*;
use crate::{context::version, privacy::served_rules};
use cortexkit_role_media::bias::BiasTerm;
use std::collections::BTreeMap;

/// Every place of a whole word, trying every character of the text.
fn places(text: &str, name: &str) -> Vec<usize> {
    let word = |c: Option<char>| c.is_some_and(char::is_alphanumeric);
    text.char_indices()
        .map(|(start, _)| start)
        .filter(|&start| {
            text[start..]
                .strip_prefix(name)
                .is_some_and(|rest| !word(rest.chars().next()))
                && !word(text[..start].chars().next_back())
        })
        .collect()
}

fn plain_answer(config: &ContextConfig, names: &RegisteredNames, magic: &MagicContext) -> Outcome {
    let home = &names.agents[0].workspace_id;
    // Lower numbers are preferred: 0 to 4 are the product words, 5 is the Fonso itself.
    let mut offered: Vec<(String, usize)> = PRODUCT_WORDS
        .iter()
        .enumerate()
        .map(|(index, word)| (word.to_string(), index))
        .collect();
    for agent in &names.agents {
        let origin = if agent.agent_id == "agent" { 5 } else { 7 };
        offered.push((agent.display_name.clone(), origin));
    }
    for project in &names.projects {
        let local = home.is_some() && project.workspace_id == *home;
        let origin = if local { 6 } else { 7 };
        offered.push((project.name.clone(), origin));
        for OwnedRepository { repo, .. } in &project.owned_repositories {
            offered.push((repo.clone(), origin));
        }
    }
    offered.extend(names.module_ids.iter().map(|module| (module.clone(), 7)));

    let mut texts = Vec::new();
    for summary in &magic.summaries {
        texts.push((2, summary.title.to_lowercase()));
        texts.push((2, summary.text.to_lowercase()));
    }
    texts.extend(magic.memories.iter().map(|text| (3, text.to_lowercase())));

    let mut kept = BTreeMap::new();
    for (name, origin) in offered {
        if !(1..=256).contains(&name.chars().count()) {
            continue;
        }
        let spelling = (origin, name.clone());
        let best = kept
            .entry(name.to_lowercase())
            .or_insert_with(|| spelling.clone());
        if spelling < *best {
            *best = spelling;
        }
    }
    let mut ranks = Vec::new();
    for (folded, (origin, name)) in kept {
        let found: Vec<_> = texts
            .iter()
            .enumerate()
            .flat_map(|(index, (tier, text))| {
                places(text, &folded)
                    .into_iter()
                    .map(move |place| (*tier, index, place))
            })
            .collect();
        let (tier, often, first) = match found.first() {
            _ if origin <= 5 => (1, 0, (usize::MAX, usize::MAX)),
            Some(&(tier, index, place)) => {
                let often = found.iter().filter(|found| found.0 == tier).count();
                (tier, often, (index, place))
            }
            None => (4, 0, (usize::MAX, usize::MAX)),
        };
        ranks.push((tier, std::cmp::Reverse(often), first, origin, folded, name));
    }
    ranks.sort();
    let terms = ranks
        .into_iter()
        .map(|(tier, .., name)| BiasTerm::new(name, [1.0, 0.8, 0.6, 0.4][tier - 1]))
        .collect();

    let mut pack = BiasPack::new(String::new(), terms, 100, served_rules(&config.privacy));
    loop {
        pack.version = version::bias(&pack);
        let bytes = serde_json::to_vec(&ContextAnswer::Bias(pack.clone())).unwrap();
        if bytes.len() <= config.pack_max_bytes {
            return Ok(String::from_utf8(bytes).unwrap());
        }
        if pack.terms.pop().is_none() {
            return Err("pack_too_large".into());
        }
    }
}

type Outcome = Result<String, String>;

fn served_answer(config: &ContextConfig, names: &RegisteredNames, magic: &MagicContext) -> Outcome {
    ContextBuilder::new(config.clone())
        .build_bias("agent", names, magic, 100)
        .map(|answer| serde_json::to_string(&answer).unwrap())
        .map_err(|refusal| refusal.code)
}

/// A fixed sequence of numbers, so that a failure can be repeated.
struct Dice(u64);

impl Dice {
    fn roll(&mut self, sides: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % sides as u64) as usize
    }

    /// Few and awkward pieces: names repeat, contain each other, differ only in
    /// case, change length in lowercase, need escapes and touch word limits.
    fn text(&mut self, most: usize) -> String {
        const PIECES: &[&str] = &[
            "a", "A", "b", "B", "ab", "-", "/", " ", " ", "_", "2", "ß", "é", "É", "İ", "Σ", "東",
            "京", "\"", "\n", "\\", "😀",
        ];
        let length = self.roll(most + 1);
        (0..length)
            .map(|_| PIECES[self.roll(PIECES.len())])
            .collect()
    }

    fn name(&mut self) -> String {
        match self.roll(40) {
            0 => "a".repeat(256),
            1 => "a".repeat(257),
            _ => self.text(3),
        }
    }

    fn workspace(&mut self) -> Option<String> {
        match self.roll(3) {
            0 => None,
            1 => Some("home".into()),
            _ => Some("away".into()),
        }
    }

    fn names(&mut self) -> RegisteredNames {
        let mut agents = vec![RegisteredAgent {
            agent_id: "agent".into(),
            display_name: self.name(),
            workspace_id: self.workspace(),
        }];
        for index in 0..self.roll(3) {
            agents.push(RegisteredAgent {
                agent_id: format!("other-{index}"),
                display_name: self.name(),
                workspace_id: self.workspace(),
            });
        }
        let mut projects = Vec::new();
        for _ in 0..self.roll(4) {
            let mut owned_repositories = Vec::new();
            for _ in 0..self.roll(3) {
                owned_repositories.push(OwnedRepository {
                    owner: self.name(),
                    repo: self.name(),
                });
            }
            projects.push(RegisteredProject {
                name: self.name(),
                workspace_id: self.workspace(),
                owned_repositories,
            });
        }
        let modules = self.roll(12);
        RegisteredNames {
            agents,
            projects,
            module_ids: (0..modules).map(|_| self.name()).collect(),
        }
    }

    fn magic(&mut self) -> MagicContext {
        let summaries = self.roll(3);
        let memories = self.roll(3);
        MagicContext {
            summaries: (0..summaries)
                .map(|_| Summary {
                    title: self.text(8),
                    text: self.text(40),
                })
                .collect(),
            memories: (0..memories).map(|_| self.text(40)).collect(),
        }
    }
}

#[test]
fn generated_names_and_texts_give_the_same_bytes_as_looking_for_each_name_alone() {
    let mut dice = Dice(0x5eed_1e55_0ddb_a115);
    let (mut refused, mut trimmed, mut whole) = (0, 0, 0);
    let mut weights = std::collections::BTreeSet::new();
    for case in 0..2_000 {
        let names = dice.names();
        let magic = dice.magic();
        let mut config = ContextConfig::default();
        let full = plain_answer(&config, &names, &magic);
        let served = served_answer(&config, &names, &magic);
        assert_eq!(served, full, "case {case}: {names:?} {magic:?}");
        let full = full.unwrap();
        let pack: BiasPack = serde_json::from_str(&full).unwrap();
        weights.extend(pack.terms.iter().map(|term| term.weight.to_string()));

        // Sometimes the limit is just enough, otherwise terms may not fit.
        let short = match dice.roll(4) {
            0 => 0,
            _ => dice.roll(full.len().min(400)),
        };
        config.pack_max_bytes = full.len() - short;
        let expected = plain_answer(&config, &names, &magic);
        match &expected {
            Err(_) => refused += 1,
            Ok(answer) if *answer == full => whole += 1,
            Ok(_) => trimmed += 1,
        }
        let limit = config.pack_max_bytes;
        let served = served_answer(&config, &names, &magic);
        assert_eq!(
            served, expected,
            "case {case}, {limit} bytes: {names:?} {magic:?}"
        );
    }
    // Every kind of outcome came up often enough to be compared.
    assert!(
        refused > 20 && trimmed > 200 && whole > 200,
        "{refused} refused, {trimmed} trimmed, {whole} whole"
    );
    assert_eq!(
        weights.into_iter().collect::<Vec<_>>(),
        ["0.4", "0.6", "0.8", "1"]
    );
}
