use super::{version, FrontParts, MagicContext, RegisteredNames, FRONT_SUMMARY_TOKENS};
use crate::privacy::served_rules;
use aho_corasick::AhoCorasick;
use cortexkit_role_media::{
    bias::{BiasPack, BiasTerm, ContextAnswer, FrontPack, MediaPrivacy, Privacy, PrivacyRule},
    describe::Kind,
    errors::{Refusal, RefusalClass, RefusalDetail},
    MESSAGE_MAX,
};
use serde::Serialize;
use std::{cmp::Reverse, collections::BTreeMap, ops::Range};

/// Words that anybody who uses CortexKit says and that no directory lists. No speech model
/// knows the first four, and "Claude" sounds like "cloud". Some engines take only a few
/// dozen words, so these come first.
const PRODUCT_WORDS: [&str; 5] = ["Fonso", "Fonsos", "Alfonso", "CortexKit", "Claude"];

/// The voice front pack's own byte cap. `pack_max_bytes` sizes speech-bias
/// packs; a front pack is sized by its token budgets instead (summaries, chunk
/// lines and board), and at full size it can pass that cap. The contract's
/// message limit is the only bound it must respect.
pub const FRONT_PACK_MAX_BYTES: usize = MESSAGE_MAX;

#[derive(Debug, Clone)]
pub struct ContextConfig {
    pub privacy: Privacy,
    pub pack_max_bytes: usize,
    /// How many tokens of summaries a call may start with.
    pub front_summary_tokens: u64,
}

impl Default for ContextConfig {
    fn default() -> Self {
        Self {
            privacy: BTreeMap::from([
                (
                    Kind::Transcribe,
                    PrivacyRule::new(MediaPrivacy::RemoteAllowed, true),
                ),
                (
                    Kind::StreamTranscribe,
                    PrivacyRule::new(MediaPrivacy::RemoteAllowed, true),
                ),
            ]),
            pack_max_bytes: 65536,
            front_summary_tokens: FRONT_SUMMARY_TOKENS,
        }
    }
}

pub struct ContextBuilder {
    pub(super) config: ContextConfig,
}

impl ContextBuilder {
    pub fn new(config: ContextConfig) -> Self {
        Self { config }
    }

    pub fn build_bias(
        &self,
        agent_id: &str,
        names: &RegisteredNames,
        magic: &MagicContext,
        built_at_ms: u64,
    ) -> Result<ContextAnswer, Refusal> {
        let agent = names
            .agents
            .iter()
            .find(|agent| agent.agent_id == agent_id)
            .ok_or_else(unknown_agent)?;
        let summaries = magic
            .summaries
            .iter()
            .flat_map(|summary| [&summary.title, &summary.text]);
        let texts: Vec<_> = summaries
            .chain(&magic.memories)
            .map(|text| text.to_lowercase())
            .collect();
        let memories_from = magic.summaries.len() * 2;

        // Names that differ only in case make one term. A product word's spelling wins,
        // then a local name's, then the spelling that sorts first.
        let mut spellings = BTreeMap::<String, (Origin, String)>::new();
        let mut add = |text: &str, origin: Origin| {
            if text.is_empty() || text.chars().count() > 256 {
                return;
            }
            let spelling = (origin, text.to_owned());
            let kept = spellings
                .entry(text.to_lowercase())
                .or_insert_with(|| spelling.clone());
            if spelling < *kept {
                *kept = spelling;
            }
        };
        for (index, word) in PRODUCT_WORDS.into_iter().enumerate() {
            add(word, Origin::Product(index));
        }
        for other in &names.agents {
            let own = other.agent_id == agent_id;
            add(
                &other.display_name,
                if own { Origin::Own } else { Origin::Elsewhere },
            );
        }
        for project in &names.projects {
            let local = agent.workspace_id.is_some() && project.workspace_id == agent.workspace_id;
            let origin = if local {
                Origin::Workspace
            } else {
                Origin::Elsewhere
            };
            add(&project.name, origin);
            // Nobody says a repository's owner with its name, so `owner/repo` would only
            // take the place of another word.
            for repository in &project.owned_repositories {
                add(&repository.repo, origin);
            }
        }
        for module in &names.module_ids {
            // A module of another computer has that computer's key in its id.
            if !module.contains(':') {
                add(module, Origin::Elsewhere);
            }
        }

        // An engine may take fewer words than there are names, so the names that come up
        // most in the Fonso's recent work go before those that nobody mentioned.
        let mentions = mentions(spellings.keys(), &texts, memories_from)?;
        let mut ranked: Vec<_> = spellings
            .into_values()
            .zip(mentions)
            .map(|((origin, text), mentions)| {
                let tier = match (origin, &mentions) {
                    (Origin::Product(_) | Origin::Own, _) => 1,
                    (
                        _,
                        Mentions {
                            in_summaries: 1.., ..
                        },
                    ) => 2,
                    (
                        _,
                        Mentions {
                            in_memories: 1.., ..
                        },
                    ) => 3,
                    _ => 4,
                };
                let often = match tier {
                    2 => mentions.in_summaries,
                    3 => mentions.in_memories,
                    _ => 0,
                };
                let first = if often > 0 {
                    mentions.first
                } else {
                    (usize::MAX, usize::MAX)
                };
                ((tier, Reverse(often), first, origin), text)
            })
            .collect();
        // The sort is stable, so names that rank the same stay in the
        // lowercase order they came in.
        ranked.sort_by_key(|(rank, _)| *rank);

        // Versions all have the same length, so the size of the answer is known
        // before its version is.
        let mut pack = BiasPack::new(
            "0".repeat(version::LEN),
            vec![],
            built_at_ms,
            served_rules(&self.config.privacy),
        );
        let limit = self.config.pack_max_bytes.min(MESSAGE_MAX);
        let mut bytes = encoded_len(&pack)?;
        if bytes > limit {
            return Err(pack_too_large());
        }
        for ((tier, ..), text) in ranked {
            let term = BiasTerm::new(text, tier_weight(tier));
            let comma = usize::from(!pack.terms.is_empty());
            bytes += comma + encoded_len(&term)?;
            if bytes > limit {
                break;
            }
            pack.terms.push(term);
        }
        pack.version = version::bias(&pack);
        Ok(ContextAnswer::Bias(pack))
    }

    /// The voice front's pack. Each part already missing from `parts` stays out;
    /// a pack that is still too large sheds the board, then the chunk lines,
    /// then the summaries, so the call always starts with what fits.
    pub fn build_front(
        &self,
        persona: &str,
        parts: &FrontParts,
        built_at_ms: u64,
    ) -> Result<ContextAnswer, Refusal> {
        let mut parts = parts.clone();
        loop {
            let recent = parts.recent();
            let mut pack = FrontPack::new(
                String::new(),
                persona.into(),
                vec![],
                parts
                    .board
                    .as_ref()
                    .map(|board| serde_json::to_value(board).map_err(|_| internal_error()))
                    .transpose()?
                    .unwrap_or_else(|| serde_json::json!({})),
                serde_json::to_value(&recent).map_err(|_| internal_error())?,
                built_at_ms,
                served_rules(&self.config.privacy),
            );
            pack.version = version::front(&pack);
            let answer = ContextAnswer::Front(pack);
            if self.fits(&answer)? {
                return Ok(answer);
            }
            if parts.board.take().is_none()
                && parts.recent.take().is_none()
                && parts.summaries.take().is_none()
            {
                return Err(pack_too_large());
            }
        }
    }

    pub(super) fn fits(&self, answer: &ContextAnswer) -> Result<bool, Refusal> {
        let limit = match answer {
            ContextAnswer::Front(_) => FRONT_PACK_MAX_BYTES,
            _ => self.config.pack_max_bytes.min(MESSAGE_MAX),
        };
        Ok(encoded_len(answer)? <= limit)
    }
}

fn encoded_len(value: &impl Serialize) -> Result<usize, Refusal> {
    serde_json::to_vec(value)
        .map(|bytes| bytes.len())
        .map_err(|_| internal_error())
}

/// Where a name comes from. The order is that of preference, for a name's spelling and
/// for its place among names that are mentioned equally.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Origin {
    /// With its place in [`PRODUCT_WORDS`].
    Product(usize),
    /// The Fonso that is spoken to.
    Own,
    /// A project or repository of its workspace.
    Workspace,
    Elsewhere,
}

#[derive(Clone)]
struct Mentions {
    in_summaries: usize,
    in_memories: usize,
    /// The first text that has the name and the place in it.
    first: (usize, usize),
}

/// How often each name is in the texts as a whole word. The texts from `memories_from` on
/// are memories, those before it are summaries.
fn mentions<'a>(
    names: impl Iterator<Item = &'a String>,
    texts: &[String],
    memories_from: usize,
) -> Result<Vec<Mentions>, Refusal> {
    let finder = AhoCorasick::new(names).map_err(|_| internal_error())?;
    let none = Mentions {
        in_summaries: 0,
        in_memories: 0,
        first: (usize::MAX, usize::MAX),
    };
    let mut mentions = vec![none; finder.patterns_len()];
    for (index, text) in texts.iter().enumerate() {
        // Overlapping matches are needed: names contain each other, and a match
        // inside a longer word must not hide a whole word that begins in it.
        for found in finder.find_overlapping_iter(text) {
            if !is_whole_word(text, found.range()) {
                continue;
            }
            let name = &mut mentions[found.pattern().as_usize()];
            if index < memories_from {
                name.in_summaries += 1;
            } else {
                name.in_memories += 1;
            }
            name.first = name.first.min((index, found.start()));
        }
    }
    Ok(mentions)
}

fn is_whole_word(text: &str, found: Range<usize>) -> bool {
    let before = text[..found.start].chars().next_back();
    let after = text[found.end..].chars().next();
    ![before, after]
        .into_iter()
        .flatten()
        .any(char::is_alphanumeric)
}

fn tier_weight(tier: u8) -> f64 {
    match tier {
        1 => 1.0,
        2 => 0.8,
        3 => 0.6,
        _ => 0.4,
    }
}

pub(super) fn unknown_agent() -> Refusal {
    Refusal::new(
        "unknown_agent".into(),
        "agent is unknown or not readable by this principal".into(),
        RefusalDetail::new(RefusalClass::Permanent),
    )
}

pub(super) fn pack_too_large() -> Refusal {
    Refusal::new(
        "pack_too_large".into(),
        "context answer cannot fit the configured byte limit".into(),
        RefusalDetail::new(RefusalClass::Permanent),
    )
}

pub(super) fn internal_error() -> Refusal {
    Refusal::new(
        "internal_error".into(),
        "context answer encoding failed".into(),
        RefusalDetail::new(RefusalClass::Permanent),
    )
}
