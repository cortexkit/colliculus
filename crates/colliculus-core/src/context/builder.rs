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
use std::{collections::BTreeMap, ops::Range};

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

        // Names that differ only in case make one term. A local name's spelling
        // wins, then the spelling that sorts first.
        let mut spellings = BTreeMap::<String, (bool, String)>::new();
        let mut add = |text: &str, local: bool| {
            if text.is_empty() || text.chars().count() > 256 {
                return;
            }
            let spelling = (!local, text.to_owned());
            let kept = spellings
                .entry(text.to_lowercase())
                .or_insert_with(|| spelling.clone());
            if spelling < *kept {
                *kept = spelling;
            }
        };
        for other in &names.agents {
            add(&other.display_name, other.agent_id == agent_id);
        }
        for project in &names.projects {
            let local = agent.workspace_id.is_some() && project.workspace_id == agent.workspace_id;
            add(&project.name, local);
            for repository in &project.owned_repositories {
                add(&format!("{}/{}", repository.owner, repository.repo), local);
                add(&repository.repo, local);
            }
        }
        for module in &names.module_ids {
            add(module, false);
        }

        let appearances = first_appearances(spellings.keys(), &texts)?;
        let mut ranked: Vec<_> = spellings
            .into_values()
            .zip(appearances)
            .map(|((foreign, text), appearance)| {
                let tier = match appearance {
                    _ if !foreign => 1,
                    Some((index, _)) if index < memories_from => 2,
                    Some(_) => 3,
                    None => 4,
                };
                (tier, appearance.unwrap_or((usize::MAX, usize::MAX)), text)
            })
            .collect();
        // The sort is stable, so names that rank the same stay in the
        // lowercase order they came in.
        ranked.sort_by_key(|(tier, appearance, _)| (*tier, *appearance));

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
        for (tier, _, text) in ranked {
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

/// For each name, the first text that has it as a whole word and the place in it.
fn first_appearances<'a>(
    names: impl Iterator<Item = &'a String>,
    texts: &[String],
) -> Result<Vec<Option<(usize, usize)>>, Refusal> {
    let finder = AhoCorasick::new(names).map_err(|_| internal_error())?;
    let mut appearances = vec![None; finder.patterns_len()];
    for (index, text) in texts.iter().enumerate() {
        // Overlapping matches are needed: names contain each other, and a match
        // inside a longer word must not hide a whole word that begins in it.
        for found in finder.find_overlapping_iter(text) {
            let appearance = &mut appearances[found.pattern().as_usize()];
            if appearance.is_none() && is_whole_word(text, found.range()) {
                *appearance = Some((index, found.start()));
            }
        }
    }
    Ok(appearances)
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
