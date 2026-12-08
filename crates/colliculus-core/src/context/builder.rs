use super::{version, FrontParts, MagicContext, RegisteredNames};
use cortexkit_role_media::{
    bias::{BiasPack, BiasTerm, ContextAnswer, FrontPack, MediaPrivacy, Privacy, PrivacyRule},
    describe::Kind,
    errors::{Refusal, RefusalClass, RefusalDetail},
    MESSAGE_MAX,
};
use std::collections::BTreeMap;

/// The voice front pack's own byte cap. `pack_max_bytes` sizes speech-bias
/// packs; a front pack is sized by its token budgets instead (summaries, chunk
/// lines and board), and at full size it can pass that cap. The contract's
/// message limit is the only bound it must respect.
pub const FRONT_PACK_MAX_BYTES: usize = MESSAGE_MAX;

#[derive(Debug, Clone)]
pub struct ContextConfig {
    pub context_readers: Vec<String>,
    pub privacy: Privacy,
    pub pack_max_bytes: usize,
}

impl Default for ContextConfig {
    fn default() -> Self {
        Self {
            context_readers: vec![
                "reserved:callosum".into(),
                "operator_app:alfonso-desktop".into(),
            ],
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
        }
    }
}

pub struct ContextBuilder {
    pub(super) config: ContextConfig,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Rank {
    tier: u8,
    appearance: (usize, usize),
    folded: String,
    text: String,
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
        let summaries: Vec<_> = magic
            .summaries
            .iter()
            .flat_map(|summary| [&summary.title, &summary.text])
            .map(|text| text.to_lowercase())
            .collect();
        let texts: Vec<_> = summaries
            .iter()
            .cloned()
            .chain(magic.memories.iter().map(|text| text.to_lowercase()))
            .collect();
        let mut ranked = BTreeMap::<String, Rank>::new();
        let mut add = |text: &str, local: bool| {
            if text.is_empty() || text.chars().count() > 256 {
                return;
            }
            let folded = text.to_lowercase();
            let appearance = texts.iter().enumerate().find_map(|(index, text)| {
                first_appearance(text, &folded).map(|offset| (index, offset))
            });
            let tier = if local {
                1
            } else {
                match appearance {
                    Some((index, _)) if index < summaries.len() => 2,
                    Some(_) => 3,
                    None => 4,
                }
            };
            let rank = Rank {
                tier,
                appearance: appearance.unwrap_or((usize::MAX, usize::MAX)),
                folded: folded.clone(),
                text: text.into(),
            };
            ranked
                .entry(folded)
                .and_modify(|kept| {
                    if rank < *kept {
                        *kept = rank.clone();
                    }
                })
                .or_insert(rank);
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
        let mut ranked: Vec<_> = ranked.into_values().collect();
        ranked.sort();
        let terms = ranked
            .into_iter()
            .map(|rank| BiasTerm::new(rank.text, tier_weight(rank.tier)))
            .collect();
        let mut pack = BiasPack::new(
            String::new(),
            terms,
            built_at_ms,
            self.config.privacy.clone(),
        );
        loop {
            pack.version = version::bias(&pack);
            let answer = ContextAnswer::Bias(pack.clone());
            if self.fits(&answer)? {
                return Ok(answer);
            }
            if pack.terms.pop().is_none() {
                return Err(pack_too_large());
            }
        }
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
                self.config.privacy.clone(),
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
        let bytes = serde_json::to_vec(answer).map_err(|_| internal_error())?;
        let limit = match answer {
            ContextAnswer::Front(_) => FRONT_PACK_MAX_BYTES,
            _ => self.config.pack_max_bytes.min(MESSAGE_MAX),
        };
        Ok(bytes.len() <= limit)
    }
}

fn first_appearance(text: &str, name: &str) -> Option<usize> {
    // Check every character boundary so overlapping, punctuation-bearing names
    // cannot hide a later whole-word match behind an earlier partial match.
    text.char_indices()
        .enumerate()
        .find_map(|(offset, (start, _))| {
            let tail = &text[start..];
            (tail.starts_with(name)
                && !text[..start]
                    .chars()
                    .next_back()
                    .is_some_and(char::is_alphanumeric)
                && !tail[name.len()..]
                    .chars()
                    .next()
                    .is_some_and(char::is_alphanumeric))
            .then_some(offset)
        })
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
