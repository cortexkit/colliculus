//! Configuration supplied by the daemon. It stays as it was at the start, except for
//! the settings about transcription on this computer.

use cortexkit_role_media::{
    bias::{MediaPrivacy, Privacy, PrivacyRule},
    describe::Kind,
    errors::{privacy_local_only, Refusal},
};
use serde::{Deserialize, Deserializer};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

mod managed;
mod schema;

pub(crate) use managed::{declaration, refused_by_daemon, review, Applied};

pub(crate) const DEFAULT_CALL_MODEL: &str = GPT_LIVE_CALL_MODEL;
pub(crate) const GEMINI_CALL_MODEL: &str = "google/gemini-live-1";
pub(crate) const GEMINI_DUPLEX_CALL_MODEL: &str = "google/gemini-live-duplex-1";
pub(crate) const GPT_LIVE_CALL_MODEL: &str = "openai/gpt-live-1.2";

/// Where a voice message is transcribed first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VoiceMessageOrder {
    LocalFirst,
    OnlineFirst,
}

/// The speech models of the Local AI Engine that this module can use.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
pub enum LocalSpeechModel {
    #[serde(rename = "qwen3-asr-1.7b")]
    Qwen3Asr,
    #[serde(rename = "parakeet-tdt-0.6b-v3")]
    Parakeet,
}

impl LocalSpeechModel {
    pub const ALL: [Self; 2] = [Self::Qwen3Asr, Self::Parakeet];

    /// The id in the Local AI Engine's catalog.
    pub fn id(self) -> &'static str {
        match self {
            Self::Qwen3Asr => "qwen3-asr-1.7b",
            Self::Parakeet => "parakeet-tdt-0.6b-v3",
        }
    }
}

/// The settings about transcription on this computer. They are the only ones that
/// count without a restart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocalSpeechSettings {
    pub order: VoiceMessageOrder,
    pub model: LocalSpeechModel,
}

fn user_file(config_home: &Path) -> PathBuf {
    config_home.join("cortexkit").join("colliculus.jsonc")
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    #[serde(deserialize_with = "read_privacy")]
    pub privacy: Privacy,
    pub transcribe_concurrency: usize,
    pub realtime_concurrency: usize,
    pub call_model: String,
    pub call_voice_gemini: String,
    pub call_voice_gemini_duplex: String,
    pub call_voice_gpt_live: String,
    pub voice_message_order: VoiceMessageOrder,
    pub local_speech_model: LocalSpeechModel,
    pub queue_depth: usize,
    pub queue_full_retry_ms: u64,
    pub provider_rate_per_min: BTreeMap<String, u64>,
    pub interactive_max_s: u64,
    pub pack_max_bytes: usize,
    pub vendor_timeout_s: u64,
    #[serde(deserialize_with = "read_renewal_retry_ms")]
    pub renewal_retry_ms: u64,
}

/// Settings saved with a shorter wait, 0 included, stay valid, but a refused
/// renewal isn't sent again at once: that would only flood routing.
const RENEWAL_RETRY_MIN_MS: u64 = 250;

fn read_renewal_retry_ms<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
    u64::deserialize(deserializer).map(|ms| ms.max(RENEWAL_RETRY_MIN_MS))
}

fn carries_name_list(kind: &Kind) -> bool {
    matches!(kind, Kind::Transcribe | Kind::StreamTranscribe)
}

fn default_privacy() -> Privacy {
    BTreeMap::from([
        (
            Kind::Transcribe,
            PrivacyRule::new(MediaPrivacy::RemoteAllowed, true),
        ),
        (
            Kind::StreamTranscribe,
            PrivacyRule::new(MediaPrivacy::RemoteAllowed, true),
        ),
    ])
}

fn read_privacy<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Privacy, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged, deny_unknown_fields)]
    enum Rule {
        WithNames {
            media: MediaPrivacy,
            bias_remote: bool,
        },
        MediaOnly {
            media: MediaPrivacy,
        },
    }
    let rules = BTreeMap::<Kind, Rule>::deserialize(deserializer)?;
    let mut privacy = default_privacy();
    for (kind, rule) in rules {
        if kind.group().is_none() {
            return Err(serde::de::Error::custom(format!(
                "privacy.{}: unknown kind",
                kind.as_str()
            )));
        }
        let rule = match (carries_name_list(&kind), rule) {
            (true, Rule::WithNames { media, bias_remote }) => PrivacyRule::new(media, bias_remote),
            // The context wire contract still carries the flag for every media kind.
            (false, Rule::MediaOnly { media }) => PrivacyRule::new(media, false),
            _ => return Err(serde::de::Error::custom("invalid privacy rule fields")),
        };
        privacy.insert(kind, rule);
    }
    Ok(privacy)
}

impl Default for Config {
    fn default() -> Self {
        Self {
            privacy: default_privacy(),
            transcribe_concurrency: 2,
            realtime_concurrency: 4,
            call_model: DEFAULT_CALL_MODEL.into(),
            call_voice_gemini: colliculus_engines::gemini_live::DEFAULT_VOICE.into(),
            call_voice_gemini_duplex: colliculus_engines::gemini_live::DEFAULT_VOICE.into(),
            call_voice_gpt_live: colliculus_engines::openai_live::DEFAULT_VOICE.into(),
            voice_message_order: VoiceMessageOrder::LocalFirst,
            local_speech_model: LocalSpeechModel::Qwen3Asr,
            queue_depth: 32,
            queue_full_retry_ms: 5000,
            provider_rate_per_min: BTreeMap::new(),
            interactive_max_s: 120,
            pack_max_bytes: 65536,
            vendor_timeout_s: 300,
            renewal_retry_ms: 5000,
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct ConfigError(String);

impl Config {
    pub(crate) fn local_speech(&self) -> LocalSpeechSettings {
        LocalSpeechSettings {
            order: self.voice_message_order,
            model: self.local_speech_model,
        }
    }

    /// Whether this module can go on with `next` without a restart.
    fn changes_only_live_settings(&self, next: &Self) -> bool {
        let mut same = self.clone();
        same.voice_message_order = next.voice_message_order;
        same.local_speech_model = next.local_speech_model;
        same == *next
    }

    /// Resolve image tool privacy before opening any peer routes.
    /// An unset image rule is independent of the settings for voice messages.
    pub fn image_tool_privacy(&self, has_local_image_engine: bool) -> Result<PrivacyRule, Refusal> {
        let rule = colliculus_core::privacy::rule_for(&self.privacy, &Kind::Image);
        if rule.media == MediaPrivacy::LocalOnly && !has_local_image_engine {
            return Err(privacy_local_only());
        }
        Ok(rule)
    }

    pub(crate) fn from_document(value: &serde_json::Value) -> Result<Self, ConfigError> {
        let config: Self = serde_path_to_error::deserialize(value).map_err(|error| {
            // Decoder messages can contain submitted values. Only report the field path.
            ConfigError(format!("{}: invalid settings value", error.path()))
        })?;
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> Result<(), ConfigError> {
        for (key, value) in [
            ("transcribe_concurrency", self.transcribe_concurrency),
            ("realtime_concurrency", self.realtime_concurrency),
            ("queue_depth", self.queue_depth),
        ] {
            if value == 0 {
                return Err(ConfigError(format!("{key}: must be at least 1")));
            }
        }
        fn identifier(key: &str, value: &str) -> Result<(), ConfigError> {
            if value.is_empty()
                || value.chars().count() > 256
                || value.chars().any(|c| c.is_control() || c.is_whitespace())
            {
                return Err(ConfigError(format!("{key}: expected a nonempty identifier of at most 256 characters without whitespace")));
            }
            Ok(())
        }
        for (provider, cap) in &self.provider_rate_per_min {
            identifier("provider_rate_per_min", provider)?;
            // A cap of zero would hold every request to the provider in the
            // queue forever, with no window ever opening to release it.
            if *cap == 0 {
                return Err(ConfigError(
                    "provider_rate_per_min: must be at least 1".into(),
                ));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
