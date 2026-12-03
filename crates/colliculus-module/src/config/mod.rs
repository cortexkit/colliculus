//! Immutable startup configuration supplied by the daemon.

use cortexkit_role_media::{
    bias::{MediaPrivacy, Privacy, PrivacyRule},
    describe::Kind,
};
use serde::{Deserialize, Deserializer};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
};

mod managed;
mod migration;
mod schema;

pub(crate) use managed::{declaration, review, Applied};
pub(crate) use migration::migrate_legacy_settings;

fn user_file(config_home: &Path) -> PathBuf {
    config_home.join("cortexkit").join("colliculus.jsonc")
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub bias_forwarding: bool,
    pub bias_remote_providers: Vec<String>,
    pub usage_reader: String,
    pub context_readers: Vec<String>,
    #[serde(deserialize_with = "read_privacy")]
    pub privacy: Privacy,
    pub transcribe_concurrency: usize,
    pub realtime_concurrency: usize,
    pub voice_front_voice: String,
    pub queue_depth: usize,
    pub queue_full_retry_ms: u64,
    pub provider_rate_per_min: BTreeMap<String, u64>,
    pub interactive_max_s: u64,
    pub pack_max_bytes: usize,
    pub vendor_timeout_s: u64,
    pub renewal_retry_ms: u64,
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
    #[serde(deny_unknown_fields)]
    struct Rule {
        media: MediaPrivacy,
        bias_remote: bool,
    }
    let rules = BTreeMap::<Kind, Rule>::deserialize(deserializer)?;
    let inherited_stream_rule = if rules.contains_key(&Kind::StreamTranscribe) {
        None
    } else {
        // A privacy choice for uploaded audio also covers live dictation unless overridden.
        rules
            .get(&Kind::Transcribe)
            .map(|rule| PrivacyRule::new(rule.media, rule.bias_remote))
    };
    let mut privacy = default_privacy();
    for (kind, rule) in rules {
        if kind.group().is_none() {
            return Err(serde::de::Error::custom(format!(
                "privacy.{}: unknown kind",
                kind.as_str()
            )));
        }
        privacy.insert(kind, PrivacyRule::new(rule.media, rule.bias_remote));
    }
    if let Some(rule) = inherited_stream_rule {
        privacy.insert(Kind::StreamTranscribe, rule);
    }
    Ok(privacy)
}

impl Default for Config {
    fn default() -> Self {
        Self {
            // On by default: on Ufuk's own voice, bias raised correct names
            // from 53% to 91% (OpenAI) and 47% to 94% (Gemini), and without it
            // Gemini returned no text for some clips. Set false to stop sending
            // name lists to vendors.
            bias_forwarding: true,
            bias_remote_providers: vec!["openai".into(), "google".into()],
            usage_reader: "reserved:astrocyte".into(),
            context_readers: vec!["reserved:callosum".into()],
            privacy: default_privacy(),
            transcribe_concurrency: 2,
            realtime_concurrency: 4,
            voice_front_voice: "marin".into(),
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
        identifier("usage_reader", &self.usage_reader)?;
        for (index, reader) in self.context_readers.iter().enumerate() {
            identifier(&format!("context_readers[{index}]"), reader)?;
        }
        for (index, provider) in self.bias_remote_providers.iter().enumerate() {
            identifier(&format!("bias_remote_providers[{index}]"), provider)?;
        }
        for provider in self.provider_rate_per_min.keys() {
            identifier("provider_rate_per_min", provider)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
