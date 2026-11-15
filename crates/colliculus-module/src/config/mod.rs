//! Immutable startup configuration. No environment mutation or reload task is needed.

use cortexkit_role_media::{
    bias::{MediaPrivacy, Privacy, PrivacyRule},
    describe::Kind,
};
use serde::{Deserialize, Deserializer};
use std::{
    collections::BTreeMap,
    ffi::OsString,
    fs,
    path::{Path, PathBuf},
};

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
        // Older configs must tighten live microphone audio along with uploaded transcription.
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
    pub fn from_toml(text: &str) -> Result<Self, ConfigError> {
        let config: Self = serde_path_to_error::deserialize(toml::Deserializer::new(text))
            .map_err(|error| ConfigError(error.to_string()))?;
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
            identifier(&format!("provider_rate_per_min.{provider}"), provider)?;
        }
        Ok(())
    }

    /// Resolve once so tests can supply an environment without changing the process environment.
    pub fn path_from(
        mut get: impl FnMut(&str) -> Option<OsString>,
    ) -> Result<PathBuf, ConfigError> {
        if let Some(path) = get("COLLICULUS_CONFIG_PATH") {
            if path.is_empty() {
                return Err(ConfigError("COLLICULUS_CONFIG_PATH: path is empty".into()));
            }
            return Ok(path.into());
        }
        let base =
            if let Some(path) = get("XDG_CONFIG_HOME").filter(|path| !path.is_empty()) {
                PathBuf::from(path)
            } else {
                PathBuf::from(get("HOME").or_else(|| get("USERPROFILE")).ok_or_else(|| {
                    ConfigError("HOME: needed when XDG_CONFIG_HOME is unset".into())
                })?)
                .join(".config")
            };
        Ok(base.join("cortexkit/colliculus/config.toml"))
    }

    pub fn load() -> Result<Self, ConfigError> {
        Self::load_path(&Self::path_from(|key| std::env::var_os(key))?)
    }

    pub fn load_path(path: &Path) -> Result<Self, ConfigError> {
        match fs::read_to_string(path) {
            Ok(text) => Self::from_toml(&text),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(error) => Err(ConfigError(format!(
                "config file {}: {error}",
                path.display()
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_default_is_explicit_and_missing_files_use_it() {
        let config = Config::from_toml("").unwrap();
        assert!(config.bias_forwarding);
        assert_eq!(config.bias_remote_providers, ["openai", "google"]);
        assert_eq!(config.usage_reader, "reserved:astrocyte");
        assert_eq!(config.context_readers, ["reserved:callosum"]);
        assert_eq!(config.privacy.len(), 2);
        assert_eq!(
            config.privacy,
            colliculus_core::context::ContextConfig::default().privacy
        );
        for kind in [Kind::Transcribe, Kind::StreamTranscribe] {
            let privacy = &config.privacy[&kind];
            assert_eq!(privacy.media, MediaPrivacy::RemoteAllowed);
            assert!(privacy.bias_remote);
        }
        assert_eq!(config.transcribe_concurrency, 2);
        assert_eq!(config.realtime_concurrency, 4);
        assert_eq!(
            Config::from_toml("realtime_concurrency = 7")
                .unwrap()
                .realtime_concurrency,
            7
        );
        assert_eq!(config.queue_depth, 32);
        assert_eq!(config.queue_full_retry_ms, 5000);
        assert!(config.provider_rate_per_min.is_empty());
        assert_eq!(config.interactive_max_s, 120);
        assert_eq!(config.pack_max_bytes, 65536);
        assert_eq!(config.vendor_timeout_s, 300);
        assert_eq!(config.renewal_retry_ms, 5000);
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(
            Config::load_path(&dir.path().join("absent.toml")).unwrap(),
            config
        );
    }

    #[test]
    fn explicit_stream_transcribe_privacy_overrides_inheritance() {
        for text in [
            "[privacy.stream_transcribe]\nmedia = 'local_only'\nbias_remote = false",
            "[privacy.transcribe]\nmedia = 'remote_allowed'\nbias_remote = true\n\
             [privacy.stream_transcribe]\nmedia = 'local_only'\nbias_remote = false",
        ] {
            let config = Config::from_toml(text).unwrap();
            let transcribe = &config.privacy[&Kind::Transcribe];
            assert_eq!(transcribe.media, MediaPrivacy::RemoteAllowed);
            assert!(transcribe.bias_remote);
            let stream = &config.privacy[&Kind::StreamTranscribe];
            assert_eq!(stream.media, MediaPrivacy::LocalOnly);
            assert!(!stream.bias_remote);
        }
        let config = Config::from_toml(
            "[privacy.transcribe]\nmedia = 'local_only'\nbias_remote = false\n\
             [privacy.stream_transcribe]\nmedia = 'remote_allowed'\nbias_remote = true",
        )
        .unwrap();
        let stream = &config.privacy[&Kind::StreamTranscribe];
        assert_eq!(stream.media, MediaPrivacy::RemoteAllowed);
        assert!(stream.bias_remote);
        let transcribe = &config.privacy[&Kind::Transcribe];
        assert_eq!(transcribe.media, MediaPrivacy::LocalOnly);
        assert!(!transcribe.bias_remote);
    }

    #[test]
    fn path_precedence_is_explicit_then_xdg_then_home() {
        for (environment, expected) in [
            (
                vec![
                    ("COLLICULUS_CONFIG_PATH", "explicit.toml"),
                    ("XDG_CONFIG_HOME", "xdg"),
                    ("HOME", "home"),
                ],
                PathBuf::from("explicit.toml"),
            ),
            (
                vec![("XDG_CONFIG_HOME", "xdg"), ("HOME", "home")],
                PathBuf::from("xdg/cortexkit/colliculus/config.toml"),
            ),
            (
                vec![("HOME", "home")],
                PathBuf::from("home/.config/cortexkit/colliculus/config.toml"),
            ),
        ] {
            assert_eq!(
                Config::path_from(|key| environment
                    .iter()
                    .find(|(name, _)| *name == key)
                    .map(|(_, value)| OsString::from(value)))
                .unwrap(),
                expected
            );
        }
    }

    #[test]
    fn unknown_keys_and_bad_values_name_the_key() {
        for (text, key) in [
            ("unknown_key = 1", "unknown_key"),
            ("bias_forwarding = 'yes'", "bias_forwarding"),
            ("transcribe_concurrency = 0", "transcribe_concurrency"),
            ("realtime_concurrency = 0", "realtime_concurrency"),
            ("realtime_concurrency = -1", "realtime_concurrency"),
            ("queue_depth = 0", "queue_depth"),
            ("queue_depth = -1", "queue_depth"),
            ("queue_full_retry_ms = 1.5", "queue_full_retry_ms"),
            ("usage_reader = ''", "usage_reader"),
            ("context_readers = ['']", "context_readers"),
            ("bias_remote_providers = ['']", "bias_remote_providers"),
            (
                "[provider_rate_per_min]\nopenai = -1",
                "provider_rate_per_min",
            ),
            (
                "[privacy.transcribe]\nmedia = 'unsafe'\nbias_remote = true",
                "privacy.transcribe.media",
            ),
            (
                "[privacy.transcribe]\nmedia = 'local_only'\nbias_remote = true\nextra = 3",
                "extra",
            ),
            (
                "[privacy.misspelled]\nmedia = 'local_only'\nbias_remote = false",
                "privacy.misspelled",
            ),
        ] {
            let error = Config::from_toml(text).unwrap_err().to_string();
            assert!(error.contains(key), "expected {key} in {error}");
        }
    }

    #[test]
    fn overrides_are_loaded_once_and_other_keys_keep_defaults() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        fs::write(
            &path,
            "bias_forwarding = false\n[privacy.image]\nmedia = 'local_only'\nbias_remote = false\n",
        )
        .unwrap();
        let loaded = Config::load_path(&path).unwrap();
        fs::write(&path, "bias_forwarding = true").unwrap();
        assert!(!loaded.bias_forwarding);
        assert_eq!(loaded.queue_depth, 32);
        assert!(loaded.privacy.contains_key(&Kind::Transcribe));
        assert!(loaded.privacy.contains_key(&Kind::Image));
    }
}
