//! What the engines for live calls share with their callers.

use std::fmt;

use zeroize::Zeroizing;

/// Returned once to the caller, never serialized or copied into a durable engine report.
pub struct ClientSecret(Zeroizing<String>);

impl ClientSecret {
    pub fn new(value: String) -> Self {
        Self(Zeroizing::new(value))
    }

    /// Expose only when assembling the one-time `realtime.token` answer to its caller.
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for ClientSecret {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("<redacted>")
    }
}

impl<'de> serde::Deserialize<'de> for ClientSecret {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        <String as serde::Deserialize>::deserialize(deserializer).map(Self::new)
    }
}

/// A tool the voice may call during a live call.
pub struct VoiceTool {
    pub name: String,
    pub description: String,
    pub parameters: serde_json::Value,
}
