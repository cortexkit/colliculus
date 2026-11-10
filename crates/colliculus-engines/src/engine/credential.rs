use std::fmt;
use zeroize::Zeroizing;

/// An attempt owns its key; dropping the request erases the owned bytes.
pub struct EngineCredential(Zeroizing<Vec<u8>>);

impl EngineCredential {
    pub fn new(bytes: impl Into<Vec<u8>>) -> Self {
        Self(Zeroizing::new(bytes.into()))
    }

    /// Only the adapter constructing an authentication header should expose the key.
    pub fn expose(&self) -> &[u8] {
        &self.0
    }
}

impl fmt::Debug for EngineCredential {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("<redacted>")
    }
}
