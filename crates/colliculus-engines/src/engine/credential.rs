use super::{AuthDescriptor, InvalidKeyRule};
use std::fmt;
use zeroize::Zeroizing;

/// An attempt owns its key; dropping the request erases the owned bytes.
pub struct EngineCredential {
    bytes: Zeroizing<Vec<u8>>,
    pub auth: AuthDescriptor,
    pub invalid_key: InvalidKeyRule,
}

impl EngineCredential {
    pub fn new(
        bytes: impl Into<Vec<u8>>,
        auth: AuthDescriptor,
        invalid_key: InvalidKeyRule,
    ) -> Self {
        Self {
            bytes: Zeroizing::new(bytes.into()),
            auth,
            invalid_key,
        }
    }

    /// Only the adapter constructing an authentication header should expose the key.
    pub fn expose(&self) -> &[u8] {
        &self.bytes
    }
}

impl fmt::Debug for EngineCredential {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("<redacted>")
    }
}
