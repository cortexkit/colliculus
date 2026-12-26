use super::{AuthDescriptor, InvalidKeyRule};
use reqwest::Url;
use std::fmt;
use zeroize::Zeroizing;

/// An attempt owns its key; dropping the request erases the owned bytes.
pub struct EngineCredential {
    bytes: Zeroizing<Vec<u8>>,
    hosts: Vec<String>,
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
            hosts: Vec::new(),
            auth,
            invalid_key,
        }
    }

    pub fn with_hosts(mut self, hosts: Vec<String>) -> Self {
        self.hosts = hosts;
        self
    }

    pub fn allows_host(&self, host: &str) -> bool {
        allows_host(&self.hosts, host)
    }

    /// Only the adapter constructing an authentication header should expose the key.
    pub fn expose(&self) -> &[u8] {
        &self.bytes
    }
}

pub fn allows_host(hosts: &[String], host: &str) -> bool {
    hosts
        .iter()
        .any(|allowed| allowed.eq_ignore_ascii_case(host))
}

/// Whether a request with a provider key may go to this address. Without encryption,
/// whoever is on the way there could read the key and what is sent with it. Only the
/// local vendor fakes of the tests speak plain HTTP.
pub fn may_carry_key(url: &Url) -> bool {
    let fake = || {
        matches!(url.scheme(), "http" | "ws")
            && matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"))
    };
    matches!(url.scheme(), "https" | "wss") || (cfg!(any(test, feature = "test-fakes")) && fake())
}

impl fmt::Debug for EngineCredential {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("<redacted>")
    }
}
