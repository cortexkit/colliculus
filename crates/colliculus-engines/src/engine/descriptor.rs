use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum AuthScheme {
    Bearer,
    Raw,
    /// `Key <key>`, as fal sends it.
    Key,
    /// `Token <value>`, as Deepgram sends it.
    Token,
    /// `Basic <value>`; the vault stores the value already encoded.
    Basic,
    /// A scheme this build doesn't know. No header is ever built from it, so
    /// a key with this scheme is never sent.
    Unsupported,
}

impl AuthScheme {
    /// The bytes that go before the key in the header, or `None` when this
    /// build can't send a key with this scheme.
    pub fn prefix(&self) -> Option<&'static [u8]> {
        match self {
            Self::Bearer => Some(b"Bearer "),
            Self::Raw => Some(b""),
            Self::Key => Some(b"Key "),
            Self::Token => Some(b"Token "),
            Self::Basic => Some(b"Basic "),
            Self::Unsupported => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthDescriptor {
    pub header: String,
    pub scheme: AuthScheme,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InvalidKeyEvidence {
    pub status: u16,
    pub error_code: Option<String>,
    pub error_code_field: Option<String>,
}

impl InvalidKeyEvidence {
    pub fn matches(&self, status: u16, body: &Value) -> bool {
        if self.status != status {
            return false;
        }
        match (&self.error_code, &self.error_code_field) {
            (None, None) => true,
            (Some(code), Some(pointer)) => {
                body.pointer(pointer).and_then(Value::as_str) == Some(code)
            }
            _ => false,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeyDescriptor {
    pub auth: Option<AuthDescriptor>,
    pub hosts: Option<Vec<String>>,
    pub invalid_key: Option<InvalidKeyEvidence>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InvalidKeyRule {
    Legacy,
    Vault(InvalidKeyEvidence),
    Never,
}

impl InvalidKeyRule {
    pub fn matches(&self, status: u16, body: &Value, legacy_match: bool) -> bool {
        match self {
            Self::Legacy => legacy_match,
            Self::Vault(evidence) => evidence.matches(status, body),
            Self::Never => false,
        }
    }
}

pub fn legacy_descriptor(provider: &str) -> Option<KeyDescriptor> {
    let (host, header, scheme) = match provider {
        "openai" => ("api.openai.com", "Authorization", AuthScheme::Bearer),
        "google" => (
            "generativelanguage.googleapis.com",
            "x-goog-api-key",
            AuthScheme::Raw,
        ),
        _ => return None,
    };
    Some(KeyDescriptor {
        auth: Some(AuthDescriptor {
            header: header.into(),
            scheme,
        }),
        hosts: Some(vec![host.into()]),
        invalid_key: None,
    })
}
