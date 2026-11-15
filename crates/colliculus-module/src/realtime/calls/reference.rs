use super::*;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD as B64, Engine as _};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
pub(super) struct Reference {
    pub nonce: String,
    pub principal: String,
    pub request: TokenRequest,
    pub provider: String,
    pub expires_at_ms: u64,
    pub fingerprint: String,
    pub admission: AccountForAnswer,
    #[serde(default)]
    pub fork_id: Option<String>,
}

impl Reference {
    pub fn encode(&self, key: &TokenReferenceKey) -> Result<String, Refusal> {
        let bytes = serde_json::to_vec(self).map_err(|_| storage())?;
        Ok(format!(
            "{}.{}",
            B64.encode(&bytes),
            B64.encode(mac(key.as_bytes(), &bytes))
        ))
    }
    pub fn decode(value: &str, key: &TokenReferenceKey) -> Result<Self, Refusal> {
        let mismatch = || permanent("token_call_mismatch");
        if value.len() > 16384 {
            return Err(mismatch());
        }
        let (body, tag) = value.split_once('.').ok_or_else(mismatch)?;
        let body = B64.decode(body).map_err(|_| mismatch())?;
        let tag = B64.decode(tag).map_err(|_| mismatch())?;
        let expected = mac(key.as_bytes(), &body);
        // Compare every authentication byte, without a prefix-dependent early exit.
        if tag.len() != expected.len()
            || tag
                .iter()
                .zip(expected)
                .fold(0u8, |diff, (a, b)| diff | (a ^ b))
                != 0
        {
            return Err(mismatch());
        }
        serde_json::from_slice(&body).map_err(|_| mismatch())
    }
}

// HMAC-SHA256 with the store's fixed 32-byte random key (RFC 2104).
fn mac(key: &[u8; 32], body: &[u8]) -> [u8; 32] {
    let mut inner = [0x36; 64];
    let mut outer = [0x5c; 64];
    for (index, byte) in key.iter().enumerate() {
        inner[index] ^= byte;
        outer[index] ^= byte;
    }
    let mut hash = Sha256::new();
    hash.update(inner);
    hash.update(body);
    let digest = hash.finalize();
    let mut hash = Sha256::new();
    hash.update(outer);
    hash.update(digest);
    hash.finalize().into()
}

#[cfg(test)]
mod tests {
    #[test]
    fn hmac_matches_rfc_4231_case_one() {
        // Zero padding a short HMAC key does not change its block-sized representation.
        let mut key = [0; 32];
        key[..20].fill(0x0b);
        let actual: String = super::mac(&key, b"Hi There")
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        assert_eq!(
            actual,
            "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7"
        );
    }
}
