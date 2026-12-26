use cortexkit_role_media::bias::{BiasPack, FrontPack, Privacy};
use sha2::{Digest, Sha256};

/// Every version is a SHA-256 digest in hexadecimal.
pub(super) const LEN: usize = 64;

fn string(value: &str) -> String {
    serde_json::to_string(value).expect("string JSON")
}

fn privacy(privacy: &Privacy) -> String {
    let mut kinds: Vec<_> = privacy.iter().collect();
    kinds.sort_by(|(left, _), (right, _)| {
        left.as_str()
            .encode_utf16()
            .cmp(right.as_str().encode_utf16())
    });
    let entries: Vec<_> = kinds
        .into_iter()
        .map(|(kind, rule)| {
            format!(
                "{}:{{\"bias_remote\":{},\"media\":{}}}",
                string(kind.as_str()),
                rule.bias_remote,
                serde_json::to_string(&rule.media).expect("privacy enum JSON")
            )
        })
        .collect();
    format!("{{{}}}", entries.join(","))
}

pub(super) fn bias(pack: &BiasPack) -> String {
    let terms: Vec<_> = pack
        .terms
        .iter()
        .map(|term| {
            let weight = match term.weight {
                1.0 => "1.0",
                0.8 => "0.8",
                0.6 => "0.6",
                0.4 => "0.4",
                _ => unreachable!("builder emits only tier weights"),
            };
            format!("{{\"text\":{},\"weight\":{weight}}}", string(&term.text))
        })
        .collect();
    // Fixed-shape keys use UTF-16 order; tier decimals are explicit so no
    // floating-point serializer feature can change the version bytes.
    let prompt = pack
        .prompt
        .as_ref()
        .map(|prompt| format!(",\"prompt\":{}", string(prompt)))
        .unwrap_or_default();
    let content = format!(
        "{{\"privacy\":{}{prompt},\"terms\":[{}]}}",
        privacy(&pack.privacy),
        terms.join(",")
    );
    format!("{:x}", Sha256::digest(content.as_bytes()))
}

pub(super) fn front(pack: &FrontPack) -> String {
    // Front packs never carry memories. Board and recent are objects the
    // builder fills in a fixed member order, so their JSON text is stable.
    let json = |value: &serde_json::Value| serde_json::to_string(value).expect("value JSON");
    let content = format!(
        "{{\"board\":{},\"memories\":[],\"persona\":{},\"privacy\":{},\"recent\":{}}}",
        json(&pack.board),
        string(&pack.persona),
        privacy(&pack.privacy),
        json(&pack.recent)
    );
    format!("{:x}", Sha256::digest(content.as_bytes()))
}
