use cortexkit_role_media::{streams::StreamEvent, MESSAGE_MAX};

use super::{failure, EngineFailure, Outcome};

pub(super) fn fits(event: &StreamEvent) -> bool {
    serde_json::to_vec(event).is_ok_and(|bytes| bytes.len() <= MESSAGE_MAX)
}

pub(super) fn split_final(text: &str, mut segment: u64) -> Result<Vec<String>, EngineFailure> {
    let mut remaining = text;
    let mut chunks = Vec::new();
    loop {
        let overhead = serde_json::to_vec(&StreamEvent::Final {
            segment,
            text: String::new(),
            words: vec![],
        })
        .map_err(|_| failure(Outcome::MalformedReply, None))?
        .len();
        let budget = MESSAGE_MAX - overhead;
        let mut encoded = 0;
        let mut boundary = 0;
        let mut overflow = false;
        for (offset, ch) in remaining.char_indices() {
            encoded += match ch {
                '"' | '\\' | '\n' | '\r' | '\t' | '\u{8}' | '\u{c}' => 2,
                ch if ch < '\u{20}' => 6,
                ch => ch.len_utf8(),
            };
            if encoded > budget {
                overflow = true;
                break;
            }
            if ch.is_whitespace() {
                boundary = offset + ch.len_utf8();
            }
        }
        if !overflow {
            chunks.push(remaining.into());
            return Ok(chunks);
        }
        // A single word larger than the message budget cannot be represented without
        // violating the contract's word-boundary rule. Do not emit an oversized event.
        if boundary == 0 {
            return Err(failure(Outcome::MalformedReply, None));
        }
        chunks.push(remaining[..boundary].into());
        remaining = &remaining[boundary..];
        segment += 1;
    }
}
