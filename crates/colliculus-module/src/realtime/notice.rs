use crate::peers::{PeerError, PeerTransport};
use colliculus_core::context::HeadSession;
use cortexkit_role_tool_display::{
    notice_view_key, NoticeBody, NoticeWrite, WriteReply, DISPLAY_WRITE, MAX_NOTICE_RECORD_BYTES,
};
use cortexkit_role_tool_provider::views::{
    NoticeView, NoticeViewDefinition, NoticeViewTemplates, ViewEntry, ViewsReply, ViewsRequest,
};
use serde_json::{json, Value};

const NAME: &str = "hand_off";
const VERSION: u64 = 1;

pub(super) fn from_words(words: &[String]) -> NoticeBody {
    fn body(said: &str, truncated: bool) -> NoticeBody {
        let mut data = serde_json::Map::from_iter([("said".into(), Value::from(said))]);
        if truncated {
            data.insert("truncated".into(), Value::Bool(true));
        }
        NoticeBody::new(format!("{NAME}:{VERSION}"), None, data)
    }

    let said = words.join("\n");
    let limit = MAX_NOTICE_RECORD_BYTES.min(said.len());
    if said.len() == limit {
        let full = body(&said, false);
        if full.check().is_ok() {
            return full;
        }
    }

    // JSON escaping and the truncation flag count toward the body limit, too.
    // Search for the longest prefix that fits, without splitting a character.
    let (mut low, mut high) = (0, limit);
    while low < high {
        let mid = low + (high - low).div_ceil(2);
        if body(&said[..said.floor_char_boundary(mid)], true)
            .check()
            .is_ok()
        {
            low = mid;
        } else {
            high = mid - 1;
        }
    }
    body(&said[..said.floor_char_boundary(low)], true)
}

pub(crate) async fn write(
    peer: &dyn PeerTransport,
    target: &HeadSession,
    id: &str,
    body: NoticeBody,
) -> Result<WriteReply, PeerError> {
    let write = NoticeWrite::new(
        subc_protocol::Principal::Reserved {
            module_id: target.runner_module.clone(),
        },
        &target.session,
        id,
        body,
    );
    let params = serde_json::to_value(write).map_err(|_| PeerError::InvalidReply)?;
    let bytes = peer.call(DISPLAY_WRITE, params).await?;
    serde_json::from_slice(&bytes).map_err(|_| PeerError::InvalidReply)
}

pub(crate) fn views(request: ViewsRequest) -> Result<ViewsReply, subc_protocol::ErrorBody> {
    request.validate()?;
    let handoff = notice_view_key("colliculus", NAME, VERSION).expect("valid hand-off view pin");
    Ok(ViewsReply::new(
        request
            .pins
            .into_iter()
            .map(|pin| {
                let entry = if pin == handoff {
                    ViewEntry::Notice(NoticeView::new(
                        NoticeViewDefinition::new(
                            NAME,
                            VERSION,
                            json!({
                                "type": "object",
                                "properties": {
                                    "said": {"type": "string"},
                                    "truncated": {"type": "boolean"}
                                },
                                "required": ["said"],
                                "additionalProperties": false
                            }),
                        ),
                        NoticeViewTemplates::new(
                            template(
                                "tool_row",
                                "<ToolHeader icon=\"message\" title=\"From your call\" />\n",
                            ),
                            template("tool_page", "<TextContent text={input.said} />\n"),
                        ),
                        // The template revision. Occipital keeps a stored view
                        // until a higher revision arrives, so it rises with any
                        // template change, including a new catalog digest.
                        3,
                    ))
                } else {
                    ViewEntry::Unknown
                };
                (pin, entry)
            })
            .collect(),
    ))
}

fn template(profile: &str, source: &str) -> Value {
    // The tool catalog these templates are checked against, as printed by
    // `occipital-check --catalog`. Until the apps' first release the catalog
    // changes in place, and a template naming an earlier digest no longer
    // draws.
    json!({
        "schema": "occipital.template/1",
        "profile": profile,
        "catalog": {
            "version": "1.1",
            "digest": "sha256:fca1248f9ad2f6247c80fcb24fb139bd78605390c41e4b4c1de8df96a1e72ecb"
        },
        "executionDialect": "1.0",
        "reads": [],
        "source": source
    })
}

#[cfg(test)]
mod tests {
    #[test]
    fn notice_cuts_at_a_character_boundary_within_the_canonical_byte_limit() {
        let transcript = "\u{1}\"🙂".repeat(4_000);
        let notice = super::from_words(std::slice::from_ref(&transcript));
        let said = notice.data["said"].as_str().unwrap();
        assert!(transcript.starts_with(said));
        assert!(said.len() < transcript.len());
        assert_eq!(notice.data["truncated"], true);
        assert!(notice.check().unwrap().len() <= 16 * 1024);

        let next = transcript[said.len()..].chars().next().unwrap();
        let mut longer = notice.clone();
        longer
            .data
            .insert("said".into(), format!("{said}{next}").into());
        assert!(longer.check().is_err());
    }
}
