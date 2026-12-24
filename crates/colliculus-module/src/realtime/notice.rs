use crate::peers::{PeerError, PeerTransport};
use colliculus_core::context::HeadSession;
use cortexkit_role_media::usage::UsageRecord;
use cortexkit_role_tool_display::{
    notice_view_key, NoticeBody, NoticeWrite, WriteReply, DISPLAY_WRITE, MAX_NOTICE_RECORD_BYTES,
};
use cortexkit_role_tool_provider::views::{
    NoticeView, NoticeViewDefinition, NoticeViewTemplates, ViewEntry, ViewsReply, ViewsRequest,
};
use serde_json::{json, Value};

const NAME: &str = "hand_off";
const VERSION: u64 = 1;
const CALL_NAME: &str = "call";
const CALL_VERSION: u64 = 1;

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
    let kept = longest_prefix(&said, |kept| body(kept, true).check().is_ok());
    body(kept, true)
}

/// The longest start of `text` that `fits`, without splitting a character. A
/// text longer than a whole notice body never fits.
fn longest_prefix(text: &str, fits: impl Fn(&str) -> bool) -> &str {
    let (mut low, mut high) = (0, MAX_NOTICE_RECORD_BYTES.min(text.len()));
    while low < high {
        let mid = low + (high - low).div_ceil(2);
        if fits(&text[..text.floor_char_boundary(mid)]) {
            low = mid;
        } else {
            high = mid - 1;
        }
    }
    &text[..text.floor_char_boundary(low)]
}

/// One thing said on a call: by the voice for the Fonso, or by the person.
pub(super) struct CallLine {
    pub voice: bool,
    pub text: String,
}

/// What an ended call leaves for its card in the chat.
#[derive(Default)]
pub(super) struct Conversation {
    /// In the order they were spoken.
    pub lines: Vec<CallLine>,
    /// Lines from the start of the call that were already dropped.
    pub omitted: u64,
    /// The send ids of the messages this call passed on to the Fonso.
    pub passed_on: Vec<String>,
}

/// The call card's record. The times are the usage record's, and `camera` is
/// left out when nobody knows whether it was on. A conversation too long for
/// one record loses whole lines from its start; a last line that still
/// doesn't fit is cut.
pub(super) fn from_call(
    usage: &UsageRecord,
    camera: Option<bool>,
    conversation: &Conversation,
) -> NoticeBody {
    let Conversation {
        lines,
        omitted,
        passed_on,
    } = conversation;
    let line = |line: &CallLine, text: &str| {
        let who = if line.voice { "fonso" } else { "person" };
        json!({"who": who, "text": text})
    };
    let body = |lines: Vec<Value>, dropped: usize| {
        let mut data = serde_json::Map::from_iter([
            ("call_id".into(), json!(usage.call_id)),
            ("started_at_ms".into(), json!(usage.started_at_ms)),
            (
                "duration_ms".into(),
                json!(usage.finished_at_ms.saturating_sub(usage.started_at_ms)),
            ),
            ("lines".into(), Value::Array(lines)),
            ("omitted_lines".into(), json!(omitted + dropped as u64)),
            ("passed_on".into(), json!(passed_on)),
        ]);
        if let Some(camera) = camera {
            data.insert("camera".into(), json!(camera));
        }
        NoticeBody::new(format!("{CALL_NAME}:{CALL_VERSION}"), None, data)
    };
    let from = |start: usize| {
        let kept = lines[start..].iter().map(|said| line(said, &said.text));
        body(kept.collect(), start)
    };
    let Some(last) = lines.last() else {
        return body(Vec::new(), 0);
    };

    // Text alone fills the body before its JSON does, so an earlier line than
    // this can't fit. It keeps the search below off the start of a long call.
    let mut room = MAX_NOTICE_RECORD_BYTES;
    let reachable = lines
        .iter()
        .rev()
        .take_while(|said| {
            let fits = said.text.len() <= room;
            room = room.saturating_sub(said.text.len());
            fits
        })
        .count();
    let starts: Vec<usize> = (lines.len() - reachable..lines.len()).collect();
    let first = starts.partition_point(|&start| from(start).check().is_err());
    if let Some(&start) = starts.get(first) {
        return from(start);
    }

    let cut = |kept: &str| body(vec![line(last, &format!("{kept}…"))], lines.len() - 1);
    cut(longest_prefix(&last.text, |kept| cut(kept).check().is_ok()))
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
    let call = notice_view_key("colliculus", CALL_NAME, CALL_VERSION).expect("valid call view pin");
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
                        4,
                    ))
                } else if pin == call {
                    ViewEntry::Notice(call_view())
                } else {
                    ViewEntry::Unknown
                };
                (pin, entry)
            })
            .collect(),
    ))
}

/// The call card. Apps that know its pin draw their own card and page; these
/// templates are for every other app.
fn call_view() -> NoticeView {
    NoticeView::new(
        NoticeViewDefinition::new(
            CALL_NAME,
            CALL_VERSION,
            json!({
                "type": "object",
                "properties": {
                    "call_id": {"type": "string"},
                    "started_at_ms": {"type": "integer"},
                    "duration_ms": {"type": "integer"},
                    "camera": {"type": "boolean"},
                    "lines": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "who": {"type": "string", "enum": ["person", "fonso"]},
                                "text": {"type": "string"}
                            },
                            "required": ["who", "text"],
                            "additionalProperties": false
                        }
                    },
                    "omitted_lines": {"type": "integer"},
                    "passed_on": {"type": "array", "items": {"type": "string"}}
                },
                "required": [
                    "call_id", "started_at_ms", "duration_ms", "lines", "omitted_lines",
                    "passed_on"
                ],
                "additionalProperties": false
            }),
        ),
        NoticeViewTemplates::new(
            template("tool_row", CALL_ROW),
            template("tool_page", CALL_PAGE),
        ),
        // The template revision, which rises with any template change.
        1,
    )
}

const CALL_ROW: &str = "<ToolHeader icon=\"message\" title=\"Call\" subtitle={FormatDuration(input.duration_ms, \"compact\")} />\n";
const CALL_PAGE: &str = concat!(
    "{Count(input.lines) == 0 ? <Hint text=\"What was said on this call was not kept.\" /> : null}\n\n",
    "{input.omitted_lines > 0 ? <Hint text=\"The start of this call is left out.\" /> : null}\n\n",
    "{Each(input.lines, \"line\", <ToolText text={(line.who == \"person\" ? \"You: \" : \"Fonso: \") + line.text} maxLines={100} />)}\n",
);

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
            "digest": "sha256:91c70fc8da7937f8c1acfa4d7b41c0ac4a716fde3a224d14124b65bcaaedc0e1"
        },
        "executionDialect": "1.0",
        "reads": [],
        "source": source
    })
}

#[cfg(test)]
mod tests {
    use super::{from_call, CallLine, Conversation, NoticeBody};
    use cortexkit_role_media::usage::{ChargeBasis, UsageRecord, UsageStatus};
    use serde_json::json;

    fn card(camera: Option<bool>, conversation: &Conversation) -> NoticeBody {
        let usage = UsageRecord::new(
            "invented-record".into(),
            "invented-principal".into(),
            "invented-provider".into(),
            "invented-model".into(),
            ChargeBasis::Vendor,
            UsageStatus::Ended,
        )
        .with_call_id("invented-call".into())
        .with_times(1_000, 361_500);
        from_call(&usage, camera, conversation)
    }

    fn said(texts: impl IntoIterator<Item = String>) -> Vec<CallLine> {
        texts
            .into_iter()
            .enumerate()
            .map(|(index, text)| CallLine {
                voice: index % 2 == 1,
                text,
            })
            .collect()
    }

    #[test]
    fn a_call_card_holds_the_whole_conversation_and_leaves_an_unknown_camera_out() {
        let conversation = Conversation {
            lines: said(["Restart it.".into(), "On it.".into()]),
            omitted: 0,
            passed_on: vec!["invented-send".into()],
        };
        let expected = json!({
            "call_id": "invented-call", "started_at_ms": 1_000, "duration_ms": 360_500,
            "lines": [{"who": "person", "text": "Restart it."}, {"who": "fonso", "text": "On it."}],
            "omitted_lines": 0, "passed_on": ["invented-send"]
        });
        let unknown = card(None, &conversation);
        assert_eq!(unknown.view, "call:1");
        assert_eq!(unknown.key, None);
        assert_eq!(json!(unknown.data), expected);
        for camera in [true, false] {
            let mut expected = expected.clone();
            expected["camera"] = json!(camera);
            assert_eq!(json!(card(Some(camera), &conversation).data), expected);
        }
        let empty = card(None, &Conversation::default());
        assert_eq!(empty.data["lines"], json!([]));
        assert_eq!(empty.data["passed_on"], json!([]));
    }

    #[test]
    fn a_long_call_loses_whole_lines_from_its_start_and_counts_them() {
        // Escaped characters take six bytes each, so text length alone misleads.
        let texts: Vec<String> = (0..3_000)
            .map(|index| format!("{index} \u{1}\"🙂\n{}", "x".repeat(index % 40)))
            .collect();
        let conversation = Conversation {
            lines: said(texts.clone()),
            omitted: 7,
            passed_on: vec!["invented-send".into()],
        };
        let record = card(Some(true), &conversation);
        assert!(record.check().unwrap().len() <= 16 * 1024);
        let kept = record.data["lines"].as_array().unwrap();
        let dropped = texts.len() - kept.len();
        assert_eq!(record.data["omitted_lines"], dropped + 7);
        assert!(kept.len() > 100);
        for (line, text) in kept.iter().zip(&texts[dropped..]) {
            assert_eq!(line["text"], *text);
        }

        // One more line would not have fitted.
        let mut longer = record.clone();
        let who = if (dropped - 1) % 2 == 1 {
            "fonso"
        } else {
            "person"
        };
        let earlier = json!({"who": who, "text": texts[dropped - 1]});
        let lines = longer.data["lines"].as_array_mut().unwrap();
        lines.insert(0, earlier);
        longer
            .data
            .insert("omitted_lines".into(), (dropped + 6).into());
        assert!(longer.check().is_err());
    }

    #[test]
    fn a_last_line_too_long_for_one_record_is_cut_at_a_character_boundary() {
        let long = "\u{1}\"🙂".repeat(4_000);
        let conversation = Conversation {
            lines: said(["Hello.".into(), long.clone()]),
            ..Default::default()
        };
        let record = card(None, &conversation);
        assert!(record.check().unwrap().len() <= 16 * 1024);
        assert_eq!(record.data["omitted_lines"], 1);
        let lines = record.data["lines"].as_array().unwrap();
        assert_eq!(lines.len(), 1);
        assert_eq!(lines[0]["who"], "fonso");
        let kept = lines[0]["text"]
            .as_str()
            .unwrap()
            .strip_suffix('…')
            .unwrap();
        assert!(!kept.is_empty() && long.starts_with(kept));

        let next = long[kept.len()..].chars().next().unwrap();
        let mut longer = record.clone();
        longer.data["lines"][0]["text"] = format!("{kept}{next}…").into();
        assert!(longer.check().is_err());
    }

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
