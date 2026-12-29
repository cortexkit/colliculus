use std::fmt::Write;

use cortexkit_role_tool_provider::{
    call::{check_versioned_call, ToolCallRequest, VersionedSchemaPin},
    catalog::{
        schema_digest, select_direct, select_tools, serves_call_mode, CapabilityGuide, CatalogTool,
        ToolVersion,
    },
    errors::{invalid_request, tool_major_changed, CALL_MODE_UNSUPPORTED},
    reply_custody::ExecutionMode,
};
use serde_json::{json, Map, Value};
use subc_protocol::{call_mode::CallMode, ErrorBody};

use super::{codes::Code, NAME, TRANSCRIPTION_ENABLED};

pub(in crate::service) const GUIDE_TAG: &str = "colliculus:media/v1";
// Prefrontal publishes the colliculus:media/v1 guide to Alfonso head sessions
// as a knowhow entry with this id.
const GUIDE_ID: &str = "tool-colliculus-media-v1";

/// The version of the media tool's definition. A running chat takes a changed
/// definition only when this is higher. Raise the minor for new wording, a new
/// optional argument or a removed one. Raise the major when an argument that
/// stays is renamed, becomes required, or changes its type or meaning; calls
/// from chats that hold the old definition are then refused.
const VERSION: ToolVersion = ToolVersion::new(1, 1, 0);

pub(in crate::service) type Guides = std::collections::BTreeMap<String, CapabilityGuide>;

pub(in crate::service) fn select(
    preset: Option<&str>,
    params: &Map<String, Value>,
) -> Result<(Vec<CatalogTool>, Guides), ErrorBody> {
    let catalog = match preset {
        None | Some("head") => vec![tool()],
        // A media task belongs to an Alfonso's head, so a worker's plan gets no media tools.
        Some("worker") => Vec::new(),
        Some(_) => return Err(invalid_request("preset", "unknown preset")),
    };
    let selected = select_tools(params, &catalog)?;
    let direct = select_direct(params, &selected)?;
    let mut guides = Guides::new();
    for tool in &selected {
        for tag in &tool.capabilities {
            guides.entry(tag.clone()).or_insert_with(guide);
        }
    }
    let tools = direct.into_iter().cloned().collect();
    Ok((tools, guides))
}

/// The daemon stamps each route with how it was opened. A mode the tool's
/// catalog entry doesn't list, such as a flow's, is refused before any work.
pub(in crate::service) fn check_mode(mode: &CallMode) -> Result<(), ErrorBody> {
    if serves_call_mode(&tool(), mode) {
        return Ok(());
    }
    let mut refusal = ErrorBody::new(
        CALL_MODE_UNSUPPORTED,
        "The media tool can't be called this way. Call it directly or from a code program.",
    );
    refusal.detail = Some(json!({"tool": NAME, "mode": mode}));
    Err(refusal)
}

/// A runner names the definition its chat was given. Any definition of this
/// major is served, because the arguments themselves are checked on every call.
/// A runner without versions sends the older pin form, which is served as well.
pub(in crate::service) fn check_pin(call: &ToolCallRequest) -> Result<(), ErrorBody> {
    let Some(VersionedSchemaPin::Tp2(pin)) = check_versioned_call(call)? else {
        return Ok(());
    };
    if pin.major == VERSION.major {
        return Ok(());
    }
    Err(tool_major_changed(
        NAME,
        call.schema_pin.as_deref().unwrap_or_default(),
        &tool()
            .schema_pin()
            .encode()
            .expect("fixed tool name and digest"),
    ))
}

pub(in crate::service) fn schema() -> Value {
    schema_for(TRANSCRIPTION_ENABLED)
}

fn schema_for(transcription_enabled: bool) -> Value {
    let string = || json!({"type":"string","minLength":1});
    let mut kinds = vec!["image", "video", "speech"];
    if transcription_enabled {
        kinds.push("transcription");
    }
    json!({
        "type":"object",
        "additionalProperties":false,
        "required":["action"],
        "properties":{
            "action":{"enum":["models", "generate", "status", "cancel"]},
            "kind":{"enum":kinds},
            "provider":string(), "model":string(), "prompt":string(),
            "size":string(), "aspect_ratio":string(), "resolution":string(), "format":string(),
            "count":{"type":"integer","minimum":1,"maximum":4,"default":1},
            "duration_s":{"type":"integer","minimum":1},
            "audio":{"type":"boolean","default":false},
            "text":string(), "voice":string(),
            "artifact_id":string(), "language":string(), "task_id":string(), "start_image":string(),
        },
    })
}

pub(in crate::service) fn description() -> String {
    format!(
        "Make images, video, speech and transcripts. Read knowhow(id=\"{GUIDE_ID}\") before the first call."
    )
}

fn tool() -> CatalogTool {
    let schema = schema();
    CatalogTool::new(
        NAME,
        schema_digest(&schema).expect("fixed schema"),
        1,
        schema,
    )
    .with_version(VERSION)
    .with_description(description())
    .with_capabilities(vec![GUIDE_TAG.into()])
    .with_modes(vec![CallMode::Classic, CallMode::Codemode])
    .with_execution_mode(ExecutionMode::Unfenceable)
}

fn guide() -> CapabilityGuide {
    let mut guide = CapabilityGuide::titled(
        "Make media",
        "Generate images, video, speech and transcripts with a pinned engine.",
    );
    guide.guide = include_str!("guide.md").into();
    for code in Code::ALL {
        let retry = if code.retryable() { " (retryable)" } else { "" };
        writeln!(
            guide.guide,
            "- `{}`: {}{retry}",
            code.as_str(),
            code.message()
        )
        .expect("writing to a String cannot fail");
    }
    guide
}

#[cfg(test)]
mod tests {
    use super::*;

    /// When this fails because the definition changed, raise `VERSION` too:
    /// otherwise running chats keep the old definition.
    #[test]
    fn a_changed_definition_needs_a_new_version() {
        use cortexkit_role_tool_provider::catalog::composition_digest;

        let mut definition = serde_json::to_value(tool()).unwrap();
        let version = definition.as_object_mut().unwrap().remove("version");
        assert_eq!(
            (
                version.unwrap().as_str().unwrap(),
                composition_digest(&definition).unwrap().as_str(),
            ),
            (
                "1.1.0",
                "f160b355bddcc7bfc82d188e7eda8ed450c0d37396272ccaa7ba89d57b1ea685"
            )
        );
    }

    #[test]
    fn schema_omits_transcription_kind_when_disabled() {
        assert_eq!(
            schema_for(false)["properties"]["kind"]["enum"],
            json!(["image", "video", "speech"])
        );
    }

    #[test]
    fn guide_failure_messages_match_every_wire_code() {
        let guide = guide();
        let (_, failures) = guide.guide.split_once("## Failure messages\n").unwrap();
        let rows: Vec<_> = failures
            .lines()
            .filter(|line| line.starts_with("- `"))
            .collect();
        assert_eq!(rows.len(), Code::ALL.len());
        for (&code, row) in Code::ALL.iter().zip(rows) {
            let refusal = ErrorBody::from(code);
            let (name, message) = row.strip_prefix("- `").unwrap().split_once("`: ").unwrap();
            let (message, retryable) = message
                .strip_suffix(" (retryable)")
                .map_or((message, false), |text| (text, true));
            assert_eq!(name, refusal.code);
            assert_eq!(message, refusal.message);
            assert_eq!(refusal.detail.unwrap()["retryable"], retryable);
        }
    }
}
