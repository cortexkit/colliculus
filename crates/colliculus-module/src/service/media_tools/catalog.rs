use std::fmt::Write;

use cortexkit_role_tool_provider::{
    catalog::{schema_digest, select_direct, select_tools, CapabilityGuide, CatalogTool},
    errors::invalid_request,
    reply_custody::ExecutionMode,
};
use serde_json::{json, Map, Value};
use subc_protocol::{call_mode::CallMode, ErrorBody};

use super::{codes::Code, MediaKind, NAMES, TRANSCRIPTION_ENABLED};

pub(in crate::service) const GUIDE_TAG: &str = "colliculus:media/v1";
/// Alfonsos made from persona-base 1.1.0 saved this id for image making. It
/// stays on the image tools until persona-base 1.2.0 moves them to `GUIDE_TAG`;
/// remove it then.
const IMAGE_TAG: &str = "colliculus:image.generate/v1";
const IMAGE_TOOLS: [&str; 4] = [
    "generate_image",
    "media_models",
    "media_task",
    "media_cancel",
];

pub(in crate::service) type Guides = std::collections::BTreeMap<String, CapabilityGuide>;

pub(in crate::service) fn select(
    preset: Option<&str>,
    params: &Map<String, Value>,
) -> Result<(Vec<CatalogTool>, Guides), ErrorBody> {
    let enabled = |name: &&&str| TRANSCRIPTION_ENABLED || **name != "transcribe_audio";
    let catalog: Vec<_> = match preset {
        None | Some("head") => NAMES
            .iter()
            .filter(enabled)
            .map(|name| tool(name))
            .collect(),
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

pub(in crate::service) fn schema(name: &str) -> Value {
    let string = || json!({"type":"string","minLength":1});
    let (mut properties, mut required) = match name {
        "media_models" => (
            json!({"kind":{"enum":["image", "video", "speech", "transcription"]}}),
            vec!["kind"],
        ),
        "media_task" | "media_cancel" => (json!({"task_id":string()}), vec!["task_id"]),
        "generate_image" => (
            json!({
                "prompt":string(), "size":string(), "aspect_ratio":string(), "resolution":string(),
                "format":string(), "count":{"type":"integer","minimum":1,"maximum":4,"default":1},
            }),
            vec!["prompt"],
        ),
        "generate_video" => (
            json!({
                "prompt":string(), "duration_s":{"type":"integer","minimum":1},
                "aspect_ratio":string(), "resolution":string(), "audio":{"type":"boolean","default":false},
            }),
            vec!["prompt", "duration_s", "aspect_ratio"],
        ),
        "generate_speech" => (
            json!({"text":string(), "voice":string(), "format":string()}),
            vec!["text", "voice"],
        ),
        "transcribe_audio" => (
            json!({"artifact_id":string(), "language":string()}),
            vec!["artifact_id"],
        ),
        _ => unreachable!("unknown media tool"),
    };
    if MediaKind::from_tool(name).is_some() {
        properties["provider"] = string();
        properties["model"] = string();
        required.extend(["provider", "model"]);
    }
    let mut schema = json!({"type":"object", "additionalProperties":false,
        "properties":properties, "required":required});
    if name == "generate_image" {
        schema["oneOf"] = json!([{"required":["size"]},{"required":["aspect_ratio"]}]);
    }
    schema
}

fn tool(name: &str) -> CatalogTool {
    let schema = schema(name);
    let mut capabilities = vec![GUIDE_TAG.into()];
    if IMAGE_TOOLS.contains(&name) {
        capabilities.push(IMAGE_TAG.into());
    }
    CatalogTool::new(
        name,
        schema_digest(&schema).expect("fixed schema"),
        1,
        schema,
    )
    .with_capabilities(capabilities)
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
