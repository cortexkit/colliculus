use super::{Code, ImageError, NAME};
use cortexkit_role_tool_provider::{
    catalog::{schema_digest, CapabilityGuide, CatalogTool, Reply},
    result::ResultFormat,
};
use serde::Deserialize;
use serde_json::{json, Value};

const DESCRIPTION: &str = "Make new images from a prompt for about $0.02–0.04 each. On a head, each image is saved as an artifact: show it with say media or attach it to an ask, or read the artifact into a project file. Worker runs get images in the reply only. Editing existing images is not supported. If an image was billed or is still pending, trying again starts a new purchase.";
pub(in crate::service) const TAG: &str = "colliculus:image.generate/v1";

fn schema() -> Value {
    json!({
        "type": "object",
        "additionalProperties": false,
        "required": ["prompt"],
        "properties": {
            "prompt": {"type": "string", "minLength": 1, "maxLength": 4000, "pattern": "[^\\s\\u0000-\\u001f\\u007f-\\u009f]"},
            "aspect": {"type": "string", "enum": ["square", "portrait", "landscape"], "default": "square"},
            "count": {"type": "integer", "minimum": 1, "maximum": 4, "default": 1},
            "format": {"type": "string", "enum": ["png", "jpeg", "webp"]},
            "title": {"type": "string", "minLength": 1, "maxLength": 120}
        }
    })
}

pub(in crate::service) fn catalog_tool() -> CatalogTool {
    let schema = schema();
    CatalogTool::new(
        NAME,
        schema_digest(&schema).expect("fixed schema"),
        1,
        schema,
    )
    .with_description(DESCRIPTION)
    .with_capabilities(vec![TAG.into()])
    .with_modes(vec![
        subc_protocol::call_mode::CallMode::Classic,
        subc_protocol::call_mode::CallMode::Codemode,
    ])
    .with_result_format(ResultFormat::ToolResultV1)
    .with_reply(Reply::new(super::release::REPLY_MS))
    .with_execution_mode(cortexkit_role_tool_provider::reply_custody::ExecutionMode::Unfenceable)
}

pub(in crate::service) fn guide() -> CapabilityGuide {
    let mut guide = CapabilityGuide::titled("Make images", "Make images from a written prompt.");
    guide.guide = DESCRIPTION.into();
    guide
}

pub(in crate::service) fn manifest_tool() -> subc_protocol::manifest::Tool {
    use subc_protocol::manifest::{ExecutionMode, Tool};
    Tool {
        name: NAME.into(),
        description: Some(DESCRIPTION.into()),
        execution_mode: ExecutionMode::Unfenceable,
        schema: schema(),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Arguments {
    pub prompt: String,
    #[serde(default)]
    pub aspect: Aspect,
    #[serde(default = "one")]
    pub count: usize,
    #[serde(default, deserialize_with = "present")]
    pub format: Option<Format>,
    #[serde(default, deserialize_with = "present")]
    pub title: Option<String>,
}

fn one() -> usize {
    1
}

fn present<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

impl Arguments {
    pub(super) fn read(value: Value) -> Result<Self, ImageError> {
        let args: Self = serde_json::from_value(value).map_err(|_| Code::InvalidInput)?;
        if args.prompt.chars().count() > 4000
            || !args
                .prompt
                .chars()
                .any(|c| !c.is_whitespace() && !c.is_control())
            || !(1..=4).contains(&args.count)
            || args
                .title
                .as_ref()
                .is_some_and(|title| !(1..=120).contains(&title.chars().count()))
        {
            return Err(Code::InvalidInput.into());
        }
        Ok(args)
    }
}

#[derive(Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Aspect {
    #[default]
    Square,
    Portrait,
    Landscape,
}

impl Aspect {
    pub(super) fn size(self, sizes: &[String]) -> Option<&str> {
        use std::cmp::Ordering::{Equal, Greater, Less};
        let (orientation, target): (_, f64) = match self {
            Self::Square => (Equal, 1.0),
            Self::Portrait => (Less, 2.0 / 3.0),
            Self::Landscape => (Greater, 3.0 / 2.0),
        };
        sizes
            .iter()
            .filter_map(|size| {
                let (w, h) = size.split_once(['x', ':'])?;
                if ![w, h].iter().all(|n| n.bytes().all(|b| b.is_ascii_digit())) {
                    return None;
                }
                let (w, h) = (w.parse::<u32>().ok()?, h.parse::<u32>().ok()?);
                (w > 0 && h > 0 && w.cmp(&h) == orientation).then(|| {
                    (
                        size.as_str(),
                        (f64::from(w) / f64::from(h) / target).ln().abs(),
                    )
                })
            })
            .min_by(|a, b| a.1.total_cmp(&b.1))
            .map(|(size, _)| size)
    }
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum Format {
    Png,
    Jpeg,
    Webp,
}

impl Format {
    pub(super) fn mime(self) -> &'static str {
        match self {
            Self::Png => "image/png",
            Self::Jpeg => "image/jpeg",
            Self::Webp => "image/webp",
        }
    }
}
