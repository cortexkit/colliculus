use colliculus_core::objects::ObjectService;
use colliculus_engines::engine::image_dimensions;
use cortexkit_role_media::{
    describe::Engine,
    jobs::{JobInput, VideoInput},
    objects::MediaValue,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use subc_protocol::ErrorBody;
use tokio::time::{timeout_at, Instant};

use crate::{budget::engine_row, service::image_tool::Cancel};

use super::{
    admission::{MediaTools, Subject},
    artifact_input::{read_artifact, stat_artifact, Artifact, READ_BOUND},
    codes::Code,
    scope::ScopeError,
    store::Task,
};

const MIN_SIDE: u64 = 300;
const MIN_RATIO: f64 = 0.4;
const MAX_RATIO: f64 = 2.5;

#[derive(Debug, Serialize)]
pub(super) struct Limits {
    formats: Vec<String>,
    max_bytes: u64,
    min_width: u64,
    min_height: u64,
    min_ratio: f64,
    max_ratio: f64,
}

impl Limits {
    pub(super) fn for_engine(engine: &Engine, routed: &Map<String, Value>) -> Option<Self> {
        let row = engine_row(&engine.kind, &engine.provider, &engine.model)?;
        row.video_reference_count?;
        let cap = row.engine.max_input_bytes?;
        let max_bytes = routed
            .get("limit.input_bytes")
            .and_then(Value::as_u64)
            .map_or(cap, |max| max.min(cap));
        Some(Self {
            formats: row.engine.reference_formats.clone()?,
            max_bytes,
            min_width: MIN_SIDE,
            min_height: MIN_SIDE,
            min_ratio: MIN_RATIO,
            max_ratio: MAX_RATIO,
        })
    }

    fn error(&self, code: Code, reason: &str) -> ErrorBody {
        ErrorBody::new(code.as_str(), format!(
            "{reason} For start_image, this model takes an artifact you can read in {}, at most {} bytes, at least {} × {} pixels, with a width-to-height ratio from {} to {}.",
            self.formats.join(", "), self.max_bytes, self.min_width, self.min_height, self.min_ratio, self.max_ratio,
        )).with_detail(json!({"retryable":code.retryable(), "field":"start_image", "start_image":self}))
    }

    pub(super) fn required(&self) -> ErrorBody {
        self.error(
            Code::InvalidParams,
            "This model starts from a picture. Give its artifact id.",
        )
    }
}

#[derive(Clone, Deserialize, Serialize)]
pub(super) struct Input {
    // Keep the video nested. An older reader must not mistake the order for
    // a prompt-only job and send it without the approved picture.
    video: VideoInput,
    start_image: Artifact,
    detected_mime: String,
}

impl Input {
    fn media_facts(&self) -> MediaValue {
        let mut media = self.start_image.media_facts();
        media.mime.clone_from(&self.detected_mime);
        media
    }

    fn job_input(&self, picture: MediaValue) -> JobInput {
        let mut video = self.video.clone();
        video.references = Some(vec![picture]);
        JobInput::Video(video)
    }

    pub(super) fn facts(&self) -> JobInput {
        self.job_input(self.media_facts())
    }
}

impl MediaTools {
    pub(super) async fn normalize_start_image(
        &self,
        owner: &Subject,
        id: &str,
        limits: &Limits,
        video: VideoInput,
        deadline: Instant,
        cancelled: &Cancel,
    ) -> Result<Input, ErrorBody> {
        let unreadable = |_| limits.error(Code::InputUnavailable, "The picture could not be read.");
        let read = async {
            let peer = self
                .open_peer("prefrontal", &owner.scope, deadline)
                .await
                .map_err(unreadable)?;
            let stat = stat_artifact(&peer, id, u64::MAX, READ_BOUND)
                .await
                .map_err(unreadable)?;
            if stat.size > limits.max_bytes {
                return Err(limits.error(Code::TooLarge, "The picture is too large."));
            }
            read_artifact(peer, stat, READ_BOUND)
                .await
                .map_err(unreadable)
        };
        let (start_image, bytes) = tokio::select! {
            biased;
            _ = cancelled.wait() => return Err(Code::ArtifactUnavailable.into()),
            read = timeout_at(deadline, read) => read.map_err(|_| limits.error(Code::InputUnavailable, "The picture could not be read in time."))??,
        };
        let (mime, (width, height)) = limits
            .formats
            .iter()
            .find_map(|mime| image_dimensions(mime, &bytes).map(|size| (mime, size)))
            .ok_or_else(|| {
                limits.error(
                    Code::InvalidParams,
                    "The bytes are not a supported picture.",
                )
            })?;
        if width < MIN_SIDE || height < MIN_SIDE {
            return Err(limits.error(Code::InvalidParams, "The picture has too few pixels."));
        }
        // Compare the exact ratios 2/5 and 5/2, including both endpoints.
        let (w, h) = (u128::from(width), u128::from(height));
        if w * 5 < h * 2 || w * 2 > h * 5 {
            return Err(limits.error(
                Code::InvalidParams,
                "The picture is too wide or too narrow.",
            ));
        }
        Ok(Input {
            video,
            start_image,
            detected_mime: mime.clone(),
        })
    }

    pub(super) async fn reread_start_image(
        &self,
        task: &mut Task,
        index: usize,
        input: &Input,
        objects: &dyn ObjectService,
        deadline: u64,
    ) -> Result<Result<JobInput, Code>, ScopeError> {
        let bytes = match self
            .reread_artifact(task, &input.start_image, deadline)
            .await?
        {
            Ok(bytes) => bytes,
            Err(code) => return Ok(Err(code)),
        };
        Ok(self
            .prepare_input(task, index, input.media_facts(), &bytes, objects)
            .await?
            .map(|picture| input.job_input(picture)))
    }
}
