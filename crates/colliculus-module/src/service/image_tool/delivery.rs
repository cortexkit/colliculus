use super::{
    artifacts::{title_at, title_base, Artifacts, StoreError, STORAGE_BUDGET},
    Cancel, Code, Delivered, Delivery, DeliveryInput, Position, PositionFailure, ReplyMode,
    ToolJobSnapshot, TOOL_PRINCIPAL,
};
use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use colliculus_core::{
    jobs::JobService,
    objects::{ObjectService, Objects},
};
use cortexkit_role_media::{
    jobs::{JobOutput, ResultRequest},
    objects::{verify_object, MediaValue, ReadRequest},
    CHUNK_MAX,
};
use cortexkit_role_tool_provider::result::{self, ContentPart, ImageContent, ToolResult};
use std::{fmt::Write as _, sync::Arc};
use tokio::time::Instant;

#[cfg(test)]
mod tests;

pub(super) struct ImageDelivery {
    pub jobs: Arc<super::Jobs>,
    pub objects: Arc<Objects>,
    pub reply_limit: usize,
}

#[async_trait]
impl Delivery for ImageDelivery {
    async fn deliver(
        &self,
        input: DeliveryInput,
        cancelled: &Cancel,
    ) -> Result<Delivered, Vec<PositionFailure>> {
        let deadline = Instant::now() + STORAGE_BUDGET;
        let DeliveryInput {
            prompt,
            title,
            positions,
            artifacts,
            reply_mode,
        } = input;
        let base = title_base(&prompt, title.as_deref());
        let mut why = artifacts.is_none().then_some(ReplyOnly::Worker);
        let mut items = Vec::with_capacity(positions.len());
        for (index, position) in positions.into_iter().enumerate() {
            let snapshot = match position {
                Position::Done(job) => job,
                Position::Failed(failure) => {
                    items.push(Item::Failed(failure));
                    continue;
                }
            };
            if cancelled.is_cancelled() {
                items.push(Item::Failed(Code::TimedOut.into()));
                continue;
            }
            if why.is_none() && Instant::now() >= deadline {
                items.push(Item::Failed(Code::ArtifactUnavailable.into()));
                continue;
            }
            let Ok(image) = self.resolve(snapshot).await else {
                items.push(Item::Failed(Code::OutputUnavailable.into()));
                continue;
            };
            let title = title_at(&base, index + 1);
            let id = match (&artifacts, why) {
                (Some(route), None) => match Artifacts::new(route.as_ref(), deadline, cancelled)
                    .store(&title, &image.mime, &image.bytes)
                    .await
                {
                    Ok(id) => Some(id),
                    Err(StoreError::NotLiveHead) => {
                        why = Some(ReplyOnly::NotLiveHead);
                        None
                    }
                    Err(StoreError::Unavailable) => {
                        items.push(Item::Failed(Code::ArtifactUnavailable.into()));
                        continue;
                    }
                },
                _ => None,
            };
            if id.is_none() && reply_mode == ReplyMode::LegacyText {
                items.push(Item::Failed(Code::ArtifactUnavailable.into()));
            } else {
                items.push(Item::Image {
                    image,
                    title,
                    id,
                    attached: false,
                });
            }
        }
        drop(artifacts);
        match reply_mode {
            ReplyMode::Media => pack(items, why, self.reply_limit),
            ReplyMode::LegacyText => legacy_text(items, why, self.reply_limit),
        }
    }
}

impl ImageDelivery {
    async fn resolve(&self, snapshot: ToolJobSnapshot) -> Result<Image, ()> {
        let id = &snapshot.job_id;
        let output = self
            .jobs
            .result(TOOL_PRINCIPAL, ResultRequest::new(id.clone()))
            .await
            .map_err(|_| ())?;
        let output = match output {
            JobOutput::Object(wrapper) if wrapper.output_object.mime == "application/json" => {
                let bytes = self.read(id, &wrapper.output_object).await?;
                serde_json::from_slice(&bytes).map_err(|_| ())?
            }
            output => output,
        };
        let JobOutput::Image(output) = output else {
            return Err(());
        };
        let [value] = output.images.as_slice() else {
            return Err(());
        };
        let width = value.width.filter(|w| (1..=4096).contains(w)).ok_or(())?;
        let height = value.height.filter(|h| (1..=4096).contains(h)).ok_or(())?;
        if !matches!(
            value.mime.as_str(),
            "image/png" | "image/jpeg" | "image/webp"
        ) {
            return Err(());
        }
        Ok(Image {
            mime: value.mime.clone(),
            width,
            height,
            bytes: self.read(id, value).await?,
        })
    }

    async fn read(&self, job: &str, value: &MediaValue) -> Result<Vec<u8>, ()> {
        let bytes = match (&value.data, &value.object_id) {
            (Some(data), None) => STANDARD.decode(data).map_err(|_| ())?,
            (None, Some(id)) if self.objects.referenced_by_job(id, job).map_err(|_| ())? => {
                let mut bytes = Vec::new();
                let mut offset = 0;
                while offset < value.bytes {
                    let length = CHUNK_MAX.min(value.bytes - offset);
                    let answer = self
                        .objects
                        .read(TOOL_PRINCIPAL, ReadRequest::new(id.clone(), offset, length))
                        .await
                        .map_err(|_| ())?;
                    let chunk = STANDARD.decode(answer.data).map_err(|_| ())?;
                    if chunk.len() as u64 != length {
                        return Err(());
                    }
                    bytes.extend(chunk);
                    offset += length;
                }
                bytes
            }
            _ => return Err(()),
        };
        if bytes.is_empty() {
            return Err(());
        }
        verify_object(&bytes, value.bytes, &value.sha256).map_err(|_| ())?;
        Ok(bytes)
    }
}

struct Image {
    mime: String,
    width: u64,
    height: u64,
    bytes: Vec<u8>,
}

enum Item {
    Image {
        image: Image,
        title: String,
        id: Option<String>,
        attached: bool,
    },
    Failed(PositionFailure),
}

#[derive(Clone, Copy)]
enum ReplyOnly {
    Worker,
    NotLiveHead,
}

fn text(items: &[Item], why: Option<ReplyOnly>) -> String {
    let mut text = String::new();
    match why {
        Some(ReplyOnly::Worker) => text.push_str("Worker runs don't keep artifacts.\n"),
        Some(ReplyOnly::NotLiveHead) => {
            text.push_str("The Alfonso isn't a live head, so no further artifacts were kept.\n")
        }
        None => {}
    }
    for (index, item) in items.iter().enumerate() {
        let position = index + 1;
        match item {
            Item::Image {
                image,
                title,
                id,
                attached,
            } if *attached || id.is_some() => {
                let _ = write!(
                    text,
                    "image {position}: {} {}×{}, {} bytes",
                    image.mime,
                    image.width,
                    image.height,
                    image.bytes.len()
                );
                if let Some(id) = id {
                    let status = if *attached {
                        "attached"
                    } else {
                        "artifact only"
                    };
                    let _ = write!(text, "; artifact {id}, {title} ({status})");
                }
                text.push('\n');
            }
            Item::Image { .. } => {
                let _ = writeln!(text, "image {position}: reply_too_large");
            }
            Item::Failed(failure) => {
                let _ = writeln!(text, "image {position}: {}", failure.code.as_str());
            }
        }
    }
    text.pop();
    text
}

fn pack(
    mut items: Vec<Item>,
    why: Option<ReplyOnly>,
    limit: usize,
) -> Result<Delivered, Vec<PositionFailure>> {
    // The role requires strictly fewer than MAX_RESULT_BYTES, even if a
    // caller supports a larger reply. Injected limits bound the JSON body.
    let limit = limit.min(super::release::REPLY_BODY_MAX);
    let mut reply = ToolResult::new(vec![ContentPart::text(text(&items, why))]);
    for i in 0..items.len() {
        let Item::Image {
            image, attached, ..
        } = &mut items[i]
        else {
            continue;
        };
        if base64::encoded_len(image.bytes.len(), true).is_none_or(|len| len >= limit) {
            continue;
        }
        *attached = true;
        reply.content.push(ContentPart::image(ImageContent::new(
            &image.mime,
            STANDARD.encode(&image.bytes),
            image.width,
            image.height,
        )));
        reply.content[0] = ContentPart::text(text(&items, why));
        if serde_json::to_vec(&reply).map_or(true, |body| body.len() > limit) {
            reply.content.pop();
            if let Item::Image { attached, .. } = &mut items[i] {
                *attached = false;
            }
        }
    }
    let artifact_ids: Vec<_> = items
        .iter()
        .filter_map(|item| match item {
            Item::Image { id, .. } => id.clone(),
            _ => None,
        })
        .collect();
    if artifact_ids.is_empty() && reply.content.len() == 1 {
        return Err(items
            .into_iter()
            .map(|item| match item {
                Item::Failed(failure) => failure,
                Item::Image { .. } => Code::ReplyTooLarge.into(),
            })
            .collect());
    }
    reply.content[0] = ContentPart::text(text(&items, why));
    match serde_json::to_vec(&reply) {
        Ok(bytes)
            if bytes.len() <= limit
                && result::model_visible_bytes(&reply) <= result::MAX_MODEL_VISIBLE_BYTES
                && result::validate(&reply).is_ok() =>
        {
            Ok(Delivered {
                reply: bytes,
                artifact_ids,
            })
        }
        // A serving limit must fit the largest possible text-only reply.
        _ => Err(items
            .into_iter()
            .map(|item| match item {
                Item::Failed(failure) => failure,
                Item::Image { .. } => Code::InternalError.into(),
            })
            .collect()),
    }
}

fn legacy_text(
    items: Vec<Item>,
    why: Option<ReplyOnly>,
    limit: usize,
) -> Result<Delivered, Vec<PositionFailure>> {
    let artifact_ids: Vec<_> = items
        .iter()
        .filter_map(|item| match item {
            Item::Image { id, .. } => id.clone(),
            _ => None,
        })
        .collect();
    let text = format!(
        "The images are in the Alfonso's artifacts.\n{}",
        text(&items, why)
    );
    let bytes = serde_json::to_vec(&text).ok().filter(|reply| {
        !artifact_ids.is_empty()
            && text.len() <= result::MAX_MODEL_VISIBLE_BYTES
            && reply.len() <= limit.min(super::release::REPLY_BODY_MAX)
    });
    if let Some(reply) = bytes {
        return Ok(Delivered {
            reply,
            artifact_ids,
        });
    }
    Err(items
        .into_iter()
        .map(|item| match item {
            Item::Failed(failure) => failure,
            Item::Image { .. } => Code::InternalError.into(),
        })
        .collect())
}
