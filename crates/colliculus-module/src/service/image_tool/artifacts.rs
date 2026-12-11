use super::Cancel;
use crate::peers::{PeerError, PeerTransport};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use serde::Deserialize;
use serde_json::{json, Value};
use std::time::Duration;
use tokio::time::{timeout_at, Instant};

pub(super) const STORAGE_BUDGET: Duration = Duration::from_secs(60);
const STEP: Duration = Duration::from_secs(15);
// At 2 MiB raw, base64 and the JSON envelope leave room in the daemon frame.
pub(super) const INLINE_MAX: usize = 2 * 1024 * 1024;
pub(super) const ARTIFACT_ID_LEN: usize = 20;

fn valid_id(id: &str) -> bool {
    id.len() == ARTIFACT_ID_LEN
        && id.strip_prefix("art_").is_some_and(|suffix| {
            suffix
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum StoreError {
    NotLiveHead,
    Unavailable,
}

pub(super) struct Artifacts<'a> {
    route: &'a dyn PeerTransport,
    deadline: Instant,
    cancelled: &'a Cancel,
    inline_max: usize,
}

impl<'a> Artifacts<'a> {
    pub(super) fn new(
        route: &'a dyn PeerTransport,
        deadline: Instant,
        cancelled: &'a Cancel,
    ) -> Self {
        Self {
            route,
            deadline,
            cancelled,
            inline_max: INLINE_MAX,
        }
    }

    #[cfg(test)]
    pub(super) fn with_inline_max(mut self, inline_max: usize) -> Self {
        self.inline_max = inline_max;
        self
    }

    pub(super) async fn store(
        &self,
        title: &str,
        mime: &str,
        bytes: &[u8],
    ) -> Result<String, StoreError> {
        let inline = bytes.len() <= self.inline_max;
        let mut params = json!({"kind": "file", "title": title, "mime": mime});
        if inline {
            params["bytes_b64"] = STANDARD.encode(bytes).into();
        } else {
            params["size"] = bytes.len().into();
        }
        let created: Created = self.call("artifact.create", params).await?;
        let id = created.artifact_id;
        if !valid_id(&id) {
            return Err(StoreError::Unavailable);
        }
        if inline {
            return created.sealed.then_some(id).ok_or(StoreError::Unavailable);
        }

        let chunk = created
            .chunk_bytes
            .filter(|n| *n != 0)
            .ok_or(StoreError::Unavailable)?;
        for (index, bytes) in bytes.chunks(chunk).enumerate() {
            let offset = index * chunk;
            let ack: Appended = self
                .call(
                    "artifact.append",
                    json!({
                        "artifact_id": id,
                        "offset": offset,
                        "bytes_b64": STANDARD.encode(bytes),
                    }),
                )
                .await?;
            if ack.landed_offset != offset {
                return Err(StoreError::Unavailable);
            }
        }
        let sealed: Created = self
            .call("artifact.seal", json!({"artifact_id": id}))
            .await?;
        if !sealed.sealed || sealed.artifact_id != id {
            return Err(StoreError::Unavailable);
        }
        Ok(id)
    }

    async fn call<T: serde::de::DeserializeOwned>(
        &self,
        method: &str,
        params: Value,
    ) -> Result<T, StoreError> {
        let now = Instant::now();
        if self.cancelled.is_cancelled() || now >= self.deadline {
            return Err(StoreError::Unavailable);
        }
        // Once sent, wait for the bounded answer even if the caller disconnects.
        // The next operation checks cancellation again before sending anything.
        let answer = timeout_at(
            self.deadline.min(now + STEP),
            self.route.call(method, params),
        )
        .await;
        match answer {
            Ok(Ok(bytes)) => serde_json::from_slice::<Envelope<T>>(&bytes)
                .map(|wire| wire.result)
                .map_err(|_| StoreError::Unavailable),
            Ok(Err(PeerError::Refused(body)))
                if method == "artifact.create"
                    && body["code"] == "artifact_scope_agent_not_head" =>
            {
                Err(StoreError::NotLiveHead)
            }
            _ => Err(StoreError::Unavailable),
        }
    }
}

#[derive(Deserialize)]
struct Envelope<T> {
    result: T,
}

#[derive(Deserialize)]
struct Created {
    artifact_id: String,
    #[serde(default)]
    sealed: bool,
    chunk_bytes: Option<usize>,
}

#[derive(Deserialize)]
struct Appended {
    landed_offset: usize,
}

pub(super) fn title_base(prompt: &str, title: Option<&str>) -> String {
    let (source, max) = title.map_or((prompt, 60), |title| (title, 120));
    let title: String = source
        .split(|c: char| c.is_whitespace() || c.is_control())
        .filter(|word| !word.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .take(max)
        .collect();
    if title.is_empty() {
        "Image".into()
    } else {
        title
    }
}

pub(super) fn title_at(base: &str, position: usize) -> String {
    if position == 1 {
        base.into()
    } else {
        format!("{base} ({position})")
    }
}
