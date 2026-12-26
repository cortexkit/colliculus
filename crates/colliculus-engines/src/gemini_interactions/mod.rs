//! Transcription and video generation through Gemini Interactions.

use crate::{
    engine::{
        common::{self, Outcome},
        http::{self, Collected},
        polled::{self, Miss, Reference},
        visual::{mute_mp4, video_output},
        CancelError, CancelSlot, Engine, EngineFailure, EngineReport, EngineRequest,
    },
    gemini,
};
use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_media::{
    errors::{Refusal, RefusalClass, RefusalDetail},
    jobs::JobInput,
    usage::Measurement,
};
use reqwest::{
    header::{HeaderMap, HeaderName, CONTENT_LENGTH},
    Client, RequestBuilder, Url,
};
use serde_json::{json, Value};
use std::time::Duration;

const FAILURE: &str = "video provider did not return usable video";

mod transcribe;

pub struct GeminiInteractions {
    client: Client,
    timeout: Duration,
    poll_interval: Duration,
}

impl Default for GeminiInteractions {
    fn default() -> Self {
        Self::new()
    }
}

impl GeminiInteractions {
    pub fn new() -> Self {
        Self {
            client: http::client(),
            timeout: Duration::from_secs(300),
            poll_interval: Duration::from_secs(5),
        }
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn with_poll_interval(mut self, interval: Duration) -> Self {
        self.poll_interval = interval;
        self
    }

    fn body(request: &EngineRequest) -> Result<Value, Refusal> {
        let JobInput::Video(input) = &request.request.input else {
            return Err(invalid_input());
        };
        let resolution = input.resolution.as_deref().unwrap_or("720p");
        let aspect_ratio = input.aspect_ratio.as_deref().unwrap_or("16:9");
        if input.format.as_deref().unwrap_or("video/mp4") != "video/mp4"
            || !matches!(resolution, "360p" | "720p" | "1080p" | "4k")
            || !matches!(aspect_ratio, "16:9" | "9:16")
            || input.references.as_ref().is_some_and(|r| !r.is_empty())
        {
            return Err(invalid_input());
        }
        // VideoResponseFormat has no MIME selector: video output is MP4. Explicit
        // inline delivery avoids a second file-processing lifecycle for URI delivery.
        Ok(json!({
            "model": request.request.model,
            "input": input.prompt,
            "background": true,
            "response_format": {
                "type": "video", "delivery": "inline", "aspect_ratio": aspect_ratio,
                "resolution": resolution, "duration": format!("{}s", input.duration_s)
            }
        }))
    }

    fn authenticated(
        &self,
        builder: RequestBuilder,
        request: &EngineRequest,
    ) -> Result<RequestBuilder, Refusal> {
        Ok(builder.timeout(self.timeout).headers(auth(request)?))
    }

    async fn run_video(
        &self,
        request: EngineRequest,
        cancel: &CancelSlot,
    ) -> Result<EngineReport, Refusal> {
        let body = Self::body(&request)?;
        let is_silent = matches!(
            &request.request.input,
            JobInput::Video(input) if input.audio == Some(false)
        );
        let auth = auth(&request)?;
        let mut progress = Progress::default();
        let outcome = async {
            let clip = self
                .follow(&request, &body, &auth, cancel, &mut progress)
                .await?;
            let mut bytes = match clip {
                Clip::Inline(bytes) => bytes,
                Clip::At(uri) => {
                    polled::answer(self.poll_interval, self.timeout, || {
                        self.download(&uri, &auth, &request)
                    })
                    .await?
                }
            };
            // Google's model always makes sound and has no switch for it.
            let is_ready = !is_silent || mute_mp4(&mut bytes).is_some();
            is_ready
                .then(|| video_output(&bytes))
                .flatten()
                .ok_or_else(|| failure(Outcome::MalformedReply, None))
        }
        .await;
        Ok(EngineReport::new(
            outcome,
            Some(progress.measurements),
            progress.request_id.or(progress.interaction_id),
            request.decoded_duration_ms,
        ))
    }

    /// Runs one interaction, or goes on with the one that the request has saved, until
    /// it has a clip.
    async fn follow(
        &self,
        request: &EngineRequest,
        body: &Value,
        auth: &HeaderMap,
        cancel: &CancelSlot,
        progress: &mut Progress,
    ) -> Result<Clip, EngineFailure> {
        let vendor_job = request.vendor_job.as_ref();
        let key: &[u8] = match &request.credential {
            Some(credential) => credential.expose(),
            None => &[],
        };
        let saved =
            Reference::load_checked(vendor_job, key, |address| safe_uri(&request.url, address))?;
        let (job, first) = match saved {
            Some(job) => (Some(job), None),
            None => {
                let builder = self.client.post(&request.url).json(body);
                let answer = self
                    .answer(builder, auth, request, self.timeout)
                    .await
                    .map_err(|(miss, request_id)| {
                        progress.request_id = request_id;
                        miss
                    })?;
                let id = answer.body["id"].as_str().filter(|id| valid_id(id));
                let job = id.map(|id| {
                    // Appending to the complete create URL preserves its path
                    // prefix; URL::join would discard it for an absolute path.
                    let ask = format!("{}/{id}", request.url.trim_end_matches('/'));
                    Reference {
                        id: common::safe_id(id, key).map(str::to_owned),
                        result: None,
                        cancel: Some(format!("{ask}/cancel")),
                        ask,
                    }
                });
                (job, Some(answer))
            }
        };
        let mut ask = "";
        if let Some(job) = &job {
            ask = &job.ask;
            progress.interaction_id.clone_from(&job.id);
            if let Some(url) = &job.cancel {
                let builder = self
                    .client
                    .post(url)
                    .timeout(self.timeout)
                    .headers(auth.clone())
                    // Google refuses a POST that doesn't say how long it is.
                    .header(CONTENT_LENGTH, "0");
                cancel.register(send_cancel(builder));
            }
            job.save(vendor_job, key);
        }
        polled::until_over(
            self.poll_interval,
            self.timeout,
            Some(cancel),
            first,
            || self.state(ask, auth, request),
            |answer: Answer| progress.read(&request.url, answer),
        )
        .await
    }

    async fn state(
        &self,
        ask: &str,
        auth: &HeaderMap,
        request: &EngineRequest,
    ) -> Result<Answer, Miss> {
        // The last answer holds the whole clip. So the time for a question ends when
        // the answer begins, and reading it may take as long as a download.
        self.answer(self.client.get(ask), auth, request, polled::QUESTION)
            .await
            .map_err(|(miss, _)| miss)
    }

    async fn download(
        &self,
        uri: &str,
        auth: &HeaderMap,
        request: &EngineRequest,
    ) -> Result<Vec<u8>, Miss> {
        let builder = self.client.get(uri);
        self.fetch(builder, auth, request, self.timeout, http::VIDEO_BYTES)
            .await
            .map(|(_, bytes)| bytes)
            .map_err(|(miss, _)| miss)
    }

    async fn answer(
        &self,
        builder: RequestBuilder,
        auth: &HeaderMap,
        request: &EngineRequest,
        begins_within: Duration,
    ) -> Result<Answer, Failed> {
        let (request_id, bytes) = self
            .fetch(
                builder,
                auth,
                request,
                begins_within,
                http::VIDEO_JSON_BYTES,
            )
            .await?;
        match http::exact_json(bytes) {
            Some(body) => Ok(Answer { body, request_id }),
            None => Err((failure(Outcome::MalformedReply, None).into(), request_id)),
        }
    }

    /// The body of a successful reply. With it, or with what went wrong, comes
    /// Google's id for this one request.
    async fn fetch(
        &self,
        builder: RequestBuilder,
        auth: &HeaderMap,
        request: &EngineRequest,
        begins_within: Duration,
        cap: usize,
    ) -> Result<(Option<String>, Vec<u8>), Failed> {
        let builder = builder.timeout(self.timeout).headers(auth.clone());
        let Ok(Ok(response)) = tokio::time::timeout(begins_within, builder.send()).await else {
            return Err((Miss::lost(failure(Outcome::Unavailable, None)), None));
        };
        let Collected {
            status,
            headers,
            bytes,
        } = http::collect(response, cap).await;
        let request_id = http::request_id(&headers);
        let bytes = match bytes {
            Ok(bytes) => bytes,
            Err(outcome) => {
                let miss = Miss::from_body(outcome, |outcome| failure(outcome, None));
                return Err((miss, request_id));
            }
        };
        if status.is_success() {
            return Ok((request_id, bytes));
        }
        let reply = http::Reply::from_error(status, headers, bytes);
        let miss = Miss::from_status(
            status,
            &reply.headers,
            gemini::error_failure(request, &reply, FAILURE),
        )
        .with_retry_after(gemini::retry_delay_ms(&reply.body).map(Duration::from_millis));
        Err((miss, request_id))
    }
}

#[async_trait]
impl Engine for GeminiInteractions {
    async fn decoded_duration_ms(&self, request: &EngineRequest) -> Result<u64, Refusal> {
        Ok(request.decoded_duration_ms)
    }

    fn time_limit(&self, request: &EngineRequest) -> Option<Duration> {
        matches!(request.request.input, JobInput::Video(_)).then_some(polled::VIDEO_LIMIT)
    }

    async fn run(&self, request: EngineRequest) -> Result<EngineReport, Refusal> {
        self.run_with_cancel(request, &CancelSlot::default()).await
    }

    async fn run_with_cancel(
        &self,
        request: EngineRequest,
        cancel: &CancelSlot,
    ) -> Result<EngineReport, Refusal> {
        if matches!(request.request.input, JobInput::Transcribe(_)) {
            self.run_transcribe(request).await
        } else {
            self.run_video(request, cancel).await
        }
    }
}

/// What went wrong, with Google's id for the request if there was a reply.
type Failed = (Miss, Option<String>);

struct Answer {
    body: Value,
    request_id: Option<String>,
}

enum Clip {
    Inline(Vec<u8>),
    At(String),
}

/// What the answers about one interaction have told so far.
#[derive(Default)]
struct Progress {
    measurements: Vec<Measurement>,
    request_id: Option<String>,
    interaction_id: Option<String>,
}

impl Progress {
    fn read(&mut self, create_url: &str, answer: Answer) -> Result<Option<Clip>, Miss> {
        let malformed = || failure(Outcome::MalformedReply, None);
        let body = answer.body;
        self.request_id = answer.request_id.or(self.request_id.take());
        let (usage, is_malformed) = usage(&body["usage"]);
        // Poll usage is cumulative, not an additional charge per poll. A reply
        // without usage must not erase measurements from an earlier reply.
        if !body["usage"].is_null() {
            self.measurements = usage;
        }
        if let Some(id) = body.get("id") {
            let id = id
                .as_str()
                .filter(|id| valid_id(id))
                .ok_or_else(malformed)?;
            if self
                .interaction_id
                .as_ref()
                .is_some_and(|previous| previous != id)
            {
                return Err(malformed().into());
            }
            self.interaction_id = Some(id.into());
        }
        match body["status"].as_str() {
            Some("in_progress") if self.interaction_id.is_some() && !is_malformed => Ok(None),
            Some("completed") if is_malformed => Err(Miss::over(malformed())),
            Some("completed") => match clip(create_url, &body) {
                Ok(clip) => Ok(Some(clip)),
                Err(outcome) => Err(Miss::over(failure(outcome, None))),
            },
            Some(
                "failed" | "cancelled" | "incomplete" | "requires_action" | "requires_continuation",
            ) => {
                let code = common::provider_code(body.pointer("/errors/0/code"))
                    .or_else(|| common::provider_code(body.get("status")));
                Err(Miss::over(failure(Outcome::Refused, code)))
            }
            _ => Err(malformed().into()),
        }
    }
}

/// The one clip of a completed interaction.
fn clip(create_url: &str, body: &Value) -> Result<Clip, Outcome> {
    let videos: Vec<_> = body["steps"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|step| step["type"] == "model_output")
        .flat_map(|step| step["content"].as_array().into_iter().flatten())
        .filter(|content| content["type"] == "video")
        .collect();
    let video = match videos.as_slice() {
        [] => return Err(Outcome::EmptyResult),
        [video] if video["mime_type"] == "video/mp4" => video,
        _ => return Err(Outcome::MalformedReply),
    };
    let uri = match video.get("uri") {
        None => None,
        Some(uri) => Some(
            uri.as_str()
                .filter(|uri| safe_uri(create_url, uri))
                .ok_or(Outcome::MalformedReply)?,
        ),
    };
    match (video["data"].as_str(), uri) {
        (Some(data), _) => STANDARD
            .decode(data)
            .map(Clip::Inline)
            .map_err(|_| Outcome::MalformedReply),
        (None, Some(uri)) => Ok(Clip::At(uri.into())),
        (None, None) => Err(Outcome::MalformedReply),
    }
}

async fn send_cancel(request: RequestBuilder) -> Result<(), CancelError> {
    match request.send().await {
        Ok(response) if response.status().is_success() => Ok(()),
        Ok(response) => Err(CancelError::Status(response.status().as_u16())),
        Err(error) => Err(CancelError::Unavailable(crate::tls::fault(&error))),
    }
}

fn auth(request: &EngineRequest) -> Result<HeaderMap, Refusal> {
    let mut headers = HeaderMap::new();
    if let Some(credential) = &request.credential {
        let name = HeaderName::from_bytes(credential.auth.header.as_bytes())
            .map_err(|_| common::invalid_input())?;
        headers.insert(name, common::auth_header(credential)?);
    }
    Ok(headers)
}

fn invalid_input() -> Refusal {
    Refusal::new(
        "invalid_params".into(),
        "expected supported video input".into(),
        RefusalDetail::new(RefusalClass::Permanent),
    )
}

fn failure(outcome: Outcome, code: Option<String>) -> EngineFailure {
    common::failure(outcome, code, None, FAILURE)
}

fn keep_usage(
    mut report: EngineReport,
    measurements: Vec<Measurement>,
    id: Option<String>,
) -> EngineReport {
    report.measurements = Some(measurements);
    report.vendor_request_id = report.vendor_request_id.or(id);
    // Apply the vendor request ID bound even when the fallback ID came from a reply body.
    EngineReport::new(
        report.outcome,
        report.measurements,
        report.vendor_request_id,
        report.decoded_duration_ms,
    )
}

fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

fn safe_uri(create: &str, uri: &str) -> bool {
    let (Ok(create), Ok(uri)) = (Url::parse(create), Url::parse(uri)) else {
        return false;
    };
    let prefix = create
        .path()
        .rsplit_once('/')
        .map(|(prefix, _)| format!("{prefix}/"));
    uri.origin() == create.origin()
        && uri.username().is_empty()
        && uri.password().is_none()
        && uri.fragment().is_none()
        && prefix.is_some_and(|prefix| uri.path().starts_with(&prefix))
}

fn tokens(value: &Value) -> Option<u64> {
    common::quantity(value)?.parse().ok()
}

fn usage(usage: &Value) -> (Vec<Measurement>, bool) {
    let mut measurements = Vec::new();
    common::push_number(
        &mut measurements,
        &usage["total_input_tokens"],
        common::Role::Input,
        common::Unit::Token,
    );
    let mut malformed = tokens(&usage["total_output_tokens"]).is_some_and(|total| total > 0)
        && usage["output_tokens_by_modality"]
            .as_array()
            .is_none_or(|entries| entries.is_empty());
    for (modality, role) in [
        ("text", common::Role::Output),
        ("audio", common::Role::OutputAudio),
        ("image", common::Role::OutputImage),
        ("video", common::Role::OutputVideo),
    ] {
        let mut total = if modality == "text" {
            tokens(&usage["total_thought_tokens"])
        } else {
            None
        };
        for entry in usage["output_tokens_by_modality"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|entry| entry["modality"] == modality)
        {
            if let Some(count) = tokens(&entry["tokens"]) {
                match total.unwrap_or(0).checked_add(count) {
                    Some(count) => total = Some(count),
                    None => malformed = true,
                }
            }
        }
        if let Some(total) = total {
            common::push_quantity(
                &mut measurements,
                total.to_string(),
                role,
                common::Unit::Token,
            );
        }
    }
    (measurements, malformed)
}

#[cfg(test)]
mod tests;
