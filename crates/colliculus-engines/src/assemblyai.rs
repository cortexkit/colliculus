//! AssemblyAI's prerecorded upload, submit and poll API.

use crate::{
    batch_transcription::{self as batch, Transport},
    engine::{
        common::{self, Outcome},
        Engine, EngineCredential, EngineFailure, EngineReport, EngineRequest,
    },
    rows::{price_selectors, Family},
};
use async_trait::async_trait;
use cortexkit_role_media::{bias::BiasTerm, errors::Refusal};
use reqwest::{header::CONTENT_TYPE, Method, Url};
use serde_json::{json, Value};
use std::time::Duration;

const UPLOAD_HOSTS: &[&str] = &["cdn.assemblyai.com"];
const NEGATIVE_BALANCE: &str =
    "Your current account balance is negative. Please top up to continue using the API.";
const MAX_KEYTERMS: usize = 1000;
const MAX_WORDS_PER_KEYTERM: usize = 6;

pub struct AssemblyAi {
    api: Transport,
}

impl Default for AssemblyAi {
    fn default() -> Self {
        Self::new()
    }
}

impl AssemblyAi {
    pub fn new() -> Self {
        Self {
            api: Transport::new(),
        }
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.api.timeout = timeout;
        self
    }

    async fn transcribe(
        &self,
        submit: Url,
        media: Vec<u8>,
        mut body: Value,
        credential: &EngineCredential,
        vendor_id: &mut Option<String>,
    ) -> Result<Value, EngineFailure> {
        let malformed = || batch::failure(Outcome::MalformedReply);
        let mut upload = submit.clone();
        upload
            .path_segments_mut()
            .map_err(|_| malformed())?
            .pop()
            .push("upload");
        let uploaded = self
            .api
            .json_reply(
                Method::POST,
                &upload,
                credential,
                |builder| {
                    builder
                        .header(CONTENT_TYPE, "application/octet-stream")
                        .body(media)
                },
                is_billing,
            )
            .await?;
        let audio_url = uploaded["upload_url"].as_str().ok_or_else(malformed)?;
        let url = Url::parse(audio_url).map_err(|_| malformed())?;
        if !batch::is_https(&url)
            || url.port().is_some()
            || !url
                .host_str()
                .is_some_and(|host| UPLOAD_HOSTS.contains(&host))
        {
            return Err(malformed());
        }
        // The CDN reference is for AssemblyAI to fetch, never for this client to call.
        body["audio_url"] = json!(url.as_str());
        let ticket = self
            .api
            .json_reply(
                Method::POST,
                &submit,
                credential,
                |b| b.json(&body),
                is_billing,
            )
            .await?;
        let id = ticket["id"]
            .as_str()
            .and_then(|id| batch::safe_id(id, credential))
            .ok_or_else(malformed)?;
        *vendor_id = Some(id.to_owned());
        let mut poll = submit;
        poll.path_segments_mut().map_err(|_| malformed())?.push(id);

        // DELETE removes stored results; it is not a documented in-flight cancel.
        let mut reply = ticket;
        loop {
            match reply["status"].as_str() {
                Some("queued" | "processing") => tokio::time::sleep(self.api.poll_interval).await,
                Some("completed") => return Ok(reply),
                Some("error") => return Err(batch::failure(Outcome::Refused)),
                _ => return Err(malformed()),
            }
            reply = self
                .api
                .json_reply(Method::GET, &poll, credential, |b| b, is_billing)
                .await?;
        }
    }
}

#[async_trait]
impl Engine for AssemblyAi {
    async fn decoded_duration_ms(&self, request: &EngineRequest) -> Result<u64, Refusal> {
        Ok(request.decoded_duration_ms)
    }

    async fn run(&self, request: EngineRequest) -> Result<EngineReport, Refusal> {
        let input = common::input(&request)?;
        let submit = Url::parse(&request.url).map_err(|_| common::invalid_input())?;
        let credential = request
            .credential
            .as_ref()
            .ok_or_else(common::invalid_input)?;
        let mut body = json!({"speech_models":[request.request.model]});
        if let Some(language) = &input.language {
            body["language_code"] = json!(language_code(language));
        }
        let terms = keyterms(&request.terms);
        let sent = terms.len();
        if sent != 0 {
            body["keyterms_prompt"] = json!(terms);
        }
        let duration = request.decoded_duration_ms;
        let mut id = None;
        let reply = tokio::time::timeout(
            self.api.timeout,
            self.transcribe(submit, request.media, body, credential, &mut id),
        )
        .await
        .unwrap_or_else(|_| Err(batch::failure(Outcome::Unavailable)));
        let mut report = match reply {
            Ok(reply) => batch::report_json(
                reply["text"].as_str(),
                id,
                duration,
                sent,
                request.terms.len(),
            ),
            Err(error) => EngineReport::new(Err(error), None, id, duration),
        };
        report.selectors = price_selectors(
            Family::Assemblyai,
            &request.request.input,
            &request.terms[..sent],
        );
        Ok(report)
    }
}

fn is_billing(status: u16, body: &Value) -> bool {
    status == 400 && body["error"] == NEGATIVE_BALANCE
}

fn language_code(language: &str) -> String {
    let language = language.to_ascii_lowercase();
    // The API uses underscores for English locales and lists British English as en_uk.
    match language.as_str() {
        "en-au" => "en_au",
        "en-gb" => "en_uk",
        "en-us" => "en_us",
        _ => language.split('-').next().unwrap_or(&language),
    }
    .into()
}

fn keyterms(terms: &[BiasTerm]) -> Vec<&str> {
    terms
        .iter()
        .take(MAX_KEYTERMS)
        .take_while(|term| {
            term.text
                .split_whitespace()
                .take(MAX_WORDS_PER_KEYTERM + 1)
                .count()
                <= MAX_WORDS_PER_KEYTERM
        })
        .map(|term| term.text.as_str())
        .collect()
}

#[cfg(test)]
mod tests;
