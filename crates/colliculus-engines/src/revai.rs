use crate::{
    batch_transcription::{self as batch, Transport},
    engine::{
        common::{self, Outcome},
        Engine, EngineReport, EngineRequest,
    },
};
use async_trait::async_trait;
use cortexkit_role_media::{
    bias::BiasApplied,
    errors::{Refusal, RefusalClass, RefusalDetail},
};
use reqwest::{multipart, Method, StatusCode};
use serde_json::{json, Value};
use std::time::Duration;

const MAX_ENGLISH_PHRASES: usize = 6_000;
const MAX_OTHER_PHRASES: usize = 1_000;

pub struct RevAi(pub(crate) Transport);

impl Default for RevAi {
    fn default() -> Self {
        Self::new()
    }
}

impl RevAi {
    pub fn new() -> Self {
        Self(Transport::new())
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.0.timeout = timeout;
        self
    }
}

fn failed_job(reply: &Value) -> crate::engine::EngineFailure {
    match reply["failure"].as_str() {
        Some(code @ ("insufficient_balance" | "invoicing_limit_exceeded")) => common::failure(
            Outcome::Billing,
            Some(code.into()),
            None,
            common::TRANSCRIPTION_FAILURE,
        ),
        _ => batch::failure(Outcome::Refused),
    }
}

fn allowed_phrase(phrase: &str, english: bool) -> bool {
    let words = || phrase.split_whitespace();
    words().take(13).count() <= 12
        && words().all(|word| word.chars().count() <= 34)
        && phrase.chars().any(|c| {
            if english {
                c.is_ascii_alphabetic()
            } else {
                c.is_alphabetic()
            }
        })
        && !phrase
            .chars()
            .any(|c| c.is_numeric() || c.is_control() || (english && !c.is_ascii()))
}

#[async_trait]
impl Engine for RevAi {
    async fn decoded_duration_ms(&self, request: &EngineRequest) -> Result<u64, Refusal> {
        Ok(request.decoded_duration_ms)
    }

    async fn run(&self, request: EngineRequest) -> Result<EngineReport, Refusal> {
        let input = common::input(&request)?;
        let language = match input
            .language
            .as_ref()
            .map(|language| language.to_ascii_lowercase())
            .as_deref()
        {
            Some(tag @ ("en-us" | "en-gb")) => tag.to_owned(),
            _ => common::language(input).unwrap_or_else(|| "en".into()),
        };
        if language == "te" && request.decoded_duration_ms > 6 * 60 * 60 * 1_000 {
            return Err(Refusal::new(
                "input_too_large".into(),
                "Rev AI limits Telugu audio to six hours".into(),
                RefusalDetail::new(RefusalClass::Permanent)
                    .with_members([("field".into(), json!("input.audio"))].into()),
            ));
        }
        let english = matches!(language.as_str(), "en" | "en-us" | "en-gb");
        let max_phrases = if english {
            MAX_ENGLISH_PHRASES
        } else {
            MAX_OTHER_PHRASES
        };
        let phrases: Vec<_> = request
            .terms
            .iter()
            .filter(|term| allowed_phrase(&term.text, english))
            .take(max_phrases)
            .map(|term| &term.text)
            .collect();
        let bias = BiasApplied::new(phrases.len(), request.terms.len() - phrases.len(), false);
        let mut options = json!({"transcriber": request.request.model, "language": language});
        if !phrases.is_empty() {
            options["custom_vocabularies"] = json!([{"phrases": phrases}]);
        }
        let mime = input.audio.mime.clone();
        let form = multipart::Form::new()
            .text("options", options.to_string())
            .part("media", batch::audio_part(&mime, request.media)?);
        let credential = batch::credential(request.credential)?;
        let mut vendor_id = None;
        let result = async {
            let url = batch::submit_url(&request.url)?;
            let mut reply = self
                .0
                .json(Method::POST, &url, &credential, Some(form), StatusCode::OK)
                .await?;
            let id = reply["id"]
                .as_str()
                .ok_or_else(|| batch::failure(Outcome::MalformedReply))?;
            let job = batch::job_url(url, id, &credential)?;
            vendor_id = Some(id.to_owned());

            // Rev AI only deletes terminal jobs; DELETE is not in-flight cancellation.
            loop {
                match reply["status"].as_str() {
                    Some("in_progress") => (),
                    Some("transcribed") => break,
                    Some("failed") => return Err(failed_job(&reply)),
                    _ => return Err(batch::failure(Outcome::MalformedReply)),
                }
                tokio::time::sleep(self.0.poll_interval).await;
                reply = self
                    .0
                    .json(Method::GET, &job, &credential, None, StatusCode::OK)
                    .await?;
            }
            self.0
                .transcript(&batch::transcript_url(job), &credential)
                .await
        }
        .await;
        Ok(batch::report_text(
            result,
            request.decoded_duration_ms,
            vendor_id,
            bias,
        ))
    }
}
