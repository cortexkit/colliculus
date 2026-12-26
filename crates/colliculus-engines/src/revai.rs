use crate::{
    batch_transcription::{self as batch, Transport},
    engine::{
        common::{self, Outcome},
        polled::{self, Miss, Reference},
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

    fn time_limit(&self, request: &EngineRequest) -> Option<Duration> {
        Some(polled::transcription_limit(request.decoded_duration_ms))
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
        let vendor_job = request.vendor_job.as_ref();
        let mut vendor_id = None;
        let result = async {
            let (job, first) = match Reference::load(vendor_job, &credential)? {
                Some(job) => (job, None),
                None => {
                    let url = batch::api_url(&request.url)?;
                    let reply = self
                        .0
                        .json(Method::POST, &url, &credential, Some(form), StatusCode::OK)
                        .await?;
                    let id = reply["id"]
                        .as_str()
                        .ok_or_else(|| batch::failure(Outcome::MalformedReply))?
                        .to_owned();
                    let job = batch::job_url(url, &id, &credential)?;
                    (Reference::new(id, job.into()), Some(reply))
                }
            };
            vendor_id.clone_from(&job.id);
            job.save(vendor_job, credential.expose());

            // Rev AI answers 409 to a DELETE while the job is in progress, so there is
            // no cancel.
            let url = batch::api_url(&job.ask)?;
            polled::until_over(
                self.0.poll_interval,
                polled::QUESTION,
                None,
                first,
                || {
                    self.0
                        .json(Method::GET, &url, &credential, None, StatusCode::OK)
                },
                |reply: Value| match reply["status"].as_str() {
                    Some("in_progress") => Ok(None),
                    Some("transcribed") => Ok(Some(())),
                    Some("failed") => Err(Miss::over(failed_job(&reply))),
                    _ => Err(batch::failure(Outcome::MalformedReply).into()),
                },
            )
            .await?;
            let transcript = batch::transcript_url(url);
            polled::answer(self.0.poll_interval, self.0.timeout, || {
                self.0.transcript(&transcript, &credential)
            })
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
