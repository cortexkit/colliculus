use crate::{
    batch_transcription::{self as batch, Transport},
    engine::{
        common::{self, Outcome},
        polled::{self, Miss, Reference},
        CancelSlot, Engine, EngineReport, EngineRequest,
    },
};
use async_trait::async_trait;
use cortexkit_role_media::{bias::BiasApplied, errors::Refusal};
use reqwest::{multipart, Method, StatusCode};
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};

const MAX_PHRASES: usize = 20_000;

#[derive(Clone)]
pub struct Speechmatics(pub(crate) Transport);

impl Default for Speechmatics {
    fn default() -> Self {
        Self::new()
    }
}

impl Speechmatics {
    pub fn new() -> Self {
        Self(Transport::new())
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.0.timeout = timeout;
        self
    }
}

#[async_trait]
impl Engine for Speechmatics {
    async fn decoded_duration_ms(&self, request: &EngineRequest) -> Result<u64, Refusal> {
        Ok(request.decoded_duration_ms)
    }

    fn time_limit(&self, request: &EngineRequest) -> Option<Duration> {
        Some(polled::transcription_limit(request.decoded_duration_ms))
    }

    async fn run(&self, request: EngineRequest) -> Result<EngineReport, Refusal> {
        self.run_with_cancel(request, &CancelSlot::default()).await
    }

    async fn run_with_cancel(
        &self,
        request: EngineRequest,
        cancel: &CancelSlot,
    ) -> Result<EngineReport, Refusal> {
        let input = common::input(&request)?;
        let mut config = json!({
            "model": request.request.model,
            "language": common::language(input).as_deref().unwrap_or("auto"),
        });
        let vocab: Vec<_> = request
            .terms
            .iter()
            .filter(|term| {
                let words = || term.text.split_whitespace();
                (1..=6).contains(&words().take(7).count())
                    && words().all(|word| word.chars().count() <= 4_000)
            })
            .take(MAX_PHRASES)
            .map(|term| json!({"content": term.text}))
            .collect();
        let bias = BiasApplied::new(vocab.len(), request.terms.len() - vocab.len(), false);
        if !vocab.is_empty() {
            config["additional_vocab"] = Value::Array(vocab);
        }
        let config = json!({"type": "transcription", "transcription_config": config});
        let mime = input.audio.mime.clone();
        let form = multipart::Form::new()
            .text("config", config.to_string())
            .part("data_file", batch::audio_part(&mime, request.media)?);
        let credential = Arc::new(batch::credential(request.credential)?);
        let vendor_job = request.vendor_job.as_ref();
        let mut vendor_id = None;
        let result = async {
            let job = match Reference::load(vendor_job, &credential)? {
                Some(job) => job,
                None => {
                    let url = batch::api_url(&request.url)?;
                    let status = self
                        .0
                        .json(
                            Method::POST,
                            &url,
                            &credential,
                            Some(form),
                            StatusCode::CREATED,
                        )
                        .await?;
                    let id = status["id"]
                        .as_str()
                        .ok_or_else(|| batch::failure(Outcome::MalformedReply))?
                        .to_owned();
                    let job = batch::job_url(url, &id, &credential)?;
                    Reference::new(id, job.into())
                }
            };
            vendor_id.clone_from(&job.id);
            let url = batch::api_url(&job.ask)?;
            let mut abort = url.clone();
            abort.query_pairs_mut().append_pair("force", "true");
            let transport = self.0.clone();
            let cancel_credential = credential.clone();
            cancel.register(async move { transport.cancel(&abort, &cancel_credential).await });
            job.save(vendor_job, credential.expose());

            polled::until_over(
                self.0.poll_interval,
                polled::QUESTION,
                Some(cancel),
                None,
                || {
                    self.0
                        .json(Method::GET, &url, &credential, None, StatusCode::OK)
                },
                |reply: Value| match reply.pointer("/job/status").and_then(Value::as_str) {
                    Some("running") => Ok(None),
                    Some("done") => Ok(Some(())),
                    Some("rejected" | "deleted" | "expired") => {
                        Err(Miss::over(batch::failure(Outcome::Refused)))
                    }
                    _ => Err(batch::failure(Outcome::MalformedReply).into()),
                },
            )
            .await?;
            let mut transcript = batch::transcript_url(url);
            transcript.query_pairs_mut().append_pair("format", "txt");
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
