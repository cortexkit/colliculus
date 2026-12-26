use crate::{
    batch_transcription::{self as batch, Transport},
    engine::{
        common::{self, Outcome},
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
        let mut vendor_id = None;
        let result = async {
            let url = batch::submit_url(&request.url)?;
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
                .ok_or_else(|| batch::failure(Outcome::MalformedReply))?;
            let job = batch::job_url(url, id, &credential)?;
            vendor_id = Some(id.to_owned());

            let mut abort = job.clone();
            abort.query_pairs_mut().append_pair("force", "true");
            let transport = self.0.clone();
            let cancel_credential = credential.clone();
            cancel.register(async move { transport.cancel(&abort, &cancel_credential).await });

            loop {
                let reply = self
                    .0
                    .json(Method::GET, &job, &credential, None, StatusCode::OK)
                    .await?;
                match reply.pointer("/job/status").and_then(Value::as_str) {
                    Some("running") => tokio::time::sleep(self.0.poll_interval).await,
                    Some("done") => break,
                    Some("rejected" | "deleted" | "expired") => {
                        return Err(batch::failure(Outcome::Refused))
                    }
                    _ => return Err(batch::failure(Outcome::MalformedReply)),
                }
            }
            let mut result = batch::transcript_url(job);
            result.query_pairs_mut().append_pair("format", "txt");
            self.0.transcript(&result, &credential).await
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
