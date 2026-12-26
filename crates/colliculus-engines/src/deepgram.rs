//! Deepgram's synchronous prerecorded Listen API.

use crate::{
    batch_transcription::{self as batch, Transport},
    engine::{common, Engine, EngineReport, EngineRequest},
    rows::{price_selectors, Family},
};
use async_trait::async_trait;
use cortexkit_role_media::{bias::BiasTerm, describe::language_matches, errors::Refusal};
use reqwest::{header::CONTENT_TYPE, Method, Url};
use std::{sync::LazyLock, time::Duration};

pub(crate) const ROWS: &str = include_str!("rows/deepgram.json");
const KEYTERM_TOKEN_LIMIT: usize = 500;
static LANGUAGES: LazyLock<Vec<String>> = LazyLock::new(|| {
    crate::rows::parse_rows(&[ROWS]).expect("Deepgram row must parse")[0]
        .engine
        .languages
        .clone()
        .expect("Deepgram row must declare languages")
});

pub struct Deepgram(Transport);

impl Default for Deepgram {
    fn default() -> Self {
        Self::new()
    }
}

impl Deepgram {
    pub fn new() -> Self {
        Self(Transport::new())
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.0.timeout = timeout;
        self
    }
}

#[async_trait]
impl Engine for Deepgram {
    async fn decoded_duration_ms(&self, request: &EngineRequest) -> Result<u64, Refusal> {
        Ok(request.decoded_duration_ms)
    }

    async fn run(&self, request: EngineRequest) -> Result<EngineReport, Refusal> {
        let input = common::input(&request)?;
        let mime = input.audio.mime.clone();
        let credential = request
            .credential
            .as_ref()
            .ok_or_else(common::invalid_input)?;
        let mut url = Url::parse(&request.url).map_err(|_| common::invalid_input())?;
        let language = input.language.as_deref().map(language_code).transpose()?;
        let sent = keyterms(&request.terms);
        let selectors = price_selectors(Family::Deepgram, &request.request.input, &request.terms);
        {
            let mut query = url.query_pairs_mut();
            query.append_pair("model", &request.request.model);
            if let Some(language) = language {
                query.append_pair("language", language);
            }
            for term in &request.terms[..sent] {
                query.append_pair("keyterm", &term.text);
            }
        }
        let duration = request.decoded_duration_ms;
        let reply = self
            .0
            .json_reply(
                Method::POST,
                &url,
                credential,
                |builder| builder.header(CONTENT_TYPE, mime).body(request.media),
                |status, _| status == 402,
            )
            .await;
        let mut report = match reply {
            Ok(body) => {
                let id = body
                    .pointer("/metadata/request_id")
                    .and_then(|v| v.as_str())
                    .and_then(|id| common::safe_id(id, credential.expose()));
                batch::report_json(
                    body.pointer("/results/channels/0/alternatives/0/transcript")
                        .and_then(|v| v.as_str()),
                    id.map(str::to_owned),
                    duration,
                    sent,
                    request.terms.len(),
                )
            }
            Err(miss) => EngineReport::new(Err(miss.into()), None, None, duration),
        };
        report.selectors = selectors;
        Ok(report)
    }
}

pub(crate) fn language_code(language: &str) -> Result<&'static str, Refusal> {
    // Prefer a documented locale over its base language when both match.
    LANGUAGES
        .iter()
        .filter(|code| language_matches(code, language))
        .max_by_key(|code| code.len())
        .map(String::as_str)
        .ok_or_else(common::invalid_input)
}

fn keyterms(terms: &[BiasTerm]) -> usize {
    let mut remaining = KEYTERM_TOKEN_LIMIT;
    terms
        .iter()
        .take_while(|term| {
            // Deepgram doesn't publish its tokenizer. Budget one token per UTF-8
            // byte plus a separator per term, rather than treating a phrase as one token.
            let cost = term.text.len().saturating_add(1);
            if cost > remaining {
                return false;
            }
            remaining -= cost;
            true
        })
        .count()
}

#[cfg(test)]
mod tests;
