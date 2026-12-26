//! OpenAI's transcription-only realtime session over a catalog-derived WebSocket.

use std::{collections::VecDeque, time::Duration};

use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use futures_util::{SinkExt, StreamExt};
use reqwest::Url;
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::{client::IntoClientRequest, Message};

use crate::{
    engine::{
        http,
        stream::{
            StreamEngine, StreamEngineReport, StreamEngineRequest, StreamSession, StreamUpdate,
        },
        ClassifiedOutcome as Outcome, EngineFailure,
    },
    tls::{self, Socket},
};

use super::{common, OpenAi};

mod state;
use state::{Input, AUDIO_ID, COMMIT_ID};
#[cfg(test)]
mod tests;
pub(super) mod usage;

pub const SESSION_MODEL: &str = "gpt-realtime-2.1";
pub const SETUP: &str = r#"{"type":"session.update","session":{"type":"realtime","model":"gpt-realtime-2.1","audio":{"input":{"transcription":{"model":"gpt-live-transcribe"},"turn_detection":{"type":"server_vad","create_response":false,"interrupt_response":false}}}}}"#;

/// Keep the catalog's path prefix and port; local HTTP fakes use plain WebSockets.
pub fn websocket_url(base: &str) -> Result<String, EngineFailure> {
    let mut url = Url::parse(base).map_err(|_| failure(Outcome::MalformedReply, None))?;
    if !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(failure(Outcome::MalformedReply, None));
    }
    let scheme = match url.scheme() {
        "https" => "wss",
        "http" => "ws",
        _ => return Err(failure(Outcome::MalformedReply, None)),
    };
    url.set_scheme(scheme)
        .map_err(|_| failure(Outcome::MalformedReply, None))?;
    url.set_path(&format!("{}/realtime", url.path().trim_end_matches('/')));
    url.query_pairs_mut().append_pair("model", SESSION_MODEL);
    Ok(url.into())
}

fn failure(outcome: Outcome, code: Option<String>) -> EngineFailure {
    common::failure(
        outcome,
        code,
        None,
        "realtime transcription provider failed",
    )
}

fn event_failure(code: Option<String>) -> EngineFailure {
    failure(
        super::realtime_error_outcome(code.as_deref()).unwrap_or(Outcome::Refused),
        code,
    )
}

fn connect_failure(
    error: &tokio_tungstenite::tungstenite::Error,
    rule: &crate::engine::InvalidKeyRule,
) -> EngineFailure {
    use tokio_tungstenite::tungstenite::Error;
    let Error::Http(response) = error else {
        return tls::no_connection(error, failure(Outcome::Unavailable, None));
    };
    let body = response
        .body()
        .as_deref()
        .and_then(|bytes| serde_json::from_slice(bytes).ok())
        .unwrap_or(serde_json::Value::Null);
    let code = common::provider_code(body.pointer("/error/code"));
    let status = response.status().as_u16();
    let hint = response
        .headers()
        .get("retry-after")
        .and_then(|value| value.to_str().ok())
        .and_then(common::seconds_to_ms);
    common::failure(
        super::error_outcome(
            status,
            code.as_deref(),
            rule.matches(status, &body, status == 401),
        ),
        code,
        hint,
        "realtime transcription provider failed",
    )
}

/// Why a vendor connection failed, for the log only. It names the error kind
/// and, for an HTTP refusal, its status, never the request: the handshake
/// carries the provider key.
fn connect_cause(error: &tokio_tungstenite::tungstenite::Error) -> String {
    use tokio_tungstenite::tungstenite::Error;
    match error {
        Error::Http(response) => format!("http {}", response.status().as_u16()),
        Error::Io(error) => format!("io {:?}", error.kind()),
        Error::Tls(_) => "tls".into(),
        Error::Url(_) => "url".into(),
        Error::HttpFormat(_) => "http_format".into(),
        Error::Protocol(_) => "protocol".into(),
        Error::ConnectionClosed | Error::AlreadyClosed => "closed".into(),
        _ => "other".into(),
    }
}

#[async_trait]
impl StreamEngine for OpenAi {
    async fn open(
        &self,
        request: StreamEngineRequest,
    ) -> Result<Box<dyn StreamSession>, EngineFailure> {
        let deadline = Instant::now() + self.timeout;
        let open = async {
            let mut handshake = websocket_url(&request.base_url)?
                .into_client_request()
                .map_err(|_| failure(Outcome::MalformedReply, None))?;
            let header = common::auth_header(&request.credential)
                .map_err(|_| failure(Outcome::Refused, None))?;
            // The vault's credential descriptor names the header, as for the HTTP endpoints.
            let name = tokio_tungstenite::tungstenite::http::HeaderName::from_bytes(
                request.credential.auth.header.as_bytes(),
            )
            .map_err(|_| failure(Outcome::Refused, None))?;
            handshake.headers_mut().insert(name, header);
            let (mut socket, _) = tls::websocket(handshake, None, Some(deadline))
                .await
                .map_err(|error| {
                    tracing::warn!(
                        cause = %connect_cause(&error),
                        reason = tls::fault(&error).map(|fault| fault.as_str()),
                        "realtime transcription connect failed"
                    );
                    connect_failure(&error, &request.credential.invalid_key)
                })?;
            socket
                .send(Message::text(SETUP))
                .await
                .map_err(|_| failure(Outcome::Unavailable, None))?;
            loop {
                let frame = read_frame(&mut socket).await?;
                match frame["type"].as_str() {
                    Some("session.updated") => {
                        return Ok(Box::new(Session {
                            socket,
                            timeout: self.timeout,
                            state: state::State::default(),
                            updates: VecDeque::new(),
                            end_deadline: None,
                            finished: false,
                        }) as Box<dyn StreamSession>)
                    }
                    Some("error") => {
                        return Err(event_failure(common::provider_code(
                            frame.pointer("/error/code"),
                        )))
                    }
                    _ => {}
                }
            }
        };
        tokio::time::timeout_at(deadline, open).await.map_err(|_| {
            tracing::warn!(
                timeout_ms = self.timeout.as_millis() as u64,
                "realtime transcription open timed out"
            );
            failure(Outcome::Unavailable, None)
        })?
    }
}

async fn read_frame(socket: &mut Socket) -> Result<serde_json::Value, EngineFailure> {
    loop {
        match socket.next().await {
            Some(Ok(Message::Text(text))) => {
                return http::exact_json(text).ok_or_else(|| failure(Outcome::MalformedReply, None))
            }
            Some(Ok(Message::Close(frame))) => {
                tracing::warn!(
                    close_code = frame.as_ref().map(|frame| u16::from(frame.code)),
                    "realtime transcription connection closed by the provider"
                );
                return Err(failure(Outcome::Unavailable, None));
            }
            None | Some(Err(_)) => {
                tracing::warn!("realtime transcription connection lost");
                return Err(failure(Outcome::Unavailable, None));
            }
            Some(Ok(Message::Ping(_) | Message::Pong(_))) => {
                socket
                    .flush()
                    .await
                    .map_err(|_| failure(Outcome::Unavailable, None))?;
            }
            _ => return Err(failure(Outcome::MalformedReply, None)),
        }
    }
}

struct Session {
    socket: Socket,
    timeout: Duration,
    state: state::State,
    updates: VecDeque<StreamUpdate>,
    end_deadline: Option<Instant>,
    finished: bool,
}

impl Session {
    /// Sends the commit that is due at the end of the input, if one is. A caller
    /// may drop this while it waits: the commit is then sent again, which costs
    /// the provider one more answer that the buffer is empty.
    async fn commit_due(&mut self) -> Result<(), EngineFailure> {
        if self.state.input == Input::CommitDue && self.state.failure.is_none() {
            self.write(
                serde_json::json!({"type":"input_audio_buffer.commit","event_id":COMMIT_ID})
                    .to_string(),
            )
            .await?;
            self.state.input = Input::Committing;
        }
        Ok(())
    }

    async fn write(&mut self, frame: String) -> Result<(), EngineFailure> {
        let deadline = self
            .end_deadline
            .unwrap_or_else(|| Instant::now() + self.timeout);
        let result =
            tokio::time::timeout_at(deadline, self.socket.send(Message::text(frame))).await;
        match result {
            Ok(Ok(())) => Ok(()),
            _ => {
                let error = failure(Outcome::Unavailable, None);
                self.state.failure = Some(error.clone());
                Err(error)
            }
        }
    }
}

#[async_trait]
impl StreamSession for Session {
    async fn append_audio(&mut self, audio: &[u8]) -> Result<(), EngineFailure> {
        if self.end_deadline.is_some() || self.state.failure.is_some() || self.finished {
            return Err(failure(Outcome::Refused, None));
        }
        if audio.is_empty() {
            return Ok(());
        }
        self.write(
            serde_json::json!({"type":"input_audio_buffer.append","event_id":AUDIO_ID,"audio":STANDARD.encode(audio)})
                .to_string(),
        )
        .await?;
        self.state.input = Input::Open;
        Ok(())
    }

    async fn end_input(&mut self) -> Result<(), EngineFailure> {
        if self.end_deadline.is_none() {
            self.end_deadline = Some(Instant::now() + self.timeout);
            self.state.input = match self.state.input {
                Input::Unused => Input::Empty,
                _ => Input::CommitDue,
            };
        }
        self.commit_due().await
    }

    async fn next_update(&mut self) -> Option<StreamUpdate> {
        if self.finished {
            return None;
        }
        loop {
            // A write that fails has recorded its failure, which ends the stream
            // below, after the updates that came before it.
            let _ = self.commit_due().await;
            if let Some(update) = self.updates.pop_front() {
                return Some(update);
            }
            if self.state.failure.is_some() || self.end_deadline.is_some() && self.state.drained() {
                if self.state.failure.is_none() && self.state.segments.is_empty() {
                    self.state.failure = Some(failure(Outcome::EmptyResult, None));
                }
                self.finished = true;
                return Some(StreamUpdate::Finished(self.report()));
            }
            let frame = match self.end_deadline {
                // Checked by itself, too: a provider that always has something to
                // say would otherwise win against the time limit every time.
                Some(deadline) if Instant::now() >= deadline => {
                    Err(failure(Outcome::Unavailable, None))
                }
                Some(deadline) => tokio::time::timeout_at(deadline, read_frame(&mut self.socket))
                    .await
                    .unwrap_or_else(|_| Err(failure(Outcome::Unavailable, None))),
                None => read_frame(&mut self.socket).await,
            };
            match frame {
                Ok(frame) => {
                    if let Err(error) = self.state.ingest(frame, &mut self.updates) {
                        self.state.failure = Some(error);
                    }
                }
                Err(error) => self.state.failure = Some(error),
            }
        }
    }

    fn report(&self) -> StreamEngineReport {
        StreamEngineReport {
            segments: self.state.segments.clone(),
            measurements: self.state.measurements.clone(),
            failure: self.state.failure.clone(),
        }
    }
}
