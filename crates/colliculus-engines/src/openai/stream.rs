//! OpenAI's transcription-only realtime session over a catalog-derived WebSocket.

use std::{collections::VecDeque, time::Duration};

use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use futures_util::{FutureExt, SinkExt, StreamExt};
use reqwest::Url;
use tokio::{net::TcpStream, time::Instant};
use tokio_tungstenite::{
    connect_async_tls_with_config,
    tungstenite::{client::IntoClientRequest, Message},
    MaybeTlsStream, WebSocketStream,
};

use crate::{
    engine::{
        stream::{
            StreamEngine, StreamEngineReport, StreamEngineRequest, StreamSession, StreamUpdate,
        },
        ClassifiedOutcome as Outcome, EngineFailure,
    },
    tls,
};

use super::{common, OpenAi};

mod state;
#[cfg(test)]
mod tests;
pub(super) mod usage;

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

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
        return failure(Outcome::Unavailable, None);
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
            let (mut socket, _) = connect_async_tls_with_config(
                handshake,
                None,
                false,
                Some(tls::websocket_connector()),
            )
            .await
            .map_err(|error| {
                tracing::warn!(
                    cause = %connect_cause(&error),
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
        tokio::time::timeout(self.timeout, open)
            .await
            .map_err(|_| {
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
                return common::exact_json(text.as_bytes())
                    .map_err(|_| failure(Outcome::MalformedReply, None))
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
    fn drain_ready(&mut self) -> Result<(), EngineFailure> {
        // Process acknowledgements already buffered on the socket before deciding
        // whether any appended audio remains. Never wait for another vendor frame.
        for _ in 0..1024 {
            if self
                .end_deadline
                .is_some_and(|deadline| Instant::now() >= deadline)
            {
                return Err(failure(Outcome::Unavailable, None));
            }
            let Some(frame) = read_frame(&mut self.socket).now_or_never() else {
                return Ok(());
            };
            self.state.ingest(frame?, &mut self.updates)?;
        }
        // A continuously readable peer must not keep end_input draining forever.
        Err(failure(Outcome::Unavailable, None))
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
            serde_json::json!({"type":"input_audio_buffer.append","audio":STANDARD.encode(audio)})
                .to_string(),
        )
        .await?;
        self.state.dirty = true;
        Ok(())
    }

    async fn end_input(&mut self) -> Result<(), EngineFailure> {
        if self.end_deadline.is_none() {
            self.end_deadline = Some(Instant::now() + self.timeout);
            if let Err(error) = self.drain_ready() {
                self.state.failure = Some(error.clone());
                return Err(error);
            }
            if self.state.dirty && self.state.failure.is_none() {
                self.write(r#"{"type":"input_audio_buffer.commit"}"#.into())
                    .await?;
                self.state.awaiting_commit = true;
            }
        }
        Ok(())
    }

    async fn next_update(&mut self) -> Option<StreamUpdate> {
        if self.finished {
            return None;
        }
        loop {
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
