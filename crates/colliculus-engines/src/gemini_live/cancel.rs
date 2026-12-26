use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::{
    client::IntoClientRequest,
    protocol::{frame::coding::CloseCode, WebSocketConfig},
    Error, Message,
};
use tracing::instrument::WithSubscriber;

use super::{
    wire::{auth, endpoint, failure, status_failure, valid_interaction_id},
    CancelOutcome, GeminiLive, InteractionRequest,
};
use crate::{
    engine::{ClassifiedOutcome as Outcome, EngineFailure},
    tls,
};

const MAX_EVENT_BYTES: usize = 256 * 1024;
const ALREADY_CONNECTED: &str = "another client is already connected";

fn busy_reason(reason: &str) -> bool {
    reason.to_ascii_lowercase().contains(ALREADY_CONNECTED)
}

fn busy_error(error: &Value) -> bool {
    error["code"] == "invalid_request" && error["message"].as_str().is_some_and(busy_reason)
}

/// Google refuses a call that is over or unknown with one of these codes. Any
/// other error leaves open whether the call still runs.
fn event_failure(error: &Value) -> EngineFailure {
    failure(match error["code"].as_str() {
        Some("invalid_request" | "not_found") => Outcome::Refused,
        _ => Outcome::Unavailable,
    })
}

fn close_failure(code: Option<CloseCode>) -> EngineFailure {
    failure(match code {
        Some(
            CloseCode::Invalid
            | CloseCode::Policy
            | CloseCode::Protocol
            | CloseCode::Unsupported
            | CloseCode::Size,
        ) => Outcome::Refused,
        // The server restarts, is overloaded, has a fault of its own or gives no
        // reason. None of that says whether the call still runs.
        _ => Outcome::Unavailable,
    })
}

impl GeminiLive {
    pub(super) async fn cancel_socket(
        &self,
        request: InteractionRequest<'_>,
    ) -> Result<CancelOutcome, EngineFailure> {
        let deadline = Instant::now() + self.timeout;
        tokio::time::timeout_at(
            deadline,
            // The socket library can trace raw handshakes and peer messages.
            self.cancel_exchange(request, deadline)
                .with_subscriber(tracing::subscriber::NoSubscriber::default()),
        )
        .await
        .map_err(|_| failure(Outcome::Unavailable))?
    }

    async fn cancel_exchange(
        &self,
        request: InteractionRequest<'_>,
        deadline: Instant,
    ) -> Result<CancelOutcome, EngineFailure> {
        if !valid_interaction_id(request.interaction_id) {
            return Err(failure(Outcome::Refused));
        }
        let mut url = endpoint(
            request.base_url,
            request.credential,
            &["interactions", "live"],
        )?;
        let scheme = if url.scheme() == "https" { "wss" } else { "ws" };
        url.set_scheme(scheme)
            .map_err(|_| failure(Outcome::Refused))?;
        let mut handshake = url
            .as_str()
            .into_client_request()
            .map_err(|_| failure(Outcome::Refused))?;
        let (name, value) = auth(request.credential)?;
        handshake.headers_mut().insert(name, value);
        let config = WebSocketConfig::default()
            .max_message_size(Some(MAX_EVENT_BYTES))
            .max_frame_size(Some(MAX_EVENT_BYTES));
        let opened = tls::websocket(handshake, Some(config), Some(deadline)).await;
        let (mut socket, _) = match opened {
            Ok(value) => value,
            Err(Error::Http(response)) => {
                if response
                    .body()
                    .as_deref()
                    .and_then(|bytes| serde_json::from_slice::<Value>(bytes).ok())
                    .is_some_and(|body| busy_error(&body["error"]))
                {
                    return Ok(CancelOutcome::Busy);
                }
                return Err(status_failure(response.status()));
            }
            Err(error) => {
                return Err(tls::no_connection(&error, failure(Outcome::Unavailable)));
            }
        };
        socket
            .send(Message::text(
                json!({
                    "event_type": "interaction.connect",
                    "id": request.interaction_id,
                })
                .to_string(),
            ))
            .await
            .map_err(|_| failure(Outcome::Unavailable))?;

        let mut connected = false;
        while let Some(message) = socket.next().await {
            match message.map_err(|_| failure(Outcome::Unavailable))? {
                Message::Text(text) => {
                    let event: Value = serde_json::from_str(text.as_str())
                        .map_err(|_| failure(Outcome::MalformedReply))?;
                    match event["event_type"].as_str() {
                        Some("interaction.connected") if !connected => {
                            // Cancel is only supported after the attach has been acknowledged.
                            socket
                                .send(Message::text(r#"{"event_type":"interaction.cancel"}"#))
                                .await
                                .map_err(|_| failure(Outcome::Unavailable))?;
                            connected = true;
                        }
                        Some("interaction.cancelled" | "interaction.completed") => {
                            return Ok(CancelOutcome::Cancelled)
                        }
                        Some("error") if !connected && busy_error(&event["error"]) => {
                            return Ok(CancelOutcome::Busy)
                        }
                        Some("error") => return Err(event_failure(&event["error"])),
                        _ => {}
                    }
                }
                Message::Close(frame) => {
                    if !connected
                        && frame.as_ref().is_some_and(|frame| {
                            frame.code == CloseCode::Invalid && busy_reason(&frame.reason)
                        })
                    {
                        return Ok(CancelOutcome::Busy);
                    }
                    return Err(close_failure(frame.map(|frame| frame.code)));
                }
                _ => {}
            }
        }
        Err(failure(Outcome::Unavailable))
    }
}
