use super::*;
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpListener;
use tokio_tungstenite::{
    accept_hdr_async,
    tungstenite::{
        handshake::server::{Request, Response},
        protocol::{frame::coding::CloseCode, CloseFrame},
        Message,
    },
};

enum Reply {
    End(&'static str),
    BusyEvent,
    Close(CloseCode, &'static str),
    Gone,
    Expired,
    Trouble,
}

async fn cancel_exchange(reply: Reply, name: &'static str) -> Result<CancelOutcome, EngineFailure> {
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/v1beta/", server.local_addr().unwrap());
    let vendor = async move {
        let (stream, _) = server.accept().await.unwrap();
        // The handshake callback's error type is fixed by tungstenite.
        #[allow(clippy::result_large_err)]
        let check_upgrade = |request: &Request, response: Response| {
            assert_eq!(request.uri().path(), "/v1beta/interactions/live");
            assert!(request.uri().query().is_none());
            assert!(request.headers()[name] == PLACEHOLDER);
            if name != HEADER {
                assert!(!request.headers().contains_key(HEADER));
            }
            Ok(response)
        };
        let mut socket = accept_hdr_async(stream, check_upgrade).await.unwrap();
        let connect = socket.next().await.unwrap().unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(connect.to_text().unwrap()).unwrap(),
            json!({"event_type":"interaction.connect","id":ID})
        );
        let event = match reply {
            Reply::End(event_type) => {
                // If a cancel was sent before attach succeeded, it would arrive before the pong.
                socket
                    .send(Message::Ping(Default::default()))
                    .await
                    .unwrap();
                assert!(matches!(socket.next().await, Some(Ok(Message::Pong(_)))));
                socket
                    .send(Message::text(r#"{"event_type":"interaction.connected"}"#))
                    .await
                    .unwrap();
                let cancel = socket.next().await.unwrap().unwrap();
                assert_eq!(
                    serde_json::from_str::<Value>(cancel.to_text().unwrap()).unwrap(),
                    json!({"event_type":"interaction.cancel"})
                );
                json!({"event_type":event_type})
            }
            Reply::BusyEvent => {
                json!({"event_type":"error","error":{"code":"invalid_request","message":"another client is already connected"}})
            }
            Reply::Close(code, reason) => {
                socket
                    .close(Some(CloseFrame {
                        code,
                        reason: reason.into(),
                    }))
                    .await
                    .unwrap();
                return;
            }
            Reply::Gone => {
                json!({"event_type":"error","error":{"code":"not_found","message":"Interaction gone."}})
            }
            Reply::Expired => {
                json!({"event_type":"error","error":{"code":"invalid_request","message":"Interaction expired."}})
            }
            Reply::Trouble => {
                json!({"event_type":"error","error":{"code":"invented_trouble","message":"Try again."}})
            }
        };
        socket.send(Message::text(event.to_string())).await.unwrap();
    };
    let engine = GeminiLive::new(TIMEOUT);
    let credential = credential(name);
    let attempt = engine.cancel(interaction(&base, &credential));
    let (_, result) = tokio::time::timeout(TIMEOUT * 2, async { tokio::join!(vendor, attempt) })
        .await
        .unwrap();
    result
}

#[tokio::test]
async fn cancel_waits_for_attach_and_accepts_either_terminal_event() {
    for (event, name) in [
        ("interaction.cancelled", HEADER),
        ("interaction.completed", "x-invented-vault-header"),
    ] {
        assert_eq!(
            cancel_exchange(Reply::End(event), name).await.unwrap(),
            CancelOutcome::Cancelled
        );
    }
}

#[tokio::test]
async fn cancel_marks_only_busy_attach_refusals_and_closes_retryable() {
    for busy in [
        Reply::BusyEvent,
        Reply::Close(CloseCode::Invalid, "another client is already connected"),
    ] {
        assert_eq!(
            cancel_exchange(busy, HEADER).await.unwrap(),
            CancelOutcome::Busy
        );
    }
    for terminal in [
        Reply::Gone,
        Reply::Expired,
        Reply::Close(CloseCode::Invalid, "Interaction expired."),
        Reply::Close(CloseCode::Policy, "another client is already connected"),
    ] {
        let error = cancel_exchange(terminal, HEADER).await.unwrap_err();
        expect_failure(&error, Outcome::Refused);
        assert!(is_refusal(&error));
    }
}

#[tokio::test]
async fn cancel_takes_trouble_on_googles_side_for_no_refusal() {
    for reply in [
        Reply::Trouble,
        Reply::Close(CloseCode::Error, "Internal error."),
        Reply::Close(CloseCode::Restart, ""),
        Reply::Close(CloseCode::Again, "Overloaded."),
        Reply::Close(CloseCode::Away, ""),
    ] {
        let error = cancel_exchange(reply, HEADER).await.unwrap_err();
        assert!(!is_refusal(&error), "{error:?}");
    }
}
