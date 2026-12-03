use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpListener;
use tokio_tungstenite::{
    accept_hdr_async, connect_async,
    tungstenite::{
        client::IntoClientRequest,
        handshake::server::{ErrorResponse, Request, Response},
        Message,
    },
};

// Tungstenite fixes the callback's rejection type to an unboxed HTTP response.
#[allow(clippy::result_large_err)]
fn check_upgrade(request: &Request, response: Response) -> Result<Response, ErrorResponse> {
    assert_eq!(request.uri().path(), "/invented-session");
    assert_eq!(request.headers()["x-invented-session"], "fixture-session");
    Ok(response)
}

#[tokio::test]
async fn websocket_upgrade_preserves_caller_headers() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    tokio::time::timeout(Duration::from_secs(5), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut websocket = accept_hdr_async(socket, check_upgrade).await.unwrap();
            assert_eq!(
                websocket.next().await.unwrap().unwrap(),
                Message::Text("fixture-frame".into())
            );
            websocket
                .send(Message::Text("fixture-reply".into()))
                .await
                .unwrap();
        });
        let mut request = format!("ws://{address}/invented-session")
            .into_client_request()
            .unwrap();
        request
            .headers_mut()
            .insert("x-invented-session", "fixture-session".parse().unwrap());
        let (mut websocket, response) = connect_async(request).await.unwrap();
        assert_eq!(response.status(), 101);
        websocket
            .send(Message::Text("fixture-frame".into()))
            .await
            .unwrap();
        assert_eq!(
            websocket.next().await.unwrap().unwrap(),
            Message::Text("fixture-reply".into())
        );
        server.await.unwrap();
    })
    .await
    .unwrap();
}
