use super::*;
use std::{io, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    task::JoinHandle,
};
use wiremock::{matchers::any, Mock, MockServer, ResponseTemplate};

/// Answers one request with `head` and then with body chunks until the client
/// hangs up. The task ends only when it does.
pub(crate) async fn endless(head: String) -> (String, JoinHandle<()>) {
    endless_after(|_| vec![], head).await
}

/// Like `endless`, after one complete JSON reply each for the requests before it.
/// `earlier` gets the address that the server has.
pub(crate) async fn endless_after(
    earlier: impl FnOnce(&str) -> Vec<Value>,
    head: String,
) -> (String, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let earlier = earlier(&origin);
    let server = tokio::spawn(async move {
        let mut request = [0; 16 * 1024];
        for reply in earlier {
            let reply = reply.to_string();
            let (mut socket, _) = listener.accept().await.unwrap();
            assert!(socket.read(&mut request).await.unwrap() > 0);
            socket
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{reply}",
                        reply.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
        }
        let (mut socket, _) = listener.accept().await.unwrap();
        assert!(socket.read(&mut request).await.unwrap() > 0);
        socket.write_all(head.as_bytes()).await.unwrap();
        while socket.write_all(b"4\r\naaaa\r\n").await.is_ok() {}
    });
    (origin, server)
}

/// A reply that announces one byte more than `limit`, and headers of its own.
pub(crate) fn announced(limit: usize, headers: &str) -> String {
    format!(
        "HTTP/1.1 200 OK\r\ncontent-length: {}\r\n{headers}\r\n",
        limit + 1
    )
}

/// Only stops a hang: a reply over its limit must end the exchange by itself.
pub(crate) async fn in_time<T>(work: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(60), work)
        .await
        .expect("the reply was not cut off at its limit")
}

#[tokio::test]
async fn vendor_tls_prefers_hybrid_key_exchange_with_x25519_fallback() {
    let hello = crate::tls::tests::hello(|address| async move {
        let _ = client().get(format!("https://{address}/")).send().await;
    })
    .await;
    hello.assert_prefers_hybrid_key_exchange();
}

#[tokio::test]
async fn a_reply_may_fill_its_limit_but_not_pass_it() {
    let server = MockServer::start().await;
    Mock::given(any())
        .respond_with(ResponseTemplate::new(200).set_body_bytes(vec![7; 1000]))
        .mount(&server)
        .await;
    for (limit, expected) in [
        (1000, Ok(vec![7; 1000])),
        (999, Err(ClassifiedOutcome::MalformedReply)),
    ] {
        let response = client().get(server.uri()).send().await.unwrap();
        assert_eq!(collect(response, limit).await.bytes, expected);
    }
}

#[tokio::test]
async fn too_long_a_reply_is_cut_off_whether_it_says_so_or_not_and_its_headers_stay() {
    for head in [
        announced(1000, "x-request-id: request-1\r\n"),
        "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\nx-request-id: request-1\r\n\r\n".into(),
    ] {
        let (origin, server) = endless(head).await;
        let response = client().get(origin).send().await.unwrap();
        let reply = in_time(collect(response, 1000)).await;
        assert_eq!(reply.bytes, Err(ClassifiedOutcome::MalformedReply));
        assert_eq!(request_id(&reply.headers).as_deref(), Some("request-1"));
        in_time(server).await.unwrap();
    }
}

#[tokio::test]
async fn an_endless_error_keeps_its_status_and_retry_hint() {
    let (origin, server) = endless(
        "HTTP/1.1 429 Too Many Requests\r\ntransfer-encoding: chunked\r\nretry-after: 7\r\n\
         x-goog-request-id: request-2\r\n\r\n"
            .into(),
    )
    .await;
    // The limit for a success is far larger than the one that ends an error.
    let reply = in_time(receive(
        client().get(origin),
        VIDEO_JSON_BYTES,
        5,
        "no usable reply",
    ))
    .await
    .unwrap_or_else(|_| panic!("the status classifies an error"));
    assert_eq!(reply.status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(reply.headers["retry-after"], "7");
    assert_eq!(reply.request_id.as_deref(), Some("request-2"));
    assert_eq!(reply.body, Value::Null);
    in_time(server).await.unwrap();
}

#[test]
fn numbers_keep_their_digits_and_text_stays_as_it_is() {
    let body = exact_json(
        br#"{"cost":0.12345678901234567890,"tiny":-1e-7,"list":[0,10,2.50E+3],"text":"-1 \"2\" \\","none":null}"#,
    )
    .unwrap();
    let digits = |value: &Value| value["numeric_lexeme"].as_str().unwrap().to_owned();
    assert_eq!(digits(&body["cost"]), "0.12345678901234567890");
    assert_eq!(digits(&body["tiny"]), "-1e-7");
    assert_eq!(digits(&body["list"][0]), "0");
    assert_eq!(digits(&body["list"][1]), "10");
    assert_eq!(digits(&body["list"][2]), "2.50E+3");
    assert_eq!(body["text"], "-1 \"2\" \\");
    assert_eq!(body["none"], Value::Null);
}

#[test]
fn what_is_not_json_is_refused_although_numbers_are_read_apart() {
    for bad in [
        "", "01", "-", "1.", ".5", "+1", "1e", "1e+", "1-2", "1 2", "--1", "0x1", "[1,]", "{1:2}",
        "{\"a\":1", "\"open", "\"end\\", "nul", "[1 2]",
    ] {
        assert!(exact_json(bad).is_none(), "{bad:?}");
    }
}

#[test]
fn a_reply_with_more_than_a_million_numbers_is_refused_before_it_is_parsed() {
    let list = |numbers: usize| format!("[{}0]", "0,".repeat(numbers - 1));
    assert!(quote_numbers(list(NUMBERS_MAX).as_bytes()).is_some());
    assert!(quote_numbers(list(NUMBERS_MAX + 1).as_bytes()).is_none());
    // Digits in text aren't numbers.
    let text = format!("\"{}\"", "0,".repeat(NUMBERS_MAX + 1));
    assert!(quote_numbers(text.as_bytes()).is_some());
}

#[test]
fn forty_minutes_of_wav_speech_fit_in_a_reply() {
    // 24,000 samples of two bytes for each second.
    const { assert!(SPEECH_BYTES >= 40 * 60 * 24_000 * 2) };
}

/// Remembers the largest piece it was given.
#[derive(Default)]
struct Pieces {
    written: Vec<u8>,
    largest: usize,
}

impl io::Write for Pieces {
    fn write(&mut self, piece: &[u8]) -> io::Result<usize> {
        self.largest = self.largest.max(piece.len());
        self.written.extend_from_slice(piece);
        Ok(piece.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn a_recording_goes_into_its_body_piece_by_piece() {
    use base64::Engine as _;
    let media: Vec<u8> = (0..1_000_001_u32).map(|n| n as u8).collect();
    let mut pieces = Pieces::default();
    serde_json::to_writer(&mut pieces, &[Base64(&media)]).unwrap();
    // One large piece would mean a second encoded copy beside the body.
    assert!(pieces.largest <= 4096, "{}", pieces.largest);
    let body: [String; 1] = serde_json::from_slice(&pieces.written).unwrap();
    assert_eq!(STANDARD.decode(&body[0]).unwrap(), media);
}
