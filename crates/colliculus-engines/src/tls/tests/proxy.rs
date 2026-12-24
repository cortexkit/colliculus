//! Connections through a fake proxy. Each test runs twice: the parent serves the proxy
//! and what lies behind it, and its child, whose variables name the proxy, connects.
//! No name server knows a name that ends in `.example`, so only the proxy can lead there.

use std::sync::Mutex;

use futures_util::{SinkExt, StreamExt};
use tokio::{
    io::{copy_bidirectional, AsyncRead, AsyncWrite},
    net::TcpStream,
    time::Instant,
};
use tokio_tungstenite::tungstenite::Message;
use tracing_subscriber::prelude::*;

use super::*;
use crate::tls::for_reqwest;

const SIGN_IN: &str = "invented-name:invented-word";
/// The same as it stands in the request to an HTTP proxy.
const ENCODED_SIGN_IN: &str = "aW52ZW50ZWQtbmFtZTppbnZlbnRlZC13b3Jk";

#[derive(Clone)]
enum Kind {
    Http,
    Https(TlsAcceptor),
    Socks5,
}

/// What the proxy does after it has read a request completely.
#[derive(Clone)]
enum Answer {
    /// To the first of these servers whose name stands in the request.
    LeadTo(Vec<(&'static str, SocketAddr)>),
    WantSignIn,
    HangUp,
    Never,
}

impl Answer {
    async fn server(&self, request: &str) -> TcpStream {
        let Self::LeadTo(servers) = self else {
            unreachable!("no test asks for it");
        };
        let mut servers = servers.iter();
        let (_, address) = servers.find(|(name, _)| request.contains(name)).unwrap();
        TcpStream::connect(address).await.unwrap()
    }
}

struct Proxy {
    address: SocketAddr,
    /// For each connection the request's head, or for SOCKS5 the target alone.
    asked: mpsc::UnboundedReceiver<String>,
}

impl Proxy {
    async fn start(kind: Kind, answer: Answer) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (report, asked) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            loop {
                let (tcp, _) = listener.accept().await.unwrap();
                let (kind, answer, report) = (kind.clone(), answer.clone(), report.clone());
                tokio::spawn(async move {
                    match kind {
                        Kind::Http => http(tcp, &answer, &report).await,
                        Kind::Https(acceptor) => {
                            http(acceptor.accept(tcp).await.unwrap(), &answer, &report).await;
                        }
                        Kind::Socks5 => socks5(tcp, &answer, &report).await,
                    }
                });
            }
        });
        Self { address, asked }
    }

    /// Everything the proxy was asked until now, in that order.
    fn asked(&mut self) -> Vec<String> {
        std::iter::from_fn(|| self.asked.try_recv().ok()).collect()
    }
}

async fn http(
    client: impl AsyncRead + AsyncWrite + Unpin,
    answer: &Answer,
    report: &mpsc::UnboundedSender<String>,
) {
    let mut client = BufReader::new(client);
    let head = read_head(&mut client).await;
    let _ = report.send(head.clone());
    match answer {
        Answer::LeadTo(_) => {
            let mut server = answer.server(&head).await;
            client
                .write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
                .await
                .unwrap();
            client.flush().await.unwrap();
            let _ = copy_bidirectional(&mut client, &mut server).await;
        }
        Answer::WantSignIn => {
            let _ = client
                .write_all(b"HTTP/1.1 407 Proxy Authentication Required\r\nproxy-authenticate: Basic realm=\"invented\"\r\ncontent-length: 0\r\n\r\n")
                .await;
            let _ = client.shutdown().await;
        }
        Answer::HangUp => {
            let _ = client.shutdown().await;
        }
        // Until the client gives up.
        Answer::Never => {
            let _ = client.read_u8().await;
        }
    }
}

/// RFC 1928, without a sign-in and for names only.
async fn socks5(mut client: TcpStream, answer: &Answer, report: &mpsc::UnboundedSender<String>) {
    let mut start = [0; 2];
    client.read_exact(&mut start).await.unwrap();
    let mut methods = vec![0; start[1].into()];
    client.read_exact(&mut methods).await.unwrap();
    client.write_all(&[5, 0]).await.unwrap();
    let mut request = [0; 5];
    client.read_exact(&mut request).await.unwrap();
    assert_eq!(request[..4], [5, 1, 0, 3], "a connection to a name");
    let mut name = vec![0; request[4].into()];
    client.read_exact(&mut name).await.unwrap();
    let port = client.read_u16().await.unwrap();
    let target = format!("{}:{port}", String::from_utf8(name).unwrap());
    let mut server = answer.server(&target).await;
    let _ = report.send(target);
    client
        .write_all(&[5, 0, 0, 1, 0, 0, 0, 0, 0, 0])
        .await
        .unwrap();
    let _ = copy_bidirectional(&mut client, &mut server).await;
}

/// Runs the child with this authority on the computer's list, while the proxies and
/// servers of this process go on.
async fn run(test: &'static str, authority: &Authority, proxies: Vec<(&'static str, String)>) {
    let directory = tempfile::tempdir().unwrap();
    let list = directory.path().join("list.pem");
    std::fs::write(&list, authority.certificate.pem()).unwrap();
    tokio::task::spawn_blocking(move || {
        let mut variables: Vec<_> = proxies
            .iter()
            .map(|(name, value)| (*name, value.as_str()))
            .collect();
        variables.push((LIST, list.to_str().unwrap()));
        run_child(&format!("proxy::{test}"), &variables);
    })
    .await
    .unwrap();
}

/// A WebSocket server that sends one message back.
async fn echo(authority: &Authority) -> SocketAddr {
    let acceptor = acceptor(authority, &["socket.example"]);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let tls = acceptor.accept(tcp).await.unwrap();
        let mut socket = tokio_tungstenite::accept_async(tls).await.unwrap();
        let message = socket.next().await.unwrap().unwrap();
        socket.send(message).await.unwrap();
        while let Some(Ok(_)) = socket.next().await {}
    });
    address
}

/// One HTTP request and one WebSocket conversation through a proxy with this scheme.
/// Returns what the proxy was asked, or nothing in the child.
async fn both_go_through(test: &'static str, scheme: &str) -> Option<Vec<String>> {
    if is_child() {
        let request = common::client().get("https://web.example/");
        assert_eq!(request.send().await.unwrap().status(), 200);
        let mut socket = open("wss://socket.example/").await.unwrap();
        socket.send(Message::text("invented")).await.unwrap();
        let answer = socket.next().await.unwrap().unwrap();
        assert_eq!(answer, Message::text("invented"));
        return None;
    }
    let authority = Authority::new("Inspector");
    let web = Server::start_as(&authority, &["web.example"]).await;
    let servers = vec![
        ("web.example", web.address),
        ("socket.example", echo(&authority).await),
    ];
    let kind = match scheme {
        "http" => Kind::Http,
        "https" => Kind::Https(acceptor(&authority, &["127.0.0.1"])),
        _ => Kind::Socks5,
    };
    let mut proxy = Proxy::start(kind, Answer::LeadTo(servers)).await;
    let url = format!("{scheme}://{}", proxy.address);
    run(test, &authority, vec![("HTTPS_PROXY", url)]).await;
    Some(proxy.asked())
}

fn assert_connects(asked: &[String], targets: &[&str]) {
    let asked: Vec<_> = asked
        .iter()
        .map(|head| head.lines().next().unwrap())
        .collect();
    let targets: Vec<_> = targets
        .iter()
        .map(|target| format!("CONNECT {target}:443 HTTP/1.1"))
        .collect();
    assert_eq!(asked, targets);
}

#[tokio::test]
async fn http_and_websockets_go_through_an_http_proxy() {
    let test = "http_and_websockets_go_through_an_http_proxy";
    if let Some(asked) = both_go_through(test, "http").await {
        assert_connects(&asked, &["web.example", "socket.example"]);
    }
}

#[tokio::test]
async fn http_and_websockets_go_through_an_https_proxy() {
    let test = "http_and_websockets_go_through_an_https_proxy";
    if let Some(asked) = both_go_through(test, "https").await {
        assert_connects(&asked, &["web.example", "socket.example"]);
    }
}

#[tokio::test]
async fn http_and_websockets_go_through_a_socks5_proxy() {
    let test = "http_and_websockets_go_through_a_socks5_proxy";
    if let Some(asked) = both_go_through(test, "socks5").await {
        assert_eq!(asked, ["web.example:443", "socket.example:443"]);
    }
}

#[tokio::test]
async fn every_way_to_a_provider_takes_the_proxy() {
    if is_child() {
        for way in WAYS {
            go(way, &format!("https://{way}.example")).await;
        }
        return;
    }
    let names = WAYS.map(|way| format!("{way}.example"));
    let names = names.each_ref().map(String::as_str);
    let authority = Authority::new("Inspector");
    let mut server = Server::start_as(&authority, &names).await;
    let mut proxy = Proxy::start(Kind::Http, Answer::LeadTo(vec![("", server.address)])).await;
    let url = format!("http://{}", proxy.address);
    run(
        "every_way_to_a_provider_takes_the_proxy",
        &authority,
        vec![("HTTPS_PROXY", url)],
    )
    .await;
    assert_connects(&proxy.asked(), &names);
    for way in WAYS {
        assert!(server.accepted().await, "{way}");
    }
}

#[tokio::test]
async fn a_proxy_that_doesnt_answer_is_never_bypassed() {
    if !is_child() {
        let mut hangs_up = Proxy::start(Kind::Http, Answer::HangUp).await;
        let mut silent = Proxy::start(Kind::Http, Answer::Never).await;
        run(
            "a_proxy_that_doesnt_answer_is_never_bypassed",
            &Authority::new("Inspector"),
            vec![
                ("HTTPS_PROXY", format!("http://{}", hangs_up.address)),
                ("HTTP_PROXY", format!("http://{}", silent.address)),
            ],
        )
        .await;
        assert_eq!(hangs_up.asked().len(), 1);
        assert_eq!(silent.asked().len(), 1);
        return;
    }
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = server.local_addr().unwrap();
    let port = address.port();

    // A client that went around the proxy would find the server at this name.
    let client = http_client()
        .resolve("provider.example", address)
        .timeout(TIMEOUT)
        .build()
        .unwrap();
    let request = client.get(format!("https://provider.example:{port}/"));
    let error = request.send().await.unwrap_err();
    assert_eq!(fault(&error), Some(Fault::ProxyUnreachable), "{error:?}");

    // Connections to 127.0.0.1 never take a proxy. The short form 127.1 means the same
    // address to the system, but it's taken for a name, so it does take the proxy. A
    // WebSocket that went around the proxy would reach the server here.
    let handshake = format!("ws://127.1:{port}/").into_client_request().unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    let opened = websocket(handshake, None, Some(deadline)).await;
    let error = opened.map(|_| ()).unwrap_err();
    assert_eq!(fault(&error), Some(Fault::ProxyUnreachable), "{error:?}");

    // The first connection that the server gets is this one.
    let own = TcpStream::connect(address).await.unwrap();
    let (_, client) = server.accept().await.unwrap();
    assert_eq!(client, own.local_addr().unwrap());
}

/// The fields of every log line.
#[derive(Clone, Default)]
struct Log(Arc<Mutex<String>>);

impl tracing::field::Visit for Log {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn Debug) {
        let line = format!("{field}={value:?}\n");
        self.0.lock().unwrap().push_str(&line);
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Log {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        event.record(&mut self.clone());
    }
}

#[tokio::test]
async fn the_sign_in_at_the_proxy_stands_in_no_log_line_and_no_error() {
    if !is_child() {
        let mut proxy = Proxy::start(Kind::Http, Answer::WantSignIn).await;
        run(
            "the_sign_in_at_the_proxy_stands_in_no_log_line_and_no_error",
            &Authority::new("Inspector"),
            vec![("HTTPS_PROXY", format!("http://{SIGN_IN}@{}", proxy.address))],
        )
        .await;
        let asked = proxy.asked();
        assert_eq!(asked.len(), WAYS.len() + 2);
        for head in asked {
            assert!(head.contains(ENCODED_SIGN_IN), "{head}");
        }
        return;
    }
    let log = Log::default();
    let subscriber = tracing_subscriber::registry().with(log.clone());
    tracing::subscriber::set_global_default(subscriber).unwrap();

    let mut texts = Vec::new();
    for way in WAYS {
        texts.push(go(way, "https://provider.example").await);
    }
    let request = common::client().get("https://provider.example/");
    let error = request.send().await.unwrap_err();
    assert_eq!(fault(&error), Some(Fault::ProxyWantsSignIn), "{error:?}");
    texts.push(format!("{error} {error:?}"));
    let opened = open("wss://provider.example/").await;
    let error = opened.map(|_| ()).unwrap_err();
    assert_eq!(fault(&error), Some(Fault::ProxyWantsSignIn), "{error:?}");
    texts.push(format!("{error} {error:?}"));

    let log = log.0.lock().unwrap().clone();
    // Dictation and the start of a Gemini call log their failure in this crate.
    let lines = log.matches("reason=\"proxy_wants_sign_in\"").count();
    assert_eq!(lines, 2, "{log}");
    texts.push(log);
    for text in texts {
        for secret in SIGN_IN.split(':').chain([ENCODED_SIGN_IN]) {
            assert!(!text.contains(secret), "{text}");
        }
    }
}

#[test]
fn an_address_that_reqwest_cant_read_leads_nowhere() {
    for readable in [
        "http://proxy.example:8080",
        "https://name:word%40@proxy.example:443",
        "socks5h://[2001:db8::1]:1080",
        "http://my_proxy:3128",
    ] {
        assert_eq!(for_reqwest(readable.into()), readable);
    }
    for mistyped in ["http://203.0.113.999:8080", "http://1.2.3.4.5:80"] {
        let url = reqwest::Url::parse(&for_reqwest(mistyped.into())).unwrap();
        assert!(url.host_str().unwrap().ends_with(".invalid"), "{mistyped}");
    }
}
