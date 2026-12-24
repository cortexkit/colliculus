use std::{
    fmt::Debug, future::Future, net::SocketAddr, process::Command, sync::Arc, time::Duration,
};

use cortexkit_role_media::realtime::RealtimePurpose;
use rcgen::{BasicConstraints, Certificate, CertificateParams, DnType, IsCa, KeyPair};
use rustls::{
    crypto::aws_lc_rs, pki_types::PrivatePkcs8KeyDer, server::Acceptor, CipherSuite, NamedGroup,
    ServerConfig, SignatureScheme,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    sync::mpsc,
};
use tokio_rustls::{LazyConfigAcceptor, TlsAcceptor};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{self, client::IntoClientRequest},
};

use super::{fault, http_client, websocket};
use crate::{
    engine::{
        realtime::{AttachRequest, RealtimeEngine},
        stream::{StreamEngine, StreamEngineRequest},
        AuthDescriptor, AuthScheme, EngineCredential, InvalidKeyRule,
    },
    gemini_live::{self, GeminiLive, GeminiLiveEngine},
    openai::{common, OpenAi},
    openai_live::{self, OpenaiLive, OpenaiLiveEngine},
};
use cortexkit_tls::Fault;

mod proxy;

const TIMEOUT: Duration = Duration::from_secs(10);

/// What a client says about itself at the start of a TLS connection.
#[derive(Debug, PartialEq)]
pub(crate) struct Hello {
    alpn: Option<Vec<Vec<u8>>>,
    groups: Vec<NamedGroup>,
    cipher_suites: Vec<CipherSuite>,
    signature_schemes: Vec<SignatureScheme>,
}

impl Hello {
    pub(crate) fn assert_prefers_hybrid_key_exchange(&self) {
        assert_eq!(self.groups.first(), Some(&NamedGroup::X25519MLKEM768));
        assert!(self.groups.contains(&NamedGroup::X25519));
    }
}

/// The hello that `connect` sends to a server, which then hangs up before it shows
/// a certificate.
pub(crate) async fn hello<C, F>(connect: C) -> Hello
where
    C: FnOnce(SocketAddr) -> F,
    F: Future<Output = ()>,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = async {
        let (tcp, _) = listener.accept().await.unwrap();
        let start = LazyConfigAcceptor::new(Acceptor::default(), tcp)
            .await
            .unwrap();
        let hello = start.client_hello();
        Hello {
            alpn: hello
                .alpn()
                .map(|protocols| protocols.map(<[u8]>::to_vec).collect()),
            groups: hello.named_groups().unwrap().to_vec(),
            cipher_suites: hello.cipher_suites().to_vec(),
            signature_schemes: hello.signature_schemes().to_vec(),
        }
    };
    tokio::time::timeout(TIMEOUT, async { tokio::join!(server, connect(address)).0 })
        .await
        .unwrap()
}

#[tokio::test]
async fn http_clients_introduce_themselves_as_reqwest_does_by_itself() {
    // reqwest's own settings use the provider of the process.
    let _ = aws_lc_rs::default_provider().install_default();
    let get = |builder: reqwest::ClientBuilder| {
        hello(|address| async move {
            let request = builder.build().unwrap().get(format!("https://{address}/"));
            let _ = request.send().await;
        })
    };
    let ours = get(http_client()).await;
    assert_eq!(ours, get(reqwest::Client::builder()).await);
    assert_eq!(ours.alpn, Some(vec![b"http/1.1".to_vec()]));
}

#[tokio::test]
async fn websockets_introduce_themselves_as_tungstenite_does_by_itself() {
    // Tungstenite's own settings use the provider of the process.
    let _ = aws_lc_rs::default_provider().install_default();
    let ours = hello(|address| async move {
        let _ = open(&format!("wss://{address}/")).await;
    })
    .await;
    let own = hello(|address| async move {
        let _ = connect_async(format!("wss://{address}/")).await;
    })
    .await;
    assert_eq!(ours, own);
    assert_eq!(ours.alpn, None);
    ours.assert_prefers_hybrid_key_exchange();
}

struct Authority {
    certificate: Certificate,
    key: KeyPair,
}

impl Authority {
    fn new(name: &str) -> Self {
        let mut params = CertificateParams::default();
        params.distinguished_name.push(DnType::CommonName, name);
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let key = KeyPair::generate().unwrap();
        Self {
            certificate: params.self_signed(&key).unwrap(),
            key,
        }
    }
}

/// Accepts TLS with a certificate for these names and addresses.
fn acceptor(authority: &Authority, names: &[&str]) -> TlsAcceptor {
    let key = KeyPair::generate().unwrap();
    let names: Vec<_> = names.iter().map(|name| (*name).to_owned()).collect();
    let certificate = CertificateParams::new(names)
        .unwrap()
        .signed_by(&key, &authority.certificate, &authority.key)
        .unwrap();
    let config = ServerConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![certificate.der().clone()],
            PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
        )
        .unwrap();
    TlsAcceptor::from(Arc::new(config))
}

/// A local TLS server that reports for each connection whether the client accepted
/// its certificate, and answers every accepted one with an empty HTTP reply.
struct Server {
    address: SocketAddr,
    accepted: mpsc::UnboundedReceiver<bool>,
}

impl Server {
    async fn start(authority: &Authority) -> Self {
        Self::start_as(authority, &["127.0.0.1"]).await
    }

    async fn start_as(authority: &Authority, names: &[&str]) -> Self {
        let acceptor = acceptor(authority, names);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (report, accepted) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            loop {
                let (tcp, _) = listener.accept().await.unwrap();
                let tls = acceptor.accept(tcp).await;
                let _ = report.send(tls.is_ok());
                if let Ok(tls) = tls {
                    let mut tls = BufReader::new(tls);
                    // Closing with an unread request makes Windows drop the reply.
                    let head = read_head(&mut tls).await.to_ascii_lowercase();
                    let length = head
                        .lines()
                        .find_map(|line| line.strip_prefix("content-length:"))
                        .map_or(0, |length| length.trim().parse().unwrap());
                    let _ = tls.read_exact(&mut vec![0; length]).await;
                    let _ = tls
                        .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n")
                        .await;
                    let _ = tls.shutdown().await;
                }
            }
        });
        Self { address, accepted }
    }

    async fn accepted(&mut self) -> bool {
        tokio::time::timeout(TIMEOUT, self.accepted.recv())
            .await
            .expect("the client never connected")
            .unwrap()
    }
}

/// The start line and the headers of a request, up to the empty line.
async fn read_head(stream: &mut (impl AsyncBufReadExt + Unpin)) -> String {
    let mut head = String::new();
    while stream
        .read_line(&mut head)
        .await
        .is_ok_and(|bytes| bytes > 2)
    {}
    head
}

const CHILD: &str = "COLLICULUS_TLS_TEST_CHILD";
/// This file stands for the computer's certificate list. The list is read once per
/// process, so whatever a test needs on it must be in the file before its first
/// connection.
const LIST: &str = "SSL_CERT_FILE";

fn is_child() -> bool {
    std::env::var_os(CHILD).is_some()
}

/// Runs `test` of this module again in a process of its own, with an empty path for
/// the computer's list, with these variables and with no other ones for proxies.
fn run_child(test: &str, variables: &[(&str, &str)]) {
    let directory = tempfile::tempdir().unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap());
    child.args([
        "--exact",
        &format!("tls::tests::{test}"),
        "--test-threads=1",
        "--nocapture",
    ]);
    for name in ["HTTPS_PROXY", "HTTP_PROXY", "ALL_PROXY", "NO_PROXY"] {
        child.env_remove(name).env_remove(name.to_lowercase());
    }
    let output = child
        .env(CHILD, "1")
        .env(LIST, directory.path().join("list.pem"))
        .env_remove("SSL_CERT_DIR")
        .envs(variables.iter().copied())
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "the test failed in its own process: {stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// Whether this is the child process of `test`, with this authority on the computer's
/// list. In the parent it checks that the child passed.
fn has_list_of_its_own(test: &str, authority: &Authority) -> bool {
    if is_child() {
        std::fs::write(std::env::var_os(LIST).unwrap(), authority.certificate.pem()).unwrap();
    } else {
        run_child(test, &[]);
    }
    is_child()
}

async fn open(url: &str) -> Result<super::Socket, tungstenite::Error> {
    websocket(url.into_client_request().unwrap(), None, None)
        .await
        .map(|(socket, _)| socket)
}

fn assert_unknown_issuer(error: impl std::error::Error + 'static) {
    assert_eq!(fault(&error), Some(Fault::Untrusted));
    let error = format!("{error:?}");
    assert!(error.contains("UnknownIssuer"), "{error}");
}

#[tokio::test]
async fn http_refuses_an_authority_that_is_on_neither_list() {
    if !has_list_of_its_own(
        "http_refuses_an_authority_that_is_on_neither_list",
        &Authority::new("Another"),
    ) {
        return;
    }
    let mut server = Server::start(&Authority::new("Inspector")).await;
    let request = common::client().get(format!("https://{}/", server.address));
    assert_unknown_issuer(request.send().await.unwrap_err());
    assert!(!server.accepted().await);
}

#[tokio::test]
async fn http_accepts_an_authority_on_the_computers_list() {
    let authority = Authority::new("Inspector");
    if !has_list_of_its_own(
        "http_accepts_an_authority_on_the_computers_list",
        &authority,
    ) {
        return;
    }
    let mut server = Server::start(&authority).await;
    let request = common::client().get(format!("https://{}/", server.address));
    assert_eq!(request.send().await.unwrap().status(), 200);
    assert!(server.accepted().await);
}

#[tokio::test]
async fn websocket_refuses_an_authority_that_is_on_neither_list() {
    if !has_list_of_its_own(
        "websocket_refuses_an_authority_that_is_on_neither_list",
        &Authority::new("Another"),
    ) {
        return;
    }
    let mut server = Server::start(&Authority::new("Inspector")).await;
    assert_unknown_issuer(
        open(&format!("wss://{}/", server.address))
            .await
            .unwrap_err(),
    );
    assert!(!server.accepted().await);
}

#[tokio::test]
async fn websocket_accepts_an_authority_on_the_computers_list() {
    let authority = Authority::new("Inspector");
    if !has_list_of_its_own(
        "websocket_accepts_an_authority_on_the_computers_list",
        &authority,
    ) {
        return;
    }
    let mut server = Server::start(&authority).await;
    // The server isn't a WebSocket server, so only its certificate is accepted.
    let _ = open(&format!("wss://{}/", server.address)).await;
    assert!(server.accepted().await);

    // A connection that forgets the connector knows no authority at all. It takes
    // the provider of the process, which the module sets when it starts.
    let _ = aws_lc_rs::default_provider().install_default();
    let forgotten = connect_async(format!("wss://{}/", server.address)).await;
    assert!(forgotten.is_err());
    assert!(!server.accepted().await);
}

/// The libraries have no list of their own, so an adapter that leaves these
/// settings out can't reach its provider at all. The adapters' other tests use
/// plain local servers and wouldn't notice.
#[tokio::test]
async fn every_way_to_a_provider_asks_the_computers_list() {
    let authority = Authority::new("Inspector");
    if !has_list_of_its_own(
        "every_way_to_a_provider_asks_the_computers_list",
        &authority,
    ) {
        return;
    }
    let mut server = Server::start(&authority).await;
    let base = format!("https://{}", server.address);
    for way in WAYS {
        go(way, &base).await;
        assert!(server.accepted().await, "{way}");
    }
}

/// Every kind of connection to a provider. Each name can also stand in a host name.
const WAYS: [&str; 6] = [
    "openai-dictation",
    "openai-call",
    "gpt-live-create",
    "gpt-live-join",
    "gemini-live-create",
    "gemini-live-cancel",
];

/// Goes one of the [`WAYS`] through the adapter's own function and returns its
/// failure. It always fails after the connection, because the test server speaks no
/// provider's protocol.
async fn go(way: &str, base: &str) -> String {
    let host = reqwest::Url::parse(base)
        .unwrap()
        .host_str()
        .unwrap()
        .to_owned();
    let credential = EngineCredential::new(
        b"invented-provider-value".to_vec(),
        AuthDescriptor {
            header: "x-invented-auth".into(),
            scheme: AuthScheme::Raw,
        },
        InvalidKeyRule::Never,
    )
    .with_hosts(vec![host]);
    let openai = OpenAi::new().with_timeout(TIMEOUT);
    let live = OpenaiLive::new(TIMEOUT);
    let gemini = GeminiLive::new(TIMEOUT);
    fn failure<T>(result: Result<T, impl Debug>) -> String {
        format!("{:?}", result.err().unwrap())
    }
    match way {
        "openai-dictation" => failure(
            openai
                .open(StreamEngineRequest {
                    base_url: base.into(),
                    credential,
                })
                .await,
        ),
        "openai-call" => failure(
            openai
                .attach(AttachRequest {
                    base_url: base.into(),
                    credential,
                    call_id: "invented-call".into(),
                    expected_session_id: "invented-session".into(),
                    purpose: RealtimePurpose::Dictation,
                })
                .await,
        ),
        "gpt-live-create" => failure(
            live.create(openai_live::CreateRequest {
                base_url: base,
                credential: &credential,
                instructions: "Invented instructions.",
                history: "",
                voice: "invented-voice",
                offer_sdp: "v=0\r\n",
            })
            .await,
        ),
        "gpt-live-join" => failure(
            live.join(openai_live::JoinRequest {
                base_url: base,
                credential: &credential,
                session_id: "invented-session",
            })
            .await,
        ),
        "gemini-live-create" => failure(
            gemini
                .create(gemini_live::CreateRequest {
                    base_url: base,
                    credential: &credential,
                    voice: "invented-voice",
                    system_instruction: "Invented instructions.",
                    silent_seed: "",
                    tools: &[],
                })
                .await,
        ),
        "gemini-live-cancel" => failure(
            gemini
                .cancel(gemini_live::InteractionRequest {
                    base_url: base,
                    credential: &credential,
                    interaction_id: "invented-interaction",
                })
                .await,
        ),
        _ => unreachable!("{way}"),
    }
}
