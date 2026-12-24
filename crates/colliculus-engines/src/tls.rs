//! The way to a provider: the computer's proxy and the TLS settings.
//!
//! Some company networks let programs reach the internet only through a proxy. Each
//! new connection asks for the one that is set on the computer and never goes around
//! it: if the proxy fails, so does the connection. This computer and private
//! addresses are always reached directly.
//!
//! Some antivirus programs and company networks inspect encrypted connections and
//! present a certificate of their own, whose issuer is only on the computer's list.
//! With these settings the built-in list decides first, and the computer's list is
//! asked only about an issuer that the built-in one doesn't know. The HTTP and
//! WebSocket libraries are built without any list, so a connection to a provider
//! that doesn't use this module fails.
//!
//! Only for connections to providers, never for the local CortexKit service: anyone
//! who administers the computer can add to its list.

use std::{error::Error as StdError, io, sync::Arc};

use cortexkit_tls::{
    proxy::{self, ConnectOptions, ProxyError, ProxyStream},
    Fault,
};
use rustls::{
    crypto::{aws_lc_rs, CryptoProvider},
    ClientConfig,
};
use tokio::time::{timeout_at, Instant};
use tokio_tungstenite::{
    client_async_tls_with_config,
    tungstenite::{
        error::UrlError,
        handshake::client::{Request, Response},
        http::Uri,
        protocol::WebSocketConfig,
        Error,
    },
    Connector, MaybeTlsStream, WebSocketStream,
};

use crate::engine::EngineFailure;

/// The start of every HTTP client that talks to a provider.
pub(crate) fn http_client() -> reqwest::ClientBuilder {
    let mut config = client_config();
    // reqwest offers a protocol only in settings that it makes itself. Without its
    // `http2` feature it would offer HTTP/1.1 alone, so the same is offered here.
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    // Setting a proxy also stops reqwest from reading the variables by itself.
    reqwest::Client::builder()
        .use_preconfigured_tls(config)
        .proxy(reqwest::Proxy::custom(|url| {
            let (host, port) = (url.host_str()?, url.port_or_known_default()?);
            proxy::for_target(url.scheme(), host, port).map(|proxy| for_reqwest(proxy.url()))
        }))
}

/// reqwest connects directly when it can't read the proxy's address, such as one
/// with the mistyped host `203.0.113.999`. Such an address becomes one that leads
/// nowhere, so that the connection fails instead.
fn for_reqwest(proxy: String) -> String {
    let is_readable = reqwest::Url::parse(&proxy)
        .is_ok_and(|url| url.has_host() && url.as_str().parse::<Uri>().is_ok());
    if is_readable {
        proxy
    } else {
        // No name server ever knows a name that ends in `.invalid`.
        "http://unusable-proxy-setting.invalid:80".into()
    }
}

/// An open WebSocket to a provider.
pub(crate) type Socket = WebSocketStream<MaybeTlsStream<ProxyStream>>;

/// Opens a WebSocket to a provider with a prepared handshake. With a deadline,
/// everything has to be done until then, the talk with a proxy included.
pub(crate) async fn websocket(
    handshake: Request,
    config: Option<WebSocketConfig>,
    deadline: Option<Instant>,
) -> Result<(Socket, Response), Error> {
    let mut options = ConnectOptions::new().proxy_tls(provider());
    if let Some(deadline) = deadline {
        options = options.deadline(deadline.into_std());
    }
    let open = async {
        let uri = handshake.uri();
        let host = uri.host().ok_or(UrlError::NoHostName)?;
        let (scheme, usual_port) = match uri.scheme_str() {
            Some("wss") => ("wss", 443),
            Some("ws") => ("ws", 80),
            _ => return Err(UrlError::UnsupportedUrlScheme.into()),
        };
        let port = uri.port_u16().unwrap_or(usual_port);
        let stream = options
            .connect(scheme, host, port)
            .await
            .map_err(unreachable)?;
        // Each connection gets a connector of its own. A shared one would also share
        // rustls' session tickets, which let the provider link one connection to
        // another.
        let connector = Connector::Rustls(Arc::new(client_config()));
        client_async_tls_with_config(handshake, stream, config, Some(connector)).await
    };
    match deadline {
        Some(deadline) => timeout_at(deadline, open)
            .await
            .unwrap_or_else(|_| Err(io::Error::from(io::ErrorKind::TimedOut).into())),
        None => open.await,
    }
}

/// Keeps the kind of the error below, such as a refused connection, for the log.
fn unreachable(error: ProxyError) -> Error {
    let kind = error
        .source()
        .and_then(|cause| cause.downcast_ref::<io::Error>())
        .map_or(io::ErrorKind::Other, io::Error::kind);
    io::Error::new(kind, error).into()
}

/// Whose fault a failed connection was, if the error says it. Only this may stand in
/// a log, never the error: it can hold the provider's address.
pub(crate) fn fault(error: &(dyn StdError + 'static)) -> Option<Fault> {
    Some(cortexkit_tls::fault(error)).filter(|fault| *fault != Fault::Other)
}

/// The failure for a connection that didn't come about: `otherwise`, unless the error
/// says whose fault it was.
pub(crate) fn no_connection(
    error: &(dyn StdError + 'static),
    otherwise: EngineFailure,
) -> EngineFailure {
    fault(error).map_or(otherwise, EngineFailure::NoConnection)
}

fn client_config() -> ClientConfig {
    cortexkit_tls::client_config(provider()).expect("aws-lc-rs supports the default TLS versions")
}

/// It prefers the hybrid post-quantum key exchange, because the workspace turns on
/// rustls' `prefer-post-quantum` feature.
fn provider() -> Arc<CryptoProvider> {
    Arc::new(aws_lc_rs::default_provider())
}

#[cfg(test)]
pub(crate) mod tests;
