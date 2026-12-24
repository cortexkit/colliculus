//! The TLS settings of every connection to a provider.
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

use std::sync::Arc;

use rustls::{crypto::aws_lc_rs, ClientConfig};
use tokio_tungstenite::Connector;

/// The start of every HTTP client that talks to a provider.
pub(crate) fn http_client() -> reqwest::ClientBuilder {
    let mut config = client_config();
    // reqwest offers a protocol only in settings that it makes itself. Without its
    // `http2` feature it would offer HTTP/1.1 alone, so the same is offered here.
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    reqwest::Client::builder().use_preconfigured_tls(config)
}

/// The connector for one WebSocket connection to a provider.
///
/// Make a new one for each connection. A shared one would also share rustls'
/// session tickets, which let the provider link one connection to another.
pub(crate) fn websocket_connector() -> Connector {
    Connector::Rustls(Arc::new(client_config()))
}

fn client_config() -> ClientConfig {
    // This provider prefers the hybrid post-quantum key exchange, because the
    // workspace turns on rustls' `prefer-post-quantum` feature.
    cortexkit_tls::client_config(Arc::new(aws_lc_rs::default_provider()))
        .expect("aws-lc-rs supports the default TLS versions")
}

#[cfg(test)]
pub(crate) mod tests;
