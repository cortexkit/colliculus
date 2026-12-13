use super::{queue::failure, Fal};
use crate::{
    engine::{
        http::{bounded_bytes, https_url},
        EngineFailure,
    },
    openai::common::Outcome,
};
use reqwest::{header::CONTENT_TYPE, Method, StatusCode};

const RESULT_HOSTS: &[&str] = &["v3.fal.media", "v3b.fal.media", "fal.media"];

impl Fal {
    pub(super) async fn download(
        &self,
        raw: &str,
        content_type: &str,
        cap: usize,
    ) -> Result<Vec<u8>, EngineFailure> {
        let url = https_url(raw).ok_or_else(|| failure(Outcome::MalformedReply))?;
        if !url
            .host_str()
            .is_some_and(|host| RESULT_HOSTS.contains(&host))
        {
            return Err(failure(Outcome::MalformedReply));
        }
        // The CDN serves signed or public URLs, so the download never carries
        // the fal key that the queue requests use.
        let response = self
            .request(Method::GET, url)
            .send()
            .await
            .map_err(|_| failure(Outcome::Unavailable))?;
        if response.status() != StatusCode::OK {
            return Err(failure(Outcome::Unavailable));
        }
        if !response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.split(';').next())
            .is_some_and(|mime| mime.trim().eq_ignore_ascii_case(content_type))
        {
            return Err(failure(Outcome::MalformedReply));
        }
        let bytes = bounded_bytes(response, cap).await.map_err(failure)?;
        if bytes.is_empty() {
            return Err(failure(Outcome::EmptyResult));
        }
        Ok(bytes)
    }
}
