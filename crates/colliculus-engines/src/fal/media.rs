use super::{
    queue::{failure, gone, result_is_gone},
    Fal,
};
use crate::engine::{
    common::Outcome,
    http::{bounded_bytes, https_url},
    polled::Miss,
};
use reqwest::{header::CONTENT_TYPE, Method, StatusCode};

const RESULT_HOSTS: &[&str] = &["v3.fal.media", "v3b.fal.media", "fal.media"];

impl Fal {
    pub(super) async fn download(
        &self,
        raw: &str,
        content_type: &str,
        cap: usize,
    ) -> Result<Vec<u8>, Miss> {
        let url = https_url(raw).ok_or_else(|| failure(Outcome::MalformedReply))?;
        if !url
            .host_str()
            .is_some_and(|host| RESULT_HOSTS.contains(&host))
        {
            return Err(failure(Outcome::MalformedReply).into());
        }
        // The CDN serves signed or public URLs, so the download never carries
        // the fal key that the queue requests use.
        let response = self
            .request(Method::GET, url)
            .send()
            .await
            .map_err(|_| Miss::lost(failure(Outcome::Unavailable)))?;
        if result_is_gone(response.status()) {
            return Err(gone().into());
        }
        if response.status() != StatusCode::OK {
            return Err(Miss::from_status(
                response.status(),
                response.headers(),
                failure(Outcome::Unavailable),
            ));
        }
        if !response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.split(';').next())
            .is_some_and(|mime| mime.trim().eq_ignore_ascii_case(content_type))
        {
            return Err(failure(Outcome::MalformedReply).into());
        }
        let bytes = bounded_bytes(response, cap)
            .await
            .map_err(|outcome| Miss::from_body(outcome, failure))?;
        if bytes.is_empty() {
            return Err(failure(Outcome::EmptyResult).into());
        }
        Ok(bytes)
    }
}
