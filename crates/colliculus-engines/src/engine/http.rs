use super::ClassifiedOutcome;
use reqwest::{Response, Url};

pub(crate) fn https_url(raw: &str) -> Option<Url> {
    let url = Url::parse(raw).ok()?;
    (url.scheme() == "https" && url.username().is_empty() && url.password().is_none())
        .then_some(url)
}

pub(crate) async fn bounded_bytes(
    mut response: Response,
    cap: usize,
) -> Result<Vec<u8>, ClassifiedOutcome> {
    if response
        .content_length()
        .is_some_and(|len| len > cap as u64)
    {
        return Err(ClassifiedOutcome::MalformedReply);
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| ClassifiedOutcome::Unavailable)?
    {
        if chunk.len() > cap - bytes.len() {
            return Err(ClassifiedOutcome::MalformedReply);
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}
