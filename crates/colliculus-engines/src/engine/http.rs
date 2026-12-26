//! Building the HTTP client, writing large requests and collecting replies, for
//! every vendor family.

use super::{common, ClassifiedOutcome, EngineReport};
use base64::{display::Base64Display, engine::general_purpose::STANDARD};
use reqwest::{
    header::{HeaderMap, CONTENT_TYPE, RETRY_AFTER},
    Client, RequestBuilder, Response, StatusCode, Url,
};
use serde::{Serialize, Serializer};
use serde_json::Value;

// The most bytes a reply may have, by what it carries. A vendor that sends more
// is refused, so that a broken or endless reply can't use up the memory of the
// process. Media inside JSON is base64, a third larger than the file itself.
pub(crate) const ERROR_BYTES: usize = 64 * 1024;
/// Transcripts, tickets, job states and other text. A transcript may come with
/// the time of every word of a recording of many hours.
pub(crate) const TEXT_BYTES: usize = 64 * 1024 * 1024;
/// A bit more than an hour of WAV at 24 kHz. The longest text that a speech model
/// takes in one request becomes about 40 minutes.
pub(crate) const SPEECH_BYTES: usize = 192 * 1024 * 1024;
pub(crate) const IMAGE_BYTES: usize = 64 * 1024 * 1024;
pub(crate) const VIDEO_JSON_BYTES: usize = 256 * 1024 * 1024;
/// A video downloaded as a file.
pub(crate) const VIDEO_BYTES: usize = 128 * 1024 * 1024;

pub(crate) fn client() -> Client {
    // Redirects must not forward an attempt's authentication to another endpoint.
    crate::tls::http_client()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("HTTP client initialization")
}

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

pub(crate) struct Collected {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub bytes: Result<Vec<u8>, ClassifiedOutcome>,
}

/// Reads a reply of at most `limit` bytes, or `ERROR_BYTES` if its status is an
/// error. The headers outlive a body that can't be read: they carry the request
/// id, the retry hint and, for some vendors, what was billed.
pub(crate) async fn collect(response: Response, limit: usize) -> Collected {
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = if status.is_success() {
        bounded_bytes(response, limit).await
    } else {
        match bounded_bytes(response, ERROR_BYTES).await {
            // The status alone still classifies an error that is too long to read.
            Err(ClassifiedOutcome::MalformedReply) => Ok(Vec::new()),
            bytes => bytes,
        }
    };
    Collected {
        status,
        headers,
        bytes,
    }
}

pub(crate) struct Reply {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Value,
    pub request_id: Option<String>,
}

impl Reply {
    /// An error reply that isn't JSON has the body `null`; the status classifies it.
    pub(crate) fn from_error(status: StatusCode, headers: HeaderMap, bytes: Vec<u8>) -> Self {
        Self {
            request_id: request_id(&headers),
            status,
            headers,
            body: exact_json(bytes).unwrap_or(Value::Null),
        }
    }
}

pub(crate) fn request_id(headers: &HeaderMap) -> Option<String> {
    headers
        .get("x-request-id")
        .or_else(|| headers.get("x-goog-request-id"))
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned)
}

pub(crate) fn retry_after_ms(headers: &HeaderMap) -> Option<u64> {
    headers
        .get(RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(common::seconds_to_ms)
}

/// Sends a request and reads its JSON reply, whose numbers keep their digits.
pub(crate) async fn receive(
    builder: RequestBuilder,
    limit: usize,
    duration: u64,
    message: &str,
) -> Result<Reply, Box<EngineReport>> {
    let failed = |outcome, id| {
        Box::new(common::error_report(
            outcome, None, None, id, duration, message,
        ))
    };
    let response = builder
        .send()
        .await
        .map_err(|_| failed(ClassifiedOutcome::Unavailable, None))?;
    let Collected {
        status,
        headers,
        bytes,
    } = collect(response, limit).await;
    let bytes = bytes.map_err(|outcome| failed(outcome, request_id(&headers)))?;
    if !status.is_success() {
        return Ok(Reply::from_error(status, headers, bytes));
    }
    let request_id = request_id(&headers);
    let Some(body) = exact_json(bytes) else {
        return Err(failed(ClassifiedOutcome::MalformedReply, request_id));
    };
    Ok(Reply {
        status,
        headers,
        body,
        request_id,
    })
}

/// Reads JSON whose numbers keep every digit, as the object that
/// `common::quantity` understands: `serde_json` would round a vendor's billed
/// decimal to the nearest float. None if it isn't valid JSON or has more than
/// `NUMBERS_MAX` numbers.
///
/// Give it the bytes themselves if they aren't needed later, so that a large
/// body is gone before the parsed value takes its own memory.
pub(crate) fn exact_json(bytes: impl AsRef<[u8]>) -> Option<Value> {
    let quoted = quote_numbers(bytes.as_ref())?;
    drop(bytes);
    serde_json::from_slice(&quoted).ok()
}

/// The most numbers a reply may have. Two bytes of it, a digit and its comma,
/// become an object of several hundred bytes, so the limits on a reply's length
/// alone wouldn't bound the memory it takes. A transcript of ten hours with the
/// times of every word has about half as many.
const NUMBERS_MAX: usize = 1_000_000;

/// Puts each number outside a string into `{"numeric_lexeme":"..."}`. It checks
/// the numbers itself, since the parser then sees only text; everything else is
/// left for the parser to check.
fn quote_numbers(bytes: &[u8]) -> Option<Vec<u8>> {
    // Media replies are one long string with a few numbers around it. The spare
    // room keeps those numbers from doubling the buffer.
    let mut output = Vec::with_capacity(bytes.len() + 4 * 1024);
    let mut rest = bytes;
    let mut numbers = 0;
    while let Some(byte) = rest.first() {
        let len = match byte {
            b'"' => string_len(rest)?,
            b'-' | b'0'..=b'9' => {
                numbers += 1;
                if numbers > NUMBERS_MAX {
                    return None;
                }
                let (number, tail) = rest.split_at(number_len(rest)?);
                output.extend_from_slice(b"{\"numeric_lexeme\":\"");
                output.extend_from_slice(number);
                output.extend_from_slice(b"\"}");
                rest = tail;
                continue;
            }
            _ => rest
                .iter()
                .take_while(|byte| !matches!(byte, b'"' | b'-' | b'0'..=b'9'))
                .count(),
        };
        let (other, tail) = rest.split_at(len);
        output.extend_from_slice(other);
        rest = tail;
    }
    Some(output)
}

/// The length of the JSON string at the start of `bytes`, with both quote marks.
fn string_len(bytes: &[u8]) -> Option<usize> {
    let mut end = 1;
    loop {
        end += bytes
            .get(end..)?
            .iter()
            .position(|byte| matches!(byte, b'"' | b'\\'))?;
        if bytes[end] == b'"' {
            return Some(end + 1);
        }
        end += 2;
    }
}

/// The length of the JSON number at the start of `bytes`.
fn number_len(bytes: &[u8]) -> Option<usize> {
    let digits = |from: usize| {
        bytes[from..]
            .iter()
            .take_while(|byte| byte.is_ascii_digit())
            .count()
    };
    let mut end = usize::from(bytes.first() == Some(&b'-'));
    let whole = digits(end);
    if whole == 0 || (whole > 1 && bytes[end] == b'0') {
        return None;
    }
    end += whole;
    if bytes.get(end) == Some(&b'.') {
        let fraction = digits(end + 1);
        if fraction == 0 {
            return None;
        }
        end += 1 + fraction;
    }
    if matches!(bytes.get(end), Some(b'e' | b'E')) {
        let sign = usize::from(matches!(bytes.get(end + 1), Some(b'+' | b'-')));
        let exponent = digits(end + 1 + sign);
        if exponent == 0 {
            return None;
        }
        end += 1 + sign + exponent;
    }
    Some(end)
}

/// A recording inside a JSON body. It becomes base64 while the body is written,
/// so a long recording is encoded once, straight into the request.
pub(crate) struct Base64<'a>(pub &'a [u8]);

impl Serialize for Base64<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(&Base64Display::new(self.0, &STANDARD))
    }
}

/// Like `RequestBuilder::json`, for a body that holds `media` as `Base64`. The
/// room for it is taken at once, because a growing buffer copies what it has.
pub(crate) fn json_with_media(
    builder: RequestBuilder,
    body: &impl Serialize,
    media: &[u8],
) -> RequestBuilder {
    let mut bytes = Vec::with_capacity(media.len().div_ceil(3) * 4 + 16 * 1024);
    serde_json::to_writer(&mut bytes, body).expect("a request body is always valid JSON");
    builder.header(CONTENT_TYPE, "application/json").body(bytes)
}

#[cfg(test)]
pub(crate) mod tests;
