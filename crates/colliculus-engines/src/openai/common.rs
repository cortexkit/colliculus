pub(crate) use crate::engine::ClassifiedOutcome as Outcome;
use crate::engine::{EngineCredential, EngineFailure, EngineReport, EngineRequest};
use base64::{engine::general_purpose::STANDARD, Engine as _};
pub(crate) use cortexkit_role_media::usage::{MeasurementRole as Role, Unit};
use cortexkit_role_media::{
    errors::{Refusal, RefusalClass, RefusalDetail},
    jobs::{JobInput, JobOutput, TranscribeInput, TranscribeOutput},
    objects::MediaValue,
    usage::{decimal_is_valid, Measure, Measurement, Source},
};
use reqwest::{
    header::{HeaderMap, HeaderValue},
    Client, RequestBuilder, StatusCode,
};
use serde_json::Value;
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

pub(crate) fn client() -> Client {
    // Unit tests construct adapters without going through the module binary.
    #[cfg(test)]
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

    // Redirects must not forward an attempt's authentication to another endpoint.
    Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("HTTP client initialization")
}

pub(crate) fn invalid_input() -> Refusal {
    Refusal::new(
        "invalid_params".into(),
        "expected transcription audio".into(),
        RefusalDetail::new(RefusalClass::Permanent)
            .with_members([("field".into(), Value::String("input.audio".into()))].into()),
    )
}

pub(crate) fn input(request: &EngineRequest) -> Result<&TranscribeInput, Refusal> {
    match &request.request.input {
        JobInput::Transcribe(input) => Ok(input),
        _ => Err(invalid_input()),
    }
}

pub(crate) fn language(input: &TranscribeInput) -> Option<String> {
    input.language.as_ref().map(|language| {
        language
            .split('-')
            .next()
            .unwrap_or(language)
            .to_lowercase()
    })
}

pub(crate) fn bias_sentence(request: &EngineRequest) -> Option<String> {
    (!request.terms.is_empty()).then(|| {
        format!(
            "Names that may be spoken: {}.",
            request
                .terms
                .iter()
                .map(|term| term.text.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        )
    })
}

pub(crate) fn auth_header(credential: &EngineCredential) -> Result<HeaderValue, Refusal> {
    let mut bytes = Zeroizing::new(
        if credential.auth.scheme == crate::engine::AuthScheme::Bearer {
            b"Bearer ".to_vec()
        } else {
            Vec::new()
        },
    );
    bytes.extend_from_slice(credential.expose());
    let mut header = HeaderValue::from_bytes(&bytes).map_err(|_| invalid_input())?;
    header.set_sensitive(true);
    Ok(header)
}

pub(crate) fn provider_code(value: Option<&Value>) -> Option<String> {
    value
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty() && value.chars().count() <= 128)
        .map(str::to_owned)
}

pub(crate) const TRANSCRIPTION_FAILURE: &str = "transcription provider did not return usable text";

pub(crate) fn failure(
    outcome: Outcome,
    code: Option<String>,
    hint: Option<u64>,
    message: &str,
) -> EngineFailure {
    let retry_after_ms = match outcome {
        Outcome::RateLimited => Some(hint.unwrap_or(20_000)),
        Outcome::Unavailable => Some(5_000),
        _ => None,
    };
    // Vendor messages can echo submitted data or authentication; keep only the bounded code.
    EngineFailure::Classified {
        outcome,
        message: message.into(),
        provider_code: code,
        retry_after_ms,
    }
}

pub(crate) fn error_report(
    outcome: Outcome,
    code: Option<String>,
    hint: Option<u64>,
    id: Option<String>,
    duration: u64,
    message: &str,
) -> EngineReport {
    EngineReport::new(
        Err(failure(outcome, code, hint, message)),
        None,
        id,
        duration,
    )
}

pub(crate) struct Reply {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Value,
    pub request_id: Option<String>,
}

pub(crate) async fn receive(
    builder: RequestBuilder,
    duration: u64,
    message: &str,
) -> Result<Reply, Box<EngineReport>> {
    let response = builder.send().await.map_err(|_| {
        Box::new(error_report(
            Outcome::Unavailable,
            None,
            None,
            None,
            duration,
            message,
        ))
    })?;
    let status = response.status();
    let headers = response.headers().clone();
    let request_id = headers
        .get("x-request-id")
        .or_else(|| headers.get("x-goog-request-id"))
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let bytes = response.bytes().await.map_err(|_| {
        Box::new(error_report(
            Outcome::Unavailable,
            None,
            None,
            request_id.clone(),
            duration,
            message,
        ))
    })?;
    let body = match exact_json(&bytes) {
        Ok(body) => body,
        Err(_) if !status.is_success() => Value::Null,
        Err(_) => {
            return Err(Box::new(error_report(
                Outcome::MalformedReply,
                None,
                None,
                request_id,
                duration,
                message,
            )))
        }
    };
    Ok(Reply {
        status,
        headers,
        body,
        request_id,
    })
}

// Preserve numeric lexemes for usage: serde_json's default floating-point representation
// can round a vendor's decimal quantity. Validate first, then quote only unquoted numbers.
pub(crate) fn exact_json(bytes: &[u8]) -> Result<Value, serde_json::Error> {
    serde_json::from_slice::<Value>(bytes)?;
    let mut output = Vec::with_capacity(bytes.len());
    let (mut i, mut quoted, mut escaped) = (0, false, false);
    while i < bytes.len() {
        let byte = bytes[i];
        if quoted {
            output.push(byte);
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == b'"' {
                quoted = false;
            }
            i += 1;
        } else if byte == b'-' || byte.is_ascii_digit() {
            let start = i;
            while i < bytes.len()
                && matches!(bytes[i], b'0'..=b'9' | b'-' | b'+' | b'.' | b'e' | b'E')
            {
                i += 1;
            }
            output.extend_from_slice(b"{\"numeric_lexeme\":\"");
            output.extend_from_slice(&bytes[start..i]);
            output.extend_from_slice(b"\"}");
        } else {
            quoted = byte == b'"';
            output.push(byte);
            i += 1;
        }
    }
    serde_json::from_slice(&output)
}

pub(crate) fn quantity(value: &Value) -> Option<String> {
    let text = value.get("numeric_lexeme")?.as_str()?;
    let (coefficient, exponent) = text.split_once(['e', 'E']).unwrap_or((text, "0"));
    let exponent = exponent.parse::<i32>().ok()?;
    let (whole, fraction) = coefficient.split_once('.').unwrap_or((coefficient, ""));
    let mut digits = format!("{whole}{fraction}");
    if !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let scale = i32::try_from(fraction.len()).ok()?.checked_sub(exponent)?;
    // Contract quantities have at most nine fractional digits and fit in an i64.
    // Reject unrepresentable values rather than rounding a vendor measurement.
    if !(-19..=i32::try_from(digits.len()).ok()?.checked_add(9)?).contains(&scale) {
        return None;
    }
    if scale < 0 {
        digits.extend(std::iter::repeat_n('0', usize::try_from(-scale).ok()?));
    } else {
        let scale = usize::try_from(scale).ok()?;
        if scale >= digits.len() {
            digits = format!("{}{}", "0".repeat(scale + 1 - digits.len()), digits);
        }
        digits.insert(digits.len() - scale, '.');
    }
    if digits.contains('.') {
        digits = digits
            .trim_end_matches('0')
            .trim_end_matches('.')
            .to_owned();
    }
    digits = digits.trim_start_matches('0').to_owned();
    if digits.is_empty() || digits.starts_with('.') {
        digits.insert(0, '0');
    }
    decimal_is_valid(&digits).then_some(digits)
}

pub(crate) fn push_number(
    measurements: &mut Vec<Measurement>,
    value: &Value,
    role: Role,
    unit: Unit,
) {
    if let Some(quantity) = quantity(value) {
        push_quantity(measurements, quantity, role, unit);
    }
}

pub(crate) fn push_quantity(
    measurements: &mut Vec<Measurement>,
    quantity: String,
    role: Role,
    unit: Unit,
) {
    measurements.push(Measurement::new(
        role,
        unit,
        quantity,
        Measure::Billed,
        Source::VendorReply,
    ));
}

pub(crate) fn seconds_to_ms(value: &str) -> Option<u64> {
    let (seconds, fraction) = value.split_once('.').unwrap_or((value, ""));
    if seconds.is_empty()
        || !seconds.bytes().all(|b| b.is_ascii_digit())
        || !fraction.bytes().all(|b| b.is_ascii_digit())
        || (value.contains('.') && fraction.is_empty())
    {
        return None;
    }
    let seconds = seconds.parse::<u64>().ok()?.checked_mul(1000)?;
    let mut millis = fraction
        .bytes()
        .take(3)
        .fold(0, |n, b| n * 10 + u64::from(b - b'0'));
    for _ in fraction.len()..3 {
        millis *= 10;
    }
    seconds.checked_add(millis)
}

pub(crate) fn success_report(
    output: JobOutput,
    measurements: Vec<Measurement>,
    id: Option<String>,
    duration: u64,
) -> EngineReport {
    EngineReport::new(Ok(output), Some(measurements), id, duration)
}

pub(crate) fn transcribe_report(
    text: Option<String>,
    mut measurements: Vec<Measurement>,
    id: Option<String>,
    duration: u64,
) -> EngineReport {
    let outcome = match text {
        Some(text) if text.trim().is_empty() => Err(failure(
            Outcome::EmptyResult,
            None,
            None,
            TRANSCRIPTION_FAILURE,
        )),
        Some(text) => Ok(JobOutput::Transcribe(TranscribeOutput::new(
            text,
            vec![],
            false,
        ))),
        None => Err(failure(
            Outcome::MalformedReply,
            None,
            None,
            TRANSCRIPTION_FAILURE,
        )),
    };
    if measurements.is_empty() {
        let seconds = format!("{}.{:03}", duration / 1000, duration % 1000);
        let seconds = seconds
            .trim_end_matches('0')
            .trim_end_matches('.')
            .to_owned();
        measurements.push(Measurement::new(
            Role::InputAudio,
            Unit::Second,
            seconds,
            Measure::Observed,
            Source::ProviderMeasured,
        ));
    }
    match outcome {
        Ok(output) => success_report(output, measurements, id, duration),
        Err(failure) => EngineReport::new(Err(failure), Some(measurements), id, duration),
    }
}

// Generation adapters share these builders so integrity metadata describes the
// decoded bytes, not their base64 representation or the vendor's headers.
#[allow(dead_code)]
pub(crate) fn inline_media(mime: &str, bytes: &[u8]) -> MediaValue {
    MediaValue::new(
        mime.into(),
        bytes.len() as u64,
        format!("{:x}", Sha256::digest(bytes)),
    )
    .with_data(STANDARD.encode(bytes))
}

/// Wrap PCM without resampling; the caller supplies the source audio's format.
#[allow(dead_code)]
pub(crate) fn pcm_wav(
    pcm: &[u8],
    sample_rate: u32,
    channels: u16,
    bits_per_sample: u16,
) -> Option<Vec<u8>> {
    if sample_rate == 0
        || channels == 0
        || bits_per_sample == 0
        || !bits_per_sample.is_multiple_of(8)
    {
        return None;
    }
    let block_align = channels.checked_mul(bits_per_sample / 8)?;
    if !pcm.len().is_multiple_of(usize::from(block_align)) {
        return None;
    }
    let byte_rate = sample_rate.checked_mul(u32::from(block_align))?;
    let data_len = u32::try_from(pcm.len()).ok()?;
    let riff_len = data_len.checked_add(36)?.checked_add(data_len % 2)?;
    let mut wav = Vec::new();
    wav.extend_from_slice(b"RIFF");
    wav.extend_from_slice(&riff_len.to_le_bytes());
    wav.extend_from_slice(b"WAVEfmt ");
    wav.extend_from_slice(&16_u32.to_le_bytes());
    wav.extend_from_slice(&1_u16.to_le_bytes());
    wav.extend_from_slice(&channels.to_le_bytes());
    wav.extend_from_slice(&sample_rate.to_le_bytes());
    wav.extend_from_slice(&byte_rate.to_le_bytes());
    wav.extend_from_slice(&block_align.to_le_bytes());
    wav.extend_from_slice(&bits_per_sample.to_le_bytes());
    wav.extend_from_slice(b"data");
    wav.extend_from_slice(&data_len.to_le_bytes());
    wav.extend_from_slice(pcm);
    if !data_len.is_multiple_of(2) {
        wav.push(0);
    }
    Some(wav)
}

#[cfg(test)]
mod tests;
