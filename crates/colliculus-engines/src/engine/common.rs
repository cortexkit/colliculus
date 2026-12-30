//! Request and report pieces that every vendor family shares.

pub(crate) use super::ClassifiedOutcome as Outcome;
use super::{EngineCredential, EngineFailure, EngineReport, EngineRequest};
use base64::{engine::general_purpose::STANDARD, Engine as _};
pub(crate) use cortexkit_role_media::usage::{MeasurementRole as Role, Unit};
use cortexkit_role_media::{
    errors::{Refusal, RefusalClass, RefusalDetail},
    jobs::{JobInput, JobOutput, TranscribeInput, TranscribeOutput},
    objects::MediaValue,
    usage::{decimal_is_valid, Measure, Measurement, Source},
};
use reqwest::header::HeaderValue;
use serde_json::Value;
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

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
    let prefix = credential.auth.scheme.prefix().ok_or_else(invalid_input)?;
    let mut bytes = Zeroizing::new(prefix.to_vec());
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

/// An id from a reply, if it is safe to put into an address and to keep in a record.
/// A reply can hold an address instead of an id, or repeat the key.
pub(crate) fn safe_id<'a>(id: &'a str, key: &[u8]) -> Option<&'a str> {
    (!id.is_empty()
        && id.len() <= 256
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        && !holds_key(id, key))
    .then_some(id)
}

pub(crate) fn holds_key(text: &str, key: &[u8]) -> bool {
    !key.is_empty() && text.as_bytes().windows(key.len()).any(|part| part == key)
}

pub(crate) const TRANSCRIPTION_FAILURE: &str = "transcription provider did not return usable text";

/// The provider code of a 401 that isn't enough for the vault to give up the key,
/// because the provider also answers so for other reasons. The media tool still tells
/// a Fonso to look at the key first.
pub(crate) fn unauthorized(status: u16, outcome: &Outcome) -> Option<String> {
    (status == 401 && *outcome == Outcome::Refused).then(|| "unauthorized".to_owned())
}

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

/// A number from `http::exact_json` as a contract quantity.
pub(crate) fn quantity(value: &Value) -> Option<String> {
    decimal(value.get("numeric_lexeme")?.as_str()?)
}

/// A JSON number's text as a contract quantity, which has at most nine decimals
/// and no exponent. A vendor may send more decimals, for example a sum of floats
/// such as 4.300000000000001. The amount is then rounded, which changes it by less
/// than a billionth of a unit; dropping it would leave out the whole charge.
pub(crate) fn decimal(text: &str) -> Option<String> {
    const DECIMALS: i32 = 9;
    let (coefficient, exponent) = text.split_once(['e', 'E']).unwrap_or((text, "0"));
    let exponent = exponent.parse::<i32>().ok()?;
    let (whole, fraction) = coefficient.split_once('.').unwrap_or((coefficient, ""));
    let mut digits = format!("{whole}{fraction}");
    if !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let mut scale = i32::try_from(fraction.len()).ok()?.checked_sub(exponent)?;
    if scale > DECIMALS {
        let kept = digits
            .len()
            .checked_sub(usize::try_from(scale - DECIMALS).ok()?);
        let (value, round_up) = match kept {
            // Less than a tenth of the smallest quantity.
            None => (0, false),
            Some(kept) => (
                match &digits[..kept] {
                    "" => 0,
                    kept => kept.parse::<u128>().ok()?,
                },
                digits.as_bytes()[kept] >= b'5',
            ),
        };
        digits = value.checked_add(u128::from(round_up))?.to_string();
        scale = DECIMALS;
    }
    // A quantity's digits also have to fit in an i64.
    if scale < -19 {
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
pub(crate) fn inline_media(mime: &str, bytes: &[u8]) -> MediaValue {
    MediaValue::new(
        mime.into(),
        bytes.len() as u64,
        format!("{:x}", Sha256::digest(bytes)),
    )
    .with_data(STANDARD.encode(bytes))
}

/// Wrap mono 16-bit PCM without resampling; the caller supplies its sample rate.
pub(crate) fn pcm_wav(pcm: &[u8], sample_rate: u32) -> Option<Vec<u8>> {
    const FRAME_BYTES: u16 = 2;
    if sample_rate == 0 || !pcm.len().is_multiple_of(usize::from(FRAME_BYTES)) {
        return None;
    }
    let byte_rate = sample_rate.checked_mul(u32::from(FRAME_BYTES))?;
    let data_len = u32::try_from(pcm.len()).ok()?;
    let riff_len = data_len.checked_add(36)?;
    let mut wav = Vec::with_capacity(pcm.len() + 44);
    wav.extend_from_slice(b"RIFF");
    wav.extend_from_slice(&riff_len.to_le_bytes());
    wav.extend_from_slice(b"WAVEfmt ");
    wav.extend_from_slice(&16_u32.to_le_bytes());
    wav.extend_from_slice(&1_u16.to_le_bytes()); // PCM
    wav.extend_from_slice(&1_u16.to_le_bytes()); // one channel
    wav.extend_from_slice(&sample_rate.to_le_bytes());
    wav.extend_from_slice(&byte_rate.to_le_bytes());
    wav.extend_from_slice(&FRAME_BYTES.to_le_bytes());
    wav.extend_from_slice(&16_u16.to_le_bytes()); // bits per sample
    wav.extend_from_slice(b"data");
    wav.extend_from_slice(&data_len.to_le_bytes());
    wav.extend_from_slice(pcm);
    Some(wav)
}

#[cfg(test)]
mod tests;
