use super::*;
use crate::engine::{
    AuthDescriptor, AuthScheme, EngineCredential, EngineFailure, InvalidKeyEvidence, InvalidKeyRule,
};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use colliculus_core::{
    clock::SystemClock,
    jobs::{JobService, Jobs, LaneOptions},
    objects::{ObjectService, Objects},
    routing::StubRouting,
    store::Store,
};
use cortexkit_role_media::{
    describe::Kind,
    jobs::{SubmitRequest, SynthesizeInput},
    objects::{verify_object, ReadRequest},
};
use std::{
    io::Cursor,
    sync::{Arc, Mutex},
};
use symphonia::core::{
    codecs::DecoderOptions, formats::FormatOptions, io::MediaSourceStream, meta::MetadataOptions,
    probe::Hint,
};
use wiremock::{matchers::any, Mock, MockServer, ResponseTemplate};

const MODEL: &str = "eleven_flash_v2_5";
const VOICE: &str = "JBFqnCBsd6RMkjVDRZzb";

fn row() -> crate::rows::EngineRow {
    crate::rows::compiled_rows()
        .unwrap()
        .into_iter()
        .find(|row| row.engine.provider == "elevenlabs" && row.engine.model == MODEL)
        .unwrap()
}

fn request(origin: &str, format: &str) -> EngineRequest {
    let fixture: Value =
        serde_json::from_str(include_str!("../rows/fusiform-batch1.json")).unwrap();
    let entry = fixture["engines"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["provider"] == "elevenlabs" && entry["model"] == MODEL)
        .unwrap();
    let wire_api = entry["wire_api"].as_str().unwrap();
    let mut url = reqwest::Url::parse(wire_api).unwrap();
    let loopback = reqwest::Url::parse(origin).unwrap();
    url.set_host(loopback.host_str()).unwrap();
    url.set_scheme(loopback.scheme()).unwrap();
    url.set_port(loopback.port()).unwrap();
    url.set_path(&format!("{}/prefix-x", url.path()));
    EngineRequest {
        url: crate::rows::request_url(url.as_str(), &row()),
        request: SubmitRequest::new(
            "speech-job".into(),
            Kind::Synthesize,
            JobInput::Synthesize(SynthesizeInput::new(
                "Merhaba dünya".into(),
                VOICE.into(),
                format.into(),
            )),
            MODEL.into(),
        ),
        credential: Some(EngineCredential::new(
            (65..81).collect::<Vec<u8>>(),
            AuthDescriptor {
                header: "xi-api-key".into(),
                scheme: AuthScheme::Raw,
            },
            InvalidKeyRule::Never,
        )),
        media: vec![],
        terms: vec![],
        decoded_duration_ms: 0,
        vendor_job: None,
    }
}

#[test]
fn compiled_inventory_matches_catalog_and_documented_limits() {
    let row = row();
    let fixture: Value =
        serde_json::from_str(include_str!("../rows/fusiform-batch1.json")).unwrap();
    let entry = fixture["engines"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["provider"] == "elevenlabs")
        .unwrap();
    assert_eq!(row.engine.model, entry["model"]);
    assert_eq!(json!(row.rate_keys), entry["rate_keys"]);
    assert_eq!(
        crate::rows::request_url(entry["wire_api"].as_str().unwrap(), &row),
        entry["url"]
    );
    assert_eq!(row.engine.formats, ["audio/mpeg", "audio/wav"]);
    // The API example supplies this voice and documents both requested formats:
    // https://elevenlabs.io/docs/api-reference/text-to-speech/convert.md
    assert_eq!(row.engine.voices.unwrap(), [VOICE]);
    // Flash accepts 40,000 characters; submit measures UTF-8 bytes, not characters.
    // https://elevenlabs.io/docs/overview/models/
    assert_eq!(row.engine.max_input_bytes, Some(4 * 40_000));
}

fn audio(format: &str, large: bool) -> Vec<u8> {
    if format == "audio/mpeg" {
        // Silent MPEG-1 layer III frames, 1,152 samples at 44,100 Hz each.
        let mut frame = vec![0; 417];
        frame[..4].copy_from_slice(&[0xff, 0xfb, 0x90, 0x64]);
        frame.repeat(if large { 5100 } else { 3 })
    } else {
        // A standalone WAV fixture, independent of the production media builders.
        let size = if large { 2_100_000_u32 } else { 4800_u32 };
        let mut wav = b"RIFF".to_vec();
        wav.extend((size + 36).to_le_bytes());
        wav.extend(b"WAVEfmt ");
        wav.extend(16_u32.to_le_bytes());
        wav.extend(1_u16.to_le_bytes());
        wav.extend(1_u16.to_le_bytes());
        wav.extend(24_000_u32.to_le_bytes());
        wav.extend(48_000_u32.to_le_bytes());
        wav.extend(2_u16.to_le_bytes());
        wav.extend(16_u16.to_le_bytes());
        wav.extend(b"data");
        wav.extend(size.to_le_bytes());
        wav.resize(size as usize + 44, 0);
        wav
    }
}

fn assert_decodes(bytes: Vec<u8>, mime: &str) {
    let stream = MediaSourceStream::new(Box::new(Cursor::new(bytes)), Default::default());
    let mut hint = Hint::new();
    hint.mime_type(mime);
    let mut format = symphonia::default::get_probe()
        .format(
            &hint,
            stream,
            &FormatOptions::default(),
            &MetadataOptions::default(),
        )
        .unwrap()
        .format;
    let track = format.default_track().unwrap();
    let mut decoder = symphonia::default::get_codecs()
        .make(&track.codec_params, &DecoderOptions::default())
        .unwrap();
    let mut frames = 0;
    while let Ok(packet) = format.next_packet() {
        frames += decoder.decode(&packet).unwrap().frames();
    }
    assert!(frames > 0);
}

fn objects() -> Arc<Objects> {
    let mut store = Store::in_memory().unwrap();
    store
        .migrate(colliculus_core::objects::migrations())
        .unwrap();
    Arc::new(Objects::new(
        Arc::new(Mutex::new(store)),
        Arc::new(SystemClock),
    ))
}

fn measurement(quantity: &str, measure: Measure, source: Source) -> Vec<Measurement> {
    vec![Measurement::new(
        MeasurementRole::Input,
        Unit::Character,
        quantity.into(),
        measure,
        source,
    )]
}

#[tokio::test]
async fn binary_formats_request_shape_billed_usage_and_stored_integrity() {
    for (mime, wire_format) in [("audio/mpeg", "mp3_44100_128"), ("audio/wav", "wav_24000")] {
        let vendor = MockServer::start().await;
        let bytes = audio(mime, true);
        // Binary response, output_format query, text/model_id and xi-api-key:
        // https://elevenlabs.io/docs/api-reference/text-to-speech/convert.md
        // character-cost and request-id response headers:
        // https://elevenlabs.io/docs/api-reference/introduction.md#tracking-generation-costs
        Mock::given(any())
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("character-cost", "19")
                    .insert_header("request-id", "speech-request")
                    .set_body_raw(bytes.clone(), mime),
            )
            .expect(1)
            .mount(&vendor)
            .await;
        let input = request(&vendor.uri(), mime);
        let engine = Elevenlabs::new();
        assert_eq!(engine.decoded_duration_ms(&input).await.unwrap(), 0);
        let report = engine.run(input).await.unwrap();
        // The header is ElevenLabs' billed count, which can differ from the
        // text's length (13 here), so it is reported exactly as sent.
        assert_eq!(
            report.measurements.unwrap(),
            measurement("19", Measure::Billed, Source::VendorReply)
        );
        assert_eq!(report.vendor_request_id.as_deref(), Some("speech-request"));
        let output = report.outcome.unwrap();
        let JobOutput::Synthesize(speech) = &output else {
            panic!("speech output required")
        };
        let decoded = STANDARD
            .decode(speech.audio.data.as_ref().unwrap())
            .unwrap();
        assert_eq!(decoded, bytes);
        verify_object(&decoded, speech.audio.bytes, &speech.audio.sha256).unwrap();
        assert_decodes(decoded, mime);
        let objects = objects();
        let JobOutput::Synthesize(stored) = objects
            .prepare_output("fixture-principal", "speech-job", output)
            .await
            .unwrap()
        else {
            panic!("speech output required")
        };
        assert_eq!(stored.audio.mime, mime);
        assert!(stored.audio.data.is_none());
        let mut read = Vec::new();
        while read.len() < stored.audio.bytes as usize {
            let chunk = objects
                .read(
                    "fixture-principal",
                    ReadRequest::new(
                        stored.audio.object_id.clone().unwrap(),
                        read.len() as u64,
                        65_536,
                    ),
                )
                .await
                .unwrap();
            let chunk = STANDARD.decode(chunk.data).unwrap();
            assert!(!chunk.is_empty());
            read.extend(chunk);
        }
        assert_eq!(read, bytes);
        verify_object(&read, stored.audio.bytes, &stored.audio.sha256).unwrap();
        let received = vendor.received_requests().await.unwrap();
        assert_eq!(received.len(), 1);
        let sent = &received[0];
        assert_eq!(sent.method, "POST");
        assert_eq!(
            sent.url.path(),
            format!("/v1/prefix-x/text-to-speech/{VOICE}")
        );
        assert_eq!(
            sent.url.query(),
            Some(format!("output_format={wire_format}").as_str())
        );
        assert_eq!(
            sent.body_json::<Value>().unwrap(),
            json!({"text":"Merhaba dünya", "model_id":MODEL})
        );
        assert!(sent.headers["xi-api-key"].as_bytes() == (65..81).collect::<Vec<u8>>());
        assert!(!sent.headers.contains_key("authorization"));
    }
}

#[tokio::test]
async fn missing_or_invalid_billed_count_observes_unicode_scalars_including_spaces() {
    for header in [
        None,
        Some(""),
        Some("-1"),
        Some("1.5"),
        Some("+13"),
        Some("unknown"),
        Some("18446744073709551616"),
    ] {
        let vendor = MockServer::start().await;
        let mut response =
            ResponseTemplate::new(200).set_body_raw(audio("audio/wav", false), "audio/wav");
        if let Some(header) = header {
            response = response.insert_header("character-cost", header);
        }
        Mock::given(any())
            .respond_with(response)
            .expect(1)
            .mount(&vendor)
            .await;
        let report = Elevenlabs::new()
            .run(request(&vendor.uri(), "audio/wav"))
            .await
            .unwrap();
        assert!(report.outcome.is_ok());
        assert_eq!(
            report.measurements.unwrap(),
            measurement("13", Measure::Observed, Source::ProviderMeasured)
        );
    }
}

#[tokio::test]
async fn speech_over_its_limit_is_refused_but_its_stated_price_is_kept() {
    use crate::engine::http::{
        tests::{announced, endless, in_time},
        SPEECH_BYTES,
    };
    for (header, expected) in [
        (
            "request-id: request-1\r\ncharacter-cost: 7\r\n",
            Some(measurement("7", Measure::Billed, Source::VendorReply)),
        ),
        ("request-id: request-1\r\n", None),
    ] {
        let (origin, server) = endless(announced(SPEECH_BYTES, header)).await;
        let report = in_time(Elevenlabs::new().run(request(&origin, "audio/wav")))
            .await
            .unwrap();
        assert_eq!(report.measurements, expected);
        assert_eq!(report.vendor_request_id.as_deref(), Some("request-1"));
        assert_failure(report, Outcome::MalformedReply, None, None);
        in_time(server).await.unwrap();
    }
}

#[tokio::test]
async fn zero_billed_characters_is_not_missing_usage() {
    let vendor = MockServer::start().await;
    Mock::given(any())
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("character-cost", "0")
                .set_body_raw(audio("audio/wav", false), "audio/wav"),
        )
        .expect(1)
        .mount(&vendor)
        .await;
    let report = Elevenlabs::new()
        .run(request(&vendor.uri(), "audio/wav"))
        .await
        .unwrap();
    assert!(report.outcome.is_ok());
    assert_eq!(
        report.measurements.unwrap(),
        measurement("0", Measure::Billed, Source::VendorReply)
    );
}

#[tokio::test]
async fn unsafe_voice_and_unsupported_input_are_refused_before_send() {
    let vendor = MockServer::start().await;
    for voice in ["../x?y#z", "", "voice-id", "voïce", "%2f", "a/b"] {
        let mut input = request(&vendor.uri(), "audio/wav");
        let JobInput::Synthesize(speech) = &mut input.request.input else {
            unreachable!()
        };
        speech.voice = voice.into();
        let refusal = Elevenlabs::new().run(input).await.unwrap_err();
        assert_eq!(refusal.code, "invalid_params");
        assert_eq!(refusal.detail.members["field"], "input.voice");
    }
    assert_eq!(
        Elevenlabs::new()
            .run(request(&vendor.uri(), "audio/unknown"))
            .await
            .unwrap_err()
            .code,
        "invalid_params"
    );
    assert!(vendor.received_requests().await.unwrap().is_empty());
}

fn assert_failure(report: EngineReport, expected: Outcome, code: Option<&str>, retry: Option<u64>) {
    let Err(EngineFailure::Classified {
        outcome,
        provider_code,
        retry_after_ms,
        message,
    }) = report.outcome
    else {
        panic!("classified failure required")
    };
    assert_eq!(outcome, expected);
    assert_eq!(provider_code.as_deref(), code);
    assert_eq!(retry_after_ms, retry);
    assert_eq!(message, FAILURE);
    assert!(!message.contains("VENDOR_MESSAGE_MUST_NOT_LEAVE"));
}

fn evidence(code: Option<&str>) -> InvalidKeyRule {
    InvalidKeyRule::Vault(InvalidKeyEvidence {
        status: 401,
        error_code: code.map(str::to_owned),
        error_code_field: code.map(|_| "/detail/status".into()),
    })
}

#[tokio::test]
async fn invalid_key_requires_vault_evidence_not_just_401() {
    // Documented detail.status codes and error shape:
    // https://elevenlabs.io/docs/help-center/technical/api-error-code-400-or-401.md
    for (rule, expected) in [
        (InvalidKeyRule::Never, Outcome::Refused),
        (InvalidKeyRule::Legacy, Outcome::Refused),
        (
            evidence(Some("invalid_api_key")),
            Outcome::CredentialInvalid,
        ),
        (evidence(None), Outcome::CredentialInvalid),
        (evidence(Some("different_code")), Outcome::Refused),
    ] {
        let vendor = MockServer::start().await;
        Mock::given(any())
            .respond_with(ResponseTemplate::new(401).set_body_json(json!({"detail":{
            "status":"invalid_api_key", "message":"VENDOR_MESSAGE_MUST_NOT_LEAVE"}})))
            .expect(1)
            .mount(&vendor)
            .await;
        let mut input = request(&vendor.uri(), "audio/wav");
        input.credential.as_mut().unwrap().invalid_key = rule;
        assert_failure(
            Elevenlabs::new().run(input).await.unwrap(),
            expected,
            Some("invalid_api_key"),
            None,
        );
    }
}

#[tokio::test]
async fn documented_quota_precedes_even_codeless_invalid_key_evidence() {
    // quota_exceeded means insufficient credits, not an invalid credential or rate limit:
    // https://elevenlabs.io/docs/help-center/technical/api-error-code-400-or-401.md
    for status in [401, 429] {
        let vendor = MockServer::start().await;
        Mock::given(any())
            .respond_with(
                ResponseTemplate::new(status).set_body_json(json!({"detail":{
            "status":"quota_exceeded", "message":"VENDOR_MESSAGE_MUST_NOT_LEAVE"}})),
            )
            .expect(1)
            .mount(&vendor)
            .await;
        let mut input = request(&vendor.uri(), "audio/wav");
        input.credential.as_mut().unwrap().invalid_key = evidence(None);
        assert_failure(
            Elevenlabs::new().run(input).await.unwrap(),
            Outcome::Billing,
            Some("quota_exceeded"),
            None,
        );
    }
}

#[tokio::test]
async fn rate_limits_refusals_and_server_errors_never_copy_messages() {
    // ElevenLabs documents system_busy and too_many_concurrent_requests at 429,
    // but no retry header: https://elevenlabs.io/docs/help-center/technical/api-error-code-429.md
    // Honor standard Retry-After delay-seconds (RFC 9110 section 10.2.3), else
    // use the shared rate-limit fallback rather than inventing a vendor delay.
    for (status, code, hint, expected, retry) in [
        (
            429,
            "system_busy",
            Some("2"),
            Outcome::RateLimited,
            Some(2000),
        ),
        (
            429,
            "too_many_concurrent_requests",
            None,
            Outcome::RateLimited,
            Some(20_000),
        ),
        (
            400,
            "max_character_limit_exceeded",
            None,
            Outcome::Refused,
            None,
        ),
        (404, "voice_not_found", None, Outcome::Refused, None),
        (
            402,
            "unrecognized_billing_code",
            None,
            Outcome::Refused,
            None,
        ),
        (
            500,
            "internal_error",
            None,
            Outcome::Unavailable,
            Some(5000),
        ),
    ] {
        let vendor = MockServer::start().await;
        let mut response = ResponseTemplate::new(status).set_body_json(json!({"detail":{
            "status":code, "message":"VENDOR_MESSAGE_MUST_NOT_LEAVE"}}));
        if let Some(hint) = hint {
            response = response.insert_header("retry-after", hint);
        }
        Mock::given(any())
            .respond_with(response)
            .expect(1)
            .mount(&vendor)
            .await;
        assert_failure(
            Elevenlabs::new()
                .run(request(&vendor.uri(), "audio/wav"))
                .await
                .unwrap(),
            expected,
            Some(code),
            retry,
        );
    }
}

#[tokio::test]
async fn unbounded_or_non_json_error_codes_are_not_retained() {
    for body in [
        json!({"detail":{"status":"x".repeat(129), "message":"VENDOR_MESSAGE_MUST_NOT_LEAVE"}})
            .to_string(),
        "not json".into(),
    ] {
        let vendor = MockServer::start().await;
        Mock::given(any())
            .respond_with(ResponseTemplate::new(400).set_body_string(body))
            .expect(1)
            .mount(&vendor)
            .await;
        assert_failure(
            Elevenlabs::new()
                .run(request(&vendor.uri(), "audio/wav"))
                .await
                .unwrap(),
            Outcome::Refused,
            None,
            None,
        );
    }
}

#[tokio::test]
async fn transport_and_client_timeout_are_unavailable() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    drop(listener);
    assert_failure(
        Elevenlabs::new()
            .run(request(&origin, "audio/wav"))
            .await
            .unwrap(),
        Outcome::Unavailable,
        None,
        Some(5000),
    );
    let vendor = MockServer::start().await;
    Mock::given(any())
        .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_millis(200)))
        .expect(1)
        .mount(&vendor)
        .await;
    assert_failure(
        Elevenlabs::new()
            .with_timeout(Duration::from_millis(30))
            .run(request(&vendor.uri(), "audio/wav"))
            .await
            .unwrap(),
        Outcome::Unavailable,
        None,
        Some(5000),
    );
}

#[tokio::test]
async fn redirect_is_not_followed_or_forwarded_to_another_host() {
    let elsewhere = MockServer::start().await;
    let vendor = MockServer::start().await;
    Mock::given(any())
        .respond_with(ResponseTemplate::new(200))
        .expect(0)
        .mount(&elsewhere)
        .await;
    Mock::given(any())
        .respond_with(
            ResponseTemplate::new(302)
                .insert_header("location", format!("{}/collect", elsewhere.uri())),
        )
        .expect(1)
        .mount(&vendor)
        .await;
    assert_failure(
        Elevenlabs::new()
            .run(request(&vendor.uri(), "audio/wav"))
            .await
            .unwrap(),
        Outcome::Unavailable,
        None,
        Some(5000),
    );
    assert!(elsewhere.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn documented_character_limit_accepts_multibyte_text_at_submit() {
    let mut fact = row().engine;
    // Isolate submit's format/voice/byte validation from routing admission.
    fact.local = true;
    let mut store = Store::in_memory().unwrap();
    store.migrate(colliculus_core::jobs::migrations()).unwrap();
    store.migrate(colliculus_core::usage::migrations()).unwrap();
    store
        .migrate(colliculus_core::objects::migrations())
        .unwrap();
    let store = Arc::new(Mutex::new(store));
    let clock = Arc::new(SystemClock);
    let objects = Arc::new(Objects::new(store.clone(), clock.clone()));
    let jobs = Jobs::new(
        store,
        clock,
        vec![fact],
        LaneOptions::default(),
        objects,
        Arc::new(StubRouting),
        None,
    );
    let mut input = request("http://127.0.0.1", "audio/wav").request;
    let JobInput::Synthesize(speech) = &mut input.input else {
        unreachable!()
    };
    speech.text = "🦀".repeat(40_000);
    assert_eq!(speech.text.len(), 160_000);
    jobs.submit("fixture-principal", input).await.unwrap();
    jobs.shutdown().await.unwrap();
}
