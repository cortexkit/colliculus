use super::*;
use crate::{
    engine::{
        AuthDescriptor, AuthScheme, CancelSlot, Engine, EngineReport, EngineRequest,
        InvalidKeyEvidence, InvalidKeyRule,
    },
    fish_audio::FishAudio,
    inworld::Inworld,
    murf::Murf,
    rime::Rime,
    rows::{compiled_rows, request_url, EngineRow, Family},
};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_media::{
    describe::Kind,
    jobs::{check_synthesize_output, JobInput, JobOutput, SubmitRequest, SynthesizeInput},
    usage::{check_usage_record, ChargeBasis, UsageRecord, UsageStatus},
};
use sha2::{Digest, Sha256};
use wiremock::{
    matchers::{body_json, header, method, path},
    Mock, MockServer, ResponseTemplate,
};

const TEXT: &str = " Café 🛰 ";

#[derive(Clone, Copy)]
enum Vendor {
    Rime,
    Murf,
    FishAudio,
    Inworld,
}

impl Vendor {
    fn endpoint(self) -> (&'static str, &'static str, &'static str) {
        match self {
            Self::Rime => ("https://coda.api.rime.ai", "coda.api.rime.ai", "/"),
            Self::Murf => ("https://api.murf.ai/v1", "api.murf.ai", "/v1/speech/stream"),
            Self::FishAudio => ("https://api.fish.audio/v1", "api.fish.audio", "/v1/tts"),
            Self::Inworld => (
                "https://api.inworld.ai/tts/v1",
                "api.inworld.ai",
                "/tts/v1/voice",
            ),
        }
    }

    fn row(self) -> EngineRow {
        let family = match self {
            Self::Rime => Family::Rime,
            Self::Murf => Family::Murf,
            Self::FishAudio => Family::FishAudio,
            Self::Inworld => Family::Inworld,
        };
        compiled_rows()
            .unwrap()
            .into_iter()
            .find(|row| row.family == family)
            .unwrap()
    }

    fn auth(self) -> (&'static str, AuthScheme) {
        // Different header names from the public defaults prove the adapter
        // builds authentication from the descriptor rather than the vendor.
        match self {
            Self::Rime => ("x-fixture-rime", AuthScheme::Bearer),
            Self::Murf => ("x-fixture-murf", AuthScheme::Raw),
            Self::FishAudio => ("x-fixture-fish", AuthScheme::Bearer),
            Self::Inworld => ("x-fixture-inworld", AuthScheme::Basic),
        }
    }

    fn request(self, rule: InvalidKeyRule) -> EngineRequest {
        let row = self.row();
        let (base, host, _) = self.endpoint();
        let (header, scheme) = self.auth();
        EngineRequest {
            url: request_url(base, &row),
            request: SubmitRequest::new(
                "speech-job".into(),
                Kind::Synthesize,
                JobInput::Synthesize(SynthesizeInput::new(
                    TEXT.into(),
                    row.engine.voices.as_ref().unwrap()[0].clone(),
                    WAV.into(),
                )),
                row.engine.model,
            ),
            media: vec![],
            terms: vec![],
            credential: Some(
                EngineCredential::new(
                    fake_bytes(),
                    AuthDescriptor {
                        header: header.into(),
                        scheme,
                    },
                    rule,
                )
                .with_hosts(vec![host.into()]),
            ),
            decoded_duration_ms: 0,
            vendor_job: None,
        }
    }

    fn adapter(self, server: &MockServer) -> Box<dyn Engine> {
        let transport = InlineSpeech {
            mock_origin: Some(Url::parse(&server.uri()).unwrap()),
            timeout: Duration::from_secs(2),
            ..InlineSpeech::default()
        };
        match self {
            Self::Rime => Box::new(Rime(transport)),
            Self::Murf => Box::new(Murf(transport)),
            Self::FishAudio => Box::new(FishAudio(transport)),
            Self::Inworld => Box::new(Inworld(transport)),
        }
    }

    async fn respond(self, server: &MockServer, response: ResponseTemplate) {
        Mock::given(method("POST"))
            .and(path(self.endpoint().2))
            .respond_with(response)
            .expect(1)
            .mount(server)
            .await;
    }
}

fn fake_bytes() -> Vec<u8> {
    (65..73).collect()
}

fn wav() -> Vec<u8> {
    // At 8 kHz, 10,001 stereo frames take 1.250125 seconds. The odd-sized
    // JUNK chunk requires padding and is not part of the audio payload.
    let mut wav = b"RIFF".to_vec();
    wav.extend(40_050_u32.to_le_bytes());
    wav.extend(b"WAVEJUNK\x01\x00\x00\x00\x42\x00fmt ");
    wav.extend(16_u32.to_le_bytes());
    wav.extend(1_u16.to_le_bytes());
    wav.extend(2_u16.to_le_bytes());
    wav.extend(8_000_u32.to_le_bytes());
    wav.extend(32_000_u32.to_le_bytes());
    wav.extend(4_u16.to_le_bytes());
    wav.extend(16_u16.to_le_bytes());
    wav.extend(b"data");
    wav.extend(40_004_u32.to_le_bytes());
    wav.resize(wav.len() + 40_004, 0);
    wav
}

#[tokio::test]
async fn rime_sends_root_post_and_bills_fractional_pcm_duration() {
    success(
        Vendor::Rime,
        json!({"text": TEXT, "speaker": "astra"}),
        "audio/wav",
        json!({"role":"output_audio", "unit":"second", "quantity":"1.250125", "measure":"billed", "source":"provider_measured"}),
    )
    .await;
}

#[tokio::test]
async fn murf_sends_falcon_stream_post_and_bills_input_characters() {
    for mime in ["audio/wav", "application/octet-stream"] {
        success(
            Vendor::Murf,
            json!({"text": TEXT, "voiceId": "Gordon", "model": "falcon-2.1", "format": "WAV"}),
            mime,
            json!({"role":"input", "unit":"character", "quantity":"8", "measure":"billed", "source":"request_derived"}),
        )
        .await;
    }
}

async fn success(vendor: Vendor, body: Value, mime: &str, usage: Value) {
    let server = MockServer::start().await;
    let wave = wav();
    let (name, scheme) = vendor.auth();
    let auth = [scheme.prefix().unwrap(), &fake_bytes()].concat();
    Mock::given(method("POST"))
        .and(path(vendor.endpoint().2))
        .and(header(name, std::str::from_utf8(&auth).unwrap()))
        .and(header("accept", WAV))
        .and(header("content-type", "application/json"))
        .and(body_json(body))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_bytes(wave.clone())
                .insert_header("content-type", mime),
        )
        .expect(1)
        .mount(&server)
        .await;
    let cancel = CancelSlot::default();
    let result = vendor
        .adapter(&server)
        .run_with_cancel(vendor.request(InvalidKeyRule::Never), &cancel)
        .await
        .unwrap();
    assert!(cancel.take().is_none());
    assert_eq!(json!(result.measurements), json!([usage]));
    assert!(result.vendor_request_id.is_none());
    let JobOutput::Synthesize(output) = result.outcome.unwrap() else {
        panic!("expected speech output");
    };
    check_synthesize_output(&output).unwrap();
    assert_eq!(output.audio.mime, WAV);
    assert_eq!(output.audio.bytes, wave.len() as u64);
    assert_eq!(output.audio.sha256, format!("{:x}", Sha256::digest(&wave)));
    assert_eq!(STANDARD.decode(output.audio.data.unwrap()).unwrap(), wave);
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn rime_foreign_host_is_refused_before_any_send() {
    foreign_host(Vendor::Rime).await;
}

#[tokio::test]
async fn murf_foreign_host_is_refused_before_any_send() {
    foreign_host(Vendor::Murf).await;
}

#[tokio::test]
async fn fish_audio_foreign_host_is_refused_before_any_send() {
    foreign_host(Vendor::FishAudio).await;
}

#[tokio::test]
async fn inworld_foreign_host_is_refused_before_any_send() {
    foreign_host(Vendor::Inworld).await;
}

async fn foreign_host(vendor: Vendor) {
    let server = MockServer::start().await;
    let mut request = vendor.request(InvalidKeyRule::Never);
    request.url = format!("https://outside.invalid{}", vendor.endpoint().2);
    let result = vendor.adapter(&server).run(request).await.unwrap();
    let requests = server.received_requests().await.unwrap();
    assert!(requests.is_empty(), "request was sent to an unscoped host");
    let EngineFailure::Passthrough(failure) = result.outcome.unwrap_err() else {
        panic!("expected scope refusal");
    };
    assert_eq!(failure.code, "credential_scope_mismatch");
    assert!(result.measurements.is_none());
}

#[tokio::test]
async fn inline_speech_never_follows_a_redirect_or_fetches_a_reply_url() {
    let foreign = MockServer::start().await;
    let destination = format!("{}/not-an-audio-host", foreign.uri());
    for vendor in [
        Vendor::Rime,
        Vendor::Murf,
        Vendor::FishAudio,
        Vendor::Inworld,
    ] {
        for (response, outcome, delay) in [
            (
                ResponseTemplate::new(307).insert_header("location", destination.as_str()),
                Outcome::Unavailable,
                Some(5_000),
            ),
            (
                ResponseTemplate::new(200).set_body_json(json!({"audioFile": destination})),
                Outcome::MalformedReply,
                None,
            ),
        ] {
            let server = MockServer::start().await;
            vendor.respond(&server, response).await;
            let result = vendor
                .adapter(&server)
                .run(vendor.request(InvalidKeyRule::Never))
                .await
                .unwrap();
            assert_failure(result, outcome, delay);
        }
    }
    assert!(foreign.received_requests().await.unwrap().is_empty());
}

fn assert_failure(result: EngineReport, expected: Outcome, delay: Option<u64>) {
    let EngineFailure::Classified {
        outcome,
        message,
        provider_code,
        retry_after_ms,
    } = result.outcome.unwrap_err()
    else {
        panic!("expected classified speech failure");
    };
    assert_eq!(outcome, expected);
    assert_eq!(message, FAILURE);
    assert_eq!(provider_code, None);
    assert_eq!(retry_after_ms, delay);
    assert!(result.measurements.is_none());
    assert!(result.vendor_request_id.is_none());
}

fn invalid_key(status: u16) -> InvalidKeyRule {
    InvalidKeyRule::Vault(InvalidKeyEvidence {
        status,
        error_code: None,
        error_code_field: None,
    })
}

#[tokio::test]
async fn rime_empty_401_uses_vault_evidence_not_status_alone() {
    for (rule, outcome) in [
        (invalid_key(401), Outcome::CredentialInvalid),
        (InvalidKeyRule::Never, Outcome::Refused),
    ] {
        let server = MockServer::start().await;
        let vendor = Vendor::Rime;
        vendor
            .respond(
                &server,
                ResponseTemplate::new(401).insert_header("www-authenticate", "Bearer"),
            )
            .await;
        let result = vendor
            .adapter(&server)
            .run(vendor.request(rule))
            .await
            .unwrap();
        assert_failure(result, outcome, None);
    }
}

#[tokio::test]
async fn murf_maps_documented_errors_without_retaining_reply_text() {
    let vendor = Vendor::Murf;
    for (status, rule, outcome, delay) in [
        (403, invalid_key(403), Outcome::CredentialInvalid, None),
        (403, InvalidKeyRule::Never, Outcome::Refused, None),
        (402, invalid_key(402), Outcome::Billing, None),
        (429, InvalidKeyRule::Never, Outcome::RateLimited, Some(2500)),
        (408, InvalidKeyRule::Never, Outcome::Unavailable, Some(5000)),
        (503, InvalidKeyRule::Never, Outcome::Unavailable, Some(5000)),
    ] {
        let server = MockServer::start().await;
        let body = if status == 429 {
            json!({"error_code":429, "error":"concurrency_limit_exceeded", "error_message":TEXT})
        } else {
            json!({"error_code":status, "error_message":TEXT})
        };
        vendor
            .respond(
                &server,
                ResponseTemplate::new(status)
                    .set_body_json(body)
                    .insert_header("retry-after", "2.5"),
            )
            .await;
        let result = vendor
            .adapter(&server)
            .run(vendor.request(rule))
            .await
            .unwrap();
        assert_failure(result, outcome, delay);
    }
}

#[tokio::test]
async fn rime_does_not_bill_truncated_samples_and_murf_checks_binary_media() {
    let mut truncated = wav();
    truncated.pop();
    let fixed_riff_size = (truncated.len() as u32 - 8).to_le_bytes();
    truncated[4..8].copy_from_slice(&fixed_riff_size);
    for (vendor, mime, bytes) in [
        (Vendor::Rime, WAV, truncated),
        (
            Vendor::Murf,
            "application/octet-stream",
            b"not audio".to_vec(),
        ),
        (Vendor::Rime, "application/octet-stream", wav()),
    ] {
        let server = MockServer::start().await;
        vendor
            .respond(
                &server,
                ResponseTemplate::new(200)
                    .set_body_bytes(bytes)
                    .insert_header("content-type", mime),
            )
            .await;
        let result = vendor
            .adapter(&server)
            .run(vendor.request(InvalidKeyRule::Never))
            .await
            .unwrap();
        assert_failure(result, Outcome::MalformedReply, None);
    }
}

#[tokio::test]
async fn unsupported_formats_and_overlong_text_send_nothing() {
    let server = MockServer::start().await;
    for (vendor, cap) in [(Vendor::Rime, 1000), (Vendor::Murf, 3000)] {
        let mut request = vendor.request(InvalidKeyRule::Never);
        let JobInput::Synthesize(input) = &mut request.request.input else {
            unreachable!()
        };
        input.text = "🛰".repeat(cap + 1);
        let adapter = vendor.adapter(&server);
        assert_eq!(
            adapter.run(request).await.unwrap_err().code,
            "input_too_large"
        );
        let mut request = vendor.request(InvalidKeyRule::Never);
        let JobInput::Synthesize(input) = &mut request.request.input else {
            unreachable!()
        };
        input.format = "audio/mpeg".into();
        assert_eq!(
            adapter.run(request).await.unwrap_err().code,
            "invalid_params"
        );
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn fish_audio_posts_each_declared_format_and_bills_utf8_input_bytes() {
    let vendor = Vendor::FishAudio;
    let cases = [
        (WAV, "wav", wav()),
        ("audio/mpeg", "mp3", vec![0xff, 0xfb, 0x90, 0x00]),
    ];
    assert_eq!(
        vendor.row().engine.formats,
        cases.each_ref().map(|case| case.0)
    );
    for (mime, encoding, audio) in cases {
        let body = json!({
            "text": TEXT, "reference_id": "ca3007f96ae7499ab87d27ea3599956a", "format": encoding,
        });
        // Fish Audio documents the bytes and chunked response but not the MIME.
        let response = ResponseTemplate::new(200).set_body_bytes(audio.clone());
        let usage = json!({
            "role": "input", "unit": "utf8_byte", "quantity": "12",
            "measure": "billed", "source": "request_derived",
        });
        metered_speech(vendor, mime, body, response, &audio, usage).await;
    }
}

#[tokio::test]
async fn inworld_posts_each_declared_format_and_bills_the_replys_utf16_units() {
    let vendor = Vendor::Inworld;
    let mut opus = b"OggS".to_vec();
    opus.resize(26, 0);
    opus.extend(b"\x01\x13OpusHead\x01\x01\x00\x00\x80\xbb\x00\x00\x00\x00\x00");
    let cases = [
        (WAV, "WAV", wav()),
        ("audio/mpeg", "MP3", vec![0xff, 0xfb, 0x90, 0x00]),
        ("audio/ogg", "OGG_OPUS", opus),
        ("audio/flac", "FLAC", b"fLaC\x00\x00\x00\x22".to_vec()),
    ];
    assert_eq!(
        vendor.row().engine.formats,
        cases.each_ref().map(|case| case.0)
    );
    for (mime, encoding, audio) in cases {
        let body = json!({
            "text": TEXT, "voiceId": "Ashley", "modelId": "inworld-tts-2",
            "audioConfig": {"audioEncoding": encoding},
        });
        let response = ResponseTemplate::new(200).set_body_json(inworld_reply(&audio, 13));
        // The text is nine UTF-16 code units; the returned count is authoritative.
        let usage = json!({
            "role": "input", "unit": "utf16_unit", "quantity": "13",
            "measure": "billed", "source": "vendor_reply",
        });
        metered_speech(vendor, mime, body, response, &audio, usage).await;
    }
}

fn inworld_reply(audio: &[u8], units: u64) -> Value {
    json!({
        "audioContent": STANDARD.encode(audio),
        "usage": {"processedCharactersCount": units, "modelId": "inworld-tts-2"},
    })
}

async fn metered_speech(
    vendor: Vendor,
    mime: &str,
    body: Value,
    response: ResponseTemplate,
    audio: &[u8],
    usage: Value,
) {
    let server = MockServer::start().await;
    let (name, scheme) = vendor.auth();
    let auth = [scheme.prefix().unwrap(), &fake_bytes()].concat();
    let expected = Mock::given(method("POST"))
        .and(path(vendor.endpoint().2))
        .and(header(name, std::str::from_utf8(&auth).unwrap()))
        .and(header("content-type", "application/json"))
        .and(body_json(body));
    let expected = match vendor {
        Vendor::FishAudio => expected
            .and(header("model", "s3-pro"))
            .and(header("accept", mime)),
        Vendor::Inworld => expected.and(header("accept", "application/json")),
        _ => unreachable!(),
    };
    expected
        .respond_with(response)
        .expect(1)
        .mount(&server)
        .await;

    let mut request = vendor.request(InvalidKeyRule::Never);
    synth_input(&mut request).format = mime.into();
    let cancel = CancelSlot::default();
    let result = vendor
        .adapter(&server)
        .run_with_cancel(request, &cancel)
        .await
        .unwrap();
    let JobOutput::Synthesize(output) = result.outcome.unwrap() else {
        panic!("expected speech output");
    };
    check_synthesize_output(&output).unwrap();
    assert_eq!(output.audio.mime, mime);
    assert_eq!(STANDARD.decode(output.audio.data.unwrap()).unwrap(), audio);
    let row = vendor.row();
    let record = UsageRecord::new(
        "speech-usage".into(),
        "example-account".into(),
        row.engine.provider,
        row.engine.model,
        ChargeBasis::Vendor,
        UsageStatus::Done,
    )
    .with_job_id("speech-job".into())
    .with_selectors(result.selectors)
    .with_measurements(result.measurements.unwrap());
    check_usage_record(&record).unwrap();
    assert!(record.selectors.is_empty());
    assert_eq!(json!(record.measurements), json!([usage]));
    assert!(result.vendor_request_id.is_none());
    assert!(cancel.take().is_none());
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

fn synth_input(request: &mut EngineRequest) -> &mut SynthesizeInput {
    let JobInput::Synthesize(input) = &mut request.request.input else {
        panic!("expected synthesis request");
    };
    input
}

#[tokio::test]
async fn fish_audio_and_inworld_classify_errors_without_preserving_vendor_text() {
    for (vendor, auth_statuses) in [
        (Vendor::FishAudio, &[401][..]),
        (Vendor::Inworld, &[401, 403][..]),
    ] {
        let run = |status, rule| async move {
            let server = MockServer::start().await;
            let body = match vendor {
                Vendor::FishAudio => json!({"status": status, "message": TEXT, "reason": null}),
                Vendor::Inworld => json!({"code": 5, "message": TEXT, "details": []}),
                _ => unreachable!(),
            };
            vendor
                .respond(
                    &server,
                    ResponseTemplate::new(status)
                        .set_body_json(body)
                        .insert_header("retry-after", "3"),
                )
                .await;
            vendor
                .adapter(&server)
                .run(vendor.request(rule))
                .await
                .unwrap()
        };
        for &status in auth_statuses {
            assert_failure(
                run(status, invalid_key(status)).await,
                Outcome::CredentialInvalid,
                None,
            );
            assert_failure(
                run(status, InvalidKeyRule::Never).await,
                Outcome::Refused,
                None,
            );
        }
        assert_failure(
            run(402, InvalidKeyRule::Never).await,
            Outcome::Billing,
            None,
        );
        assert_failure(
            run(429, InvalidKeyRule::Never).await,
            Outcome::RateLimited,
            Some(3_000),
        );
        assert_failure(
            run(503, InvalidKeyRule::Never).await,
            Outcome::Unavailable,
            Some(5_000),
        );
    }
}

#[tokio::test]
async fn fish_audio_and_inworld_refuse_unsupported_inputs_without_sending() {
    for (vendor, unsupported_formats) in [
        (
            Vendor::FishAudio,
            &["audio/opus", "audio/pcm", "audio/flac"][..],
        ),
        (
            Vendor::Inworld,
            &[
                "audio/pcm",
                "audio/alaw",
                "audio/mulaw",
                "audio/L16",
                "audio/wav;encoding=linear16",
            ][..],
        ),
    ] {
        let server = MockServer::start().await;
        let adapter = vendor.adapter(&server);
        let request = || vendor.request(InvalidKeyRule::Never);
        for &format in unsupported_formats.iter().chain(&["video/mp4"]) {
            let mut work = request();
            synth_input(&mut work).format = format.into();
            assert_refusal(adapter.run(work).await, "input.format");
        }
        for voice in [" ", "unknown-voice"] {
            let mut work = request();
            synth_input(&mut work).voice = voice.into();
            assert_refusal(adapter.run(work).await, "input.voice");
        }
        let mut work = request();
        synth_input(&mut work).text = " \n ".into();
        assert_refusal(adapter.run(work).await, "input.text");
        let mut work = request();
        work.request.model = "unknown-speech-model".into();
        assert_refusal(adapter.run(work).await, "model");
        let mut work = request();
        work.request.input =
            serde_json::from_value(json!({"prompt": "a moth", "size": "2x2"})).unwrap();
        assert_refusal(adapter.run(work).await, "input");

        assert!(server.received_requests().await.unwrap().is_empty());
    }
}

fn assert_refusal(result: Result<EngineReport, Refusal>, field: &str) {
    let refusal = result.unwrap_err();
    assert_eq!(refusal.code, "invalid_request");
    assert_eq!(json!(refusal.detail)["field"], field);
}

#[tokio::test]
async fn inworld_refuses_2001_utf16_units_but_accepts_2000() {
    let server = MockServer::start().await;
    let vendor = Vendor::Inworld;
    let adapter = vendor.adapter(&server);
    let mut request = vendor.request(InvalidKeyRule::Never);
    synth_input(&mut request).text = "🛰".repeat(1_000) + "x";
    assert_refusal(adapter.run(request).await, "input.text");
    assert!(server.received_requests().await.unwrap().is_empty());

    let mut request = vendor.request(InvalidKeyRule::Never);
    synth_input(&mut request).text = "🛰".repeat(1_000);
    // Both documented voices must pass adapter validation as well as being advertised.
    synth_input(&mut request).voice = "Dennis".into();
    vendor
        .respond(
            &server,
            ResponseTemplate::new(200).set_body_json(inworld_reply(&wav(), 2000)),
        )
        .await;
    assert!(adapter.run(request).await.unwrap().outcome.is_ok());
}

#[tokio::test]
async fn fish_audio_checks_the_audio_signature_not_the_response_mime() {
    let server = MockServer::start().await;
    let vendor = Vendor::FishAudio;
    vendor
        .respond(
            &server,
            ResponseTemplate::new(200)
                .set_body_bytes(b"not WAV".to_vec())
                .insert_header("content-type", WAV),
        )
        .await;
    let result = vendor
        .adapter(&server)
        .run(vendor.request(InvalidKeyRule::Never))
        .await
        .unwrap();
    assert_failure(result, Outcome::MalformedReply, None);
}

#[tokio::test]
async fn inworld_keeps_reported_usage_when_inline_audio_is_malformed() {
    let vendor = Vendor::Inworld;
    for payload in [json!("bad base64"), json!(STANDARD.encode(b"not WAV"))] {
        let server = MockServer::start().await;
        let mut reply = inworld_reply(&[], 8);
        reply["audioContent"] = payload;
        vendor
            .respond(&server, ResponseTemplate::new(200).set_body_json(reply))
            .await;
        let mut result = vendor
            .adapter(&server)
            .run(vendor.request(InvalidKeyRule::Never))
            .await
            .unwrap();
        assert_eq!(json!(result.measurements.take())[0]["quantity"], "8");
        assert_failure(result, Outcome::MalformedReply, None);
    }
}
