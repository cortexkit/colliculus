use super::*;
use crate::{
    engine::{ClassifiedOutcome, EngineCredential, InvalidKeyRule},
    openai::tests::{assert_failure, billed},
    rows::{compiled_rows, EngineRow},
};
use cortexkit_role_media::{jobs::SubmitRequest, objects::MediaValue};
use sha2::{Digest, Sha256};
use wiremock::{matchers::method, Mock, MockServer, ResponseTemplate};

const TTS: &str = "gemini-3.8-flash-tts";
const IMAGE: &str = "gemini-3.1-flash-image";
const NANO_BANANA_3: &str = "gemini-nano-banana-3";
const PNG: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=";
const JPEG: &str = "/9j/wAALCAABAAEBAREA/8QAHwAAAQUBAQEBAQEAAAAAAAAAAAECAwQFBgcICQoL/8QAtRAAAgEDAwIEAwUFBAQAAAF9AQIDAAQRBRIhMUEGE1FhByJxFDKBkaEII0KxwRVS0fAkM2JyggkKFhcYGRolJicoKSo0NTY3ODk6Q0RFRkdISUpTVFVWV1hZWmNkZWZnaGlqc3R1dnd4eXqDhIWGh4iJipKTlJWWl5iZmqKjpKWmp6ipqrKztLW2t7i5usLDxMXGx8jJytLT1NXW19jZ2uHi4+Tl5ufo6erx8vP09fb3+Pn6/9sAQwACAgICAgIDAgIDBQMDAwUGBQUFBQYIBgYGBgYICggICAgICAoKCgoKCgoKDAwMDAwMDg4ODg4PDw8PDw8PDw8P/90ABAAB/9oACAEBAAA/APwDr//Z";

fn fixture(model: &str) -> Value {
    let fixture: Value =
        serde_json::from_str(include_str!("../rows/fusiform-batch1.json")).unwrap();
    fixture["engines"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["provider"] == "google" && entry["model"] == model)
        .unwrap()
        .clone()
}

fn row(model: &str) -> EngineRow {
    compiled_rows()
        .unwrap()
        .into_iter()
        .find(|row| row.engine.provider == "google" && row.engine.model == model)
        .unwrap()
}

fn input(model: &str, format: Option<&str>) -> Value {
    if model == TTS {
        json!({"text":"Merhaba dünya", "voice":"Kore", "format": format.unwrap_or("audio/wav")})
    } else {
        let mut input = json!({"prompt":"A small blue square", "size":"1:1"});
        if let Some(format) = format {
            input["format"] = json!(format);
        }
        input
    }
}

fn request(origin: &str, model: &str, format: Option<&str>) -> EngineRequest {
    let pinned = fixture(model);
    let base = reqwest::Url::parse(pinned["wire_api"].as_str().unwrap()).unwrap();
    EngineRequest {
        url: crate::rows::request_url(&format!("{origin}{}", base.path()), &row(model)),
        request: serde_json::from_value::<SubmitRequest>(json!({
            "client_job_id":"synthetic-job", "kind": if model == TTS {"synthesize"} else {"image"},
            "model":model, "input":input(model, format),
        }))
        .unwrap(),
        media: vec![],
        terms: vec![],
        credential: Some(EngineCredential::new(
            (65..81).collect::<Vec<u8>>(),
            crate::engine::legacy_descriptor("google")
                .unwrap()
                .auth
                .unwrap(),
            InvalidKeyRule::Legacy,
        )),
        decoded_duration_ms: 0,
        vendor_job: None,
    }
}

fn response(model: &str, usage: Value) -> Value {
    let part = if model == TTS {
        json!({"inlineData":{"mimeType":"audio/L16;codec=pcm;rate=16000", "data":"AAABAAIAAwA="}})
    } else if model == NANO_BANANA_3 {
        json!({"inlineData":{"mimeType":"image/jpeg", "data":JPEG}})
    } else {
        json!({"inlineData":{"mimeType":"image/png", "data":PNG}})
    };
    json!({
        "responseId":"synthetic-media-response",
        "candidates":[{"content":{"role":"model", "parts":[{"text":"Generated media"}, part]},"finishReason":"STOP"}],
        "usageMetadata":usage,
    })
}

async fn answer(model: &str, body: Value, status: u16) -> EngineReport {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(status).set_body_json(body))
        .expect(1)
        .mount(&server)
        .await;
    row(model)
        .adapter(Duration::from_secs(5))
        .run(request(&server.uri(), model, None))
        .await
        .unwrap()
}

fn media(report: &EngineReport, model: &str) -> MediaValue {
    let output = serde_json::to_value(report.outcome.as_ref().unwrap()).unwrap();
    serde_json::from_value(if model == TTS {
        output["audio"].clone()
    } else {
        output["images"][0].clone()
    })
    .unwrap()
}

fn bytes(value: &MediaValue) -> Vec<u8> {
    let decoded = STANDARD.decode(value.data.as_ref().unwrap()).unwrap();
    assert_eq!(value.bytes, decoded.len() as u64);
    assert_eq!(value.sha256, format!("{:x}", Sha256::digest(&decoded)));
    decoded
}

// Generic GenerateContent speechConfig/responseModalities and image examples:
// https://ai.google.dev/api/generate-content/generate-content
// https://ai.google.dev/gemini-api/docs/generate-content/image-generation
// The speech guide now demonstrates Interactions. GenerateContent fields and the
// PNG image example are used here pending confirmation by the first live job.
#[tokio::test]
async fn media_requests_match_generate_content_fixture_and_scoped_auth() {
    for model in [TTS, IMAGE, NANO_BANANA_3] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(response(model, Value::Null)))
            .expect(1)
            .mount(&server)
            .await;
        let mut request = request(&server.uri(), model, None);
        if model != TTS {
            request.request.input = serde_json::from_value(json!({
                "prompt":"A small blue square", "size":"16:9", "quality":"2K", "format":"image/jpeg"
            }))
            .unwrap();
        }
        let engine = row(model).adapter(Duration::from_secs(5));
        assert_eq!(engine.decoded_duration_ms(&request).await.unwrap(), 0);
        engine.run(request).await.unwrap().outcome.unwrap();
        let requests = server.received_requests().await.unwrap();
        let sent = &requests[0];
        assert_eq!(sent.method.as_str(), "POST");
        let pinned = fixture(model);
        let pinned_url = reqwest::Url::parse(pinned["url"].as_str().unwrap()).unwrap();
        assert_eq!(sent.url.path(), pinned_url.path());
        assert!(sent.url.query().is_none());
        assert!(sent.headers.contains_key("x-goog-api-key"));
        assert!(!sent.headers.contains_key("authorization"));
        let body: Value = serde_json::from_slice(&sent.body).unwrap();
        let expected = if model == TTS {
            json!({"contents":[{"role":"user","parts":[{"text":"Merhaba dünya"}]}],
                "generationConfig":{"responseModalities":["AUDIO"],
                    "speechConfig":{"voiceConfig":{"prebuiltVoiceConfig":{"voiceName":"Kore"}}}}})
        } else if model == IMAGE {
            json!({"contents":[{"role":"user","parts":[{"text":"A small blue square"}]}],
                "generationConfig":{"responseModalities":["TEXT","IMAGE"],
                    "imageConfig":{"aspectRatio":"16:9","imageSize":"2K"},
                    "thinkingConfig":{"thinkingLevel":"minimal"}}})
        } else {
            json!({"contents":[{"role":"user","parts":[{"text":"A small blue square"}]}],
                "generationConfig":{"responseModalities":["TEXT","IMAGE"],
                    "imageConfig":{"aspectRatio":"16:9","imageSize":"2K","background":"OPAQUE"}}})
        };
        assert_eq!(body, expected);
    }
}

#[tokio::test]
async fn gemini_images_map_aspect_ratio_and_resolution_to_the_existing_wire_fields() {
    for model in [IMAGE, NANO_BANANA_3] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(response(model, Value::Null)))
            .expect(1)
            .mount(&server)
            .await;
        let mut request = request(&server.uri(), model, None);
        request.request.input = serde_json::from_value(json!({
            "prompt":"A small blue square", "aspect_ratio":"9:16", "resolution":"4K"
        }))
        .unwrap();
        let row = row(model);
        assert_eq!(row.engine.aspect_ratios, row.engine.sizes);
        assert_eq!(row.engine.resolutions, row.engine.qualities);
        row.adapter(Duration::from_secs(5))
            .run(request)
            .await
            .unwrap()
            .outcome
            .unwrap();
        let calls = server.received_requests().await.unwrap();
        let body: Value = serde_json::from_slice(&calls[0].body).unwrap();
        assert_eq!(
            body["generationConfig"]["imageConfig"]["aspectRatio"],
            "9:16"
        );
        assert_eq!(body["generationConfig"]["imageConfig"]["imageSize"], "4K");
    }
}

// Model limits are token-only, not byte or character limits:
// https://ai.google.dev/gemini-api/docs/models/gemini-3.8-flash-tts
// https://ai.google.dev/gemini-api/docs/models/gemini-3.1-flash-image
// Voices: https://ai.google.dev/gemini-api/docs/speech-generation
// Ratios and sizes: https://ai.google.dev/gemini-api/docs/generate-content/image-generation
// Nano Banana 3 uses the stable ID gemini-nano-banana-3 and prices thinking as
// text output: https://ai.google.dev/gemini-api/docs/models/gemini-nano-banana-3
// GenerateContent v1beta accepts imageConfig.background. AUTO may yield JPEG
// or PNG; TRANSPARENT yields RGBA PNG. Colliculus sends OPAQUE for JPEG only:
// https://ai.google.dev/gemini-api/docs/generate-content/image-generation#native-alpha-transparency
// The model supports 1K/2K/4K/8K, but the row doesn't offer 8K or override the default:
// https://ai.google.dev/gemini-api/docs/generate-content/image-generation#aspect-ratios-and-image-size
// Thinking supports minimal/medium/high; omitting the setting uses medium:
// https://ai.google.dev/gemini-api/docs/generate-content/image-generation#thinking-levels
#[test]
fn compiled_media_rows_match_catalog_fixture_and_documented_limits() {
    for model in [TTS, IMAGE, NANO_BANANA_3] {
        let row = row(model);
        let pinned = fixture(model);
        assert_eq!(json!(row.rate_keys), pinned["rate_keys"]);
        assert_eq!(row.engine.latency_class.as_str(), "interactive");
        assert!(row.engine.max_input_bytes.is_none());
        assert!(row.engine.reference_formats.is_none());
    }
    let tts = row(TTS);
    assert_eq!(tts.engine.kind.as_str(), "synthesize");
    assert_eq!(tts.engine.formats, ["audio/wav"]);
    let voices = tts.engine.voices.unwrap();
    assert_eq!(voices.len(), 30);
    assert!(voices.contains(&"Kore".into()));
    for (model, qualities) in [
        (IMAGE, &["512", "1K", "2K", "4K"][..]),
        (NANO_BANANA_3, &["1K", "2K", "4K"][..]),
    ] {
        let image = row(model);
        assert_eq!(image.engine.kind.as_str(), "image");
        assert_eq!(image.engine.formats, ["image/jpeg"]);
        assert_eq!(image.engine.qualities.unwrap(), qualities);
        assert_eq!(
            image.engine.sizes.unwrap(),
            [
                "1:1", "1:4", "1:8", "2:3", "3:2", "3:4", "4:1", "4:3", "4:5", "5:4", "8:1",
                "9:16", "16:9", "21:9"
            ]
        );
    }
}

// UsageMetadata/ModalityTokenCount are documented at https://ai.google.dev/api/generate-content
// Thoughts are a separate billed role even when the row has no matching price key.
#[tokio::test]
async fn tts_thought_tokens_keep_their_own_role_and_pcm_uses_the_reply_rate() {
    let report = answer(TTS, response(TTS, json!({
        "promptTokenCount":7, "candidatesTokenCount":4,
        "candidatesTokensDetails":[{"modality":"AUDIO","tokenCount":4}], "thoughtsTokenCount":3
    })), 200).await;
    assert_eq!(
        report.vendor_request_id.as_deref(),
        Some("synthetic-media-response")
    );
    assert_eq!(
        serde_json::to_value(&report.measurements).unwrap(),
        json!([
            billed("input", "token", "7"),
            billed("output_audio", "token", "4"),
            billed("output", "token", "3")
        ])
    );
    let value = media(&report, TTS);
    assert_eq!(value.mime, "audio/wav");
    let wav = bytes(&value);
    assert_eq!(&wav[..4], b"RIFF");
    assert_eq!(&wav[8..16], b"WAVEfmt ");
    assert_eq!(u16::from_le_bytes(wav[22..24].try_into().unwrap()), 1);
    assert_eq!(u32::from_le_bytes(wav[24..28].try_into().unwrap()), 16_000);
    assert_eq!(u16::from_le_bytes(wav[34..36].try_into().unwrap()), 16);
    assert_eq!(u32::from_le_bytes(wav[40..44].try_into().unwrap()), 8);
    assert_eq!(&wav[44..], &[0, 0, 1, 0, 2, 0, 3, 0]);
    // A WAV container is not wrapped a second time, and retains its exact bytes.
    let mut reply = response(TTS, Value::Null);
    reply["candidates"][0]["content"]["parts"][1]["inlineData"] =
        json!({"mimeType":"audio/wav", "data":STANDARD.encode(&wav)});
    let passed = answer(TTS, reply, 200).await;
    assert_eq!(bytes(&media(&passed, TTS)), wav);
}

// Candidate details split text from image billing; thoughts belong to text output:
// https://ai.google.dev/api/generate-content (UsageMetadata and ModalityTokenCount).
#[tokio::test]
async fn image_text_and_image_tokens_are_separate_billed_measurements() {
    let usage = json!({
        "promptTokenCount":13,
        "promptTokensDetails":[{"modality":"TEXT","tokenCount":8},{"modality":"IMAGE","tokenCount":5}],
        "candidatesTokenCount":10,
        "candidatesTokensDetails":[
            {"modality":"TEXT","tokenCount":2}, {"modality":"IMAGE","tokenCount":1},
            {"modality":"TEXT","tokenCount":3}, {"modality":"IMAGE","tokenCount":4}
        ],
        "thoughtsTokenCount":4
    });
    for (model, mime) in [(IMAGE, "image/png"), (NANO_BANANA_3, "image/jpeg")] {
        let report = answer(model, response(model, usage.clone()), 200).await;
        let value = media(&report, model);
        assert_eq!(value.mime, mime);
        assert_eq!((value.width, value.height), (Some(1), Some(1)));
        assert_eq!(
            serde_json::to_value(report.measurements).unwrap(),
            json!([
                billed("input", "token", "13"),
                billed("output_image", "token", "5"),
                billed("output", "token", "9")
            ])
        );
    }
}

#[tokio::test]
async fn image_replies_store_the_decoded_bytes_with_their_reply_mime() {
    // Google picks the format; a PNG reply to a request with no format is
    // still stored truthfully as PNG.
    for (requested, format, data, sha) in [
        (
            None,
            "image/png",
            PNG,
            "431ced6916a2a21a156e38701afe55bbd7f88969fbbfc56d7fe099d47f265460",
        ),
        (
            Some("image/jpeg"),
            "image/jpeg",
            JPEG,
            "82db60e5cacc033194702e65c89b4275c29714d51676c933c8708d661730361d",
        ),
    ] {
        let server = MockServer::start().await;
        let mut reply = response(IMAGE, Value::Null);
        reply["candidates"][0]["content"]["parts"][1]["inlineData"] =
            json!({"mimeType":format, "data":data});
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(reply))
            .expect(1)
            .mount(&server)
            .await;
        let report = row(IMAGE)
            .adapter(Duration::from_secs(5))
            .run(request(&server.uri(), IMAGE, requested))
            .await
            .unwrap();
        let value = media(&report, IMAGE);
        assert_eq!(value.mime, format);
        assert_eq!(value.sha256, sha);
        assert_eq!(value.width, Some(1));
        assert_eq!(value.height, Some(1));
        assert_eq!(bytes(&value), STANDARD.decode(data).unwrap());
        cortexkit_role_media::jobs::check_image_output(
            &cortexkit_role_media::jobs::ImageOutput::new(vec![value]),
        )
        .unwrap();
    }
}

#[tokio::test]
async fn image_without_format_sends_no_format_and_keeps_reply_mime() {
    for (model, mime, config) in [
        (IMAGE, "image/png", json!({"aspectRatio":"1:1"})),
        (
            NANO_BANANA_3,
            "image/jpeg",
            json!({"aspectRatio":"1:1","background":"OPAQUE"}),
        ),
    ] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(response(model, Value::Null)))
            .expect(1)
            .mount(&server)
            .await;
        let report = row(model)
            .adapter(Duration::from_secs(5))
            .run(request(&server.uri(), model, None))
            .await
            .unwrap();
        let value = media(&report, model);
        assert_eq!(value.mime, mime);
        let requests = server.received_requests().await.unwrap();
        let body: Value = serde_json::from_slice(&requests[0].body).unwrap();
        assert_eq!(body["generationConfig"]["imageConfig"], config);
    }
}

#[tokio::test]
async fn media_edge_fixtures_preserve_known_usage_without_guessing_output_modality() {
    for model in [TTS, IMAGE] {
        let report = answer(
            model,
            response(
                model,
                json!({
                    "promptTokenCount":7, "candidatesTokenCount":4, "thoughtsTokenCount":3
                }),
            ),
            200,
        )
        .await;
        assert_failure(&report, ClassifiedOutcome::MalformedReply, None, None);
        assert_eq!(
            serde_json::to_value(report.measurements).unwrap(),
            json!([
                billed("input", "token", "7"),
                billed("output", "token", "3")
            ])
        );
        let mut no_usage = response(model, Value::Null);
        no_usage.as_object_mut().unwrap().remove("usageMetadata");
        let report = answer(model, no_usage, 200).await;
        assert!(report.outcome.is_ok());
        assert_eq!(
            serde_json::to_value(report.measurements).unwrap(),
            json!([])
        );

        for (reason, outcome, code) in [
            ("STOP", ClassifiedOutcome::EmptyResult, None),
            ("SAFETY", ClassifiedOutcome::Refused, Some("SAFETY")),
            ("RECITATION", ClassifiedOutcome::Refused, Some("RECITATION")),
        ] {
            let reply = json!({"candidates":[{"content":{"parts":[{"text":"No media"}]}, "finishReason":reason}],
                "usageMetadata":{"promptTokenCount":7}});
            let report = answer(model, reply, 200).await;
            assert_failure(&report, outcome, code, None);
            assert_eq!(
                serde_json::to_value(report.measurements).unwrap(),
                json!([billed("input", "token", "7")])
            );
        }
        let report = answer(
            model,
            json!({"promptFeedback":{"blockReason":"PROHIBITED_CONTENT"},
            "usageMetadata":{"promptTokenCount":7}}),
            200,
        )
        .await;
        assert_failure(
            &report,
            ClassifiedOutcome::Refused,
            Some("PROHIBITED_CONTENT"),
            None,
        );
        assert_eq!(
            serde_json::to_value(report.measurements).unwrap(),
            json!([billed("input", "token", "7")])
        );
    }
}

#[tokio::test]
async fn media_mime_and_base64_failures_are_malformed_with_usage_kept() {
    for model in [TTS, IMAGE] {
        for inline in [
            json!({"data":PNG}),
            json!({"mimeType":"application/unknown", "data":PNG}),
            json!({"mimeType":"audio/L16", "data":"AAAAAA=="}),
            json!({"mimeType":"audio/pcm;rate=0", "data":"AAAAAA=="}),
            json!({"mimeType":"image/png", "data":"not base64"}),
            json!({"mimeType":"image/png", "data":"AAAAAA=="}),
        ] {
            let mut reply = response(model, json!({"promptTokenCount":5}));
            reply["candidates"][0]["content"]["parts"][1]["inlineData"] = inline;
            let report = answer(model, reply, 200).await;
            assert_failure(&report, ClassifiedOutcome::MalformedReply, None, None);
            assert_eq!(
                serde_json::to_value(report.measurements).unwrap(),
                json!([billed("input", "token", "5")])
            );
        }
    }
}

// Google ErrorInfo and RetryInfo shapes:
// https://cloud.google.com/apis/design/errors
// https://protobuf.dev/programming-guides/json/
#[tokio::test]
async fn each_media_engine_uses_google_error_precedence_and_never_vendor_messages() {
    for model in [TTS, IMAGE, NANO_BANANA_3] {
        for (status, code, outcome, hint) in [
            (
                400,
                "API_KEY_INVALID",
                ClassifiedOutcome::CredentialInvalid,
                None,
            ),
            (
                429,
                "RESOURCE_EXHAUSTED",
                ClassifiedOutcome::RateLimited,
                Some(1_125),
            ),
            (402, "PAYMENT_REQUIRED", ClassifiedOutcome::Billing, None),
            (403, "PERMISSION_DENIED", ClassifiedOutcome::Refused, None),
            (500, "INTERNAL", ClassifiedOutcome::Unavailable, Some(5_000)),
        ] {
            let reply = json!({"error":{"status":"SYNTHETIC_STATUS", "message":"PRIVATE_VENDOR_MESSAGE",
            "details":[
                {"@type":"type.googleapis.com/google.rpc.ErrorInfo", "reason":code},
                {"@type":"type.googleapis.com/google.rpc.RetryInfo", "retryDelay":"1.125s"}
            ]}});
            let report = answer(model, reply, status).await;
            assert_failure(&report, outcome, Some(code), hint);
            assert!(report.measurements.is_none());
            let printable = format!("{report:?}");
            assert!(!printable.contains("PRIVATE_VENDOR_MESSAGE"));
            assert!(!printable.contains(common::TRANSCRIPTION_FAILURE));
        }
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let report = row(model)
            .adapter(Duration::from_secs(5))
            .run(request(&format!("http://{address}"), model, None))
            .await
            .unwrap();
        assert_failure(&report, ClassifiedOutcome::Unavailable, None, Some(5_000));
        assert!(report.measurements.is_none());
    }
}

#[tokio::test]
async fn reply_urls_and_redirects_never_reach_a_second_host() {
    use wiremock::matchers::any;
    for model in [TTS, IMAGE] {
        let elsewhere = MockServer::start().await;
        Mock::given(any())
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(&elsewhere)
            .await;
        let mut reply = response(model, json!({"promptTokenCount":7}));
        reply["candidates"][0]["content"]["parts"][1] = json!({"fileData":{
            "mimeType":if model == TTS {"audio/wav"} else {"image/png"},
            "fileUri":format!("{}/media", elsewhere.uri())
        }});
        let report = answer(model, reply, 200).await;
        assert_failure(&report, ClassifiedOutcome::MalformedReply, None, None);
        assert_eq!(
            serde_json::to_value(report.measurements).unwrap(),
            json!([billed("input", "token", "7")])
        );

        let vendor = MockServer::start().await;
        Mock::given(any())
            .respond_with(
                ResponseTemplate::new(302)
                    .insert_header("location", format!("{}/redirected", elsewhere.uri())),
            )
            .expect(1)
            .mount(&vendor)
            .await;
        let report = row(model)
            .adapter(Duration::from_secs(5))
            .run(request(&vendor.uri(), model, None))
            .await
            .unwrap();
        assert_failure(&report, ClassifiedOutcome::Unavailable, None, Some(5_000));
        assert!(elsewhere.received_requests().await.unwrap().is_empty());
        elsewhere.verify().await;
    }
}

#[tokio::test]
async fn image_request_for_an_undeclared_format_sends_nothing() {
    let server = MockServer::start().await;
    for model in [IMAGE, NANO_BANANA_3] {
        let engine = row(model).adapter(Duration::from_secs(5));
        for format in ["image/png", "image/webp"] {
            let result = engine
                .run(request(&server.uri(), model, Some(format)))
                .await;
            assert!(
                result.is_err(),
                "{model} must refuse {format} before sending"
            );
        }
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}
