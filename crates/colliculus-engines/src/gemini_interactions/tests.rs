use super::*;
use crate::{
    engine::{
        http::{
            tests::{announced, endless_after, in_time},
            VIDEO_BYTES, VIDEO_JSON_BYTES,
        },
        polled::tests::Provider,
        visual::mp4_metadata,
        EngineCredential, InvalidKeyRule,
    },
    openai::tests::{assert_failure, billed},
};
use cortexkit_role_media::{
    describe::LatencyClass,
    jobs::{JobOutput, SubmitRequest},
};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use wiremock::{
    matchers::{method, path},
    Mock, MockServer, ResponseTemplate,
};

// Generated with ffmpeg (one black H.264 frame, MP4 container); ffprobe reports
// 16x16 and 1 second. The tiny clip keeps tests offline while exercising real
// container metadata, deliberately different from the requested generation settings.
const MP4: &str = "AAAAIGZ0eXBpc29tAAACAGlzb21pc28yYXZjMW1wNDEAAAMVbW9vdgAAAGxtdmhkAAAAAAAAAAAAAAAAAAAD6AAAA+gAAQAAAQAAAAAAAAAAAAAAAAEAAAAAAAAAAAAAAAAAAAABAAAAAAAAAAAAAAAAAABAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAgAAAj90cmFrAAAAXHRraGQAAAADAAAAAAAAAAAAAAABAAAAAAAAA+gAAAAAAAAAAAAAAAAAAAAAAAEAAAAAAAAAAAAAAAAAAAABAAAAAAAAAAAAAAAAAABAAAAAABAAAAAQAAAAAAAkZWR0cwAAABxlbHN0AAAAAAAAAAEAAAPoAAAAAAABAAAAAAG3bWRpYQAAACBtZGhkAAAAAAAAAAAAAAAAAABAAAAAQABVxAAAAAAALWhkbHIAAAAAAAAAAHZpZGUAAAAAAAAAAAAAAABWaWRlb0hhbmRsZXIAAAABYm1pbmYAAAAUdm1oZAAAAAEAAAAAAAAAAAAAACRkaW5mAAAAHGRyZWYAAAAAAAAAAQAAAAx1cmwgAAAAAQAAASJzdGJsAAAAvnN0c2QAAAAAAAAAAQAAAK5hdmMxAAAAAAAAAAEAAAAAAAAAAAAAAAAAAAAAABAAEABIAAAASAAAAAAAAAABFUxhdmM2Mi4yOC4xMDEgbGlieDI2NAAAAAAAAAAAAAAAGP//AAAANGF2Y0MBZAAK/+EAF2dkAAqs2V7ARAAAAwAEAAADAAg8SJZYAQAGaOvjyyLA/fj4AAAAABBwYXNwAAAAAQAAAAEAAAAUYnRydAAAAAAAABYoAAAAAAAAABhzdHRzAAAAAAAAAAEAAAABAABAAAAAABxzdHNjAAAAAAAAAAEAAAABAAAAAQAAAAEAAAAUc3RzegAAAAAAAALFAAAAAQAAABRzdGNvAAAAAAAAAAEAAANFAAAAYnVkdGEAAABabWV0YQAAAAAAAAAhaGRscgAAAAAAAAAAbWRpcmFwcGwAAAAAAAAAAAAAAAAtaWxzdAAAACWpdG9vAAAAHWRhdGEAAAABAAAAAExhdmY2Mi4xMi4xMDEAAAAIZnJlZQAAAs1tZGF0AAACrQYF//+p3EXpvebZSLeWLNgg2SPu73gyNjQgLSBjb3JlIDE2NSByMzIyMiBiMzU2MDVhIC0gSC4yNjQvTVBFRy00IEFWQyBjb2RlYyAtIENvcHlsZWZ0IDIwMDMtMjAyNSAtIGh0dHA6Ly93d3cudmlkZW9sYW4ub3JnL3gyNjQuaHRtbCAtIG9wdGlvbnM6IGNhYmFjPTEgcmVmPTMgZGVibG9jaz0xOjA6MCBhbmFseXNlPTB4MzoweDExMyBtZT1oZXggc3VibWU9NyBwc3k9MSBwc3lfcmQ9MS4wMDowLjAwIG1peGVkX3JlZj0xIG1lX3JhbmdlPTE2IGNocm9tYV9tZT0xIHRyZWxsaXM9MSA4eDhkY3Q9MSBjcW09MCBkZWFkem9uZT0yMSwxMSBmYXN0X3Bza2lwPTEgY2hyb21hX3FwX29mZnNldD0tMiB0aHJlYWRzPTEgbG9va2FoZWFkX3RocmVhZHM9MSBzbGljZWRfdGhyZWFkcz0wIG5yPTAgZGVjaW1hdGU9MSBpbnRlcmxhY2VkPTAgYmx1cmF5X2NvbXBhdD0wIGNvbnN0cmFpbmVkX2ludHJhPTAgYmZyYW1lcz0zIGJfcHlyYW1pZD0yIGJfYWRhcHQ9MSBiX2JpYXM9MCBkaXJlY3Q9MSB3ZWlnaHRiPTEgb3Blbl9nb3A9MCB3ZWlnaHRwPTIga2V5aW50PTI1MCBrZXlpbnRfbWluPTEgc2NlbmVjdXQ9NDAgaW50cmFfcmVmcmVzaD0wIHJjX2xvb2thaGVhZD00MCByYz1jcmYgbWJ0cmVlPTEgY3JmPTIzLjAgcWNvbXA9MC42MCBxcG1pbj0wIHFwbWF4PTY5IHFwc3RlcD00IGlwX3JhdGlvPTEuNDAgYXE9MToxLjAwAIAAAAAQZYiEABX//vfJ78Cm69vfgQ==";

fn fixture() -> Value {
    let fixtures: Value =
        serde_json::from_str(include_str!("../rows/fusiform-batch1.json")).unwrap();
    fixtures["engines"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["model"] == "gemini-omni-1.2-flash")
        .unwrap()
        .clone()
}

fn request(base: &str) -> EngineRequest {
    let fixture = fixture();
    let row = crate::rows::compiled_rows()
        .unwrap()
        .into_iter()
        .find(|row| {
            row.engine.provider == fixture["provider"] && row.engine.model == fixture["model"]
        })
        .expect("Omni is part of the compiled inventory");
    EngineRequest {
        url: crate::rows::request_url(base, &row),
        request: serde_json::from_value::<SubmitRequest>(json!({
            "client_job_id":"synthetic-video-job", "kind":"video", "model":fixture["model"],
            "input":{"prompt":"A black frame", "duration_s":3}
        }))
        .unwrap(),
        media: vec![],
        terms: vec![],
        credential: None,
        decoded_duration_ms: 0,
        vendor_job: None,
    }
}

fn credential(request: &mut EngineRequest) {
    let auth = crate::engine::legacy_descriptor("google")
        .unwrap()
        .auth
        .unwrap();
    // Synthetic bytes are generated at runtime and are never printed by assertions.
    request.credential = Some(EngineCredential::new(
        (65..81).collect::<Vec<u8>>(),
        auth,
        InvalidKeyRule::Legacy,
    ));
}

// REST reads model_output steps, not the SDK-only output_video convenience field:
// https://ai.google.dev/gemini-api/docs/omni ("REST response structure").
// Usage uses total_input_tokens, total_thought_tokens and modality/tokens pairs:
// https://aistudio.google.com/api-reference/interactions-api/get-interaction-by-id
fn completed() -> Value {
    json!({
        "id":"clip-1_A", "status":"completed",
        "steps":[{"type":"model_output", "content":[
            {"type":"text", "text":"Here is the clip"},
            {"type":"video", "mime_type":"video/mp4", "data":MP4}
        ]}],
        "usage":{"total_input_tokens":11,"total_thought_tokens":2,"total_output_tokens":44,
            "output_tokens_by_modality":[{"modality":"text","tokens":3},{"modality":"video","tokens":41}]}
    })
}

fn expected_usage() -> Value {
    json!([
        billed("input", "token", "11"),
        billed("output", "token", "5"),
        billed("output_video", "token", "41")
    ])
}

fn assert_video(report: &EngineReport) {
    let JobOutput::Video(output) = report.outcome.as_ref().unwrap() else {
        panic!("expected video")
    };
    cortexkit_role_media::jobs::check_video_output(output).unwrap();
    let media = &output.video;
    let decoded = STANDARD.decode(media.data.as_ref().unwrap()).unwrap();
    assert_eq!(decoded, STANDARD.decode(MP4).unwrap());
    assert_eq!(media.mime, "video/mp4");
    assert_eq!(media.bytes, 1546);
    assert_eq!(
        media.sha256,
        "5dffc88ba81965b14638a00608ec8a19d4dd78ec1883189721cae584d7e2f997"
    );
    assert_eq!(
        (media.width, media.height, media.duration_ms),
        (Some(16), Some(16), Some(1000))
    );
}

async fn answer(body: Value, status: u16) -> EngineReport {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(status).set_body_json(body))
        .expect(1)
        .mount(&server)
        .await;
    GeminiInteractions::new()
        .run(request(&server.uri()))
        .await
        .unwrap()
}

#[test]
fn compiled_row_matches_catalog_and_documented_output_controls() {
    let fixture = fixture();
    let row = crate::rows::compiled_rows()
        .unwrap()
        .into_iter()
        .find(|row| {
            row.engine.provider == fixture["provider"] && row.engine.model == fixture["model"]
        })
        .unwrap();
    assert_eq!(
        serde_json::to_value(&row.rate_keys).unwrap(),
        fixture["rate_keys"]
    );
    assert_eq!(row.engine.latency_class, LatencyClass::Batch);
    assert_eq!(
        crate::rows::request_url(fixture["wire_api"].as_str().unwrap(), &row),
        fixture["url"]
    );
    // Omni output is MP4, up to 15s, with these resolution choices (720p default):
    // https://ai.google.dev/gemini-api/docs/omni
    // VideoResponseFormat intentionally has no MIME selector:
    // https://aistudio.google.com/api-reference/interactions-api/create-interaction
    assert_eq!(row.engine.formats, ["video/mp4"]);
    assert_eq!(row.engine.aspect_ratios.unwrap(), ["9:16", "16:9"]);
    assert_eq!(row.engine.audio, Some(true));
    assert_eq!(
        row.engine.resolutions.unwrap(),
        ["360p", "720p", "1080p", "4k"]
    );
    assert_eq!(row.engine.max_duration_ms, Some(15000));
    assert!(row.engine.reference_formats.is_none());
}

#[tokio::test]
async fn background_create_and_two_real_time_polls_keep_prefix_auth_and_cumulative_usage() {
    let server = MockServer::start().await;
    // background:true enables async execution; GET /interactions/{id} polls it:
    // https://aistudio.google.com/docs/background-execution (5s polling example).
    // The response_format fields and duration string follow:
    // https://ai.google.dev/gemini-api/docs/omni
    Mock::given(method("POST"))
        .and(path("/prefix-x/interactions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "id":"clip-1_A", "status":"in_progress", "usage":{"total_input_tokens":100}
        })))
        .expect(1)
        .mount(&server)
        .await;
    let polls = Arc::new(AtomicUsize::new(0));
    let calls = polls.clone();
    Mock::given(method("GET"))
        .and(path("/prefix-x/interactions/clip-1_A"))
        .respond_with(move |_: &wiremock::Request| {
            let body = if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                json!({"id":"clip-1_A", "status":"in_progress", "usage":{"total_input_tokens":11}})
            } else {
                completed()
            };
            ResponseTemplate::new(200)
                .insert_header("x-goog-request-id", "vendor-video-1")
                .set_body_json(body)
        })
        .expect(2)
        .mount(&server)
        .await;
    let mut input = request(&format!("{}/prefix-x", server.uri()));
    credential(&mut input);
    let report = GeminiInteractions::new()
        .with_poll_interval(Duration::from_millis(1))
        .run(input)
        .await
        .unwrap();
    assert_video(&report);
    assert_eq!(
        serde_json::to_value(&report.measurements).unwrap(),
        expected_usage()
    );
    assert_eq!(report.vendor_request_id.as_deref(), Some("vendor-video-1"));
    assert_eq!(polls.load(Ordering::SeqCst), 2);
    let received = server.received_requests().await.unwrap();
    assert_eq!(received.len(), 3);
    let body: Value = serde_json::from_slice(&received[0].body).unwrap();
    assert_eq!(
        body,
        json!({
            "model":fixture()["model"], "input":"A black frame", "background":true,
            "response_format":{"type":"video","delivery":"inline","aspect_ratio":"16:9","resolution":"720p","duration":"3s"}
        })
    );
    for sent in received {
        assert!(sent.url.path().starts_with("/prefix-x/"));
        assert!(sent.headers["x-goog-api-key"].as_bytes() == (65..81).collect::<Vec<u8>>());
        assert!(!sent.headers.contains_key("authorization"));
    }
}

#[tokio::test]
async fn immediately_completed_create_and_every_declared_format_never_poll() {
    for format in [None, Some("video/mp4")] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(completed()))
            .expect(1)
            .mount(&server)
            .await;
        let mut input = request(&server.uri());
        let JobInput::Video(video) = &mut input.request.input else {
            unreachable!()
        };
        video.format = format.map(str::to_owned);
        video.resolution = Some("360p".into());
        video.aspect_ratio = Some("9:16".into());
        let report = GeminiInteractions::new().run(input).await.unwrap();
        assert_video(&report);
        assert_eq!(
            serde_json::to_value(report.measurements).unwrap(),
            expected_usage()
        );
        let received = server.received_requests().await.unwrap();
        assert_eq!(received.len(), 1);
        let body: Value = serde_json::from_slice(&received[0].body).unwrap();
        assert_eq!(body["response_format"]["resolution"], "360p");
        assert_eq!(body["response_format"]["aspect_ratio"], "9:16");
    }
}

#[tokio::test]
async fn unsafe_ids_never_become_poll_paths_and_keep_usage() {
    for id in [
        "", ".", "..", "../x?y#z", "a/b", "a.b", "a%2fb", "a?b", "a#b", "a\\b", "ç", "a b",
    ] {
        let report = answer(
            json!({"id":id,"status":"in_progress","usage":{"total_input_tokens":11}}),
            200,
        )
        .await;
        assert_failure(&report, common::Outcome::MalformedReply, None, None);
        assert_eq!(
            serde_json::to_value(report.measurements).unwrap(),
            json!([billed("input", "token", "11")])
        );
    }
}

#[tokio::test]
async fn cross_origin_result_is_malformed_keeps_usage_and_never_sends_to_other_server() {
    let other = MockServer::start().await;
    for inline_too in [false, true] {
        let mut body = completed();
        let video = &mut body["steps"][0]["content"][1];
        video["uri"] = json!(format!("{}/files/clip:download?alt=media", other.uri()));
        if !inline_too {
            video.as_object_mut().unwrap().remove("data");
        }
        let report = answer(body, 200).await;
        assert_failure(&report, common::Outcome::MalformedReply, None, None);
        assert_eq!(
            serde_json::to_value(report.measurements).unwrap(),
            expected_usage()
        );
    }
    assert!(other.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn same_origin_result_fetch_retains_base_prefix_and_authentication() {
    let server = MockServer::start().await;
    let uri = format!("{}/prefix-x/files/clip:download?alt=media", server.uri());
    let mut body = completed();
    body["steps"][0]["content"][1] = json!({"type":"video","mime_type":"video/mp4","uri":uri});
    // URI content is documented under "Video output delivery":
    // https://ai.google.dev/gemini-api/docs/omni
    Mock::given(method("POST"))
        .and(path("/prefix-x/interactions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(body))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/prefix-x/files/clip:download"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(STANDARD.decode(MP4).unwrap()))
        .expect(1)
        .mount(&server)
        .await;
    let mut input = request(&format!("{}/prefix-x", server.uri()));
    credential(&mut input);
    let report = GeminiInteractions::new().run(input).await.unwrap();
    assert_video(&report);
    assert_eq!(
        serde_json::to_value(report.measurements).unwrap(),
        expected_usage()
    );
    for sent in server.received_requests().await.unwrap() {
        assert!(sent.url.path().starts_with("/prefix-x/"));
        assert!(sent.headers["x-goog-api-key"].as_bytes() == (65..81).collect::<Vec<u8>>());
    }
}

#[tokio::test]
async fn a_video_over_its_limit_is_refused_and_keeps_the_usage_known_before() {
    let id = "x-goog-request-id: vendor-video-2\r\n";
    // In a poll reply, and as a file to download.
    let polled = endless_after(
        |_| {
            vec![
                json!({"id":"clip-1_A", "status":"in_progress", "usage":{"total_input_tokens":11}}),
            ]
        },
        announced(VIDEO_JSON_BYTES, id),
    )
    .await;
    let downloaded = endless_after(
        |origin| {
            let mut body = completed();
            body["steps"][0]["content"][1] = json!({"type":"video","mime_type":"video/mp4",
                "uri":format!("{origin}/files/clip:download")});
            vec![body]
        },
        announced(VIDEO_BYTES, id),
    )
    .await;
    for ((origin, server), usage) in [
        (polled, json!([billed("input", "token", "11")])),
        (downloaded, expected_usage()),
    ] {
        let report = in_time(
            GeminiInteractions::new()
                .with_poll_interval(Duration::from_millis(1))
                .run(request(&origin)),
        )
        .await
        .unwrap();
        assert_failure(&report, common::Outcome::MalformedReply, None, None);
        assert_eq!(serde_json::to_value(report.measurements).unwrap(), usage);
        in_time(server).await.unwrap();
    }
}

/// Where each track's box starts in the MP4.
fn tracks(bytes: &[u8]) -> Vec<usize> {
    fn boxes(bytes: &[u8], mut at: usize, end: usize, wanted: &[u8]) -> Vec<(usize, usize)> {
        let mut found = vec![];
        while at < end {
            let length = u32::from_be_bytes(bytes[at..at + 4].try_into().unwrap()) as usize;
            if &bytes[at + 4..at + 8] == wanted {
                found.push((at, at + length));
            }
            at += length;
        }
        found
    }
    let (movie, end) = boxes(bytes, 0, bytes.len(), b"moov")[0];
    boxes(bytes, movie + 8, end, b"trak")
        .into_iter()
        .map(|(at, _)| at)
        .collect()
}

#[tokio::test]
async fn a_video_asked_for_without_sound_has_its_audio_track_taken_out_of_play() {
    use symphonia::core::{
        formats::FormatOptions, io::MediaSourceStream, meta::MetadataOptions, probe::Hint,
    };
    // One second each of black pictures and a tone, made with ffmpeg.
    let clip = include_bytes!("../../tests/fixtures/media/clip.mp4");
    let sounds = |bytes: Vec<u8>| {
        let source =
            MediaSourceStream::new(Box::new(std::io::Cursor::new(bytes)), Default::default());
        symphonia::default::get_probe()
            .format(
                &Hint::new(),
                source,
                &FormatOptions::default(),
                &MetadataOptions::default(),
            )
            .unwrap()
            .format
            .tracks()
            .iter()
            .filter(|track| track.codec_params.sample_rate.is_some())
            .count()
    };
    let tracks = tracks(clip);
    assert_eq!(tracks.len(), 2);
    // ffmpeg writes the pictures first.
    let audio_at = tracks[1];
    assert_eq!(sounds(clip.to_vec()), 1);
    for (audio, silent) in [(Some(false), true), (Some(true), false), (None, false)] {
        let mut body = completed();
        body["steps"][0]["content"][1]["data"] = json!(STANDARD.encode(clip));
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .mount(&server)
            .await;
        let mut input = request(&server.uri());
        let JobInput::Video(video) = &mut input.request.input else {
            unreachable!()
        };
        video.audio = audio;
        let report = GeminiInteractions::new().run(input).await.unwrap();
        let JobOutput::Video(output) = report.outcome.unwrap() else {
            panic!("expected video")
        };
        cortexkit_role_media::jobs::check_video_output(&output).unwrap();
        let bytes = STANDARD
            .decode(output.video.data.as_ref().unwrap())
            .unwrap();
        let mut expected = clip.to_vec();
        if silent {
            expected[audio_at + 4..audio_at + 8].copy_from_slice(b"free");
        }
        assert!(bytes == expected, "audio: {audio:?}");
        assert_eq!(sounds(bytes), usize::from(!silent));
        assert_eq!(
            (output.video.width, output.video.height),
            (Some(16), Some(16))
        );
    }
}

#[tokio::test]
async fn a_video_that_cannot_be_walked_is_refused_rather_than_delivered_with_sound() {
    let clip = include_bytes!("../../tests/fixtures/media/clip.mp4");
    // Bytes behind the last box that aren't a box.
    let trailing = [&clip[..], b"\0\0\0\x04junk"].concat();
    for (audio, refused) in [(false, true), (true, false)] {
        let mut body = completed();
        body["steps"][0]["content"][1]["data"] = json!(STANDARD.encode(&trailing));
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .mount(&server)
            .await;
        let mut input = request(&server.uri());
        let JobInput::Video(video) = &mut input.request.input else {
            unreachable!()
        };
        video.audio = Some(audio);
        let report = GeminiInteractions::new().run(input).await.unwrap();
        assert_eq!(report.outcome.is_err(), refused);
        if refused {
            assert_failure(&report, common::Outcome::MalformedReply, None, None);
        }
        assert_eq!(
            serde_json::to_value(report.measurements).unwrap(),
            expected_usage()
        );
    }
}

#[tokio::test]
async fn create_and_result_redirects_are_not_followed() {
    let other = MockServer::start().await;
    for result_redirect in [false, true] {
        let server = MockServer::start().await;
        let redirect = ResponseTemplate::new(302)
            .insert_header("location", format!("{}/destination", other.uri()));
        if result_redirect {
            let mut body = completed();
            body["steps"][0]["content"][1] = json!({"type":"video","mime_type":"video/mp4",
                "uri":format!("{}/prefix-x/files/clip:download", server.uri())});
            Mock::given(method("POST"))
                .respond_with(ResponseTemplate::new(200).set_body_json(body))
                .expect(1)
                .mount(&server)
                .await;
            Mock::given(method("GET"))
                .respond_with(redirect)
                .expect(1)
                .mount(&server)
                .await;
        } else {
            Mock::given(method("POST"))
                .respond_with(redirect)
                .expect(1)
                .mount(&server)
                .await;
        }
        let mut input = request(&format!("{}/prefix-x", server.uri()));
        credential(&mut input);
        let report = GeminiInteractions::new().run(input).await.unwrap();
        assert_failure(&report, common::Outcome::Unavailable, None, Some(5000));
        if result_redirect {
            assert_eq!(
                serde_json::to_value(report.measurements).unwrap(),
                expected_usage()
            );
        }
    }
    assert!(other.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn missing_usage_still_returns_video_without_inventing_measurements() {
    let mut body = completed();
    body.as_object_mut().unwrap().remove("usage");
    let report = answer(body, 200).await;
    assert_video(&report);
    assert_eq!(report.measurements, Some(vec![]));
}

#[tokio::test]
async fn nonzero_output_without_modality_breakdown_is_malformed_with_input_and_thoughts_kept() {
    let mut body = completed();
    body["usage"]
        .as_object_mut()
        .unwrap()
        .remove("output_tokens_by_modality");
    let report = answer(body, 200).await;
    assert_failure(&report, common::Outcome::MalformedReply, None, None);
    assert_eq!(
        serde_json::to_value(report.measurements).unwrap(),
        json!([
            billed("input", "token", "11"),
            billed("output", "token", "2")
        ])
    );
}

#[tokio::test]
async fn completed_text_only_reply_is_empty_result_with_usage_kept() {
    let mut body = completed();
    body["steps"][0]["content"].as_array_mut().unwrap().pop();
    let report = answer(body, 200).await;
    assert_failure(&report, common::Outcome::EmptyResult, None, None);
    assert_eq!(
        serde_json::to_value(report.measurements).unwrap(),
        expected_usage()
    );
}

#[tokio::test]
async fn abnormal_statuses_use_bounded_codes_not_diagnostic_messages() {
    // Unlike generateContent, ModelOutputStep documents no finish_reason or
    // block_reason. Interaction status and errors[].code are the documented
    // abnormal-completion evidence; the safety guide defines no block-specific
    // response field: https://ai.google.dev/gemini-api/docs/omni and
    // https://aistudio.google.com/api-reference/interactions-api/get-interaction-by-id
    let long_code = "x".repeat(129);
    for status in [
        "failed",
        "cancelled",
        "incomplete",
        "requires_action",
        "requires_continuation",
    ] {
        for code in [None, Some("SAFETY"), Some(long_code.as_str())] {
            let mut body = completed();
            body["status"] = json!(status);
            if let Some(code) = code {
                body["errors"] = json!([{"code":code,"message":"private vendor diagnostic"}]);
            }
            let report = answer(body, 200).await;
            let expected = code.filter(|code| code.len() <= 128).unwrap_or(status);
            assert_failure(&report, common::Outcome::Refused, Some(expected), None);
            assert!(!format!("{:?}", report.outcome).contains("private vendor diagnostic"));
            assert_eq!(
                serde_json::to_value(report.measurements).unwrap(),
                expected_usage()
            );
        }
    }
}

#[tokio::test]
async fn google_errors_share_the_existing_classifier() {
    for (status, code, reason, expected, delay) in [
        (
            400,
            "INVALID_ARGUMENT",
            "API_KEY_INVALID",
            common::Outcome::CredentialInvalid,
            None,
        ),
        (
            429,
            "RESOURCE_EXHAUSTED",
            "BILLING_DISABLED",
            common::Outcome::RateLimited,
            Some(1500),
        ),
        (
            402,
            "PAYMENT_REQUIRED",
            "PAYMENT_REQUIRED",
            common::Outcome::Billing,
            None,
        ),
        (
            403,
            "PERMISSION_DENIED",
            "POLICY_DENIED",
            common::Outcome::Refused,
            None,
        ),
        (
            500,
            "INTERNAL",
            "BACKEND_ERROR",
            common::Outcome::Unavailable,
            Some(5000),
        ),
    ] {
        // Standard google.rpc.ErrorInfo and RetryInfo match the shared classifier:
        // https://ai.google.dev/gemini-api/docs/troubleshooting
        let body = json!({"error":{"status":code,"message":"private vendor diagnostic","details":[
            {"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":reason},
            {"@type":"type.googleapis.com/google.rpc.RetryInfo","retryDelay":"1.5s"}
        ]}});
        let report = answer(body, status).await;
        assert_failure(&report, expected, Some(reason), delay);
        assert!(!format!("{:?}", report.outcome).contains("private vendor diagnostic"));
        let Err(crate::engine::EngineFailure::Classified { message, .. }) = report.outcome else {
            unreachable!()
        };
        assert_eq!(message, FAILURE);
    }
}

#[tokio::test]
async fn vault_invalid_key_evidence_controls_classification() {
    use crate::engine::{AuthDescriptor, AuthScheme, InvalidKeyEvidence};
    for rule in [
        InvalidKeyRule::Never,
        InvalidKeyRule::Vault(InvalidKeyEvidence {
            status: 401,
            error_code: None,
            error_code_field: None,
        }),
    ] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(401).set_body_json(json!({
                "error":{"status":"UNAUTHENTICATED","message":"private vendor diagnostic"}
            })))
            .expect(1)
            .mount(&server)
            .await;
        let mut input = request(&server.uri());
        let expected = if rule == InvalidKeyRule::Never {
            common::Outcome::Refused
        } else {
            common::Outcome::CredentialInvalid
        };
        input.credential = Some(EngineCredential::new(
            (65..81).collect::<Vec<u8>>(),
            AuthDescriptor {
                header: "x-synthetic-auth".into(),
                scheme: AuthScheme::Raw,
            },
            rule,
        ));
        let report = GeminiInteractions::new().run(input).await.unwrap();
        assert_failure(&report, expected, Some("UNAUTHENTICATED"), None);
    }
}

#[tokio::test]
async fn malformed_media_and_status_keep_usage_without_guessing_a_clip() {
    let server = MockServer::start().await;
    for video in [
        json!({"type":"video","mime_type":"video/mp4","data":"not base64"}),
        json!({"type":"video","mime_type":"video/mp4","data":"AA=="}),
        json!({"type":"video","mime_type":"video/webm","data":MP4}),
        json!({"type":"video","mime_type":"video/mp4"}),
        json!({"type":"video","mime_type":"video/mp4","uri":"../files/clip"}),
        json!({"type":"video","mime_type":"video/mp4","uri":format!("{}/outside-prefix", server.uri())}),
    ] {
        let mut body = completed();
        body["steps"][0]["content"][1] = video;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .up_to_n_times(1)
            .mount(&server)
            .await;
        let report = GeminiInteractions::new()
            .run(request(&format!("{}/prefix-x", server.uri())))
            .await
            .unwrap();
        assert_failure(&report, common::Outcome::MalformedReply, None, None);
        assert_eq!(
            serde_json::to_value(report.measurements).unwrap(),
            expected_usage()
        );
    }
    assert!(server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .all(|r| r.method == "POST"));
    for status in [Value::Null, json!("unknown")] {
        let mut body = completed();
        body["status"] = status;
        let report = answer(body, 200).await;
        assert_failure(&report, common::Outcome::MalformedReply, None, None);
    }
}

#[tokio::test]
async fn client_timeout_and_transport_failures_are_unavailable() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(completed())
                .set_delay(Duration::from_millis(100)),
        )
        .mount(&server)
        .await;
    let report = GeminiInteractions::new()
        .with_timeout(Duration::from_millis(2))
        .run(request(&server.uri()))
        .await
        .unwrap();
    assert_failure(&report, common::Outcome::Unavailable, None, Some(5000));
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    drop(listener);
    let report = GeminiInteractions::new()
        .run(request(&origin))
        .await
        .unwrap();
    assert_failure(&report, common::Outcome::Unavailable, None, Some(5000));
}

#[tokio::test]
async fn unsupported_inputs_are_refused_before_any_request() {
    let server = MockServer::start().await;
    for (format, resolution) in [("video/webm", "720p"), ("video/mp4", "480p")] {
        let mut input = request(&server.uri());
        let JobInput::Video(video) = &mut input.request.input else {
            unreachable!()
        };
        video.format = Some(format.into());
        video.resolution = Some(resolution.into());
        assert_eq!(
            GeminiInteractions::new().run(input).await.unwrap_err().code,
            "invalid_params"
        );
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[test]
fn mp4_header_reader_rejects_truncated_files() {
    let bytes = STANDARD.decode(MP4).unwrap();
    assert_eq!(mp4_metadata(&bytes), Some((16, 16, 1000)));
    for length in 0..32 {
        assert!(mp4_metadata(&bytes[..length]).is_none());
    }
    assert!(mp4_metadata(&[0; 32]).is_none());
}

#[tokio::test]
async fn every_reported_modality_keeps_its_named_role_even_without_a_row_rate() {
    let mut body = completed();
    body["usage"]["total_output_tokens"] = json!(64);
    body["usage"]["output_tokens_by_modality"]
        .as_array_mut()
        .unwrap()
        .extend([
            json!({"modality":"audio","tokens":7}),
            json!({"modality":"image","tokens":13}),
        ]);
    let report = answer(body, 200).await;
    assert_video(&report);
    assert_eq!(
        serde_json::to_value(report.measurements).unwrap(),
        json!([
            billed("input", "token", "11"),
            billed("output", "token", "5"),
            billed("output_audio", "token", "7"),
            billed("output_image", "token", "13"),
            billed("output_video", "token", "41")
        ])
    );
}

#[tokio::test]
async fn absent_counts_are_omitted_and_large_integer_usage_stays_exact() {
    let mut body = completed();
    body["usage"] = json!({"total_input_tokens":9007199254740993u64,
        "output_tokens_by_modality":[{"modality":"video","tokens":41}]});
    let report = answer(body, 200).await;
    assert_video(&report);
    let measurements = report.measurements.unwrap();
    assert_eq!(measurements[1].role, common::Role::OutputVideo);
    assert_eq!(
        serde_json::to_value(measurements).unwrap(),
        json!([
            billed("input", "token", "9007199254740993"),
            billed("output_video", "token", "41")
        ])
    );
}

#[tokio::test]
async fn an_accepted_interaction_survives_lost_answers_and_can_be_taken_up_again() {
    let server = MockServer::start().await;
    let create = "/prefix-x/interactions";
    let ask = "/prefix-x/interactions/clip-1_A";
    let file = "/prefix-x/files/clip:download";
    Mock::given(method("POST"))
        .and(path(create))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"id":"clip-1_A", "status":"in_progress"})),
        )
        .mount(&server)
        .await;
    let mut body = completed();
    body["steps"][0]["content"][1] = json!({"type":"video", "mime_type":"video/mp4",
        "uri":format!("{}{file}?alt=media", server.uri())});
    Mock::given(method("GET"))
        .and(path(ask))
        .respond_with(ResponseTemplate::new(200).set_body_json(body))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(file))
        .respond_with(ResponseTemplate::new(503))
        .up_to_n_times(2)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(file))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(STANDARD.decode(MP4).unwrap()))
        .mount(&server)
        .await;
    Provider {
        server: &server,
        engine: &GeminiInteractions::new().with_poll_interval(Duration::ZERO),
        request: &|| {
            let mut request = request(&format!("{}/prefix-x", server.uri()));
            credential(&mut request);
            request
        },
        start: create,
        ask,
        cancel: Some(("POST", "/prefix-x/interactions/clip-1_A/cancel")),
        content: "A black frame",
    }
    .check()
    .await;
    let calls = server.received_requests().await.unwrap();
    let cancel = calls.last().unwrap();
    assert!(cancel.headers["x-goog-api-key"].as_bytes() == (65..81).collect::<Vec<u8>>());
    assert_eq!(cancel.headers["content-length"], "0");
}
