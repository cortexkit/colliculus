use super::*;
use crate::engine::{visual::fixture_mp4, VendorJob};
use cortexkit_role_media::jobs::{check_image_output, check_video_output};

const FLUX: &str = "blackforestlabs/flux-3/text-to-image";
const KLING: &str = "fal-ai/kling-video/v3/pro/text-to-video";
const KLING_IMAGE: &str = "fal-ai/kling-video/v3/pro/image-to-video";
const FILE: &str = "/files/visual";
const JPEG: &[u8] = b"\xff\xd8\xff\xc0\0\x0b\x08\0\x01\0\x02\x01\x01\x11\0\xff\xd9";
const PNG: &[u8] = b"\x89PNG\r\n\x1a\n\0\0\0\rIHDR\0\0\0\x02\0\0\0\x01";

fn generation(model: &str, kind: Kind, input: Value) -> EngineRequest {
    let row = compiled_rows()
        .unwrap()
        .into_iter()
        .find(|row| row.engine.model == model)
        .unwrap();
    let mut request = request("fixture", "audio/mpeg", InvalidKeyRule::Never);
    request.url = request_url(ORIGIN, &row);
    request.request = SubmitRequest::new(
        "visual-job".into(),
        kind,
        serde_json::from_value(input).unwrap(),
        model.into(),
    );
    request
}

async fn queue(server: &MockServer, model: &str, result: Value, bytes: Vec<u8>, mime: &str) {
    mock_reply(server, "POST", &format!("/{model}"), 200, usual_ticket()).await;
    let polls = Arc::new(AtomicUsize::new(0));
    Mock::given(method("GET"))
        .and(path(STATUS))
        .respond_with(move |_: &Request| {
            if polls.fetch_add(1, Ordering::SeqCst) == 0 {
                ResponseTemplate::new(202).set_body_json(json!({"status":"IN_PROGRESS"}))
            } else {
                ResponseTemplate::new(200).set_body_json(completed())
            }
        })
        .expect(2)
        .mount(server)
        .await;
    mock_reply(server, "GET", RESULT, 200, result).await;
    Mock::given(method("GET"))
        .and(path(FILE))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_bytes(bytes)
                .insert_header("content-type", mime),
        )
        .expect(1)
        .mount(server)
        .await;
}

async fn uploaded_body(server: &MockServer, model: &str) -> Value {
    let calls = server.received_requests().await.unwrap();
    assert_eq!(
        calls
            .iter()
            .map(|r| (r.method.as_str(), r.url.path()))
            .collect::<Vec<_>>(),
        [
            ("POST", format!("/{model}").as_str()),
            ("GET", STATUS),
            ("GET", STATUS),
            ("GET", RESULT),
            ("GET", FILE),
        ]
    );
    assert!(calls[..4].iter().all(is_authenticated));
    assert!(calls[..4].iter().all(|request| {
        request.headers["x-fal-object-lifecycle-preference"]
            == r#"{"expiration_duration_seconds": 604800}"#
    }));
    assert!(!calls[4].headers.contains_key("authorization"));
    serde_json::from_slice(&calls[0].body).unwrap()
}

#[tokio::test]
async fn flux_returns_one_image_and_prices_the_requested_resolution() {
    for (codec, mime, bytes, requested, sent, selector) in [
        ("jpeg", "image/jpeg", JPEG, None, "1k", "1k"),
        ("png", "image/png", PNG, Some("1.5k"), "1.5k", "1_5k"),
    ] {
        let server = MockServer::start().await;
        queue(
            &server,
            FLUX,
            json!({"images":[{"url":format!("https://v3b.fal.media{FILE}")}]}),
            bytes.to_vec(),
            mime,
        )
        .await;
        let mut input = json!({"prompt":"a fern", "aspect_ratio":"2:1", "format":mime});
        if let Some(resolution) = requested {
            input["resolution"] = json!(resolution);
        }
        let report = adapter(&server)
            .run(generation(FLUX, Kind::Image, input))
            .await
            .unwrap();
        let JobOutput::Image(image) = report.outcome.unwrap() else {
            panic!("expected image")
        };
        check_image_output(&image).unwrap();
        assert_eq!(image.images.len(), 1);
        assert_eq!(
            (image.images[0].width, image.images[0].height),
            (Some(2), Some(1))
        );
        assert_eq!(image.images[0].mime, mime);
        assert_eq!(report.vendor_request_id.as_deref(), Some("fixture-request"));
        assert_eq!(
            serde_json::to_value(report.selectors).unwrap(),
            json!({"resolution":selector})
        );
        assert_eq!(
            serde_json::to_value(report.measurements).unwrap(),
            json!([
                {"role":"output_image", "unit":"image", "quantity":"1", "measure":"billed", "source":"request_derived"}
            ])
        );
        assert_eq!(
            uploaded_body(&server, FLUX).await,
            json!({
                "prompt":"a fern", "aspect_ratio":"2:1", "resolution":sent, "output_format":codec,
            })
        );
    }
}

#[tokio::test]
async fn kling_explicitly_sets_and_prices_audio_and_bills_requested_seconds() {
    for (seconds, audio, ratio, sent_ratio, selector) in [
        (3, None, None, "16:9", "off"),
        (15, Some(true), Some("1:1"), "1:1", "on"),
        (5, Some(false), Some("9:16"), "9:16", "off"),
    ] {
        let server = MockServer::start().await;
        queue(
            &server,
            KLING,
            json!({"video":{"url":format!("https://fal.media{FILE}")}}),
            fixture_mp4(),
            "video/mp4",
        )
        .await;
        let mut input = json!({"prompt":"a fern", "duration_s":seconds});
        if let Some(audio) = audio {
            input["audio"] = json!(audio);
        }
        if let Some(ratio) = ratio {
            input["aspect_ratio"] = json!(ratio);
        }
        let report = adapter(&server)
            .run(generation(KLING, Kind::Video, input))
            .await
            .unwrap();
        let JobOutput::Video(video) = report.outcome.unwrap() else {
            panic!("expected video")
        };
        check_video_output(&video).unwrap();
        assert_eq!(video.video.duration_ms, Some(2000));
        assert_eq!(
            serde_json::to_value(report.selectors).unwrap(),
            json!({"audio":selector})
        );
        assert_eq!(
            serde_json::to_value(report.measurements).unwrap(),
            json!([
                {"role":"output_video", "unit":"second", "quantity":seconds.to_string(), "measure":"billed", "source":"request_derived"}
            ])
        );
        assert_eq!(
            uploaded_body(&server, KLING).await,
            json!({
                "prompt":"a fern", "duration":seconds.to_string(), "aspect_ratio":sent_ratio,
                "generate_audio":audio.unwrap_or(false),
            })
        );
    }
}

#[tokio::test]
async fn a_finished_generation_is_billed_although_its_file_is_unusable() {
    for (model, kind, input, result, mime) in [
        (
            FLUX,
            Kind::Image,
            json!({"prompt":"a fern", "aspect_ratio":"1:1"}),
            json!({"images":[{"url":format!("https://fal.media{FILE}")}]}),
            "image/jpeg",
        ),
        (
            KLING,
            Kind::Video,
            json!({"prompt":"a fern", "duration_s":5}),
            json!({"video":{"url":format!("https://fal.media{FILE}")}}),
            "video/mp4",
        ),
    ] {
        let server = MockServer::start().await;
        queue(&server, model, result, b"unusable".to_vec(), mime).await;
        let report = adapter(&server)
            .run(generation(model, kind, input))
            .await
            .unwrap();
        assert!(matches!(
            report.outcome,
            Err(EngineFailure::Classified {
                outcome: ClassifiedOutcome::MalformedReply,
                ..
            })
        ));
        assert_eq!(report.measurements.map(|made| made.len()), Some(1));
    }
}

#[tokio::test]
async fn visual_adapters_refuse_unsupported_inputs_before_send() {
    let server = MockServer::start().await;
    let adapter = adapter(&server);
    let reference = json!([{"mime":"image/png","bytes":1,"sha256":"0".repeat(64),"data":"AA=="}]);
    let flux = json!({"prompt":"a fern", "aspect_ratio":"1:1"});
    let kling = json!({"prompt":"a fern", "duration_s":5});
    for (model, kind, base, field, value) in [
        (
            FLUX,
            Kind::Image,
            json!({"prompt":"a fern"}),
            "size",
            json!("512x512"),
        ),
        (
            FLUX,
            Kind::Image,
            flux.clone(),
            "aspect_ratio",
            json!("auto"),
        ),
        (FLUX, Kind::Image, flux.clone(), "aspect_ratio", Value::Null),
        (FLUX, Kind::Image, flux.clone(), "resolution", json!("8k")),
        (
            FLUX,
            Kind::Image,
            flux.clone(),
            "format",
            json!("image/webp"),
        ),
        (FLUX, Kind::Image, flux.clone(), "quality", json!("high")),
        (FLUX, Kind::Image, flux, "references", reference.clone()),
        (
            KLING,
            Kind::Video,
            kling.clone(),
            "aspect_ratio",
            json!("4:3"),
        ),
        (
            KLING,
            Kind::Video,
            kling.clone(),
            "resolution",
            json!("1080p"),
        ),
        (
            KLING,
            Kind::Video,
            kling.clone(),
            "format",
            json!("video/webm"),
        ),
        (KLING, Kind::Video, kling, "references", reference),
    ] {
        let mut input = base;
        input[field] = value;
        let refusal = adapter
            .run(generation(model, kind, input))
            .await
            .unwrap_err();
        assert_eq!(refusal.code, "invalid_request");
        assert_eq!(
            serde_json::to_value(refusal).unwrap()["detail"]["field"],
            format!("input.{field}")
        );
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn kling_image_adapters_require_one_picture_even_without_job_admission() {
    let server = MockServer::start().await;
    let adapter = adapter(&server).with_start_image(true);
    let picture =
        json!({"mime":"image/png","bytes":1,"sha256":"a".repeat(64),"object_id":"fixture-picture"});
    for (references, aspect_ratio, code, field) in [
        (
            Value::Null,
            Value::Null,
            "invalid_params",
            "input.references",
        ),
        (
            json!([picture.clone(), picture.clone()]),
            Value::Null,
            "invalid_params",
            "input.references",
        ),
        (
            json!([picture]),
            json!("1:1"),
            "invalid_request",
            "input.aspect_ratio",
        ),
    ] {
        let refusal = adapter.run(generation(KLING_IMAGE, Kind::Video, json!({
            "prompt":"a fern", "duration_s":5, "references":references, "aspect_ratio":aspect_ratio,
        }))).await.unwrap_err();
        assert_eq!(refusal.code, code);
        assert_eq!(refusal.detail.members["field"], field);
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn an_expired_fal_queue_result_is_terminal_after_restart() {
    let server = MockServer::start().await;
    mock_reply(&server, "GET", STATUS, 410, json!({})).await;
    let saved = json!({
        "id":"fixture-fal-order", "ask":format!("{ORIGIN}{STATUS}"), "result":format!("{ORIGIN}{RESULT}"),
    });
    let request = generation(KLING_IMAGE, Kind::Video, json!({
        "prompt":"a fern", "duration_s":5, "references":[{
            "mime":"image/png", "bytes":1, "sha256":"a".repeat(64), "object_id":"fixture-picture",
        }],
    })).with_vendor_job(VendorJob::new(Some(saved.to_string()), |_| Ok(())));
    let report = adapter(&server)
        .with_start_image(true)
        .run(request)
        .await
        .unwrap();
    let Err(EngineFailure::Passthrough(failure)) = report.outcome else {
        panic!("expected a terminal expiry")
    };
    assert_eq!(failure.code, "vendor_result_gone");
    assert!(failure.message.contains("result is gone"));
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method.as_str(), "GET");
}
