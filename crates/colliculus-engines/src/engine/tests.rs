use super::*;
use serde_json::json;

#[test]
fn credential_debug_is_redacted() {
    let bytes: Vec<u8> = (65..81).collect();
    let credential = EngineCredential::new(
        bytes.to_vec(),
        legacy_descriptor("openai").unwrap().auth.unwrap(),
        InvalidKeyRule::Legacy,
    );
    assert!(credential.expose() == bytes);
    assert_eq!(format!("{credential:?}"), "<redacted>");
    assert_eq!(format!("{credential:#?}"), "<redacted>");
}

#[test]
fn report_fixes_open_failure_without_changing_other_fields() {
    let mut failure: Failure = serde_json::from_value(json!({
        "code":"future-code", "class":"future-class", "message":"é".repeat(1100),
        "retry_after_ms":321, "detail":{"fixture":"unchanged"}
    }))
    .unwrap();
    let report = EngineReport::new(
        Err(EngineFailure::Passthrough(failure.clone())),
        None,
        Some("request".into()),
        123,
    );
    failure.message = "é".repeat(1024);
    let Err(EngineFailure::Passthrough(actual)) = report.outcome else {
        panic!("expected passthrough");
    };
    assert_eq!(actual, failure);
    assert_eq!(report.vendor_request_id.as_deref(), Some("request"));
    assert_eq!(report.decoded_duration_ms, 123);
}

#[test]
fn classified_and_passthrough_reports_retain_reply_metadata() {
    let measurement: Measurement = serde_json::from_value(json!({"role":"input_audio", "unit":"second", "quantity":"0", "measure":"billed", "source":"vendor_reply"})).unwrap();
    for failure in [
        EngineFailure::Classified {
            outcome: ClassifiedOutcome::EmptyResult,
            message: "empty".into(),
            provider_code: Some("vendor-code".into()),
            retry_after_ms: Some(5),
        },
        EngineFailure::Passthrough(
            serde_json::from_value(
                json!({"code":"fixture", "class":"future-class", "message":"unchanged"}),
            )
            .unwrap(),
        ),
    ] {
        let report = EngineReport::new(
            Err(failure),
            Some(vec![measurement.clone()]),
            Some("x".repeat(257)),
            8,
        );
        assert_eq!(report.measurements, Some(vec![measurement.clone()]));
        let id = report.vendor_request_id.unwrap();
        assert!(id.starts_with("sha256:"));
        assert_eq!(id.len(), 71);
        assert_eq!(report.decoded_duration_ms, 8);
    }
}

#[cfg(feature = "test-fakes")]
mod scripted {
    use super::*;
    use crate::engine::fake::ScriptedEngine;
    use cortexkit_role_media::{
        jobs::{JobInput, SubmitRequest},
        objects::check_media,
    };
    use cortexkit_role_media_conformance::subject::{Script, ScriptStep};
    use std::time::Duration;

    fn request(model: &str, kind: &str) -> EngineRequest {
        let input = match kind {
            "transcribe" => {
                json!({"audio":{"mime":"audio/wav", "bytes":1, "sha256":"0".repeat(64), "data":"AA=="}, "bias":{"terms":[{"text":"not forwarded", "weight":1.0}], "prompt":"not forwarded"}})
            }
            "synthesize" => json!({"text":"fixture", "voice":"fixture", "format":"audio/wav"}),
            "image" => json!({"prompt":"fixture", "size":"1x1"}),
            "video" => json!({"prompt":"fixture", "duration_s":1}),
            _ => unreachable!(),
        };
        EngineRequest {
            url: String::new(),
            request: serde_json::from_value::<SubmitRequest>(
                json!({"client_job_id":"fixture-job", "kind":kind, "model":model, "input":input}),
            )
            .unwrap(),
            media: vec![0],
            terms: vec![],
            credential: None,
            decoded_duration_ms: 42,
            vendor_job: None,
        }
    }

    #[tokio::test]
    async fn defaults_and_scripts_serve_each_job_kind() {
        let engine = ScriptedEngine::new();
        for kind in ["transcribe", "synthesize", "image", "video"] {
            let report = engine.run(request(kind, kind)).await.unwrap();
            let output = report.outcome.unwrap();
            match &output {
                JobOutput::Transcribe(output) => assert_eq!(output.text, "fixture transcript"),
                JobOutput::Synthesize(output) => check_media(&output.audio).unwrap(),
                JobOutput::Image(output) => check_media(&output.images[0]).unwrap(),
                JobOutput::Video(output) => check_media(&output.video).unwrap(),
                _ => panic!("wrong output kind"),
            }
            engine.script_engine(
                kind,
                Script::new(vec![ScriptStep::Output(
                    serde_json::to_value(&output).unwrap(),
                )]),
            );
            assert_eq!(
                engine
                    .run(request(kind, kind))
                    .await
                    .unwrap()
                    .outcome
                    .unwrap(),
                output
            );
        }
    }

    #[tokio::test]
    async fn script_failure_ends_one_attempt_and_preserves_remaining_steps() {
        let engine = ScriptedEngine::new();
        engine.script_engine("a", Script::new(vec![
            ScriptStep::Failure(json!({"code":"engine_crashed", "class":"future-class", "message":"é".repeat(1100)})),
            ScriptStep::Output(json!({"text":"next attempt", "words":[], "no_speech":false})),
        ]).with_decoded_duration_ms(999).with_vendor_request_id("fixture-request").with_measurements(vec![json!({"role":"input_audio", "unit":"second", "quantity":"0", "measure":"billed", "source":"vendor_reply"})]));
        assert_eq!(
            engine
                .decoded_duration_ms(&request("a", "transcribe"))
                .await
                .unwrap(),
            999
        );
        let first = engine.run(request("a", "transcribe")).await.unwrap();
        let Err(EngineFailure::Passthrough(failure)) = first.outcome else {
            panic!("expected scripted failure");
        };
        assert_eq!(failure.code, "engine_crashed");
        assert_eq!(serde_json::to_value(failure.class).unwrap(), "future-class");
        assert_eq!(failure.message, "é".repeat(1024));
        assert_eq!(first.measurements.unwrap()[0].quantity, "0");
        assert_eq!(first.vendor_request_id.as_deref(), Some("fixture-request"));
        assert_eq!(first.decoded_duration_ms, 999);
        let second = engine.run(request("a", "transcribe")).await.unwrap();
        assert_eq!(
            serde_json::to_value(second.outcome.unwrap()).unwrap()["text"],
            "next attempt"
        );
        assert_eq!(engine.engine_inputs("a").len(), 2);
        assert_eq!(
            engine
                .decoded_duration_ms(&request("b", "transcribe"))
                .await
                .unwrap(),
            42
        );
        assert!(engine
            .run(request("b", "transcribe"))
            .await
            .unwrap()
            .outcome
            .is_ok());
    }

    #[tokio::test]
    async fn missing_and_empty_usage_both_report_no_usage_fields() {
        let engine = ScriptedEngine::new();
        for script in [
            Script::default(),
            Script::default().with_measurements(vec![]),
        ] {
            engine.script_engine("a", script);
            let reply = engine.run(request("a", "transcribe")).await.unwrap();
            assert!(reply.outcome.is_ok());
            assert!(reply.measurements.is_none());
        }
    }

    #[tokio::test]
    async fn input_capture_contains_only_forwarded_terms_and_never_prompt_or_key() {
        let engine = ScriptedEngine::new();
        let mut forwarded = request("a", "transcribe");
        forwarded.terms = vec![BiasTerm::new("kept".into(), 0.8)];
        forwarded.credential = Some(EngineCredential::new(
            (65..81).collect::<Vec<u8>>(),
            legacy_descriptor("openai").unwrap().auth.unwrap(),
            InvalidKeyRule::Legacy,
        ));
        assert!(matches!(&forwarded.request.input, JobInput::Transcribe(_)));
        engine.run(forwarded).await.unwrap();
        engine.run(request("a", "transcribe")).await.unwrap();
        let inputs = engine.engine_inputs("a");
        assert_eq!(
            inputs[0]["bias"],
            json!({"terms":[{"text":"kept", "weight":0.8}]})
        );
        assert!(inputs[1].get("bias").is_none());
        assert!(!serde_json::to_string(&inputs)
            .unwrap()
            .contains("invented-test-payload"));
    }

    #[tokio::test(start_paused = true)]
    async fn hold_blocks_new_attempts_pause_blocks_started_attempt_and_release_is_per_model() {
        let engine = ScriptedEngine::new();
        engine.hold_engine("a");
        engine.script_engine(
            "a",
            Script::new(vec![
                ScriptStep::Pause,
                ScriptStep::Output(json!({"text":"released", "words":[], "no_speech":false})),
            ]),
        );
        let runner = engine.clone();
        let mut task =
            tokio::spawn(async move { runner.run(request("a", "transcribe")).await.unwrap() });
        assert!(tokio::time::timeout(Duration::from_millis(1), &mut task)
            .await
            .is_err());
        assert!(engine.engine_inputs("a").is_empty());
        engine.release_engine("a");
        assert!(tokio::time::timeout(Duration::from_millis(1), &mut task)
            .await
            .is_err());
        assert_eq!(engine.engine_inputs("a").len(), 1);
        engine.release_engine("b");
        assert!(tokio::time::timeout(Duration::from_millis(1), &mut task)
            .await
            .is_err());
        engine.release_engine("a");
        assert_eq!(
            serde_json::to_value(task.await.unwrap().outcome.unwrap()).unwrap()["text"],
            "released"
        );
    }
}
