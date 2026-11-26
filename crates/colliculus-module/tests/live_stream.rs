//! Operator-only, billable smoke for one computer dictation stream; no phone calls.
//!
//! `cargo test --locked -p colliculus-module --test live_stream live_stream -- --ignored --nocapture`
//!
//! After installing the new module in a real daemon, set:
//! - `COLLICULUS_SMOKE_CONNECTION`: that daemon's connection.json path.
//! - `COLLICULUS_SMOKE_CONSUMER`: a routing consumer this standalone operator client
//!   (not a supervised module) may select under.
//! - `COLLICULUS_SMOKE_PCM`: a short spoken recording, raw signed 16-bit little-endian,
//!   mono 24 kHz PCM (no WAV header). Only use audio approved for vendor transmission.
//!
//! Leave `SUBC_MODULE_ID` and `SUBC_LAUNCH_NONCE` unset. Routing must choose exactly
//! openai/gpt-live-transcribe before any stream is opened. Audio is sent once,
//! paced in 100 ms chunks, and the test drains events through the terminal response.
//! The test prints counts, never audio, transcript text, secrets or provider messages.

use std::{path::PathBuf, time::Duration};

use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_media::streams::{
    check_stream_answer, StreamAnswer, StreamAudioAnswer, StreamAudioRequest, StreamEndRequest,
    StreamEvent, StreamRequest,
};
use cortexkit_role_routing::{
    select_engine::{EngineRequirements, Kind, Privacy},
    select_media::{MediaRequirements, SelectMediaAnswer, SelectMediaRequest},
};
use serde_json::json;
use subc_client_rs::consumer::{
    CallOptions, ConsumerOptions, SubcConsumer, SubscribeOptions, SubscriptionEnd,
};
use subc_protocol::{BindIdentity, RouteTarget};
use tokio::time::{sleep, timeout};

fn required(name: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| panic!("set {name}; see live_stream.rs"))
}

fn target(module: &str) -> RouteTarget {
    RouteTarget::ManagementSurface {
        module_id: module.into(),
    }
}

#[tokio::test]
#[ignore = "operator-only: transmits approved audio with a real vault credential and incurs a vendor charge"]
async fn live_stream() {
    assert!(std::env::var_os("SUBC_MODULE_ID").is_none());
    assert!(std::env::var_os("SUBC_LAUNCH_NONCE").is_none());
    let connection = PathBuf::from(required("COLLICULUS_SMOKE_CONNECTION"));
    let routing_consumer = required("COLLICULUS_SMOKE_CONSUMER");
    let audio =
        std::fs::read(required("COLLICULUS_SMOKE_PCM")).expect("read approved PCM recording");
    assert!(
        !audio.is_empty() && audio.len().is_multiple_of(2),
        "PCM must contain complete 16-bit samples"
    );
    assert!(
        audio.len() <= 48_000 * 30,
        "use at most 30 seconds of speech"
    );
    assert!(
        !audio.starts_with(b"RIFF"),
        "provide raw PCM, not a WAV container"
    );
    let consumer = SubcConsumer::connect(&connection, ConsumerOptions::default())
        .await
        .unwrap_or_else(|_| panic!("could not connect to daemon"));
    let format = "audio/L16;rate=24000;channels=1";
    let request = SelectMediaRequest::new(
        routing_consumer,
        Kind::StreamTranscribe,
        MediaRequirements::new(EngineRequirements::default().with_format(format.into())),
        Privacy::RemoteAllowed,
    );
    let reply = consumer
        .call(
            target("striatum"),
            BindIdentity::new("colliculus-smoke", "routing"),
            serde_json::to_vec(&json!({"method":"route.select","params":request})).unwrap(),
            CallOptions::default(),
        )
        .await
        .unwrap_or_else(|_| panic!("route.select failed"));
    let selected: SelectMediaAnswer =
        cortexkit_role_routing::wire::read_reply(&reply).expect("routing answer shape");
    // The OpenAI API key's account provider is `openai-platform`; older vaults
    // still list it as `openai`.
    assert!(
        ["openai-platform", "openai"].contains(&selected.engine.provider.as_str()),
        "routing must choose OpenAI before opening a stream, chose {}",
        selected.engine.provider
    );
    assert_eq!(
        selected.engine.model, "gpt-live-transcribe",
        "routing must choose the transcription model before opening a stream"
    );
    let stream_id = format!("smoke-stream-{}", uuid::Uuid::new_v4());
    let request = StreamRequest::new(stream_id.clone(), selected.engine.model, format.into())
        .with_decision_id(selected.decision_id);
    let mut stream = consumer
        .subscribe(
            target("colliculus"),
            BindIdentity::new("colliculus-smoke", "media"),
            serde_json::to_vec(&json!({"method":"media.stream_transcribe","params":request}))
                .unwrap(),
            SubscribeOptions::default(),
        )
        .await
        .unwrap_or_else(|_| panic!("could not open dictation stream"));
    // Open and audio are separate requests. The provider's open grace holds
    // early chunks until acceptance, so start sending without a readiness pause.

    let (sent, events, answer) = timeout(Duration::from_secs(120), async {
        let send = async {
            let mut seq = 0;
            for bytes in audio.chunks(4_800) {
                let params =
                    StreamAudioRequest::new(stream_id.clone(), seq, STANDARD.encode(bytes));
                let reply = consumer
                    .call(
                        target("colliculus"),
                        BindIdentity::new("colliculus-smoke", "media"),
                        serde_json::to_vec(&json!({"method":"media.stream_audio","params":params}))
                            .unwrap(),
                        CallOptions::default(),
                    )
                    .await
                    .map_err(|error| format!("stream audio refused: {error}"));
                let Ok(reply) = reply else {
                    return reply.map(|_| seq);
                };
                let _: StreamAudioAnswer = cortexkit_role_media::wire::read_reply(&reply)
                    .expect("audio acknowledgement shape");
                seq += 1;
                sleep(Duration::from_millis(100)).await;
            }
            let params = StreamEndRequest::new(stream_id.clone(), seq, true);
            let reply = consumer
                .call(
                    target("colliculus"),
                    BindIdentity::new("colliculus-smoke", "media"),
                    serde_json::to_vec(&json!({"method":"media.stream_audio","params":params}))
                        .unwrap(),
                    CallOptions::default(),
                )
                .await
                .unwrap_or_else(|_| panic!("stream end refused; inspect redacted diagnostics"));
            let _: StreamAudioAnswer =
                cortexkit_role_media::wire::read_reply(&reply).expect("end acknowledgement shape");
            Ok(seq)
        };
        let receive = async {
            let mut count = 0;
            while let Some(bytes) = stream.events().recv().await {
                let _: StreamEvent = serde_json::from_slice(&bytes).expect("stream event shape");
                count += 1;
            }
            let end = stream.ended().await;
            let SubscriptionEnd::Response(reply) = end else {
                panic!("stream ended without a response: {end:?}")
            };
            let answer: StreamAnswer = cortexkit_role_media::wire::read_reply(&reply)
                .expect("terminal stream answer shape");
            (count, answer)
        };
        let (sent, (events, answer)) = tokio::join!(send, receive);
        let sent = sent.unwrap_or_else(|refusal| panic!("{refusal}; stream answer: {answer:?}"));
        (sent, events, answer)
    })
    .await
    .expect("dictation stream timed out");
    check_stream_answer(&answer).expect("valid terminal answer");
    let StreamAnswer::Success(success) = answer else {
        panic!(
            "short spoken recording must finish successfully inline; inspect redacted diagnostics"
        )
    };
    assert!(!success.no_speech && !success.segments.is_empty());
    assert!(events > 0, "stream must deliver live events");
    println!(
        "one openai/gpt-live-transcribe stream: {sent} chunks, {events} events, {} final segments",
        success.segments.len()
    );
    consumer.close().await;
}
