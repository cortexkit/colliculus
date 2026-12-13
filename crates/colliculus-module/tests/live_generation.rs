//! Operator-only, billable smoke test for the generation kinds, run against
//! the colliculus instance a real daemon is serving (after a new build is
//! installed there). One run makes one real vendor request.
//!
//! `cargo test --locked -p colliculus-module --test live_generation live_generation -- --ignored --nocapture`
//!
//! Required environment:
//! - `COLLICULUS_SMOKE_CONNECTION`: the real daemon's connection.json path.
//! - `COLLICULUS_SMOKE_STORE`: that colliculus instance's existing media.sqlite,
//!   opened read-only to find the job's usage record.
//! - `COLLICULUS_SMOKE_CONSUMER`: a routing consumer this test's identity may
//!   select under (see `live_smoke.rs`). Run as a Direct client: leave
//!   `SUBC_MODULE_ID` and `SUBC_LAUNCH_NONCE` unset.
//! - `COLLICULUS_SMOKE_KIND`: `synthesize`, `image` or `video`.
//! - `COLLICULUS_SMOKE_FORMAT`: the output MIME type to ask routing for. Routing
//!   picks the engine; this is the only lever, so pick a format that only the
//!   engine under test declares when two engines share a kind.
//!
//! Optional `COLLICULUS_SMOKE_MODEL` makes the test refuse to submit unless
//! routing chose that model. Optional `COLLICULUS_SMOKE_PIN`
//! (`provider/model`) asks routing for exactly that engine. Optional
//! `COLLICULUS_SMOKE_JOB_TIMEOUT_S` defaults to 600 seconds, because video
//! renders take minutes.
//!
//! The test prints the job id, the chosen engine, the stored usage measurements
//! and the finish time, so Astrocyte's owner (Astrocyte reads colliculus's
//! usage feed and prices it) can check the charge. It
//! never calls usage.ack and never prints provider error text.

use std::{path::PathBuf, time::Duration};

use base64::{engine::general_purpose::STANDARD, Engine as _};
use colliculus_core::store::Store;
use cortexkit_role_media::{
    describe::Kind,
    jobs::{
        ImageInput, JobInput, JobOutput, JobStatus, StatusAnswer, SubmitAnswer, SubmitRequest,
        SynthesizeInput, VideoInput,
    },
    objects::{MediaValue, ReadAnswer},
    usage::{check_usage_record, MeasurementRole, Unit, UsageRecord, UsageStatus},
    CHUNK_MAX,
};
use cortexkit_role_routing::{
    select_engine::{EngineRequirements, Kind as RoutingKind, Privacy},
    select_media::{MediaRequirements, SelectMediaAnswer, SelectMediaRequest},
};
use serde::de::DeserializeOwned;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subc_client_rs::{CallOptions, ConsumerOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};
use tokio::time::{sleep, timeout};

fn required(name: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| {
            panic!("set {name}; see the operator instructions in live_generation.rs")
        })
}

async fn call<T: DeserializeOwned>(
    consumer: &SubcConsumer,
    module_id: &str,
    method: &str,
    params: Value,
) -> T {
    let reply = consumer
        .call(
            RouteTarget::ManagementSurface {
                module_id: module_id.into(),
            },
            BindIdentity::new("colliculus-smoke", "media"),
            serde_json::to_vec(&json!({"method": method, "params": params})).unwrap(),
            CallOptions::default(),
        )
        .await
        // Print only a module refusal's code and field: messages and other errors
        // can carry provider text, which an operator log must not hold.
        .unwrap_or_else(|error| match error {
            subc_client_rs::consumer::CallError::Module(body) => panic!(
                "{method} refused: {} {}",
                body.code,
                body.detail
                    .as_ref()
                    .and_then(|detail| detail.get("field"))
                    .map(ToString::to_string)
                    .unwrap_or_default()
            ),
            _ => panic!("{method} failed; inspect the daemon's redacted diagnostics"),
        });
    cortexkit_role_media::wire::read_reply(&reply)
        .unwrap_or_else(|_| panic!("{method} returned an invalid shape"))
}

/// The leading bytes each output format must start with, so a wrongly wrapped
/// or mislabelled vendor reply fails here rather than on a person's screen.
fn has_signature(mime: &str, bytes: &[u8]) -> bool {
    match mime {
        "audio/wav" => bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WAVE"),
        "audio/mpeg" => bytes.starts_with(b"ID3") || bytes.first() == Some(&0xFF),
        "audio/flac" => bytes.starts_with(b"fLaC"),
        "image/png" => bytes.starts_with(b"\x89PNG\r\n\x1a\n"),
        "image/jpeg" => bytes.starts_with(&[0xFF, 0xD8, 0xFF]),
        "image/webp" => bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP"),
        "video/mp4" => bytes.get(4..8) == Some(b"ftyp"),
        _ => false,
    }
}

/// The media's bytes, whether the result carries them inline (allowed up to
/// the contract's chunk size) or names a stored object to read in chunks.
async fn media_bytes(consumer: &SubcConsumer, value: &MediaValue) -> Vec<u8> {
    let bytes = if let Some(data) = &value.data {
        STANDARD.decode(data).unwrap()
    } else {
        let object_id = value
            .object_id
            .as_deref()
            .expect("a media value carries data or an object id");
        let mut bytes = Vec::new();
        while (bytes.len() as u64) < value.bytes {
            let length = (value.bytes - bytes.len() as u64).min(CHUNK_MAX);
            let answer: ReadAnswer = call(
                consumer,
                "colliculus",
                "media.read",
                json!({"object_id": object_id, "offset": bytes.len(), "length": length}),
            )
            .await;
            let chunk = STANDARD.decode(answer.data).unwrap();
            assert!(
                !chunk.is_empty(),
                "media.read returned no bytes before the end"
            );
            bytes.extend_from_slice(&chunk);
        }
        bytes
    };
    assert_eq!(bytes.len() as u64, value.bytes);
    assert_eq!(format!("{:x}", Sha256::digest(&bytes)), value.sha256);
    bytes
}

fn record_for(store: &Store, job_id: &str) -> UsageRecord {
    let mut statement = store
        .connection()
        .prepare("SELECT bytes FROM usage_entries ORDER BY seq DESC LIMIT 200")
        .unwrap();
    let rows = statement
        .query_map([], |row| row.get::<_, Vec<u8>>(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    rows.iter()
        .filter_map(|row| serde_json::from_slice::<UsageRecord>(row).ok())
        .find(|record| record.job_id.as_deref() == Some(job_id))
        .expect("done job must have an atomically committed usage record")
}

#[tokio::test]
#[ignore = "operator-run only after placement; uses a real vault credential and billable vendor API"]
async fn live_generation() {
    let connection = PathBuf::from(required("COLLICULUS_SMOKE_CONNECTION"));
    let store = Store::open(PathBuf::from(required("COLLICULUS_SMOKE_STORE")))
        .expect("open the existing daemon store");
    store
        .connection()
        .pragma_update(None, "query_only", true)
        .unwrap();
    let smoke_consumer = required("COLLICULUS_SMOKE_CONSUMER");
    let format = required("COLLICULUS_SMOKE_FORMAT");
    let wanted_model = std::env::var("COLLICULUS_SMOKE_MODEL").ok();
    let job_timeout = Duration::from_secs(
        std::env::var("COLLICULUS_SMOKE_JOB_TIMEOUT_S")
            .ok()
            .map(|value| value.parse().expect("timeout must be integer seconds"))
            .unwrap_or(600),
    );
    let (kind, routing_kind, generated_role) = match required("COLLICULUS_SMOKE_KIND").as_str() {
        "synthesize" => (
            Kind::Synthesize,
            RoutingKind::Synthesize,
            MeasurementRole::OutputAudio,
        ),
        "image" => (
            Kind::Image,
            RoutingKind::Image,
            MeasurementRole::OutputImage,
        ),
        "video" => (
            Kind::Video,
            RoutingKind::Video,
            MeasurementRole::OutputVideo,
        ),
        other => panic!("unsupported COLLICULUS_SMOKE_KIND {other}"),
    };

    let consumer = SubcConsumer::connect(&connection, ConsumerOptions::default())
        .await
        .unwrap_or_else(|_| panic!("could not connect to the real daemon"));
    let mut request = SelectMediaRequest::new(
        smoke_consumer,
        routing_kind,
        MediaRequirements::new(EngineRequirements::default().with_format(format.clone())),
        Privacy::RemoteAllowed,
    );
    // Routing ranks by price, so an engine that isn't the cheapest for this
    // format is reached only by pinning it.
    request.pin = std::env::var("COLLICULUS_SMOKE_PIN").ok();
    let selected: SelectMediaAnswer = {
        let reply = consumer
            .call(
                RouteTarget::ManagementSurface {
                    module_id: "striatum".into(),
                },
                BindIdentity::new("colliculus-smoke", "routing"),
                serde_json::to_vec(&json!({"method": "route.select", "params": request})).unwrap(),
                CallOptions::default(),
            )
            .await
            // Routing's refusals carry no vendor text, so the code is safe to show.
            .unwrap_or_else(|error| panic!("route.select refused: {error}"));
        cortexkit_role_routing::wire::read_reply(&reply)
            .expect("route.select returned an invalid shape")
    };
    let model = selected.engine.model.clone();
    if let Some(wanted) = &wanted_model {
        assert_eq!(&model, wanted, "routing chose {model} for {format}");
    }
    println!("routing chose {}/{model}", selected.engine.provider);

    let is_synthesize = matches!(kind, Kind::Synthesize);
    let input = match kind {
        Kind::Synthesize => {
            // Use a voice the chosen engine declares, so the check never depends on
            // a vendor's default-voice naming.
            let described: Value = call(&consumer, "colliculus", "role.describe", json!({})).await;
            let voice = described["engines"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|engine| {
                    engine["kind"] == "synthesize"
                        && engine["provider"] == selected.engine.provider.as_str()
                        && engine["model"] == model.as_str()
                })
                .and_then(|engine| engine["voices"][0].as_str())
                .expect("the chosen engine declares at least one voice")
                .to_owned();
            JobInput::Synthesize(SynthesizeInput::new(
                "This is a short speech synthesis check.".into(),
                voice,
                format.clone(),
            ))
        }
        Kind::Image => {
            let image = ImageInput::new(
                "A small red paper boat on a calm blue pond, flat illustration.".into(),
            )
            .with_format(format.clone());
            JobInput::Image(if selected.engine.provider == "openai" {
                image.with_size("1024x1024".into())
            } else {
                image.with_aspect_ratio("1:1".into())
            })
        }
        _ => {
            let video = VideoInput::new(
                "A small red paper boat drifting slowly on a calm blue pond.".into(),
                if selected.engine.provider == "replicate" {
                    5
                } else {
                    4
                },
            )
            .with_format(format.clone());
            JobInput::Video(if selected.engine.provider == "google" {
                video.with_resolution("360p".into())
            } else {
                video
            })
        }
    };
    let submit = SubmitRequest::new(
        format!("smoke-{}", uuid::Uuid::new_v4()),
        kind,
        input,
        model.clone(),
    )
    .with_decision_id(selected.decision_id.clone());
    let submitted: SubmitAnswer = call(
        &consumer,
        "colliculus",
        "media.submit",
        serde_json::to_value(submit).unwrap(),
    )
    .await;
    println!("job {}", submitted.job_id);
    timeout(job_timeout, async {
        loop {
            let status: StatusAnswer = call(
                &consumer,
                "colliculus",
                "media.status",
                json!({"job_id": submitted.job_id}),
            )
            .await;
            match status.status {
                JobStatus::Done => break,
                JobStatus::Queued | JobStatus::Running => sleep(Duration::from_secs(2)).await,
                other => panic!(
                    "job ended {other:?} with {:?}; inspect redacted daemon diagnostics",
                    status.failure.map(|failure| failure.code)
                ),
            }
        }
    })
    .await
    .expect("smoke job timed out");
    println!("finished at {}", chrono_now());

    let output: JobOutput = call(
        &consumer,
        "colliculus",
        "media.result",
        json!({"job_id": submitted.job_id}),
    )
    .await;
    let media = match output {
        JobOutput::Synthesize(output) => vec![output.audio],
        JobOutput::Image(output) => output.images,
        JobOutput::Video(output) => vec![output.video],
        _ => panic!("result kind does not match the submitted kind"),
    };
    assert!(!media.is_empty(), "expected at least one generated object");
    for value in &media {
        assert_eq!(
            value.mime, format,
            "stored type must be the requested format"
        );
        let bytes = media_bytes(&consumer, value).await;
        assert!(
            has_signature(&value.mime, &bytes),
            "{} bytes do not start with the {} signature",
            bytes.len(),
            value.mime
        );
        println!(
            "media {} bytes {} {}",
            value.mime,
            bytes.len(),
            if value.data.is_some() {
                "inline"
            } else {
                "object"
            }
        );
    }

    let record = record_for(&store, &submitted.job_id);
    check_usage_record(&record).unwrap();
    assert_eq!(record.status, UsageStatus::Done);
    assert_eq!(record.model, model);
    assert_eq!(
        record.decision_id.as_deref(),
        Some(selected.decision_id.as_str())
    );
    for measurement in &record.measurements {
        println!(
            "usage {} {:?} {:?} {}",
            measurement.role.as_str(),
            measurement.unit,
            measurement.measure,
            measurement.quantity
        );
    }
    println!("usage selectors {:?}", record.selectors);
    // Token-billed engines report the generated media under its own role. A
    // character-billed speech engine bills only its input text, so a character
    // measurement is its whole charge.
    let character_billed = is_synthesize
        && record
            .measurements
            .iter()
            .any(|measurement| measurement.unit == Unit::Character);
    assert!(
        character_billed
            || record
                .measurements
                .iter()
                .any(|measurement| measurement.role == generated_role),
        "usage must report the generated media under its own role"
    );
    consumer.close().await;
}

/// Wall-clock time in RFC 3339 UTC, for finding the job's charge in Astrocyte.
fn chrono_now() -> String {
    let output = std::process::Command::new("date")
        .args(["-u", "+%Y-%m-%dT%H:%M:%SZ"])
        .output()
        .expect("date");
    String::from_utf8_lossy(&output.stdout).trim().to_owned()
}
