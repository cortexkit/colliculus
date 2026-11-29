//! Operator-only, billable smoke test, after the staged build has been placed.
//!
//! Run once with `COLLICULUS_SMOKE_MODEL=gpt-transcribe`, and once with
//! `COLLICULUS_SMOKE_MODEL=gemini-4-hydrogen`:
//! `cargo test --locked -p colliculus-module --test live_smoke live_transcription -- --ignored`
//!
//! Required environment:
//! - `COLLICULUS_SMOKE_CONNECTION`: the real daemon's connection.json path.
//! - `COLLICULUS_SMOKE_STORE`: that colliculus instance's existing media.sqlite.
//! - `COLLICULUS_SMOKE_CONSUMER`: a routing consumer this test's identity may
//!   select under, such as an operator consumer named in routing's settings
//!   with no owner. The test calls `route.select` with `kind: "transcribe"`
//!   just before `media.submit`, as the same identity: a decision is honoured
//!   only for that caller and lives ten minutes. It asks for the audio format only
//!   the chosen model declares (`audio/mp4` for gpt-transcribe, `audio/wav`,
//!   which routing ranks cheapest on Gemini, for gemini-4-hydrogen) and refuses
//!   to submit if routing picks another engine. Run it as a Direct client: leave
//!   `SUBC_MODULE_ID` and `SUBC_LAUNCH_NONCE` unset, and never borrow another
//!   module's identity. Colliculus itself resolves the admitted credential from
//!   the vault; no provider key is passed here.
//! - `COLLICULUS_SMOKE_ACK_TIMEOUT_S`: positive seconds, long enough for
//!   Astrocyte's next usage read *after* the new record is written, plus its
//!   commit and ack. Astrocyte must be running as the configured usage reader.
//!
//! Optional `COLLICULUS_SMOKE_JOB_TIMEOUT_S` defaults to 360 seconds. Speech is
//! generated locally with macOS `say`, or `espeak` elsewhere (install it first).
//! This test does not launch or replace a daemon, call usage.ack, or impersonate
//! Astrocyte. It only reads the stored record and watermark, even if Astrocyte
//! has already acknowledged the record before the test first sees it.

use std::{collections::BTreeSet, path::PathBuf, process::Command, time::Duration};

use base64::{engine::general_purpose::STANDARD, Engine as _};
use colliculus_core::store::Store;
use cortexkit_role_media::{
    describe::{check_describe, Describe, Kind},
    jobs::{
        JobInput, JobOutput, JobStatus, StatusAnswer, SubmitAnswer, SubmitRequest, TranscribeInput,
    },
    objects::{MediaValue, UploadAppendAnswer, UploadBeginAnswer, UploadCommitAnswer, UploadState},
    usage::{
        check_usage_record, decimal_is_valid, AuthMethod, ChargeBasis, Measure, Measurement,
        MeasurementRole, Source, Unit, UsageRecord, UsageStatus,
    },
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
        .unwrap_or_else(|| panic!("set {name}; see the operator instructions in live_smoke.rs"))
}

fn seconds(name: &str, default: Option<u64>) -> Duration {
    let seconds = std::env::var(name)
        .ok()
        .map(|value| {
            value
                .parse::<u64>()
                .expect("timeout must be integer seconds")
        })
        .or(default)
        .unwrap_or_else(|| panic!("set {name} to cover Astrocyte's next read, commit and ack"));
    assert!(seconds > 0, "timeout must be positive");
    Duration::from_secs(seconds)
}

async fn call<T: DeserializeOwned>(consumer: &SubcConsumer, method: &str, params: Value) -> T {
    let reply = consumer
        .call(
            RouteTarget::ManagementSurface {
                module_id: "colliculus".into(),
            },
            BindIdentity::new("colliculus-smoke", "media"),
            serde_json::to_vec(&json!({"method": method, "params": params})).unwrap(),
            CallOptions::default(),
        )
        .await
        // Do not print wire errors: provider failures can include sensitive text.
        .unwrap_or_else(|_| panic!("{method} failed; inspect the daemon's redacted diagnostics"));
    // Success replies arrive in the fleet's strict {"result": <answer>} envelope.
    cortexkit_role_media::wire::read_reply(&reply)
        .unwrap_or_else(|_| panic!("{method} returned an invalid shape"))
}

/// Speech in `mime`: 16 kHz PCM WAV, or AAC in an MPEG-4 container. Only macOS
/// `say` writes MPEG-4; espeak writes WAV only.
fn generate_speech(path: &std::path::Path, mime: &str) -> Vec<u8> {
    let phrase = "Please open the example project. This is a speech transcription check.";
    let format = match mime {
        "audio/mp4" => ["--file-format=m4af", "--data-format=aac"],
        _ => ["--file-format=WAVE", "--data-format=LEI16@16000"],
    };
    let status = if cfg!(target_os = "macos") {
        Command::new("say")
            .args(format)
            .arg("-o")
            .arg(path)
            .arg(phrase)
            .status()
    } else {
        assert_eq!(mime, "audio/wav", "espeak writes WAV only");
        Command::new("espeak")
            .args(["-v", "en", "-s", "140", "-w"])
            .arg(path)
            .arg(phrase)
            .status()
    }
    .expect("install the local speech generator (say on macOS, espeak elsewhere)");
    assert!(status.success(), "local speech generation failed");
    let bytes = std::fs::read(path).unwrap();
    match mime {
        "audio/mp4" => assert_eq!(bytes.get(4..8), Some(&b"ftyp"[..])),
        _ => assert!(bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WAVE")),
    }
    bytes
}

/// Asks routing for a decision as this test's own identity and returns it only
/// when routing chose `model`.
async fn select(consumer: &SubcConsumer, smoke_consumer: &str, model: &str, mime: &str) -> String {
    let request = SelectMediaRequest::new(
        smoke_consumer,
        RoutingKind::Transcribe,
        MediaRequirements::new(EngineRequirements::default().with_format(mime.into())),
        Privacy::RemoteAllowed,
    );
    let body = serde_json::to_vec(&json!({"method": "route.select", "params": request})).unwrap();
    let reply = consumer
        .call(
            RouteTarget::ManagementSurface {
                module_id: "striatum".into(),
            },
            BindIdentity::new("colliculus-smoke", "routing"),
            body,
            CallOptions::default(),
        )
        .await
        .unwrap_or_else(|_| panic!("route.select failed"));
    let answer: SelectMediaAnswer = cortexkit_role_routing::wire::read_reply(&reply)
        .expect("route.select returned an invalid shape");
    assert_eq!(
        answer.engine.model, model,
        "routing chose {} for {mime}; adjust the requested format",
        answer.engine.model
    );
    answer.decision_id
}

fn allowed_measurements(provider: &str, measurements: &[Measurement]) -> bool {
    if !matches!(provider, "openai" | "google")
        || measurements.iter().any(|m| !decimal_is_valid(&m.quantity))
        || !measurements.iter().any(|m| {
            m.role == MeasurementRole::InputAudio
                && m.quantity.bytes().any(|byte| matches!(byte, b'1'..=b'9'))
        })
    {
        return false;
    }
    let token_form = measurements.iter().all(|m| {
        matches!(
            m.role,
            MeasurementRole::InputAudio | MeasurementRole::Input | MeasurementRole::Output
        ) && m.unit == Unit::Token
            && m.measure == Measure::Billed
            && m.source == Source::VendorReply
    }) && measurements
        .iter()
        .map(|m| m.role.as_str())
        .collect::<BTreeSet<_>>()
        .len()
        == measurements.len();
    let duration_form = measurements.len() == 1 && {
        let m = &measurements[0];
        m.role == MeasurementRole::InputAudio
            && m.unit == Unit::Second
            && ((m.measure == Measure::Observed && m.source == Source::ProviderMeasured)
                || (provider == "openai"
                    && m.measure == Measure::Billed
                    && m.source == Source::VendorReply))
    };
    token_form || duration_form
}

fn record_for(store: &Store, after: i64, job_id: &str) -> (i64, UsageRecord) {
    let mut statement = store
        .connection()
        .prepare("SELECT seq,bytes FROM usage_entries WHERE seq>?1 ORDER BY seq")
        .unwrap();
    let rows = statement
        .query_map([after], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, Vec<u8>>(1)?))
        })
        .unwrap();
    let mut found = None;
    for row in rows {
        let (seq, bytes) = row.unwrap();
        if let Ok(record) = serde_json::from_slice::<UsageRecord>(&bytes) {
            if record.job_id.as_deref() == Some(job_id) {
                assert!(found.is_none(), "duplicate usage records for the smoke job");
                found = Some((seq, record));
            }
        }
    }
    found.expect("done job must have an atomically committed usage record")
}

#[tokio::test]
#[ignore = "operator-run only after placement; uses a real vault credential and billable vendor API"]
async fn live_transcription() {
    let connection = PathBuf::from(required("COLLICULUS_SMOKE_CONNECTION"));
    let path = PathBuf::from(required("COLLICULUS_SMOKE_STORE"));
    let model = required("COLLICULUS_SMOKE_MODEL");
    let smoke_consumer = required("COLLICULUS_SMOKE_CONSUMER");
    let ack_timeout = seconds("COLLICULUS_SMOKE_ACK_TIMEOUT_S", None);
    let job_timeout = seconds("COLLICULUS_SMOKE_JOB_TIMEOUT_S", Some(360));
    assert!(
        path.is_file(),
        "point COLLICULUS_SMOKE_STORE at the placed daemon's existing store"
    );
    let store = Store::open(path).expect("open the existing daemon store");
    store
        .connection()
        .pragma_update(None, "query_only", true)
        .unwrap();
    let after: i64 = store
        .connection()
        .query_row(
            "SELECT COALESCE(MAX(seq),0) FROM usage_entries",
            [],
            |row| row.get(0),
        )
        .expect("the placed daemon must have migrated its usage store");
    let consumer = SubcConsumer::connect(&connection, ConsumerOptions::default())
        .await
        .unwrap_or_else(|_| panic!("could not connect to the real daemon"));
    let describe: Describe = call(&consumer, "role.describe", json!({})).await;
    check_describe(&describe).unwrap();
    let engine = describe
        .engines
        .iter()
        .find(|engine| engine.model == model && engine.kind == Kind::Transcribe)
        .expect("choose a declared transcription model");
    let mime = if model == "gpt-transcribe" {
        "audio/mp4"
    } else {
        "audio/wav"
    };
    assert!(!engine.local && engine.formats.iter().any(|format| format == mime));
    assert!(matches!(
        (engine.provider.as_str(), model.as_str()),
        ("openai" | "openai-platform", "gpt-transcribe") | ("google", "gemini-4-hydrogen")
    ));
    // Engines are declared under the key's account provider; usage records carry
    // the catalog provider, which for the OpenAI API key is `openai`.
    let catalog_provider = match engine.provider.as_str() {
        "openai-platform" => "openai",
        other => other,
    };

    std::fs::create_dir_all("target/scratch").unwrap();
    let directory = tempfile::tempdir_in("target/scratch").unwrap();
    let bytes = generate_speech(&directory.path().join("speech.audio"), mime);
    let hash = format!("{:x}", Sha256::digest(&bytes));
    let upload: UploadBeginAnswer = call(
        &consumer,
        "media.upload_begin",
        json!({
            "mime": mime, "bytes": bytes.len(), "sha256": hash,
        }),
    )
    .await;
    let mut offset = 0;
    for chunk in bytes.chunks(usize::try_from(CHUNK_MAX).unwrap()) {
        let answer: UploadAppendAnswer = call(
            &consumer,
            "media.upload_append",
            json!({
                "upload_id": upload.upload_id, "offset": offset, "data": STANDARD.encode(chunk),
            }),
        )
        .await;
        offset += chunk.len() as u64;
        assert_eq!(answer.received, offset);
    }
    let committed: UploadCommitAnswer = call(
        &consumer,
        "media.upload_commit",
        json!({
            "upload_id": upload.upload_id,
        }),
    )
    .await;
    assert_eq!(committed.state, UploadState::Committed);
    assert_eq!(committed.sha256, hash);
    assert_eq!(committed.bytes, bytes.len() as u64);
    // A committed upload's id is its object id (media contract, objects).
    let audio = MediaValue::new(mime.into(), committed.bytes, hash)
        .with_object_id(upload.upload_id.clone());
    let decision = select(&consumer, &smoke_consumer, &model, mime).await;
    let request = SubmitRequest::new(
        format!("smoke-{}", uuid::Uuid::new_v4()),
        Kind::Transcribe,
        JobInput::Transcribe(TranscribeInput::new(audio).with_language("en".into())),
        model.clone(),
    )
    .with_decision_id(decision.clone());
    let submitted: SubmitAnswer = call(
        &consumer,
        "media.submit",
        serde_json::to_value(request).unwrap(),
    )
    .await;
    timeout(job_timeout, async {
        loop {
            let status: StatusAnswer = call(
                &consumer,
                "media.status",
                json!({"job_id": submitted.job_id}),
            )
            .await;
            match status.status {
                JobStatus::Done => break,
                JobStatus::Queued | JobStatus::Running => sleep(Duration::from_secs(1)).await,
                _ => panic!(
                    "smoke job did not complete successfully; inspect redacted daemon diagnostics"
                ),
            }
        }
    })
    .await
    .expect("smoke job timed out");
    let result: JobOutput = call(
        &consumer,
        "media.result",
        json!({"job_id": submitted.job_id}),
    )
    .await;
    let JobOutput::Transcribe(output) = result else {
        panic!("expected a transcription")
    };
    assert!(
        !output.text.trim().is_empty() && !output.no_speech,
        "expected a non-empty transcript"
    );

    let (seq, record) = record_for(&store, after, &submitted.job_id);
    check_usage_record(&record).unwrap();
    assert_eq!(record.status, UsageStatus::Done);
    assert!(record.failure.is_none());
    assert_eq!(record.provider, catalog_provider);
    assert_eq!(record.model, model);
    assert!(record.decision_id.as_deref() == Some(decision.as_str()));
    assert_eq!(record.charge_basis, ChargeBasis::Vendor);
    assert_eq!(record.auth_method, Some(AuthMethod::ApiKey));
    assert!(record
        .credential_ref
        .as_ref()
        .is_some_and(|id| !id.is_empty()));
    assert!(
        allowed_measurements(&record.provider, &record.measurements),
        "usage must match an allowed non-empty audio form"
    );

    // Observe the consumer's persisted ack, never manufacture it by calling usage.ack.
    timeout(ack_timeout, async {
        loop {
            let watermark: i64 = store
                .connection()
                .query_row(
                    "SELECT through_seq FROM usage_watermark WHERE id=1",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            if watermark >= seq {
                break;
            }
            sleep(Duration::from_secs(1)).await;
        }
    })
    .await
    .expect("Astrocyte did not acknowledge the record within the operator's timeout");
    consumer.close().await;
}

#[test]
fn usage_forms_allow_reported_zeros_but_require_positive_audio() {
    let tokens = vec![
        Measurement::new(
            MeasurementRole::InputAudio,
            Unit::Token,
            "12".into(),
            Measure::Billed,
            Source::VendorReply,
        ),
        Measurement::new(
            MeasurementRole::Input,
            Unit::Token,
            "0".into(),
            Measure::Billed,
            Source::VendorReply,
        ),
        Measurement::new(
            MeasurementRole::Output,
            Unit::Token,
            "0.000".into(),
            Measure::Billed,
            Source::VendorReply,
        ),
    ];
    for provider in ["openai", "google"] {
        assert!(allowed_measurements(provider, &tokens));
        let observed = Measurement::new(
            MeasurementRole::InputAudio,
            Unit::Second,
            "0.001".into(),
            Measure::Observed,
            Source::ProviderMeasured,
        );
        assert!(allowed_measurements(provider, &[observed]));
    }
    let duration = Measurement::new(
        MeasurementRole::InputAudio,
        Unit::Second,
        "2.50".into(),
        Measure::Billed,
        Source::VendorReply,
    );
    assert!(allowed_measurements(
        "openai",
        std::slice::from_ref(&duration)
    ));
    assert!(!allowed_measurements("google", &[duration]));
}

#[test]
fn usage_forms_reject_wrong_roles_units_measures_sources_and_mixed_forms() {
    let token = Measurement::new(
        MeasurementRole::InputAudio,
        Unit::Token,
        "1".into(),
        Measure::Billed,
        Source::VendorReply,
    );
    let observed = Measurement::new(
        MeasurementRole::InputAudio,
        Unit::Second,
        "1".into(),
        Measure::Observed,
        Source::ProviderMeasured,
    );
    for provider in ["openai", "google"] {
        assert!(!allowed_measurements(provider, &[]));
        assert!(!allowed_measurements(
            provider,
            &[token.clone(), token.clone()]
        ));
        assert!(!allowed_measurements(
            provider,
            &[token.clone(), observed.clone()]
        ));
        for field in ["role", "unit", "measure", "source"] {
            let mut wrong = token.clone();
            match field {
                "role" => wrong.role = MeasurementRole::OutputAudio,
                "unit" => wrong.unit = Unit::Request,
                "measure" => wrong.measure = Measure::Observed,
                "source" => wrong.source = Source::ProviderMeasured,
                _ => unreachable!(),
            }
            assert!(
                !allowed_measurements(provider, &[wrong]),
                "accepted wrong {field}"
            );
        }
        for quantity in [
            "0",
            "0.000",
            "-1",
            "+1",
            "1e2",
            "NaN",
            "",
            "1.",
            ".1",
            "01",
            "1.0000000001",
        ] {
            let mut wrong = token.clone();
            wrong.quantity = quantity.into();
            assert!(
                !allowed_measurements(provider, &[wrong]),
                "accepted quantity {quantity}"
            );
        }
        let mut wrong = observed.clone();
        wrong.source = Source::VendorReply;
        assert!(!allowed_measurements(provider, &[wrong]));
    }
    assert!(!allowed_measurements("undeclared-provider", &[token]));
}
