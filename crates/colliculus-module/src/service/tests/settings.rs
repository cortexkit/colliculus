use crate::{
    logging::tests::{in_fresh_process, Capture},
    service::lifecycle::ManagedHandler,
};
use serde_json::json;
use subc_client_rs::{
    config::{ConfigAvailability, ConfigError, ConfigState, ConfigStatus, ConfigView},
    HealthStatus, ModuleHandler,
};
use subc_protocol::ErrorBody;
use tracing_subscriber::prelude::*;

fn module() -> ManagedHandler {
    ManagedHandler::new("target/scratch".into(), "colliculus".into())
}

#[tokio::test]
async fn health_causes_explain_starting_before_the_service_applies_settings() {
    let answer = json!(module().health_answer().await);
    assert_eq!(answer["summary"], "Starting up");
    assert_eq!(
        answer["causes"],
        json!([{"code":"starting","group":"wait"}])
    );
}

async fn waits_for(module: &ManagedHandler) -> String {
    let report = module.health().await;
    assert_eq!(report.status, HealthStatus::Degraded);
    report.detail.unwrap()
}

/// The module's own check of settings that the daemon delivered.
async fn failed(module: &ManagedHandler, effective: serde_json::Value) {
    let view = ConfigView::new(
        1,
        effective,
        Default::default(),
        vec![],
        ConfigStatus::Active,
    );
    let reasons = module.config_apply(view).await.unwrap_err();
    module
        .on_config_state(ConfigState::Failed {
            view: ConfigAvailability::NoApprovedConfig,
            reasons,
        })
        .await;
}

async fn refused(module: &ManagedHandler, code: &str, message: &str) {
    let refusal = ErrorBody::new(code, message);
    module.on_config_error(ConfigError::Refused(refusal)).await;
}

#[tokio::test(start_paused = true)]
async fn waiting_for_the_service_needs_attention_only_after_thirty_seconds() {
    let module = module();
    let report = module.health().await;
    assert_eq!(report.status, HealthStatus::Ok);
    assert_eq!(report.summary.as_deref(), Some("Starting up"));
    tokio::time::advance(std::time::Duration::from_secs(30)).await;
    assert_eq!(
        waits_for(&module).await,
        "Waiting for the CortexKit service to answer"
    );
}

#[tokio::test]
async fn settings_that_fail_the_check_are_named_in_health_without_their_values() {
    for (settings, expected) in [
        (
            json!({"call_voice_openai": "invented-value"}),
            "/call_voice_openai: there is no such setting",
        ),
        (
            json!({"call_model": "invented-value"}),
            "/call_model: isn't one of the choices",
        ),
        (
            json!({"queue_depth": "invented-value"}),
            "/queue_depth: must be of type integer",
        ),
        (
            json!({"queue_depth": 0}),
            "/queue_depth: must be at least 1",
        ),
        (
            json!({"privacy": {"transcribe": {"media": "local_only"}}}),
            "/privacy/transcribe: needs both media and bias_remote",
        ),
    ] {
        let module = module();
        failed(&module, settings).await;
        assert_eq!(
            waits_for(&module).await,
            format!("Waiting for settings: {expected}")
        );
    }
}

#[tokio::test]
async fn settings_that_the_service_refuses_are_named_in_health() {
    for (code, message, expected) in [
        (
            "value_invalid",
            "colliculus: /usage_reader",
            "/usage_reader: there is no such setting",
        ),
        (
            "value_invalid",
            "colliculus: /call_model",
            "/call_model: this setting or its value isn't allowed",
        ),
        (
            "value_invalid",
            "colliculus: colliculus.jsonc: duplicate key",
            "colliculus.jsonc: duplicate key",
        ),
        // A key can hold any characters, but the report stays on one line.
        (
            "value_invalid",
            "colliculus: /a\nb",
            "/a b: there is no such setting",
        ),
        (
            "input_unavailable",
            "colliculus: /invented/home/colliculus.jsonc: could not be captured",
            "colliculus.jsonc can't be read or isn't valid JSON",
        ),
    ] {
        let module = module();
        refused(&module, code, message).await;
        assert_eq!(
            waits_for(&module).await,
            format!("Waiting for settings: {expected}")
        );
    }
}

#[tokio::test]
async fn a_refused_setting_is_logged_once_by_name_and_never_with_its_value() {
    if !in_fresh_process(&format!(
        "{}::a_refused_setting_is_logged_once_by_name_and_never_with_its_value",
        module_path!().split_once("::").unwrap().1
    )) {
        return;
    }
    let capture = Capture::default();
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(capture.clone()))
        .unwrap();
    let module = module();
    failed(&module, json!({"call_model": "invented-value"})).await;
    // The module asks again every few seconds, and gets the same answer.
    for _ in 0..3 {
        refused(&module, "value_invalid", "colliculus: /usage_reader").await;
    }
    let logs = capture.0.lock().unwrap();
    let named: Vec<_> = logs
        .iter()
        .filter(|entry| {
            entry
                .get("message")
                .is_some_and(|m| m == "Voice and Media settings were not applied")
        })
        .map(|entry| (entry["status"].as_str(), entry["problem"].as_str()))
        .collect();
    assert_eq!(
        named,
        [
            ("failed", "/call_model: isn't one of the choices"),
            ("value_invalid", "/usage_reader: there is no such setting"),
        ]
    );
    assert!(logs
        .iter()
        .flat_map(|entry| entry.values())
        .all(|value| !value.contains("invented-value")));
}
