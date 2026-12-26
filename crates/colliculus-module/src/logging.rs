use cortexkit_role_media::{describe::Engine, errors::Refusal};
use serde_json::Value;

/// Keep only diagnostic identifiers, never the request or a peer's error message.
#[derive(Clone, Default)]
pub(crate) struct RequestLog {
    pub operation: String,
    pub principal: String,
    pub job_id: String,
    pub call_id: String,
    pub stream_id: String,
    pub agent_id: String,
    pub decision_id: String,
    pub provider: String,
    pub model: String,
    pub requested_kind: String,
    pub engine_kind: String,
    pub purpose: String,
    pub reason: String,
    pub credential_id: String,
}

impl RequestLog {
    pub fn new(operation: &str, principal: &str, params: &Value) -> Self {
        let text = |field| {
            params
                .get(field)
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned()
        };
        Self {
            operation: operation.into(),
            principal: principal.into(),
            job_id: text("job_id"),
            call_id: text("call_id"),
            stream_id: text("stream_id"),
            agent_id: text("agent_id"),
            decision_id: text("decision_id"),
            provider: text("provider"),
            model: text("model"),
            requested_kind: if operation == "realtime.token" {
                "realtime".into()
            } else {
                text("kind")
            },
            purpose: text("purpose"),
            ..Self::default()
        }
    }

    /// Names the kind and provider of the engine that serves the requested model.
    /// `engines` pairs each engine with the provider it is declared under. When
    /// none has the requested kind, the first engine with the model is named, so
    /// a refusal can say that the kind is what doesn't fit.
    pub fn describe_engine<'a>(&mut self, engines: impl Iterator<Item = (&'a Engine, &'a String)>) {
        let mut found = None;
        for (engine, provider) in engines.filter(|(engine, _)| engine.model == self.model) {
            let requested = engine.kind.as_str() == self.requested_kind;
            if requested || found.is_none() {
                found = Some((engine, provider));
            }
            if requested {
                break;
            }
        }
        if let Some((engine, provider)) = found {
            self.engine_kind = engine.kind.as_str().to_owned();
            self.provider.clone_from(provider);
        }
    }

    pub fn refusal(&self, refusal: &Refusal) {
        // Detail and message are untrusted peer data. Only named diagnostic codes belong here.
        let member = |key| {
            refusal
                .detail
                .members
                .get(key)
                .and_then(Value::as_str)
                .filter(|value| diagnostic_code(value))
                .unwrap_or_default()
        };
        let reason = if refusal.code == "unsupported"
            && !self.engine_kind.is_empty()
            && self.requested_kind != self.engine_kind
        {
            "engine_kind_mismatch"
        } else if refusal.code == "unsupported" && !self.reason.is_empty() {
            &self.reason
        } else {
            member("reason")
        };
        let internal = matches!(
            refusal.code.as_str(),
            "internal"
                | "internal_error"
                | "service_unavailable"
                | "storage_unavailable"
                | "vendor_unavailable"
                | "vendor_malformed_reply"
                | "agent_directory_unavailable"
        ) || member("reason") == "catalog_unavailable";
        macro_rules! emit {
            ($level:expr) => {
                tracing::event!($level,
                    operation = %self.operation, principal = %self.principal, code = %refusal.code,
                    job_id = %self.job_id, call_id = %self.call_id, stream_id = %self.stream_id,
                    agent_id = %self.agent_id,
                    decision_id = %self.decision_id, provider = %self.provider, model = %self.model,
                    requested_kind = %self.requested_kind, engine_kind = %self.engine_kind,
                    purpose = %self.purpose, reason,
                    routing_code = member("routing_code"), provider_code = member("provider_code"),
                    credential_id = %self.credential_id,
                    "request refused"
                );
            };
        }
        if internal {
            emit!(tracing::Level::WARN);
        } else {
            emit!(tracing::Level::INFO);
        }
    }
}

fn diagnostic_code(value: &str) -> bool {
    value.len() <= 96
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_-.".contains(&byte))
}

#[cfg(test)]
pub(crate) mod tests {
    use std::{
        collections::BTreeMap,
        sync::{Arc, Mutex},
    };
    use tracing_subscriber::{layer::Context, Layer};

    #[test]
    fn the_requested_kind_names_the_engine_and_the_first_with_the_model_stands_in() {
        use super::{Engine, RequestLog};
        use cortexkit_role_media::describe::{Kind, LatencyClass};
        let engine = |kind, model: &str| {
            Engine::new(
                kind,
                "catalog-provider".into(),
                model.into(),
                false,
                vec![],
                LatencyClass::Batch,
            )
        };
        let engines = [
            (
                engine(Kind::Transcribe, "other"),
                "other-account".to_owned(),
            ),
            (
                engine(Kind::Synthesize, "shared"),
                "first-account".to_owned(),
            ),
            (
                engine(Kind::Transcribe, "shared"),
                "second-account".to_owned(),
            ),
            (
                engine(Kind::Transcribe, "shared"),
                "third-account".to_owned(),
            ),
        ];
        for (kind, model, expected) in [
            ("transcribe", "shared", ("transcribe", "second-account")),
            ("video", "shared", ("synthesize", "first-account")),
            ("transcribe", "unknown", ("", "stated-by-caller")),
        ] {
            let params =
                serde_json::json!({"kind": kind, "model": model, "provider": "stated-by-caller"});
            let mut log = RequestLog::new("media.submit", "direct", &params);
            log.describe_engine(engines.iter().map(|entry| (&entry.0, &entry.1)));
            assert_eq!(
                (log.engine_kind.as_str(), log.provider.as_str()),
                expected,
                "{kind} {model}"
            );
        }
    }

    type LogFields = BTreeMap<String, String>;

    #[derive(Clone, Default)]
    pub struct Capture(pub Arc<Mutex<Vec<LogFields>>>);

    /// Runs a log-capture test in a fresh copy of the test binary and returns
    /// true only inside that copy, where the caller then captures with a global
    /// subscriber. `with_default` is per thread, but tracing caches each call
    /// site's interest for the whole process: a parallel test that reaches a
    /// log site first, with no subscriber, caches it as disabled and the capture
    /// sees nothing. In the parent this asserts the child passed and returns
    /// false, so the caller returns at once.
    pub fn in_fresh_process(test: &str) -> bool {
        const CHILD: &str = "COLLICULUS_LOG_CAPTURE_CHILD";
        if std::env::var_os(CHILD).is_some() {
            return true;
        }
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", test, "--test-threads=1", "--nocapture"])
            .env(CHILD, "1")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "isolated capture test failed: {stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        false
    }

    struct Fields(BTreeMap<String, String>);
    impl tracing::field::Visit for Fields {
        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            self.0.insert(field.name().into(), value.into());
        }
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            self.0.insert(field.name().into(), format!("{value:?}"));
        }
    }
    impl<S: tracing::Subscriber> Layer<S> for Capture {
        fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
            let mut fields = Fields(BTreeMap::from([(
                "level".into(),
                event.metadata().level().to_string(),
            )]));
            event.record(&mut fields);
            self.0.lock().unwrap().push(fields.0);
        }
    }
}
