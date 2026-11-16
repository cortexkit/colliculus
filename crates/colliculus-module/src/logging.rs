use cortexkit_role_media::errors::Refusal;
use serde_json::Value;

/// Keep only diagnostic identifiers, never the request or a peer's error message.
#[derive(Clone, Default)]
pub(crate) struct RequestLog {
    pub operation: String,
    pub principal: String,
    pub job_id: String,
    pub call_id: String,
    pub agent_id: String,
    pub decision_id: String,
    pub provider: String,
    pub model: String,
    pub requested_kind: String,
    pub engine_kind: String,
    pub purpose: String,
    pub reason: String,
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
        ) || member("reason") == "catalog_unavailable"
            || matches!(
                member("vault_kind"),
                "credential_transport"
                    | "credential_resolver_unavailable"
                    | "credential_invalid_response"
            );
        macro_rules! emit {
            ($level:expr) => {
                tracing::event!($level,
                    operation = %self.operation, principal = %self.principal, code = %refusal.code,
                    job_id = %self.job_id, call_id = %self.call_id, agent_id = %self.agent_id,
                    decision_id = %self.decision_id, provider = %self.provider, model = %self.model,
                    requested_kind = %self.requested_kind, engine_kind = %self.engine_kind,
                    purpose = %self.purpose, reason,
                    routing_code = member("routing_code"), vault_kind = member("vault_kind"),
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

    type LogFields = BTreeMap<String, String>;

    #[derive(Clone, Default)]
    pub struct Capture(pub Arc<Mutex<Vec<LogFields>>>);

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
