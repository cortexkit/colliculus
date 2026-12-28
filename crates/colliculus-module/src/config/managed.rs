use super::{carries_name_list, schema, user_file, Config};
use cortexkit_role_media::describe::Kind;
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    path::Path,
};
use subc_client_rs::config::{
    ApplyKind, ConfigDeclareRequest, ConfigReviewRefusal, ConfigReviewReply, ConfigReviewRequest,
    ConfigStatus, ConfigView, FieldChange, Layer, LayerValue, RecordedValue, Schema,
    ValidationContext,
};
use subc_config::{Refusal, RefusalRule};
use tokio::sync::{Notify, OnceCell};

pub(crate) fn declaration(config_home: &Path) -> ConfigDeclareRequest {
    ConfigDeclareRequest::new(
        schema::document(),
        user_file(config_home).to_string_lossy(),
        vec![],
    )
}

/// A running module keeps the configuration it started with. Only the settings that
/// count without a restart can change, and `apply` hands them out.
pub(crate) struct Applied<T> {
    running: OnceCell<(Config, T)>,
    ready: Notify,
}

impl<T> Default for Applied<T> {
    fn default() -> Self {
        Self {
            running: OnceCell::new(),
            ready: Notify::new(),
        }
    }
}

impl<T> Applied<T> {
    /// Every error returned here means that a person has to change the settings.
    /// `boot` can't return an error, so its caller has to end the program instead
    /// when the services fail for another reason.
    ///
    /// Returns the configuration that counts from now on.
    pub(crate) async fn apply<F>(
        &self,
        view: ConfigView,
        boot: impl FnOnce(Config) -> F,
    ) -> Result<Config, Vec<String>>
    where
        F: Future<Output = T>,
    {
        if view.project_id.is_some()
            || view
                .layers
                .iter()
                .any(|layer| layer.layer.known_layer() != Some(Layer::User))
            || !matches!(
                view.status,
                ConfigStatus::Active | ConfigStatus::Pending | ConfigStatus::Unstamped
            )
        {
            return Err(vec!["Expected a user settings view".into()]);
        }
        let mut config =
            validate_document(&view.effective, "colliculus").map_err(|refusal| refusal.reasons)?;
        // The effective document fills in Automatic, even when the file only has
        // the old settings. An explicit Automatic must override those settings.
        if view.sources.get("/voice_message_model") == Some(&Layer::Default) {
            config.voice_message_model = None;
        }
        let (running, _) = self
            .running
            .get_or_init(|| async {
                let services = boot(config.clone()).await;
                (config.clone(), services)
            })
            .await;
        if !running.changes_only_live_settings(&config) {
            return Err(vec![
                "Settings changed; restart Voice and Media to apply them".into(),
            ]);
        }
        self.ready.notify_one();
        Ok(config)
    }

    pub(crate) fn get(&self) -> Option<&T> {
        self.running.get().map(|(_, services)| services)
    }

    pub(crate) async fn wait(&self) -> &T {
        loop {
            if let Some(services) = self.get() {
                return services;
            }
            self.ready.notified().await;
        }
    }
}

pub(super) fn validate_document(
    value: &Value,
    module_id: &str,
) -> Result<Config, ConfigReviewRefusal> {
    validate_with_schema(value, module_id, schema::checked())
}

pub(super) fn validate_with_schema(
    value: &Value,
    module_id: &str,
    schema: &Schema,
) -> Result<Config, ConfigReviewRefusal> {
    schema
        .validate_layer(Layer::User, value, &ValidationContext::new(module_id, None))
        .map_err(|refusal| {
            let reason = reason(&refusal);
            ConfigReviewRefusal::new("value_invalid", vec![refusal.path], vec![reason])
        })?;
    Config::from_document(value).map_err(|error| {
        // A supplied transcription rule must have both fields, even when the schema could fill defaults.
        let paths = value["privacy"]
            .as_object()
            .into_iter()
            .flatten()
            .filter(|(kind, rule)| {
                carries_name_list(&Kind::new(kind.as_str()))
                    && (rule.get("media").is_none() || rule.get("bias_remote").is_none())
            })
            .map(|(kind, _)| format!("/privacy/{kind}"))
            .collect::<Vec<_>>();
        let reasons = if paths.is_empty() {
            vec![error.to_string()]
        } else {
            paths
                .iter()
                .map(|path| format!("{path}: needs both media and bias_remote"))
                .collect()
        };
        ConfigReviewRefusal::new("value_invalid", paths, reasons)
    })
}

/// What to tell a person when the daemon refused the settings file. For a refused
/// setting it gives only the path, so whether that is a setting at all comes from
/// our own schema.
pub(crate) fn refused_by_daemon(module_id: &str, message: &str) -> String {
    let message = message
        .strip_prefix(module_id)
        .and_then(|rest| rest.strip_prefix(": "))
        .unwrap_or(message);
    // Text after a colon is a reason that the daemon gave itself.
    let Some(pointer) = message
        .strip_prefix('/')
        .filter(|_| !message.contains(": "))
    else {
        return message.into();
    };
    let key = pointer.split('/').next().unwrap_or_default();
    if schema::checked().normalized()["properties"]
        .get(key)
        .is_some()
    {
        format!("{message}: this setting or its value isn't allowed")
    } else {
        format!("{message}: {UNDECLARED}")
    }
}

const UNDECLARED: &str = "there is no such setting";

/// Names the refused setting and the rule it broke. A reason is also logged and
/// shown in health, so it never holds the refused value.
fn reason(refusal: &Refusal) -> String {
    let path = &refusal.path;
    match refusal.rule.as_deref() {
        Some(RefusalRule::Undeclared) => format!("{path}: {UNDECLARED}"),
        Some(RefusalRule::Required { .. }) => format!("{path}: is missing"),
        Some(RefusalRule::Type { expected }) => {
            format!("{path}: must be of type {}", expected.join(" or "))
        }
        Some(RefusalRule::Minimum { bound, .. }) => format!("{path}: must be at least {bound}"),
        Some(RefusalRule::Maximum { bound, .. }) => format!("{path}: must be at most {bound}"),
        Some(RefusalRule::Enum { .. }) => format!("{path}: isn't one of the choices"),
        _ => format!("{path}: value isn't allowed"),
    }
}

pub(crate) fn review(module_id: &str, request: ConfigReviewRequest) -> ConfigReviewReply {
    review_with_schema(module_id, request, schema::checked())
}

pub(super) fn review_with_schema(
    module_id: &str,
    request: ConfigReviewRequest,
    schema: &Schema,
) -> ConfigReviewReply {
    match review_fields(module_id, request, schema) {
        Ok(fields) => ConfigReviewReply::new(fields, vec![]),
        Err(refusal) => ConfigReviewReply::new(vec![], vec![refusal]),
    }
}

fn review_fields(
    module_id: &str,
    request: ConfigReviewRequest,
    schema: &Schema,
) -> Result<Vec<FieldChange>, ConfigReviewRefusal> {
    let user_only = || {
        ConfigReviewRefusal::new(
            "layer_forbidden",
            vec![],
            vec!["Only the user settings layer is supported".into()],
        )
    };
    let invalid_json = || {
        ConfigReviewRefusal::new(
            "value_invalid",
            vec![],
            vec!["Expected a JSONC settings document".into()],
        )
    };
    let bytes = match request.layers.as_slice() {
        [] => None,
        [snapshot]
            if snapshot.layer.known_layer() == Some(Layer::User)
                && snapshot.project_id.is_none()
                && snapshot.workspace_id.is_none() =>
        {
            snapshot.bytes.as_deref()
        }
        _ => return Err(user_only()),
    };
    let layers = match bytes {
        None => vec![],
        Some(bytes) => {
            let text = std::str::from_utf8(bytes).map_err(|_| invalid_json())?;
            let json = subc_jsonc::jsonc_to_json(text).map_err(|_| invalid_json())?;
            let value = serde_json::from_str(&json).map_err(|_| invalid_json())?;
            validate_with_schema(&value, module_id, schema)?;
            vec![LayerValue::new(Layer::User, value)]
        }
    };
    let tuple = schema
        .review_tuple(&layers, &ValidationContext::new(module_id, None))
        .map_err(|refusal| {
            ConfigReviewRefusal::new(
                "value_invalid",
                vec![refusal.path],
                vec!["Invalid effective settings".into()],
            )
        })?;
    validate_with_schema(&tuple.effective, module_id, schema)?;
    let base = request.base.as_ref();
    if base.is_some_and(|view| view.project_id.is_some()) {
        return Err(user_only());
    }
    let old = base.map_or(&Value::Null, |view| &view.effective);
    let new = &tuple.effective;
    let mut paths = BTreeSet::new();
    leaf_paths(old, "", &mut paths);
    leaf_paths(new, "", &mut paths);
    // Review describes the daemon's exact tuple, not the derived runtime privacy fallback.
    let mut fields = Vec::new();
    for path in paths {
        let old_value = old.pointer(&path);
        let new_value = new.pointer(&path);
        let old_source = base.map_or(Layer::Default, |view| source(&view.sources, &path));
        let new_source = source(&tuple.sources, &path);
        if old_value == new_value && old_source == new_source {
            continue;
        }
        let apply = apply_kind(schema, &path);
        let mut field = FieldChange::new(
            module_id,
            path,
            RecordedValue::new(old_value.cloned().unwrap_or(Value::Null)),
            RecordedValue::new(new_value.cloned().unwrap_or(Value::Null)),
            apply,
        );
        field.old_source = old_source;
        field.new_source = new_source;
        fields.push(field);
    }
    Ok(fields)
}

/// When a change of the setting at `path` counts, as its top-level setting declares.
fn apply_kind(schema: &Schema, path: &str) -> ApplyKind {
    let setting = path.split('/').nth(1).unwrap_or_default();
    let declared = &schema.normalized()["properties"][setting]["x-ck-apply"];
    serde_json::from_value(declared.clone()).unwrap_or(ApplyKind::ModuleRestart)
}

fn leaf_paths(value: &Value, path: &str, paths: &mut BTreeSet<String>) {
    // The daemon includes empty objects as leaves and treats the single-member
    // vault-reference shape as one leaf, even when used as a provider map.
    if let Some(object) = value.as_object().filter(|object| {
        !(object.is_empty() || object.len() == 1 && object.contains_key("vault_ref"))
    }) {
        for (key, value) in object {
            leaf_paths(
                value,
                &format!("{path}/{}", key.replace('~', "~0").replace('/', "~1")),
                paths,
            );
        }
    } else if !path.is_empty() {
        paths.insert(path.to_owned());
    }
}

fn source(sources: &BTreeMap<String, Layer>, mut path: &str) -> Layer {
    // When a map changes from empty to populated, the daemon attributes the map
    // at its former leaf path to the first populated entry.
    let prefix = format!("{path}/");
    if let Some((_, layer)) = sources
        .range(prefix.clone()..)
        .next()
        .filter(|(p, _)| p.starts_with(&prefix))
    {
        return *layer;
    }
    loop {
        if let Some(layer) = sources.get(path) {
            return *layer;
        }
        let Some((parent, _)) = path.rsplit_once('/') else {
            return Layer::Default;
        };
        path = parent;
    }
}
