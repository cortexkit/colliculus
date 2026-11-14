use subc_protocol::manifest::{
    build_provenance, BuildGitShaAbsenceReason, CapabilityDeclarations, Concurrency,
    ManagementOperation, ManagementOperationKind, ManifestProvenance, ModuleManifest,
    OperationPayload, ProviderRole,
};

use super::internal_error;
use cortexkit_role_media::errors::Refusal;

pub const MUTATIONS: &[&str] = &[
    "media.stream_transcribe",
    "media.stream_audio",
    "media.upload_begin",
    "media.upload_append",
    "media.upload_commit",
    "media.submit",
    "media.cancel",
    "usage.ack",
];
pub const QUERIES: &[&str] = &[
    "media.upload_status",
    "media.read",
    "media.status",
    "media.result",
    "context.for_agent",
    "usage.read",
    "role.describe",
];

// Module management operations are deliberately outside the media role contract.
pub const OPERATOR_MUTATIONS: &[&str] = &["colliculus.eval_start"];
pub const OPERATOR_QUERIES: &[&str] = &["colliculus.eval_status", "colliculus.unpriced_engines"];

pub fn manifest() -> Result<ModuleManifest, Refusal> {
    manifest_for(&crate::describe::EngineCatalog::default())
}

pub(super) fn manifest_for(
    catalog: &crate::describe::EngineCatalog,
) -> Result<ModuleManifest, Refusal> {
    let operations = MUTATIONS
        .iter()
        .chain(OPERATOR_MUTATIONS.iter())
        .map(|name| (name, ManagementOperationKind::Mutate))
        .chain(
            QUERIES
                .iter()
                .chain(OPERATOR_QUERIES.iter())
                .map(|name| (name, ManagementOperationKind::Query)),
        )
        .map(|(name, kind)| ManagementOperation {
            name: (*name).into(),
            kind,
            description: None,
        })
        .collect();
    Ok(
        ModuleManifest::builder("colliculus", env!("CARGO_PKG_VERSION"))
            .provides(vec![ProviderRole::ManagementSurface {
                operations,
                config_schema: serde_json::json!({}),
                observability: vec![],
                identity_scope: vec![],
                concurrency: Concurrency::ModuleManaged,
            }])
            .capabilities(Some(CapabilityDeclarations {
                // Not `flow-scopes/v1` yet. A flow is an automation Basal runs on
                // an agent's behalf; declaring the capability lets the daemon route
                // calls made inside a flow here, and the handler does not yet refuse
                // such calls on every operation except `colliculus.unpriced_engines`.
                provides: vec!["media-provider/v1".into()],
                requires: vec![],
                must_never_reach: vec![],
            }))
            .role_declarations(role_declarations(catalog)?)
            .operation_payload(
                [("media.upload_append".into(), OperationPayload::new(2097152))].into(),
            )
            .provenance(Some(provenance()))
            .build(),
    )
}

pub(super) fn role_declarations(
    catalog: &crate::describe::EngineCatalog,
) -> Result<std::collections::BTreeMap<String, serde_json::Map<String, serde_json::Value>>, Refusal>
{
    let declaration =
        serde_json::to_value(&catalog.facts).map_err(|_| internal_error("describe encoding"))?;
    let consumers = serde_json::to_value(consumer_declarations())
        .map_err(|_| internal_error("consumer encoding"))?;
    let object = |value: serde_json::Value, what| {
        value
            .as_object()
            .cloned()
            .ok_or_else(|| internal_error(what))
    };
    Ok([
        (
            "media-provider/v1".into(),
            object(declaration, "describe shape")?,
        ),
        ("routing/v1".into(), object(consumers, "consumer shape")?),
    ]
    .into())
}

/// The routing names that media work is selected under. Colliculus owns them,
/// but it never selects: the person's apps choose an engine and colliculus
/// spends against that choice. So each name lists Callosum, which relays every
/// phone selection under its own attested identity, as its selector. Which
/// devices reach Callosum is Callosum's own permission list.
pub(super) fn consumer_declarations() -> cortexkit_role_routing::ConsumerDeclarations {
    use cortexkit_role_routing::{
        declarations::{ConsumerDeclaration, DemandDefaults},
        placement::Kind,
    };
    let consumer = |name: &str, kind| {
        ConsumerDeclaration::new(format!("colliculus.{name}")).with_defaults(
            DemandDefaults::new()
                .with_kind(kind)
                .with_selectors(vec!["callosum".into()]),
        )
    };
    cortexkit_role_routing::ConsumerDeclarations::new().with_consumers(vec![
        consumer("voice_message", Kind::Transcribe),
        consumer("speech", Kind::Synthesize),
        consumer("image", Kind::Image),
        consumer("video", Kind::Video),
        consumer("dictation", Kind::StreamTranscribe),
        consumer("dictation_token", Kind::Realtime),
    ])
}

/// Pin the future wire declarations without advertising an unserved operation.
#[cfg(test)]
pub(super) fn realtime_manifest_for_tests() -> ModuleManifest {
    use cortexkit_role_routing::{
        declarations::{ConsumerDeclaration, DemandDefaults},
        placement::Kind,
    };
    use subc_protocol::manifest::OperationDelivery;

    let mut manifest = manifest().unwrap();
    let ProviderRole::ManagementSurface { operations, .. } = &mut manifest.provides[0] else {
        panic!("management surface absent")
    };
    for (name, kind) in [
        ("media.stream_transcribe", ManagementOperationKind::Mutate),
        ("media.stream_audio", ManagementOperationKind::Mutate),
        ("realtime.token", ManagementOperationKind::Query),
        ("realtime.call_started", ManagementOperationKind::Mutate),
        ("realtime.call_ended", ManagementOperationKind::Mutate),
        ("realtime.watch", ManagementOperationKind::Query),
    ] {
        if operations.iter().any(|operation| operation.name == name) {
            continue;
        }
        operations.push(ManagementOperation {
            name: name.into(),
            kind,
            description: None,
        });
    }
    manifest
        .operation_delivery
        .insert("realtime.watch".into(), OperationDelivery::Watch);
    let mut consumers = consumer_declarations();
    for (name, kind) in [
        ("dictation", Kind::StreamTranscribe),
        ("dictation_token", Kind::Realtime),
    ] {
        if consumers
            .consumers
            .iter()
            .any(|consumer| consumer.name == format!("colliculus.{name}"))
        {
            continue;
        }
        consumers.consumers.push(
            ConsumerDeclaration::new(format!("colliculus.{name}")).with_defaults(
                DemandDefaults::new()
                    .with_kind(kind)
                    .with_selectors(vec!["callosum".into()]),
            ),
        );
    }
    manifest.role_declarations.insert(
        "routing/v1".into(),
        serde_json::to_value(consumers)
            .unwrap()
            .as_object()
            .unwrap()
            .clone(),
    );
    manifest
}

/// The commit this binary was built from, as the placement script and the
/// daemon read it from the manifest. build.rs stamps either a clean 40-hex
/// commit or `declined_dirty`; a dirty or git-less build declares the reason
/// instead of a commit, so it can never claim source it was not built from.
fn provenance() -> ManifestProvenance {
    build_provenance(Some(crate::version::BUILD_GIT_SHA), None, None).unwrap_or_else(|_| {
        build_provenance(None, None, None)
            .unwrap_or_default()
            .with_build_git_sha_absence_reason(Some(BuildGitShaAbsenceReason::DeclinedDirty))
    })
}
