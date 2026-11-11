use subc_protocol::manifest::{
    build_provenance, BuildGitShaAbsenceReason, CapabilityDeclarations, Concurrency,
    ManagementOperation, ManagementOperationKind, ManifestProvenance, ModuleManifest,
    OperationPayload, ProviderRole,
};

use super::internal_error;
use cortexkit_role_media::errors::Refusal;

pub const MUTATIONS: &[&str] = &[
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
    Ok([(
        "media-provider/v1".into(),
        declaration
            .as_object()
            .cloned()
            .ok_or_else(|| internal_error("describe shape"))?,
    )]
    .into())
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
