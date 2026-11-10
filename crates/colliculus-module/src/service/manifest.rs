use subc_protocol::manifest::{
    CapabilityDeclarations, Concurrency, ManagementOperation, ManagementOperationKind,
    ModuleManifest, OperationPayload, ProviderRole,
};

use super::internal_error;
use cortexkit_role_media::errors::Refusal;

pub const MUTATIONS: &[&str] = &[
    "upload_begin",
    "upload_append",
    "upload_commit",
    "submit",
    "cancel",
    "usage.ack",
];
pub const QUERIES: &[&str] = &[
    "upload_status",
    "read",
    "status",
    "result",
    "context.for_agent",
    "usage.read",
    "describe",
];

pub fn manifest() -> Result<ModuleManifest, Refusal> {
    let describe = crate::describe::describe()?;
    let declaration =
        serde_json::to_value(&describe).map_err(|_| internal_error("describe encoding"))?;
    let operations = MUTATIONS
        .iter()
        .map(|name| (name, ManagementOperationKind::Mutate))
        .chain(
            QUERIES
                .iter()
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
                provides: vec!["media-provider/v1".into()],
                requires: vec![],
                must_never_reach: vec![],
            }))
            .role_declarations(
                [(
                    "media-provider/v1".into(),
                    declaration
                        .as_object()
                        .cloned()
                        .ok_or_else(|| internal_error("describe shape"))?,
                )]
                .into(),
            )
            .operation_payload([("upload_append".into(), OperationPayload::new(2097152))].into())
            .build(),
    )
}
