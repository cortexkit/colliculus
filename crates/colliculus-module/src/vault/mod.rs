//! Per-attempt scoped credential acquisition boundary.

use async_trait::async_trait;
use colliculus_core::{objects::not_implemented, store::Migration};
use cortexkit_claustrum_client::{
    CredentialErrorClass, CredentialResolverError, ResolvedCredential,
};
use cortexkit_role_media::errors::{
    truncate_failure_message, Refusal, RefusalClass, RefusalDetail,
};
use std::sync::Arc;
use subc_client_rs::consumer::{CallOptions, SubcConsumer};

mod inventory;
mod source;
mod transport;
pub use inventory::{InventorySnapshot, VaultInventory};
pub use source::{
    effective_key, EffectiveKey, KeyChanges, KeySource, ListedKey, ScopeMismatch, ScopedCredential,
};

pub fn migrations() -> &'static [Migration] {
    &[]
}

#[async_trait]
pub trait VaultService: Send + Sync {
    async fn get_scoped(&self, _credential_id: &str) -> Result<ScopedCredential, Refusal> {
        Err(not_implemented("vault.get_scoped"))
    }
    async fn list(&self) -> Result<Vec<ListedKey>, Refusal> {
        Err(not_implemented("vault.list"))
    }
    async fn watch(&self) -> Result<KeyChanges, Refusal> {
        Err(not_implemented("vault.watch"))
    }
    async fn report_auth_failure(
        &self,
        _credential_id: &str,
        _record_version: u64,
        _status: u16,
    ) -> Result<bool, Refusal> {
        Err(not_implemented("vault.report_auth_failure"))
    }
}

#[derive(Default)]
pub struct StubVault;
impl VaultService for StubVault {}

/// Resolves each attempt independently; only the caller owns the returned secret.
/// `ResolvedCredential` redacts its Debug output and clears its payload on drop.
pub struct ScopedVault {
    source: Arc<dyn KeySource>,
}

impl ScopedVault {
    pub fn new(source: Arc<dyn KeySource>) -> Self {
        Self { source }
    }

    /// Reuses the module's consumer and route options. The SDK binds the consumer
    /// to the launched module, including for scoped credential reads and watches.
    pub fn with_consumer(consumer: Arc<SubcConsumer>, options: CallOptions) -> Self {
        Self::new(transport::source(consumer, options))
    }
}

#[async_trait]
impl VaultService for ScopedVault {
    async fn get_scoped(&self, credential_id: &str) -> Result<ScopedCredential, Refusal> {
        self.source
            .get_scoped(credential_id)
            .await
            .map_err(|error| credential_unavailable(credential_id, error.class))
    }

    async fn list(&self) -> Result<Vec<ListedKey>, Refusal> {
        self.source.list().await.map_err(inventory_unavailable)
    }

    async fn watch(&self) -> Result<KeyChanges, Refusal> {
        self.source.watch().await.map_err(inventory_unavailable)
    }

    async fn report_auth_failure(
        &self,
        credential_id: &str,
        record_version: u64,
        status: u16,
    ) -> Result<bool, Refusal> {
        self.source
            .report_auth_failure(credential_id, record_version, status)
            .await
            .map_err(|error| credential_unavailable(credential_id, error.class))
    }
}

fn inventory_unavailable(_error: CredentialResolverError) -> Refusal {
    Refusal::new(
        "credential_unavailable".into(),
        "Credential inventory is unavailable".into(),
        RefusalDetail::new(RefusalClass::Transient).with_retry_after_ms(5_000),
    )
}

/// Reports only OpenAI's HTTP 401 and only for a numeric served record version.
/// Other vendor failures must not mark the vault's credential as needing reauth.
pub async fn report_provider_auth_failure(
    vault: &dyn VaultService,
    credential_id: &str,
    record_version: &str,
    provider: &str,
    status: u16,
) -> Result<Option<bool>, Refusal> {
    if provider != "openai" || status != 401 {
        return Ok(None);
    }
    let Ok(record_version) = record_version.parse::<u64>() else {
        return Ok(None);
    };
    vault
        .report_auth_failure(credential_id, record_version, 401)
        .await
        .map(Some)
}

fn credential_unavailable(credential_id: &str, class: CredentialErrorClass) -> Refusal {
    let transient = matches!(
        class,
        CredentialErrorClass::Transient
            | CredentialErrorClass::Transport
            | CredentialErrorClass::Unavailable
    );
    let mut detail = if transient {
        RefusalDetail::new(RefusalClass::Transient).with_retry_after_ms(5_000)
    } else {
        RefusalDetail::new(RefusalClass::Permanent)
    };
    // Preserve the fixed classifier, not the resolver's upstream code or message.
    detail
        .members
        .insert("vault_kind".into(), class.classifier_code().into());
    // Resolver messages may contain upstream data; expose only the credential id.
    Refusal::new(
        "credential_unavailable".into(),
        truncate_failure_message(&format!("Credential {credential_id} is unavailable")),
        detail,
    )
}

#[cfg(all(test, feature = "test-fakes"))]
mod tests;

#[cfg(test)]
mod logging_tests {
    use super::*;

    #[test]
    fn refusal_detail_preserves_only_the_fixed_vault_classifier() {
        for (class, expected) in [
            (
                CredentialErrorClass::AuthRequired,
                "credential_auth_required",
            ),
            (CredentialErrorClass::Unauthorized, "unauthorized"),
            (CredentialErrorClass::Transport, "credential_transport"),
            (
                CredentialErrorClass::InvalidResponse,
                "credential_invalid_response",
            ),
        ] {
            let refusal = credential_unavailable("invented-credential", class);
            assert_eq!(refusal.detail.members["vault_kind"], expected);
            assert_eq!(refusal.detail.members.len(), 1);
        }
    }
}
