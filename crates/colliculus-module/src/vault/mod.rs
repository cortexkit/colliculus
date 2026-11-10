//! Per-attempt scoped credential acquisition boundary.

use async_trait::async_trait;
use colliculus_core::{objects::not_implemented, store::Migration};
use cortexkit_claustrum_client::ResolvedCredential;
use cortexkit_role_media::errors::Refusal;

pub fn migrations() -> &'static [Migration] {
    &[]
}

#[async_trait]
pub trait VaultService: Send + Sync {
    async fn get_scoped(&self, _credential_id: &str) -> Result<ResolvedCredential, Refusal> {
        Err(not_implemented("vault.get_scoped"))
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
