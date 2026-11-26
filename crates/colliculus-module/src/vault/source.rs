use super::*;
use colliculus_engines::engine::{
    legacy_descriptor, AuthDescriptor, InvalidKeyRule, KeyDescriptor,
};
use futures_util::Stream;
use std::pin::Pin;

/// The descriptor travels with the served version, never in a separate key cache.
#[derive(Debug)]
pub struct ScopedCredential {
    pub credential: ResolvedCredential,
    pub descriptor: KeyDescriptor,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedKey {
    pub credential_id: String,
    pub provider_ids: Vec<String>,
    pub fusiform_provider_id: Option<String>,
    pub usable: bool,
    pub hosts: Option<Vec<String>>,
}

impl ListedKey {
    pub fn account_providers<'a>(
        &'a self,
        catalog_provider: &'a str,
    ) -> impl Iterator<Item = &'a str> {
        // Older vaults did not distinguish catalog and account identities. A
        // legacy key opts in only to the matching provider, not its other ids.
        self.provider_ids
            .iter()
            .map(String::as_str)
            .filter(move |id| {
                self.fusiform_provider_id
                    .as_deref()
                    .map_or(*id == catalog_provider, |provider| {
                        provider == catalog_provider
                    })
            })
    }

    pub fn allows_host(&self, catalog_provider: &str, host: &str) -> bool {
        let legacy;
        let hosts = match &self.hosts {
            Some(hosts) => hosts,
            None => {
                legacy =
                    legacy_descriptor(catalog_provider).and_then(|descriptor| descriptor.hosts);
                let Some(hosts) = &legacy else {
                    return false;
                };
                hosts
            }
        };
        hosts
            .iter()
            .any(|allowed| allowed.eq_ignore_ascii_case(host))
    }
}

/// Notices invalidate metadata; consumers must re-read rather than infer a delta.
pub type KeyChanges = Pin<Box<dyn Stream<Item = ()> + Send>>;

/// Colliculus owns this boundary so a client upgrade need not change callers.
#[async_trait]
pub trait KeySource: Send + Sync {
    async fn get_scoped(
        &self,
        credential_id: &str,
    ) -> Result<ScopedCredential, CredentialResolverError>;
    async fn list(&self) -> Result<Vec<ListedKey>, CredentialResolverError>;
    async fn watch(&self) -> Result<KeyChanges, CredentialResolverError>;
    async fn report_auth_failure(
        &self,
        credential_id: &str,
        record_version: u64,
        status: u16,
    ) -> Result<bool, CredentialResolverError>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EffectiveKey {
    pub auth: AuthDescriptor,
    pub hosts: Vec<String>,
    pub invalid_key: InvalidKeyRule,
}

impl EffectiveKey {
    pub fn allows_host(&self, host: &str) -> bool {
        self.hosts
            .iter()
            .any(|allowed| allowed.eq_ignore_ascii_case(host))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScopeMismatch {
    NoHosts,
    NoAuth,
}

#[cfg(test)]
mod tests;

/// Only an explicit host list opts into vault descriptors, even if it is empty.
pub fn effective_key(
    provider: &str,
    descriptor: &KeyDescriptor,
) -> Result<EffectiveKey, ScopeMismatch> {
    if let Some(hosts) = &descriptor.hosts {
        return Ok(EffectiveKey {
            auth: descriptor.auth.clone().ok_or(ScopeMismatch::NoAuth)?,
            hosts: hosts.clone(),
            invalid_key: descriptor
                .invalid_key
                .clone()
                .map_or(InvalidKeyRule::Never, InvalidKeyRule::Vault),
        });
    }
    let legacy = legacy_descriptor(provider).ok_or(ScopeMismatch::NoHosts)?;
    Ok(EffectiveKey {
        auth: legacy.auth.expect("compiled legacy authentication"),
        hosts: legacy.hosts.expect("compiled legacy hosts"),
        invalid_key: InvalidKeyRule::Legacy,
    })
}
