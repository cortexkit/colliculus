use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex},
};

use cortexkit_claustrum_client::{
    CredentialErrorClass, CredentialResolver, CredentialResolverError, CredentialResolverFuture,
    ResolvedCredential,
};

/// Payloads retain the vault client's redacted Debug and zero-on-drop ownership.
#[derive(Debug)]
pub enum VaultReply {
    Payload(ResolvedCredential),
    Error(CredentialErrorClass),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VaultCall {
    GetScoped {
        credential_id: String,
    },
    ReportAuthFailure {
        credential_id: String,
        record_version: u64,
        provider_status: u16,
    },
}

#[derive(Default)]
struct State {
    calls: Vec<VaultCall>,
    replies: BTreeMap<String, VecDeque<VaultReply>>,
}

#[derive(Clone, Default)]
pub struct RecordingVault(Arc<Mutex<State>>);

impl RecordingVault {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn script(&self, credential_id: &str, replies: Vec<VaultReply>) {
        self.0
            .lock()
            .unwrap()
            .replies
            .insert(credential_id.into(), replies.into());
    }
    pub fn calls(&self) -> Vec<VaultCall> {
        self.0.lock().unwrap().calls.clone()
    }
}

impl CredentialResolver for RecordingVault {
    fn resolve<'a>(
        &'a self,
        _raw_handle: &'a str,
        _min_ttl_ms: Option<u64>,
        _force_refresh: bool,
    ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>> {
        Box::pin(async {
            Err(CredentialResolverError::new(
                CredentialErrorClass::Permanent,
                "fixture supports scoped credentials only",
            ))
        })
    }
    fn get_scoped<'a>(
        &'a self,
        credential_id: &'a str,
    ) -> CredentialResolverFuture<'a, Result<ResolvedCredential, CredentialResolverError>> {
        Box::pin(async move {
            let mut state = self.0.lock().unwrap();
            state.calls.push(VaultCall::GetScoped {
                credential_id: credential_id.into(),
            });
            let reply = if let Some(script) = state.replies.get_mut(credential_id) {
                script
                    .pop_front()
                    .unwrap_or(VaultReply::Error(CredentialErrorClass::CredentialAbsent))
            } else if credential_id == "fixture-credential" {
                VaultReply::Payload(ResolvedCredential::new(
                    b"invented-fixture-payload".to_vec(),
                    "1".into(),
                    None,
                ))
            } else {
                VaultReply::Error(CredentialErrorClass::CredentialAbsent)
            };
            match reply {
                VaultReply::Payload(payload) => Ok(payload),
                VaultReply::Error(class) => Err(CredentialResolverError::new(
                    class,
                    "scripted credential refusal",
                )),
            }
        })
    }
    fn report_auth_failure<'a>(
        &'a self,
        credential_id: &'a str,
        record_version: u64,
        provider_status: u16,
    ) -> CredentialResolverFuture<'a, Result<bool, CredentialResolverError>> {
        Box::pin(async move {
            self.0
                .lock()
                .unwrap()
                .calls
                .push(VaultCall::ReportAuthFailure {
                    credential_id: credential_id.into(),
                    record_version,
                    provider_status,
                });
            if matches!(provider_status, 401 | 403) {
                Ok(true)
            } else {
                Err(CredentialResolverError::new(
                    CredentialErrorClass::Permanent,
                    "unsupported provider status",
                ))
            }
        })
    }
}

#[cfg(test)]
mod tests;
