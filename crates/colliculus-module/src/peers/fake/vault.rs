use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{Arc, Mutex},
};

use crate::vault::{KeyChanges, KeySource, ListedKey, ScopedCredential};
use async_trait::async_trait;
use colliculus_engines::engine::KeyDescriptor;
use cortexkit_claustrum_client::{
    CredentialErrorClass, CredentialResolverError, ResolvedCredential,
};
use tokio::sync::mpsc;

/// Payloads retain the vault client's redacted Debug and zero-on-drop ownership.
#[derive(Debug)]
pub enum VaultReply {
    Payload(ResolvedCredential),
    Described(ScopedCredential),
    Error(CredentialErrorClass),
}

#[derive(Debug)]
pub enum VaultListReply {
    Entries(Vec<ListedKey>),
    Error(CredentialErrorClass),
    Pending,
}

pub enum VaultWatchReply {
    Notices(KeyChanges),
    Error(CredentialErrorClass),
    Pending,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VaultCall {
    List,
    Watch,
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
    additional_credentials: BTreeSet<String>,
    listings: VecDeque<VaultListReply>,
    watches: VecDeque<VaultWatchReply>,
    default_descriptor: KeyDescriptor,
    on_read: Option<ReadHook>,
}

type ReadHook = Box<dyn Fn() + Send>;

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
    /// Runs while a key is being read.
    pub fn on_read(&self, hook: impl Fn() + Send + 'static) {
        self.0.lock().unwrap().on_read = Some(Box::new(hook));
    }
    pub fn calls(&self) -> Vec<VaultCall> {
        self.0.lock().unwrap().calls.clone()
    }
    pub fn set_default_descriptor(&self, descriptor: KeyDescriptor) {
        self.0.lock().unwrap().default_descriptor = descriptor;
    }
    pub fn allow_default_for(&self, credential_id: &str) {
        self.0
            .lock()
            .unwrap()
            .additional_credentials
            .insert(credential_id.into());
    }
    pub fn script_list(&self, replies: Vec<VaultListReply>) {
        self.0.lock().unwrap().listings = replies.into();
    }
    pub fn script_watch(&self, replies: Vec<VaultWatchReply>) {
        self.0.lock().unwrap().watches = replies.into();
    }
    pub fn watch_channel() -> (mpsc::UnboundedSender<()>, VaultWatchReply) {
        let (sender, receiver) = mpsc::unbounded_channel();
        let stream = futures_util::stream::unfold(receiver, |mut receiver| async move {
            receiver.recv().await.map(|notice| (notice, receiver))
        });
        (sender, VaultWatchReply::Notices(Box::pin(stream)))
    }
}

#[async_trait]
impl KeySource for RecordingVault {
    async fn get_scoped(
        &self,
        credential_id: &str,
    ) -> Result<ScopedCredential, CredentialResolverError> {
        let mut state = self.0.lock().unwrap();
        state.calls.push(VaultCall::GetScoped {
            credential_id: credential_id.into(),
        });
        if let Some(hook) = &state.on_read {
            hook();
        }
        let reply = if let Some(script) = state.replies.get_mut(credential_id) {
            script
                .pop_front()
                .unwrap_or(VaultReply::Error(CredentialErrorClass::CredentialAbsent))
        } else if credential_id == "fixture-credential"
            || state.additional_credentials.contains(credential_id)
        {
            VaultReply::Described(ScopedCredential {
                credential: ResolvedCredential::new(
                    uuid::Uuid::new_v4().as_bytes().to_vec(),
                    "1".into(),
                    None,
                ),
                descriptor: state.default_descriptor.clone(),
            })
        } else {
            VaultReply::Error(CredentialErrorClass::CredentialAbsent)
        };
        match reply {
            VaultReply::Payload(credential) => Ok(ScopedCredential {
                credential,
                descriptor: KeyDescriptor::default(),
            }),
            VaultReply::Described(credential) => Ok(credential),
            VaultReply::Error(class) => Err(CredentialResolverError::new(
                class,
                "scripted credential refusal",
            )),
        }
    }
    async fn list(&self) -> Result<Vec<ListedKey>, CredentialResolverError> {
        let reply = {
            let mut state = self.0.lock().unwrap();
            state.calls.push(VaultCall::List);
            state
                .listings
                .pop_front()
                .unwrap_or(VaultListReply::Error(CredentialErrorClass::Unavailable))
        };
        match reply {
            VaultListReply::Entries(keys) => Ok(keys),
            VaultListReply::Error(class) => Err(CredentialResolverError::new(
                class,
                "scripted inventory refusal",
            )),
            VaultListReply::Pending => std::future::pending().await,
        }
    }
    async fn watch(&self) -> Result<KeyChanges, CredentialResolverError> {
        let reply = {
            let mut state = self.0.lock().unwrap();
            state.calls.push(VaultCall::Watch);
            state
                .watches
                .pop_front()
                .unwrap_or(VaultWatchReply::Error(CredentialErrorClass::Unavailable))
        };
        match reply {
            VaultWatchReply::Notices(stream) => Ok(stream),
            VaultWatchReply::Error(class) => Err(CredentialResolverError::new(
                class,
                "scripted watch refusal",
            )),
            VaultWatchReply::Pending => std::future::pending().await,
        }
    }
    async fn report_auth_failure(
        &self,
        credential_id: &str,
        record_version: u64,
        provider_status: u16,
    ) -> Result<bool, CredentialResolverError> {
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
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
#[tokio::test]
async fn default_descriptor_does_not_override_explicit_key_scripts() {
    let vault = RecordingVault::new();
    let descriptor = KeyDescriptor {
        hosts: Some(vec!["fixture.invalid".into()]),
        ..Default::default()
    };
    vault.set_default_descriptor(descriptor.clone());
    assert_eq!(
        vault
            .get_scoped("fixture-credential")
            .await
            .unwrap()
            .descriptor,
        descriptor
    );
    vault.script(
        "fixture-credential",
        vec![VaultReply::Payload(ResolvedCredential::new(
            vec![],
            "7".into(),
            None,
        ))],
    );
    assert_eq!(
        vault
            .get_scoped("fixture-credential")
            .await
            .unwrap()
            .descriptor,
        KeyDescriptor::default()
    );
    assert!(vault.get_scoped("fixture-credential").await.is_err());
}
