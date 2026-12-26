use super::*;
use crate::{
    peers::fake::{RecordingVault, VaultListReply},
    vault::{ListedKey, ScopedCredential, ScopedVault},
};
use colliculus_core::{
    catalog::{apply, CatalogAnswer, CatalogEntry},
    clock::SystemClock,
    objects::StubObjects,
    store::Store,
};
use colliculus_engines::{
    engine::{AuthDescriptor, AuthScheme, KeyDescriptor},
    rows::compiled_rows,
};
use cortexkit_role_routing::account::AccountForAnswer;
use serde_json::json;
use std::sync::atomic::AtomicUsize;

#[derive(Default)]
struct Calls {
    admission: AtomicUsize,
    vault: AtomicUsize,
    started: AtomicUsize,
    sent: Mutex<Vec<String>>,
}

struct Peers {
    calls: Arc<Calls>,
    descriptor: KeyDescriptor,
    replace_catalog: Option<Arc<Mutex<Store>>>,
}

#[async_trait]
impl RoutingService for Peers {
    async fn live_admission(&self, job: &str) -> Result<AccountForAnswer, Refusal> {
        self.calls.admission.fetch_add(1, Ordering::SeqCst);
        Ok(serde_json::from_value(json!({
            "admission":{"id":job,"state":"active"},
            "account":{"provider":"fixture","account_id":"fixture-account","credential_id":"fixture-credential","method":"api_key"},
            "pin":{"id":"fixture-pin","generation":1,"affinity_expires_at_ms":9999999999999_u64,"admission_valid_until_ms":9999999999999_u64,"lease_valid_until_ms":9999999999999_u64,"mode":"admit"},
            "reason":{"code":"headroom","decision_id":"fixture-decision","policy_version":"1","quota_age_band":"fresh"}
        })).unwrap())
    }
}

#[async_trait]
impl UsageService for Peers {
    async fn attempt_started(&self, _: &str, _: &str, _: u32, _: u64) -> Result<(), Refusal> {
        self.calls.started.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[async_trait]
impl VaultService for Peers {
    async fn get_scoped(&self, _: &str) -> Result<ScopedCredential, Refusal> {
        self.calls.vault.fetch_add(1, Ordering::SeqCst);
        if let Some(store) = &self.replace_catalog {
            apply(
                &store.lock().unwrap(),
                "future-provider",
                "gpt-transcribe",
                &CatalogAnswer {
                    trust_id: None,
                    resolved_at_ms: Some(10),
                    value: CatalogValue::Entry(CatalogEntry {
                        pricing: Default::default(),
                        decommissioned: false,
                        wire_api: Some("https://replacement.invalid/new".into()),
                        price_states: Default::default(),
                    }),
                },
            )
            .unwrap();
        }
        Ok(ScopedCredential {
            credential: cortexkit_claustrum_client::ResolvedCredential::new(
                vec![],
                "1".into(),
                None,
            ),
            descriptor: self.descriptor.clone(),
        })
    }
}

struct Probe(Arc<Calls>);
#[async_trait]
impl Engine for Probe {
    async fn decoded_duration_ms(&self, _: &EngineRequest) -> Result<u64, Refusal> {
        Ok(1)
    }
    async fn run(&self, request: EngineRequest) -> Result<EngineReport, Refusal> {
        self.0.sent.lock().unwrap().push(request.url);
        Err(colliculus_core::objects::not_implemented("probe finished"))
    }
}

fn descriptor(hosts: Option<Vec<&str>>, auth: bool) -> KeyDescriptor {
    KeyDescriptor {
        hosts: hosts.map(|hosts| hosts.into_iter().map(str::to_owned).collect()),
        auth: auth.then(|| AuthDescriptor {
            header: "Authorization".into(),
            scheme: AuthScheme::Bearer,
        }),
        invalid_key: None,
    }
}

async fn attempt(
    inventory: Option<bool>,
    value: Option<CatalogValue>,
    descriptor: KeyDescriptor,
    local: bool,
    replace_catalog: bool,
) -> (AttemptRunner, RunJob, Arc<Calls>) {
    let mut row = compiled_rows().unwrap().remove(0);
    row.engine.provider = "future-provider".into();
    row.engine.local = local;
    let mut store = Store::in_memory().unwrap();
    crate::service::migrate(&mut store).unwrap();
    if let Some(value) = value {
        apply(
            &store,
            &row.engine.provider,
            &row.engine.model,
            &CatalogAnswer {
                trust_id: None,
                value,
                resolved_at_ms: Some(0),
            },
        )
        .unwrap();
    }
    let store = Arc::new(Mutex::new(store));
    let catalog = Arc::new(CatalogService::new(
        store.clone(),
        Arc::new(crate::catalog::fake::RecordingCatalog::default()),
        crate::catalog::fake::ScriptedTrust::verified(),
    ));
    let calls = Arc::new(Calls::default());
    let peers = Arc::new(Peers {
        calls: calls.clone(),
        descriptor,
        replace_catalog: replace_catalog.then_some(store),
    });
    let snapshot = VaultInventory::default();
    if let Some(usable) = inventory {
        let vault = Arc::new(RecordingVault::new());
        vault.script_list(vec![VaultListReply::Entries(vec![ListedKey {
            credential_id: "fixture-credential".into(),
            provider_ids: vec![row.engine.provider.clone()],
            fusiform_provider_id: None,
            usable,
            hosts: None,
        }])]);
        assert!(snapshot.refresh(&ScopedVault::new(vault)).await);
    }
    let runner = AttemptRunner::new(
        RunnerServices {
            clock: Arc::new(SystemClock),
            objects: Arc::new(StubObjects),
            routing: peers.clone(),
            usage: peers.clone(),
            vault: peers,
            inventory: snapshot,
        },
        [(row.key(), Arc::new(Probe(calls.clone())) as Arc<dyn Engine>)].into(),
        vec![row.clone()],
        catalog,
        Config::default(),
    );
    let job = RunJob {
        job_id: "fixture-job".into(), principal: "fixture".into(),
        attempt: Attempt::new("fixture-job".into()), deadline_at_ms: None,
        request: serde_json::from_value(json!({"client_job_id":"fixture-job","kind":"transcribe","model":"gpt-transcribe","input":{"audio":{"mime":"audio/wav","data":"AA==","bytes":1,"sha256":"0".repeat(64)}}})).unwrap(),
        account_provider: row.engine.provider.clone(),
        engine: row.engine, decoded_duration_ms: Some(1), origin: None,
        budget_request_id: None, key_check: None, vendor_work: None,
    };
    runner
        .pending
        .lock()
        .unwrap()
        .insert(job.job_id.clone(), Pending::new(&job, None, Arc::default()));
    (runner, job, calls)
}

fn entry(base: Option<&str>, state: Option<&str>) -> CatalogValue {
    CatalogValue::Entry(CatalogEntry {
        pricing: Default::default(),
        decommissioned: false,
        wire_api: base.map(str::to_owned),
        price_states: state
            .map(|state| [("rate.input_audio.per_second".into(), state.into())].into())
            .unwrap_or_default(),
    })
}

#[tokio::test]
async fn pre_admission_refusals_are_ordered_and_make_no_external_reads_or_records() {
    let cases = [
        (None, None, "credential_unavailable", None, true),
        (Some(false), None, "credential_missing", None, false),
        (
            Some(true),
            None,
            "engine_unavailable",
            Some("catalog_unavailable"),
            true,
        ),
        (
            Some(true),
            Some(CatalogValue::Tombstone),
            "engine_unavailable",
            Some("no_catalog"),
            false,
        ),
        (
            Some(true),
            Some(CatalogValue::Entry(CatalogEntry {
                pricing: Default::default(),
                decommissioned: true,
                wire_api: Some("http://127.0.0.1".into()),
                price_states: Default::default(),
            })),
            "engine_unavailable",
            Some("decommissioned"),
            false,
        ),
        (
            Some(true),
            Some(entry(None, None)),
            "engine_unavailable",
            Some("no_catalog"),
            false,
        ),
        (
            Some(true),
            Some(entry(Some("http://127.0.0.1"), None)),
            "engine_unavailable",
            Some("unpriced"),
            false,
        ),
        (
            Some(true),
            Some(entry(Some("http://127.0.0.1"), Some("unpriced"))),
            "engine_unavailable",
            Some("unpriced"),
            false,
        ),
    ];
    for (inventory, value, code, reason, transient) in cases {
        let (runner, job, calls) =
            attempt(inventory, value, KeyDescriptor::default(), false, false).await;
        let failure = runner.send(&job).await.unwrap_err();
        assert_eq!(failure.code, code);
        assert_eq!(
            failure.class,
            if transient {
                RefusalClass::Transient
            } else {
                RefusalClass::Permanent
            }
        );
        assert_eq!(failure.retry_after_ms, transient.then_some(5_000));
        assert_eq!(
            failure
                .detail
                .as_ref()
                .and_then(|detail| detail.get("reason"))
                .map(String::as_str),
            reason
        );
        assert_eq!(calls.admission.load(Ordering::SeqCst), 0);
        assert_eq!(calls.vault.load(Ordering::SeqCst), 0);
        assert_eq!(calls.started.load(Ordering::SeqCst), 0);
        assert!(calls.sent.lock().unwrap().is_empty());
        assert!(runner.pending.lock().unwrap()[&job.job_id].record.is_none());
    }
}

#[tokio::test]
async fn host_scope_refuses_before_recheck_start_send_and_record() {
    let cases = [
        (descriptor(None, true), "no_hosts"),
        (
            descriptor(Some(vec!["different.invalid"]), false),
            "no_auth",
        ),
        (descriptor(Some(vec![]), true), "host_not_allowed"),
        (
            descriptor(Some(vec!["127.0.0.1.evil.invalid"]), true),
            "host_not_allowed",
        ),
        (descriptor(Some(vec!["*.0.0.1"]), true), "host_not_allowed"),
        (descriptor(Some(vec!["0.0.1"]), true), "host_not_allowed"),
    ]
    .map(|(descriptor, reason)| ("http://127.0.0.1", descriptor, reason));
    // An address that an older version saved may still lack the encryption.
    let unencrypted = (
        "http://catalog.invalid",
        descriptor(Some(vec!["catalog.invalid"]), true),
        "host_not_allowed",
    );
    for (address, descriptor, reason) in cases.into_iter().chain([unencrypted]) {
        let (runner, job, calls) = attempt(
            Some(true),
            Some(entry(Some(address), Some("priced"))),
            descriptor,
            false,
            false,
        )
        .await;
        let failure = runner.send(&job).await.unwrap_err();
        assert_eq!(failure.code, "credential_scope_mismatch");
        assert_eq!(failure.class, RefusalClass::Permanent);
        assert_eq!(failure.detail.unwrap()["reason"], reason);
        assert_eq!(calls.admission.load(Ordering::SeqCst), 1);
        assert_eq!(calls.vault.load(Ordering::SeqCst), 1);
        assert_eq!(calls.started.load(Ordering::SeqCst), 0);
        assert!(calls.sent.lock().unwrap().is_empty());
        assert!(runner.pending.lock().unwrap()[&job.job_id].record.is_none());
    }
}

#[tokio::test]
async fn request_url_is_pinned_before_vault_and_host_match_ignores_ascii_case() {
    let (runner, job, calls) = attempt(
        Some(true),
        Some(entry(
            Some("https://catalog.invalid/prefix"),
            Some("stated_zero"),
        )),
        descriptor(Some(vec!["CATALOG.INVALID"]), true),
        false,
        true,
    )
    .await;
    assert!(runner.send(&job).await.is_err());
    assert_eq!(
        *calls.sent.lock().unwrap(),
        ["https://catalog.invalid/prefix/audio/transcriptions"]
    );
    assert_eq!(calls.started.load(Ordering::SeqCst), 1);
    assert_eq!(calls.admission.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn local_attempt_skips_inventory_catalog_and_host_checks() {
    let (runner, job, calls) = attempt(None, None, KeyDescriptor::default(), true, false).await;
    assert!(runner.send(&job).await.is_err());
    assert_eq!(*calls.sent.lock().unwrap(), [""]);
    assert_eq!(calls.admission.load(Ordering::SeqCst), 0);
    assert_eq!(calls.vault.load(Ordering::SeqCst), 0);
    assert_eq!(calls.started.load(Ordering::SeqCst), 1);
}
