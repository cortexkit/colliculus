use super::*;
use crate::{
    catalog::CatalogService,
    config::Config,
    peers::RoutingPeer,
    vault::{ScopedCredential, VaultService},
};
use async_trait::async_trait;
use colliculus_core::routing::ObserveDelivery as AccountObserveAnswer;
use colliculus_core::{
    catalog::{apply, CatalogAnswer, CatalogEntry},
    clock::Clock,
    routing::RoutingService,
    store::Store,
};
use colliculus_engines::engine::{
    realtime::{CallReport, ClientSecret, Minted},
    AuthDescriptor, AuthScheme, EngineFailure, KeyDescriptor,
};
use cortexkit_role_media::bias::{MediaPrivacy, PrivacyRule};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use tokio::sync::mpsc;

mod front;
mod gemini;
mod openai_live;
mod release;
mod spend;
mod trust;

struct TestClock(AtomicU64);
impl Clock for TestClock {
    fn now_ms(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}
type Hook = Box<dyn Fn() + Send>;

struct Peers {
    now: Arc<TestClock>,
    valid: AtomicU64,
    lease: AtomicU64,
    reads: AtomicUsize,
    observations: Mutex<Vec<Value>>,
    admissions: Mutex<Vec<Value>>,
    header: Mutex<String>,
    block_vault: AtomicBool,
    on_vault_read: Mutex<Option<Hook>>,
    on_admission: Mutex<Option<Hook>>,
    bad_host: AtomicBool,
    advance_on_read: AtomicU64,
    finish: crate::realtime::observations::fake::Script,
    success: AtomicBool,
    served: crate::realtime::observations::fake::Script,
    failure: crate::realtime::observations::fake::Script,
}
#[async_trait]
impl RoutingService for Peers {
    async fn capability_groups(&self) -> Option<Vec<String>> {
        Some(self.role_describe().await.unwrap().capabilities)
    }

    fn supports_account_observe_success(&self) -> bool {
        self.success.load(Ordering::SeqCst)
    }
    async fn account_for(&self, request: AccountForRequest) -> Result<AccountForAnswer, Refusal> {
        self.admissions
            .lock()
            .unwrap()
            .push(serde_json::to_value(&request).unwrap());
        if let Some(hook) = self.on_admission.lock().unwrap().as_ref() {
            hook();
        }
        Ok(serde_json::from_value(json!({
            "admission":{"id":request.admission_id,"state":"active"},
            "account":{"provider":request.provider,"account_id":"invented-account","credential_id":"invented-credential","method":"api_key"},
            "pin":{"id":"invented-pin","generation":1,"affinity_expires_at_ms":999999999_u64,"admission_valid_until_ms":self.valid.load(Ordering::SeqCst),"lease_valid_until_ms":self.lease.load(Ordering::SeqCst),"mode":"admit"},
            "reason":{"code":"headroom","decision_id":"invented-decision","policy_version":"1","quota_age_band":"fresh"}
        })).unwrap())
    }
    async fn account_observe(
        &self,
        request: AccountObserveRequest,
    ) -> Result<AccountObserveAnswer, Refusal> {
        self.observations
            .lock()
            .unwrap()
            .push(serde_json::to_value(&request).unwrap());
        if request.kind == ObserveKind::RunFinished {
            self.finish.observe().await?;
        }
        if request.kind == ObserveKind::Attempt {
            self.served.observe().await?;
        }
        if matches!(
            request.kind,
            ObserveKind::CredentialRefused | ObserveKind::TransientBackoff
        ) {
            self.failure.observe().await?;
        }
        Ok(serde_json::from_value(json!({"observation":{"id":"invented-observation","duplicate":false,"bound":true,"effects":[]}})).unwrap())
    }
}
#[async_trait]
impl RoutingPeer for Peers {
    async fn role_describe(
        &self,
    ) -> Result<cortexkit_role_routing::describe::RoleDescribe, Refusal> {
        Ok(
            cortexkit_role_routing::describe::RoleDescribe::new(vec![], false)
                .with_capability("observe_backoff")
                .with_capability("observe_credential_refused"),
        )
    }
}
#[async_trait]
impl VaultService for Peers {
    async fn get_scoped(&self, _: &str) -> Result<ScopedCredential, Refusal> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        if let Some(hook) = self.on_vault_read.lock().unwrap().as_ref() {
            hook();
        }
        let advance = self.advance_on_read.load(Ordering::SeqCst);
        if advance != 0 {
            self.now.0.store(advance, Ordering::SeqCst);
        }
        if self.block_vault.load(Ordering::SeqCst) {
            return std::future::pending().await;
        }
        Ok(ScopedCredential {
            credential: cortexkit_claustrum_client::ResolvedCredential::new(
                vec![],
                "1".into(),
                None,
            ),
            descriptor: KeyDescriptor {
                hosts: Some(vec![if self.bad_host.load(Ordering::SeqCst) {
                    "elsewhere.invalid"
                } else {
                    "127.0.0.1"
                }
                .into()]),
                auth: Some(AuthDescriptor {
                    header: self.header.lock().unwrap().clone(),
                    scheme: AuthScheme::Bearer,
                }),
                invalid_key: None,
            },
        })
    }
}
struct Adapter {
    updates: Mutex<Option<mpsc::UnboundedReceiver<CallUpdate>>>,
    headers: Mutex<Vec<String>>,
    bases: Mutex<Vec<String>>,
    lifetimes: Mutex<Vec<u64>>,
    attaches: AtomicUsize,
    hangups: AtomicUsize,
    checks: AtomicUsize,
    max_checks: AtomicUsize,
    hang: AtomicBool,
    mismatch: AtomicBool,
    mint_failure: Mutex<Option<EngineFailure>>,
    gate: Notify,
    wait: AtomicBool,
}
#[async_trait]
impl RealtimeEngine for Adapter {
    async fn mint(&self, request: MintRequest) -> Result<Minted, EngineFailure> {
        if let Some(error) = self.mint_failure.lock().unwrap().take() {
            return Err(error);
        }
        self.headers
            .lock()
            .unwrap()
            .push(request.credential.auth.header);
        self.bases.lock().unwrap().push(request.base_url);
        self.lifetimes.lock().unwrap().push(request.expires_after_s);
        Ok(Minted {
            secret: ClientSecret::new(uuid::Uuid::new_v4().to_string()),
            session_id: "invented-session".into(),
            expires_at: 999999,
        })
    }
    async fn attach(&self, request: AttachRequest) -> Result<Box<dyn CallSession>, EngineFailure> {
        self.attaches.fetch_add(1, Ordering::SeqCst);
        let count = self.checks.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_checks.fetch_max(count, Ordering::SeqCst);
        self.headers
            .lock()
            .unwrap()
            .push(request.credential.auth.header);
        self.bases.lock().unwrap().push(request.base_url);
        if self.wait.load(Ordering::SeqCst) {
            self.gate.notified().await;
        }
        self.checks.fetch_sub(1, Ordering::SeqCst);
        if self.mismatch.swap(false, Ordering::SeqCst) {
            return Err(EngineFailure::Passthrough(outcome::refusal(permanent(
                "vendor_call_mismatch",
            ))));
        }
        Ok(Box::new(Session {
            updates: self.updates.lock().unwrap().take().unwrap(),
        }))
    }
    async fn hangup(&self, request: HangupRequest) -> Result<(), EngineFailure> {
        self.hangups.fetch_add(1, Ordering::SeqCst);
        self.headers
            .lock()
            .unwrap()
            .push(request.credential.auth.header);
        self.bases.lock().unwrap().push(request.base_url);
        if self.hang.load(Ordering::SeqCst) {
            return std::future::pending().await;
        }
        Ok(())
    }
}
struct Session {
    updates: mpsc::UnboundedReceiver<CallUpdate>,
}
struct NoClientEvents;
#[async_trait]
impl colliculus_engines::engine::realtime::CallSender for NoClientEvents {
    async fn send(
        &self,
        _: colliculus_engines::engine::realtime::ClientEvent,
    ) -> Result<String, EngineFailure> {
        panic!("the binding fake does not send client events")
    }
}
#[async_trait]
impl CallSession for Session {
    fn sender(&self) -> Arc<dyn colliculus_engines::engine::realtime::CallSender> {
        Arc::new(NoClientEvents)
    }
    async fn next_update(&mut self) -> Option<CallUpdate> {
        self.updates.recv().await
    }
    fn report(&self) -> CallReport {
        CallReport::default()
    }
    async fn hangup(&mut self) -> Result<(), EngineFailure> {
        panic!("cleanup must use a fresh scoped credential")
    }
}
struct Fixture {
    calls: Arc<Calls>,
    lane: Lane,
    peers: Arc<Peers>,
    adapter: Arc<Adapter>,
    updates: mpsc::UnboundedSender<CallUpdate>,
    trust: Arc<crate::catalog::fake::ScriptedTrust>,
}
impl Fixture {
    fn new() -> Self {
        Self::with_base("https://127.0.0.1/v1")
    }
    fn with_base(base: &str) -> Self {
        Self::with_budget(base, Default::default())
    }
    fn with_budget(base: &str, budget: colliculus_core::budget::Budget) -> Self {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let mut store = Store::in_memory().unwrap();
        crate::service::migrate(&mut store).unwrap();
        let row = colliculus_engines::rows::compiled_rows()
            .unwrap()
            .into_iter()
            .find(|row| row.engine.kind == Kind::Realtime)
            .unwrap();
        apply(
            &store,
            &row.engine.provider,
            &row.engine.model,
            &CatalogAnswer {
                trust_id: None,
                resolved_at_ms: Some(0),
                value: CatalogValue::Entry(CatalogEntry {
                    pricing: crate::budget::tests::audio_pricing(),
                    decommissioned: false,
                    wire_api: Some(base.into()),
                    price_states: [("rate.input_audio.per_second".into(), "priced".into())].into(),
                }),
            },
        )
        .unwrap();
        let store = Arc::new(Mutex::new(store));
        let clock = Arc::new(TestClock(AtomicU64::new(1000)));
        let trust = crate::catalog::fake::ScriptedTrust::verified();
        let peers = Arc::new(Peers {
            now: clock.clone(),
            valid: AtomicU64::new(71000),
            lease: AtomicU64::new(999999999),
            reads: AtomicUsize::new(0),
            observations: Mutex::default(),
            admissions: Mutex::default(),
            header: Mutex::new("X-Invented-Auth".into()),
            block_vault: AtomicBool::new(false),
            on_vault_read: Mutex::default(),
            on_admission: Mutex::default(),
            bad_host: AtomicBool::new(false),
            advance_on_read: AtomicU64::new(0),
            finish: Default::default(),
            success: AtomicBool::new(false),
            served: Default::default(),
            failure: Default::default(),
        });
        let (updates, receive) = mpsc::unbounded_channel();
        let adapter = Arc::new(Adapter {
            updates: Mutex::new(Some(receive)),
            headers: Mutex::default(),
            bases: Mutex::default(),
            lifetimes: Mutex::default(),
            attaches: AtomicUsize::new(0),
            hangups: AtomicUsize::new(0),
            checks: AtomicUsize::new(0),
            max_checks: AtomicUsize::new(0),
            hang: AtomicBool::new(false),
            mismatch: AtomicBool::new(false),
            mint_failure: Mutex::default(),
            gate: Notify::new(),
            wait: AtomicBool::new(false),
        });
        let calls = Arc::new(
            Calls::new(StreamInputs {
                store: store.clone(),
                clock: clock.clone(),
                routing: peers.clone(),
                vault: peers.clone(),
                catalog: Arc::new(CatalogService::new(
                    store,
                    Arc::new(crate::catalog::fake::RecordingCatalog::default()),
                    trust.clone(),
                )),
                declared: Arc::new(std::sync::RwLock::new(vec![row.engine.clone().into()])),
                rows: vec![row],
                config: Config {
                    vendor_timeout_s: 1,
                    renewal_retry_ms: 100,
                    ..Config::default()
                },
            })
            .unwrap()
            .with_budget(budget),
        );
        *calls.adapter.lock().unwrap() = Some(adapter.clone());
        Self {
            calls,
            lane: Lane::new(std::num::NonZeroUsize::new(4).unwrap(), clock),
            peers,
            adapter,
            updates,
            trust,
        }
    }
    fn request(&self) -> TokenRequest {
        TokenRequest::new(
            "invented-call".into(),
            "invented-agent".into(),
            RealtimePurpose::Dictation,
            "gpt-live-transcribe".into(),
            "invented-decision".into(),
        )
    }
    async fn mint(&self) -> TokenAnswer {
        self.calls
            .token("reader", self.request(), &self.lane)
            .await
            .unwrap()
    }
    fn start(&self, token: &TokenAnswer, vendor: &str) -> CallStartedRequest {
        CallStartedRequest::new(
            "invented-call".into(),
            token.token_ref.clone(),
            vendor.into(),
        )
    }
    async fn attach(&self) -> (TokenAnswer, CallStartedRequest) {
        let token = self.mint().await;
        let start = self.start(&token, "invented-vendor");
        self.calls.started("reader", start.clone()).await.unwrap();
        (token, start)
    }
    fn set(&self, now: u64) {
        self.peers.now.0.store(now, Ordering::SeqCst);
    }
    fn releases(&self) -> usize {
        self.peers
            .observations
            .lock()
            .unwrap()
            .iter()
            .filter(|value| value["kind"] == "run_finished")
            .count()
    }
    fn row(&self) -> Record {
        self.calls
            .store
            .call("reader", "invented-call")
            .unwrap()
            .unwrap()
    }
    fn end(&self) -> CallEndedRequest {
        CallEndedRequest::new("invented-call".into())
    }
    fn sql(&self, sql: &str) {
        self.calls
            .inputs
            .store
            .lock()
            .unwrap()
            .connection()
            .execute_batch(sql)
            .unwrap();
    }
}
/// Set or remove the person's rule for a kind of media, before the fixture is used.
fn choose(calls: &mut Arc<Calls>, kind: Kind, media: Option<MediaPrivacy>) {
    let privacy = &mut Arc::get_mut(calls).unwrap().inputs.config.privacy;
    match media {
        Some(media) => privacy.insert(kind, PrivacyRule::new(media, false)),
        None => privacy.remove(&kind),
    };
}
fn stays_on_devices(error: &Refusal) {
    assert_eq!(
        serde_json::to_value(error).unwrap(),
        json!({"code":"privacy_local_only",
            "message":"this media must stay on the person's devices",
            "detail":{"class":"permanent"}})
    );
}
/// Calls, call ends, waiting spend approvals and usage, whichever protocol wrote them.
fn realtime_rows(calls: &Calls) -> i64 {
    calls
        .inputs
        .store
        .lock()
        .unwrap()
        .connection()
        .query_row(
            "SELECT (SELECT count(*) FROM realtime_records)
                + (SELECT count(*) FROM realtime_ended_calls)
                + (SELECT count(*) FROM jobs_pending_budget)
                + (SELECT count(*) FROM usage_entries)",
            [],
            |row| row.get(0),
        )
        .unwrap()
}
async fn until(mut condition: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn dictation_token_connect_url_uses_mint_catalog_base() {
    let boundary_base = format!("https://127.0.0.1/{}", "a".repeat(2015));
    let boundary_url = format!("https://127.0.0.1/{}/realtime/calls", "a".repeat(2015));
    assert_eq!(boundary_url.len(), 2048);
    for (base, expected) in [
        (
            "https://127.0.0.1/v1".to_owned(),
            Some("https://127.0.0.1/v1/realtime/calls".to_owned()),
        ),
        (
            "https://127.0.0.1/catalog/v1/".to_owned(),
            Some("https://127.0.0.1/catalog/v1/realtime/calls".to_owned()),
        ),
        (boundary_base, Some(boundary_url)),
    ] {
        let f = Fixture::with_base(&base);
        let answer = f.mint().await;
        assert_eq!(*f.adapter.bases.lock().unwrap(), [base]);
        assert_eq!(answer.connect_url, expected);
        let wire = serde_json::to_value(&answer).unwrap();
        assert_eq!(
            wire.get("connect_url").cloned(),
            expected.clone().map(Value::String)
        );
        let decoded: TokenAnswer = serde_json::from_value(wire).unwrap();
        assert_eq!(decoded.connect_url, expected);
        f.calls.shutdown().await;
    }
}

#[tokio::test]
async fn call_credentials_carry_the_vault_hosts_engines_check_before_sending() {
    // Gemini Live's adapter refuses any destination the credential's own host
    // list doesn't name, so a credential without the vault's hosts could never
    // reach Google.
    let f = Fixture::new();
    let credential = f
        .calls
        .credential(
            "openai",
            "invented-credential",
            "https://127.0.0.1/v1",
            None,
            super::KeyUse::Send(None),
        )
        .await
        .unwrap();
    assert!(credential.allows_host("127.0.0.1"));
    assert!(!credential.allows_host("elsewhere.invalid"));
}

#[tokio::test]
async fn unusable_connect_url_refuses_before_admission_and_mint() {
    for base in [
        "http://127.0.0.1/v1".to_owned(),
        "https://".to_owned(),
        format!("https://127.0.0.1/{}", "a".repeat(2016)),
        format!("https://127.0.0.1/{}", "é".repeat(400)),
    ] {
        let f = Fixture::with_base(&base);
        let Err(error) = f.calls.token("reader", f.request(), &f.lane).await else {
            panic!("unusable connect URL received a token answer");
        };
        assert_eq!(error.code, "engine_unavailable");
        assert_eq!(error.detail.class, RefusalClass::Permanent);
        assert_eq!(error.detail.members["reason"], "connect_url_unavailable");
        assert!(f.peers.admissions.lock().unwrap().is_empty());
        assert!(f.adapter.bases.lock().unwrap().is_empty());
        assert_eq!(f.lane.in_use(), 0);
    }
}

#[tokio::test]
async fn openai_platform_token_and_admission_use_account_provider_but_usage_uses_catalog() {
    let f = Fixture::new();
    f.calls.inputs.declared.write().unwrap()[0].account_provider = "openai-platform".into();
    let (answer, _) = f.attach().await;
    assert_eq!(answer.provider, "openai-platform");
    assert_eq!(
        answer.connect_url.as_deref(),
        Some("https://127.0.0.1/v1/realtime/calls")
    );
    let admissions = f.peers.admissions.lock().unwrap().clone();
    assert_eq!(admissions[0]["provider"], "openai-platform");
    assert_eq!(admissions[0]["model"], "gpt-live-transcribe");
    assert_eq!(admissions[0]["decision_id"], "invented-decision");
    let record = f.row();
    assert_eq!(record.usage.provider, "openai");
    assert_eq!(record.admission.account.provider, "openai-platform");
    f.calls.shutdown().await;
}

#[tokio::test]
async fn token_is_ephemeral_authenticated_and_each_repeat_holds_its_own_admission() {
    let f = Fixture::new();
    let first = f.mint().await;
    let second = f.mint().await;
    assert_ne!(first.token_ref, second.token_ref);
    assert_eq!(first.expires_at_ms, 61000);
    assert_eq!(*f.adapter.lifetimes.lock().unwrap(), [60, 60]);
    assert_eq!(f.lane.in_use(), 2);
    assert!(f
        .calls
        .store
        .call("reader", "invented-call")
        .unwrap()
        .is_none());
    assert!(!format!("{first:?}").contains(&first.token));
    let mut tampered = f.start(&first, "invented-vendor");
    tampered.token_ref.push('x');
    assert_eq!(
        f.calls.started("reader", tampered).await.unwrap_err().code,
        "token_call_mismatch"
    );
    assert_eq!(
        f.calls
            .started("stranger", f.start(&first, "invented-vendor"))
            .await
            .unwrap_err()
            .code,
        "token_call_mismatch"
    );
    assert_eq!(f.adapter.attaches.load(Ordering::SeqCst), 0);
    f.set(61000);
    until(|| f.calls.tokens.lock().unwrap().is_empty()).await;
    assert_eq!(
        f.releases(),
        0,
        "unattached admissions lapse without terminal observations"
    );
    assert_eq!(f.lane.in_use(), 0);
    f.calls.shutdown().await;
}

#[tokio::test]
async fn secret_lifetime_follows_admission_with_a_ten_second_floor() {
    let f = Fixture::new();
    // The clock reads 1000 ms; 25.5 s of admission left mints a 25 s secret.
    f.peers.valid.store(26_500, Ordering::SeqCst);
    let token = f.mint().await;
    assert_eq!(*f.adapter.lifetimes.lock().unwrap(), [25]);
    assert_eq!(token.expires_at_ms, 26_500);
    // A shorter admission can still attach immediately, despite the vendor's floor.
    f.peers.valid.store(10_999, Ordering::SeqCst);
    let releases = f.releases();
    let token = f.calls.token("reader", f.request(), &f.lane).await.unwrap();
    assert_eq!(*f.adapter.lifetimes.lock().unwrap(), [25, 10]);
    assert_eq!(token.expires_at_ms, 10_999);
    assert_eq!(f.releases(), releases);
    f.calls.shutdown().await;
}

#[tokio::test]
async fn lapsed_admission_reads_no_vault_and_sends_no_mint() {
    let f = Fixture::new();
    f.peers.valid.store(0, Ordering::SeqCst);
    let error = f
        .calls
        .token("reader", f.request(), &f.lane)
        .await
        .unwrap_err();
    assert_eq!(error.code, "admission_lapsed");
    // The media contract lists this code as transient.
    assert_eq!(
        error.detail.class,
        cortexkit_role_media::errors::RefusalClass::Transient
    );
    assert_eq!(f.peers.reads.load(Ordering::SeqCst), 0);
    assert!(f.adapter.headers.lock().unwrap().is_empty());
    assert_eq!(f.releases(), 1);
    assert_eq!(f.lane.in_use(), 0);
    f.calls.shutdown().await;
}

#[tokio::test]
async fn attach_mismatch_and_scope_failure_preserve_token_for_a_later_confirmation() {
    let f = Fixture::new();
    let token = f.mint().await;
    f.peers.bad_host.store(true, Ordering::SeqCst);
    let request = f.start(&token, "invented-vendor");
    assert_eq!(
        f.calls
            .started("reader", request.clone())
            .await
            .unwrap_err()
            .code,
        "credential_scope_mismatch"
    );
    assert_eq!(f.adapter.attaches.load(Ordering::SeqCst), 0);
    f.peers.bad_host.store(false, Ordering::SeqCst);
    f.adapter.mismatch.store(true, Ordering::SeqCst);
    assert_eq!(
        f.calls
            .started("reader", request.clone())
            .await
            .unwrap_err()
            .code,
        "vendor_call_mismatch"
    );
    assert_eq!(f.adapter.hangups.load(Ordering::SeqCst), 0);
    assert_eq!(f.lane.in_use(), 1);
    assert_eq!(f.releases(), 0);
    let answer = f.calls.started("reader", request.clone()).await.unwrap();
    assert_eq!(f.calls.started("reader", request).await.unwrap(), answer);
    assert!(f
        .adapter
        .headers
        .lock()
        .unwrap()
        .iter()
        .all(|header| header == "X-Invented-Auth"));
    f.calls.ended("reader", f.end()).await.unwrap();
    until(|| f.releases() == 1 && f.adapter.hangups.load(Ordering::SeqCst) == 1).await;
    f.calls.shutdown().await;
}

#[tokio::test]
async fn in_time_attaches_are_serial_and_hold_expired_token_until_all_checks_end() {
    let f = Fixture::new();
    let token = f.mint().await;
    f.set(60000);
    f.adapter.wait.store(true, Ordering::SeqCst);
    f.adapter.mismatch.store(true, Ordering::SeqCst);
    let one = {
        let service = f.calls.clone();
        let request = f.start(&token, "invented-one");
        tokio::spawn(async move { service.started("reader", request).await })
    };
    until(|| f.adapter.attaches.load(Ordering::SeqCst) == 1).await;
    let two = {
        let service = f.calls.clone();
        let request = f.start(&token, "invented-two");
        tokio::spawn(async move { service.started("reader", request).await })
    };
    until(|| {
        f.calls
            .tokens
            .lock()
            .unwrap()
            .values()
            .next()
            .unwrap()
            .state
            .lock()
            .unwrap()
            .attaches
            == 2
    })
    .await;
    f.set(62000);
    f.adapter.gate.notify_one();
    assert_eq!(one.await.unwrap().unwrap_err().code, "vendor_call_mismatch");
    until(|| f.adapter.attaches.load(Ordering::SeqCst) == 2).await;
    assert_eq!(f.releases(), 0);
    assert_eq!(f.lane.in_use(), 1);
    f.set(66000);
    f.adapter.gate.notify_one();
    two.await.unwrap().unwrap();
    assert_eq!(f.adapter.max_checks.load(Ordering::SeqCst), 1);
    f.calls.ended("reader", f.end()).await.unwrap();
    until(|| f.releases() == 1).await;
    f.calls.shutdown().await;
}

#[tokio::test]
async fn post_confirmation_write_failure_spends_token_and_releases_once() {
    let f = Fixture::new();
    let token = f.mint().await;
    f.sql("CREATE TRIGGER fail_attach BEFORE INSERT ON realtime_records BEGIN SELECT RAISE(FAIL, 'invented failure'); END;");
    assert_eq!(
        f.calls
            .started("reader", f.start(&token, "invented-vendor"))
            .await
            .unwrap_err()
            .code,
        "storage_unavailable"
    );
    assert_eq!(
        f.calls
            .started("reader", f.start(&token, "invented-another"))
            .await
            .unwrap_err()
            .code,
        "token_call_mismatch"
    );
    until(|| f.adapter.hangups.load(Ordering::SeqCst) == 1).await;
    assert_eq!(f.releases(), 1);
    assert_eq!(f.lane.in_use(), 0);
    assert_eq!(f.adapter.attaches.load(Ordering::SeqCst), 1);
    f.set(71000);
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(f.releases(), 1);
    f.calls.shutdown().await;
}

#[tokio::test]
// Tungstenite's handshake callback requires an unboxed HTTP error response.
#[allow(clippy::result_large_err)]
async fn admission_deadline_bounds_real_handshake_update_and_missing_ack_without_hangup() {
    use futures_util::StreamExt;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let f = Fixture::new();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    *f.calls.adapter.lock().unwrap() = None;
    // The vendor secret has a ten-second floor; the clock then jumps
    // to leave 300 ms, which bounds the attach below.
    f.peers.valid.store(11_300, Ordering::SeqCst);
    let (accepted, ack) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut http, _) = listener.accept().await.unwrap();
        let mut bytes = Vec::new();
        let header_end = loop {
            let mut byte = [0; 1];
            http.read_exact(&mut byte).await.unwrap();
            bytes.push(byte[0]);
            if bytes.ends_with(b"\r\n\r\n") {
                break bytes.len();
            }
        };
        let headers = String::from_utf8(bytes).unwrap().to_ascii_lowercase();
        assert!(headers.starts_with("post /v1/realtime/client_secrets "));
        assert!(headers.contains("x-invented-auth:"));
        assert!(!headers.contains("\r\nauthorization:"));
        let length: usize = headers
            .lines()
            .find_map(|line| line.strip_prefix("content-length: "))
            .unwrap()
            .parse()
            .unwrap();
        let mut body = vec![0; length];
        http.read_exact(&mut body).await.unwrap();
        assert!(header_end > 0);
        // https://developers.openai.com/api/reference/resources/realtime/subresources/client_secrets/methods/create
        let body = json!({"value":uuid::Uuid::new_v4().to_string(),"expires_at":999999,"session":{"id":"invented-session"}}).to_string();
        http.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
        drop(http);
        let (socket, _) = listener.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_hdr_async(
            socket,
            |request: &tokio_tungstenite::tungstenite::handshake::server::Request, response| {
                assert!(request.headers().contains_key("x-invented-auth"));
                assert!(!request.headers().contains_key("authorization"));
                Ok(response)
            },
        )
        .await
        .unwrap();
        assert_eq!(
            socket.next().await.unwrap().unwrap().into_text().unwrap(),
            colliculus_engines::openai::realtime::BINDING_UPDATE
        );
        let _ = accepted.send(());
        // A successful handshake alone cannot authorize a call: only session.updated proves it.
        let _ = socket.next().await;
        let _ = socket.close(None).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(500), listener.accept())
                .await
                .is_err(),
            "unconfirmed call must not receive a hangup"
        );
    });
    // Exercise the real mint and attach transport through a loopback HTTP fake.
    // The separate token tests cover rejecting HTTP before this issuance step.
    let target = super::tokens::MintTarget {
        trust_id: None,
        binding: f.calls.inputs.declared.read().unwrap()[0].clone(),
        adapter: f.calls.adapter(&f.calls.inputs.rows[0]).unwrap(),
        base,
        connect_url: "https://127.0.0.1/v1/realtime/calls".into(),
        budget_cost: Some(0),
        budget_attribution: Default::default(),
    };
    let token = f
        .calls
        .issue("reader".into(), f.request(), target, f.lane.clone(), None)
        .await
        .unwrap();
    f.set(11_000);
    let first = {
        let calls = f.calls.clone();
        let request = f.start(&token, "invented-vendor");
        tokio::spawn(async move { calls.started("reader", request).await })
    };
    ack.await.unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_millis(700), first)
            .await
            .expect("attach must be bounded by its admission")
            .unwrap()
            .unwrap_err()
            .code,
        "vendor_call_mismatch"
    );
    // The test clock is frozen, so it is moved to the admission's end by hand. The
    // token then expires and its admission lapses; a later attach on it is
    // refused before any connection.
    f.set(11_300);
    until(|| f.calls.tokens.lock().unwrap().is_empty()).await;
    assert_eq!(
        f.calls
            .started("reader", f.start(&token, "invented-other"))
            .await
            .unwrap_err()
            .code,
        "token_call_mismatch"
    );
    assert_eq!(f.releases(), 0);
    assert_eq!(f.lane.in_use(), 0);
    assert!(f
        .calls
        .store
        .call("reader", "invented-call")
        .unwrap()
        .is_none());
    server.await.unwrap();
    f.calls.shutdown().await;
}

fn replace_catalog(f: &Fixture, base: &str, priced: bool) {
    apply(
        &f.calls.inputs.store.lock().unwrap(),
        "openai",
        "gpt-live-transcribe",
        &CatalogAnswer {
            trust_id: None,
            resolved_at_ms: Some(f.calls.now() as i64),
            value: CatalogValue::Entry(CatalogEntry {
                pricing: Default::default(),
                decommissioned: false,
                wire_api: Some(base.into()),
                price_states: [(
                    "rate.input_audio.per_second".into(),
                    if priced { "priced" } else { "unpriced" }.into(),
                )]
                .into(),
            }),
        },
    )
    .unwrap();
}

#[tokio::test]
async fn catalog_refresh_changes_new_work_not_minted_attach_or_recovery_hangup() {
    let f = Fixture::new();
    let token = f.mint().await;
    replace_catalog(&f, "https://127.0.0.1/new", false);
    assert_eq!(
        f.calls
            .token("reader", f.request(), &f.lane)
            .await
            .unwrap_err()
            .detail
            .members["reason"],
        "unpriced"
    );
    f.calls
        .started("reader", f.start(&token, "invented-vendor"))
        .await
        .unwrap();
    assert_eq!(
        &*f.adapter.bases.lock().unwrap(),
        &["https://127.0.0.1/v1", "https://127.0.0.1/v1"]
    );
    replace_catalog(&f, "https://127.0.0.1/new", true);
    let mut next = f.request();
    next.call_id = "invented-new-call".into();
    f.calls.token("reader", next, &f.lane).await.unwrap();
    assert_eq!(
        f.adapter.bases.lock().unwrap().last().unwrap(),
        "https://127.0.0.1/new"
    );
    f.calls.shutdown().await;
    f.calls.recover().await.unwrap();
    until(|| f.releases() == 1).await;
    assert_eq!(
        f.adapter.hangups.load(Ordering::SeqCst),
        0,
        "hangups wait for routing settle"
    );
    f.calls.settled();
    until(|| f.adapter.hangups.load(Ordering::SeqCst) == 1).await;
    assert_eq!(
        f.adapter.bases.lock().unwrap().last().unwrap(),
        "https://127.0.0.1/v1"
    );
    assert!(f.row().terminal);
    f.calls.shutdown().await;
}

#[tokio::test]
async fn restart_retains_key_and_answers_but_refuses_unattached_reference_without_connection() {
    let f = Fixture::new();
    let mut mint = f.request();
    mint.call_id = "unrecorded-call".into();
    let unattached = f.calls.token("reader", mint, &f.lane).await.unwrap();
    let (token, request) = f.attach().await;
    let expected = f.calls.started("reader", request.clone()).await.unwrap();
    let old_key = *f.calls.key.as_bytes();
    f.calls.shutdown().await;
    let record = f.row();
    assert!(record.usage.measurements.is_empty());
    let mut next_request = f.start(&unattached, "invented-vendor");
    next_request.call_id = "unrecorded-call".into();
    assert_eq!(
        f.calls
            .started("reader", next_request)
            .await
            .unwrap_err()
            .code,
        "vendor_call_mismatch"
    );
    assert_eq!(f.adapter.attaches.load(Ordering::SeqCst), 1);
    assert_eq!(f.adapter.hangups.load(Ordering::SeqCst), 0);
    assert_eq!(
        *RealtimeStore::new(f.calls.inputs.store.clone())
            .token_reference_key(&[0; 32])
            .unwrap()
            .as_bytes(),
        old_key
    );
    f.calls.recover().await.unwrap();
    f.calls.settled();
    assert_eq!(f.calls.started("reader", request).await.unwrap(), expected);
    assert_eq!(
        f.calls.ended("reader", f.end()).await.unwrap().status,
        CallStatus::Ended
    );
    assert_eq!(
        Reference::decode(&token.token_ref, &f.calls.key)
            .unwrap()
            .fingerprint,
        format!("{:x}", Sha256::digest(token.token.as_bytes()))
    );
    until(|| f.adapter.hangups.load(Ordering::SeqCst) == 1).await;
    f.calls.shutdown().await;
}

#[tokio::test]
async fn speech_pauses_silence_and_each_activity_restarts_sixty_seconds() {
    let f = Fixture::new();
    f.attach().await;
    f.set(60000);
    f.updates.send(CallUpdate::TranscriptionActivity).unwrap();
    tokio::time::sleep(Duration::from_millis(120)).await;
    f.set(119000);
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert!(!f.row().terminal);
    f.updates.send(CallUpdate::SpeechStarted).unwrap();
    tokio::time::sleep(Duration::from_millis(120)).await;
    f.set(180000);
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert!(!f.row().terminal);
    f.updates.send(CallUpdate::SpeechStopped).unwrap();
    tokio::time::sleep(Duration::from_millis(120)).await;
    f.set(240000);
    until(|| {
        f.row().terminal && f.releases() == 1 && f.adapter.hangups.load(Ordering::SeqCst) == 1
    })
    .await;
    assert!(f.row().usage.measurements.is_empty());
    f.calls.ended("reader", f.end()).await.unwrap();
    assert_eq!(f.releases(), 1);
    f.calls.shutdown().await;
}

fn usage() -> CallUpdate {
    use cortexkit_role_media::usage::{Measure, Measurement, MeasurementRole, Source, Unit};
    CallUpdate::Usage(vec![Measurement::new(
        MeasurementRole::InputAudio,
        Unit::Second,
        "1.25".into(),
        Measure::Billed,
        Source::VendorReply,
    )])
}

#[tokio::test]
async fn ending_reads_only_items_already_open_and_commits_usage_before_answering() {
    let f = Fixture::new();
    f.attach().await;
    f.updates
        .send(CallUpdate::ItemOpened("invented-item".into()))
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let ending = {
        let service = f.calls.clone();
        let end = f.end();
        tokio::spawn(async move { service.ended("reader", end).await })
    };
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(!ending.is_finished());
    assert_eq!(f.releases(), 0);
    f.updates
        .send(CallUpdate::ItemOpened("invented-new-item".into()))
        .unwrap();
    f.updates.send(usage()).unwrap();
    f.updates
        .send(CallUpdate::ItemClosed("invented-item".into()))
        .unwrap();
    tokio::time::timeout(Duration::from_millis(300), ending)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(f.row().usage.measurements[0].quantity, "1.25");
    assert_eq!(f.row().usage.provider, "openai");
    assert_eq!(f.row().usage.model, "gpt-live-transcribe");
    until(|| f.releases() == 1).await;
    let count: i64 = f
        .calls
        .inputs
        .store
        .lock()
        .unwrap()
        .connection()
        .query_row("SELECT count(*) FROM usage_entries", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count, 1);
    f.calls.shutdown().await;
}

#[tokio::test]
async fn read_stops_at_five_seconds_and_no_open_item_ends_at_once() {
    let f = Fixture::new();
    f.attach().await;
    f.updates
        .send(CallUpdate::ItemOpened("invented-item".into()))
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let started = tokio::time::Instant::now();
    f.calls.ended("reader", f.end()).await.unwrap();
    assert!(started.elapsed() >= Duration::from_secs(5));
    assert!(started.elapsed() < Duration::from_secs(6));
    assert!(f.row().usage.measurements.is_empty());
    assert!(
        f.updates.send(usage()).is_err(),
        "a later frame cannot change the committed total"
    );
    f.calls.shutdown().await;
}

#[tokio::test]
async fn failed_end_write_retries_without_duplicate_hangup_or_release() {
    let f = Fixture::new();
    f.attach().await;
    f.sql("CREATE TRIGGER fail_end BEFORE INSERT ON usage_entries BEGIN SELECT RAISE(FAIL, 'invented failure'); END;");
    f.updates.send(usage()).unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    f.set(999999999);
    until(|| f.row().admission_released && f.adapter.hangups.load(Ordering::SeqCst) == 1).await;
    assert!(!f.row().terminal);
    assert_eq!(
        f.calls.ended("reader", f.end()).await.unwrap_err().code,
        "storage_unavailable"
    );
    f.sql("DROP TRIGGER fail_end;");
    until(|| f.row().terminal && !f.row().cleanup_pending).await;
    assert_eq!(f.row().usage.measurements[0].quantity, "1.25");
    assert_eq!(f.releases(), 1);
    assert_eq!(f.adapter.hangups.load(Ordering::SeqCst), 1);
    assert_eq!(
        f.calls.ended("reader", f.end()).await.unwrap().status,
        CallStatus::Ended
    );
    f.calls.shutdown().await;
}

#[tokio::test]
async fn hanging_hangup_or_vault_never_delays_answer_release_or_restart_ready() {
    for vault in [false, true] {
        let f = Fixture::new();
        f.attach().await;
        if vault {
            f.peers.block_vault.store(true, Ordering::SeqCst);
        } else {
            f.adapter.hang.store(true, Ordering::SeqCst);
        }
        tokio::time::timeout(Duration::from_millis(200), f.calls.ended("reader", f.end()))
            .await
            .unwrap()
            .unwrap();
        until(|| f.releases() == 1).await;
        assert_eq!(f.lane.in_use(), 0);
        assert!(f.row().cleanup_pending);
        f.calls.shutdown().await;
        tokio::time::timeout(Duration::from_millis(200), f.calls.recover())
            .await
            .unwrap()
            .unwrap();
        f.calls.settled();
        assert!(f.row().cleanup_pending);
        until(|| !f.row().cleanup_pending).await;
        assert_eq!(
            f.releases(),
            1,
            "an acknowledged release survives pending hangup cleanup"
        );
        f.calls.shutdown().await;
    }
}

#[tokio::test]
async fn watch_and_replays_are_principal_scoped_and_connection_close_ends_once() {
    let f = Fixture::new();
    let (_, start) = f.attach().await;
    let mut watch = f
        .calls
        .watch("reader", WatchRequest::new("invented-call".into()))
        .unwrap();
    assert_eq!(watch.initial.event_type, WatchType::Started);
    assert!(
        matches!(f.calls.watch("stranger", WatchRequest::new("invented-call".into())), Err(error) if error.code == "unknown_call")
    );
    f.updates.send(CallUpdate::Finished(None)).unwrap();
    assert_eq!(
        watch.events.recv().await.unwrap().event_type,
        WatchType::Ended
    );
    until(|| f.releases() == 1).await;
    assert_eq!(
        f.calls
            .started("reader", start.clone())
            .await
            .unwrap()
            .vendor_session_id,
        start.vendor_session_id
    );
    let mut different = start;
    different.vendor_session_id = "another-invented-call".into();
    assert_eq!(
        f.calls.started("reader", different).await.unwrap_err().code,
        "call_id_reuse"
    );
    f.calls.shutdown().await;
}

#[tokio::test]
async fn expiry_during_vault_read_sends_no_mint_or_attach_request() {
    let f = Fixture::new();
    f.peers.advance_on_read.store(71000, Ordering::SeqCst);
    assert_eq!(
        f.calls
            .token("reader", f.request(), &f.lane)
            .await
            .unwrap_err()
            .code,
        "admission_lapsed"
    );
    assert!(f.adapter.headers.lock().unwrap().is_empty());
    assert_eq!(f.releases(), 1);
    f.calls.shutdown().await;
    let f = Fixture::new();
    let token = f.mint().await;
    f.peers.advance_on_read.store(71000, Ordering::SeqCst);
    assert_eq!(
        f.calls
            .started("reader", f.start(&token, "invented-vendor"))
            .await
            .unwrap_err()
            .code,
        "vendor_call_mismatch"
    );
    assert_eq!(f.adapter.attaches.load(Ordering::SeqCst), 0);
    until(|| f.calls.tokens.lock().unwrap().is_empty()).await;
    assert_eq!(
        f.releases(),
        0,
        "an unconfirmed token admission lapses at routing"
    );
    let reads = f.peers.reads.load(Ordering::SeqCst);
    assert_eq!(
        f.calls
            .started("reader", f.start(&token, "invented-vendor"))
            .await
            .unwrap_err()
            .code,
        "token_call_mismatch"
    );
    assert_eq!(f.peers.reads.load(Ordering::SeqCst), reads);
    f.calls.shutdown().await;
}

#[tokio::test]
async fn token_and_context_admit_identical_readers_and_registered_agents() {
    use colliculus_core::context::{
        ContextConfig, ContextInputError, ContextInputs, ContextService, HeadSession,
        PackContextService, RegisteredAgent, RegisteredNames, Summary,
    };
    use cortexkit_role_media::bias::{ContextRequest, PackPurpose};
    struct Directory(AtomicUsize);
    #[async_trait]
    impl ContextInputs for Directory {
        async fn registered_names(&self) -> Result<RegisteredNames, ContextInputError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(RegisteredNames {
                agents: vec![RegisteredAgent {
                    agent_id: "invented-agent".into(),
                    display_name: "Invented Agent".into(),
                    workspace_id: None,
                }],
                ..RegisteredNames::default()
            })
        }
        async fn locate_head(&self, _: &str) -> Result<Option<HeadSession>, ContextInputError> {
            Ok(None)
        }
        async fn summaries(
            &self,
            _: &HeadSession,
            _: u64,
            _: Option<u32>,
        ) -> Result<Vec<Summary>, ContextInputError> {
            Ok(vec![])
        }
        async fn recent(
            &self,
            _: &HeadSession,
            _: u64,
        ) -> Result<colliculus_core::context::RecentLines, ContextInputError> {
            Err(ContextInputError::Unavailable)
        }
        async fn board(
            &self,
            _: &str,
            _: &str,
        ) -> Result<colliculus_core::context::Board, ContextInputError> {
            Err(ContextInputError::Unavailable)
        }
        async fn memories(
            &self,
            _: &HeadSession,
            _: &str,
            _: u64,
        ) -> Result<Vec<String>, ContextInputError> {
            Ok(vec![])
        }
    }
    let f = Fixture::new();
    let directory = Arc::new(Directory(AtomicUsize::new(0)));
    let context = PackContextService::new(
        directory.clone(),
        f.peers.now.clone(),
        ContextConfig::default(),
    );
    let checks = super::super::DirectoryTokenChecks::new(
        directory.clone(),
        RealtimeStore::new(f.calls.inputs.store.clone()),
    );
    for (principal, agent, accepted) in [
        ("reserved:callosum", "invented-agent", true),
        ("operator_app:alfonso-desktop", "invented-agent", true),
        ("direct", "invented-agent", false),
        ("reserved:callosum", "unknown-agent", false),
    ] {
        let before = directory.0.load(Ordering::SeqCst);
        let pack = context
            .for_agent(
                principal,
                ContextRequest::new(agent.into(), PackPurpose::Front),
            )
            .await;
        let mut request = f.request();
        request.agent_id = agent.into();
        let token = super::super::check_token(&checks, principal, &request).await;
        assert_eq!(pack.is_ok(), accepted);
        assert_eq!(token.is_ok(), accepted);
        if !accepted {
            assert_eq!(pack.unwrap_err().code, token.unwrap_err().code);
        }
        if principal == "direct" {
            assert_eq!(directory.0.load(Ordering::SeqCst), before);
        }
    }
    f.calls.shutdown().await;
}

#[tokio::test]
async fn shutdown_joins_cleanup_spawned_as_a_worker_is_aborted() {
    struct CleanupOnDrop(Arc<Calls>);
    impl Drop for CleanupOnDrop {
        fn drop(&mut self) {
            self.0.spawn(std::future::pending());
        }
    }
    let f = Fixture::new();
    let service = f.calls.clone();
    let (send, receive) = oneshot::channel();
    f.calls.spawn(async move {
        let _cleanup = CleanupOnDrop(service);
        let _ = send.send(());
        std::future::pending::<()>().await;
    });
    receive.await.unwrap();
    f.calls.shutdown().await;
    assert!(f.calls.tasks.lock().unwrap().is_empty());
}
