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
use colliculus_engines::engine::{AuthDescriptor, AuthScheme, EngineFailure, KeyDescriptor};
use cortexkit_role_media::bias::{MediaPrivacy, PrivacyRule};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

mod call_fork;
mod gemini;
mod openai_live;
mod quick_question;
mod recover;
mod retired;

struct TestClock(AtomicU64);
impl Clock for TestClock {
    fn now_ms(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}
type Hook = Box<dyn Fn() + Send>;

struct HeldVault {
    vault: Arc<dyn VaultService>,
    first: AtomicBool,
    entered: tokio::sync::Notify,
    resume: tokio::sync::Notify,
}

impl HeldVault {
    fn install(calls: &mut Arc<Calls>) -> Arc<Self> {
        let calls = Arc::get_mut(calls).unwrap();
        let held = Arc::new(Self {
            vault: calls.inputs.vault.clone(),
            first: AtomicBool::new(true),
            entered: Default::default(),
            resume: Default::default(),
        });
        calls.inputs.vault = held.clone();
        held
    }
}

#[async_trait]
impl VaultService for HeldVault {
    async fn get_scoped(&self, id: &str) -> Result<ScopedCredential, Refusal> {
        if self.first.swap(false, Ordering::SeqCst) {
            self.entered.notify_one();
            self.resume.notified().await;
        }
        self.vault.get_scoped(id).await
    }
}

/// A display server that stores the first sixteen records it gets.
fn display() -> crate::peers::fake::RunnerFake {
    let display = crate::peers::fake::RunnerFake::new();
    let stored = || crate::peers::fake::RunnerReply::Raw(br#"{"result":"stored"}"#.to_vec());
    display.script("display.write", (0..16).map(|_| stored()).collect());
    display
}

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
struct Fixture {
    calls: Arc<Calls>,
    lane: Lane,
    peers: Arc<Peers>,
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
            .find(|row| row.engine.model == colliculus_engines::openai_live::MODEL)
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
        let calls = Arc::new(
            Calls::new(StreamInputs {
                store: store.clone(),
                clock: clock.clone(),
                routing: peers.clone(),
                vault: peers.clone(),
                catalog: Arc::new(CatalogService::new(
                    store,
                    Arc::new(crate::catalog::fake::RecordingCatalog::default()),
                    crate::catalog::fake::ScriptedTrust::verified(),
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
        Self {
            calls,
            lane: Lane::new(std::num::NonZeroUsize::new(4).unwrap()),
            peers,
        }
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
    fn end(&self) -> CallEndedRequest {
        CallEndedRequest::new("invented-call".into())
    }
}
/// The request handler over a fixture's calls, admitting `reader`.
async fn serve(
    calls: &Arc<Calls>,
    routing: &cortexkit_role_media_conformance::peers::RecordingRoutingPeer,
    lane: &Lane,
    reader: &str,
    ttl_ms: u64,
) -> crate::service::Handler {
    use crate::service::{assemble, AssemblyInputs, Handler};
    let i = &calls.inputs;
    let front = calls.front.as_ref().unwrap();
    let facts: Vec<_> = i.rows.iter().map(|row| row.engine.clone()).collect();
    let mut services = assemble(AssemblyInputs {
        store: i.store.clone(),
        clock: i.clock.clone(),
        routing: Arc::new(crate::peers::fake::RoutingPeerFake::new(routing.clone()).client()),
        vault: i.vault.clone(),
        inventory: Default::default(),
        context: front.context.clone(),
        engines: Default::default(),
        stream_engines: None,
        voice_front: None,
        rows: i.rows.clone(),
        catalog: i.catalog.clone(),
        facts: facts.clone(),
        config: i.config.clone(),
    })
    .unwrap();
    services.calls = Some(calls.clone());
    let mut catalog = crate::describe::EngineCatalog::from_engines(facts);
    catalog.facts.token_max_ttl_ms = Some(ttl_ms);
    let handler = Handler::with_realtime(
        services,
        catalog,
        lane.clone(),
        Arc::new(
            super::super::DirectoryTokenChecks::new(
                front.directory.clone(),
                RealtimeStore::new(i.store.clone()),
            )
            .with_test_readers(vec![reader.into()]),
        ),
    );
    handler.recover().await.unwrap();
    handler
}
/// The agent's head sessions in tests of a call that outlives one: the first is
/// the one the fixtures start in.
const HEADS: [&str; 2] = ["invented-head", "moved-head"];
fn located(session: &str) -> Result<Value, crate::peers::PeerError> {
    Ok(json!({"result": {
        "runner_module": "invented-runner", "harness": "invented-harness",
        "session": session, "residence_epoch": 1
    }}))
}
/// Gives each of [`HEADS`] a runner of its own.
fn two_heads(calls: &mut Arc<Calls>, runners: [&crate::peers::fake::RunnerFake; 2]) {
    let runners = runners.map(Clone::clone);
    let front = Arc::get_mut(calls).unwrap().front.as_mut().unwrap();
    front.runner = Arc::new(move |head| {
        let runner = HEADS.iter().position(|session| *session == head.session);
        runners[runner.unwrap()].client(Duration::from_secs(30))
    });
}
/// The parameters of each `method` a runner was called with.
fn runner_calls(runner: &crate::peers::fake::RunnerFake, method: &str) -> Vec<Value> {
    let calls = runner.calls().into_iter();
    calls
        .filter(|call| call.method == method)
        .map(|call| call.params)
        .collect()
}
/// The forks a runner was asked to do `method` with.
fn fork_ids(runner: &crate::peers::fake::RunnerFake, method: &str) -> Vec<String> {
    let calls = runner_calls(runner, method).into_iter();
    calls
        .map(|params| params["fork_id"].as_str().unwrap().to_owned())
        .collect()
}
/// Set or remove the person's rule for a kind of media.
fn choose(calls: &Calls, kind: Kind, media: Option<MediaPrivacy>) {
    calls
        .privacy
        .set(kind, media.map(|media| PrivacyRule::new(media, false)));
}
/// Some callers have this refusal as the app gets it, which adds the cause.
fn stays_on_devices(error: &Refusal) {
    let mut error = serde_json::to_value(error).unwrap();
    if let Some(causes) = error["detail"].as_object_mut().unwrap().remove("causes") {
        assert_eq!(causes[0]["code"], "stays_on_devices");
    }
    assert_eq!(
        error,
        json!({"code":"privacy_local_only",
            "message":"Your privacy settings keep this on your devices, so it was not sent to an online service",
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
        let request = TokenRequest::new(
            "invented-call".into(),
            agent.into(),
            RealtimePurpose::VoiceFront,
            colliculus_engines::openai_live::MODEL.into(),
            "invented-decision".into(),
        );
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
