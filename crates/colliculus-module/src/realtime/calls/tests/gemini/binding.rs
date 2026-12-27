use super::super::*;
use crate::{
    budget::tests::Fake as BudgetFake,
    context::DirectoryInputs,
    peers::fake::{RecordingContextInputs, RunnerFake, RunnerReply},
};
use colliculus_core::{
    budget::{Attribution, Budget, LiveHold},
    context::HeadSession,
    realtime::{call_record_id, GeminiBinding, GeminiPendingEnd, GeminiSetup},
};
use colliculus_engines::gemini_live::{MintedPass, PhoneSecret, RevokeId, MODEL};
use cortexkit_role_budget::Verdict;

const PRINCIPAL: &str = "invented-reader";
const CALL: &str = "invented-call";
const CREDENTIAL: &str = "original-credential";
const HOLD: &str = "original-hold";
pub(super) const BASE: &str = "https://127.0.0.1/v1beta";
pub(super) const INTERACTION: &str = "invented-interaction";

pub(super) struct CleanupFixture {
    pub f: Fixture,
    pub budget: Arc<BudgetFake>,
    pub runner: RunnerFake,
    pub vault_ids: Arc<Mutex<Vec<String>>>,
    pub vault_locked: Arc<AtomicBool>,
}

struct RecordedVault {
    ids: Arc<Mutex<Vec<String>>>,
    locked: Arc<AtomicBool>,
}

#[async_trait]
impl VaultService for RecordedVault {
    async fn get_scoped(&self, id: &str) -> Result<ScopedCredential, Refusal> {
        self.ids.lock().unwrap().push(id.into());
        assert_eq!(id, CREDENTIAL, "cleanup must not use the current default");
        if self.locked.load(Ordering::SeqCst) {
            return Err(unavailable());
        }
        Ok(ScopedCredential {
            credential: cortexkit_claustrum_client::ResolvedCredential::new(
                vec![],
                "1".into(),
                None,
            ),
            descriptor: KeyDescriptor {
                hosts: Some(vec!["127.0.0.1".into()]),
                auth: Some(AuthDescriptor {
                    header: "X-Invented-Original".into(),
                    scheme: AuthScheme::Bearer,
                }),
                invalid_key: None,
            },
        })
    }
}

impl CleanupFixture {
    pub fn new() -> Self {
        let budget = BudgetFake::new([Verdict::allow_with_hold(HOLD, 200_000)]);
        let mut f = Fixture::with_budget(BASE, budget.client());
        f.lane = Lane::new(1.try_into().unwrap());
        let runner = RunnerFake::new();
        runner.script(
            "session.fork_end",
            vec![RunnerReply::Refused(json!({"code":"unknown_fork"}))],
        );
        let context_inputs = Arc::new(RecordingContextInputs::new());
        let directory = Arc::new(DirectoryInputs::new(context_inputs.clone()));
        let calls = Arc::get_mut(&mut f.calls).unwrap();
        let context = Arc::new(crate::context::with_directory(
            directory.clone(),
            f.peers.now.clone(),
            &calls.inputs.config,
        ));
        let vault_ids = Arc::new(Mutex::new(Vec::new()));
        let vault_locked = Arc::new(AtomicBool::new(false));
        calls.inputs.vault = Arc::new(RecordedVault {
            ids: vault_ids.clone(),
            locked: vault_locked.clone(),
        });
        let peers = f.peers.clone();
        let transport = runner.clone();
        calls.front = Some(VoiceFrontInputs {
            call_delivery: None,
            directory,
            context,
            leases: context_inputs,
            runner: Arc::new(move |target| {
                assert_eq!(target.session, "original-head");
                assert_eq!(peers.finish.acknowledged.load(Ordering::SeqCst), 1);
                transport.client(Duration::from_secs(1))
            }),
            notice_display: Arc::new(display()),
        });
        Self {
            f,
            budget,
            runner,
            vault_ids,
            vault_locked,
        }
    }

    pub fn restart(&self) -> Arc<Calls> {
        let calls = &self.f.calls;
        let i = &calls.inputs;
        Arc::new(
            Calls::new(StreamInputs {
                store: i.store.clone(),
                clock: i.clock.clone(),
                routing: i.routing.clone(),
                vault: i.vault.clone(),
                catalog: i.catalog.clone(),
                declared: i.declared.clone(),
                rows: i.rows.clone(),
                config: i.config.clone(),
            })
            .unwrap()
            .with_voice_front(calls.front.clone())
            .with_budget(self.budget.client()),
        )
    }

    pub fn pending(&self, hold_id: Option<colliculus_core::budget::Hold>) -> Record {
        let admission: AccountForAnswer = serde_json::from_value(json!({
            "admission":{"id":"original-admission","state":"active"},
            "account":{"provider":"google","account_id":"original-account","credential_id":CREDENTIAL,"method":"api_key"},
            "pin":{"id":"original-pin","generation":1,"affinity_expires_at_ms":120_000,"admission_valid_until_ms":60_200,"lease_valid_until_ms":120_000,"mode":"admit"},
            "reason":{"code":"headroom","decision_id":"original-decision","policy_version":"1","quota_age_band":"fresh"}
        })).unwrap();
        let mut usage = UsageRecord::new(
            call_record_id(PRINCIPAL, CALL, "google", MODEL),
            PRINCIPAL.into(),
            "google".into(),
            MODEL.into(),
            ChargeBasis::Vendor,
            UsageStatus::Cancelled,
        )
        .with_call_id(CALL.into())
        .with_decision_id("original-decision".into())
        .with_credential_ref(CREDENTIAL.into());
        usage.started_at_ms = self.f.calls.now();
        self.f
            .calls
            .store
            .begin_gemini(
                usage,
                admission,
                BASE.into(),
                GeminiSetup {
                    agent_id: "original-agent".into(),
                    purpose: RealtimePurpose::VoiceFront,
                    hold_id,
                    fork: ForkRecord {
                        fork_id: "original-fork".into(),
                        target: HeadSession {
                            runner_module: "original-runner".into(),
                            harness: "invented-harness".into(),
                            session: "original-head".into(),
                            residence_epoch: 7,
                        },
                    },
                },
            )
            .unwrap()
    }

    pub fn row(&self) -> Record {
        self.f
            .calls
            .store
            .gemini_binding(PRINCIPAL, CALL)
            .unwrap()
            .unwrap()
    }

    pub fn interaction(&self, record: &Record) -> Record {
        self.f
            .calls
            .store
            .record_gemini_interaction(
                &record.usage.record_id,
                INTERACTION.into(),
                self.f.calls.now(),
            )
            .unwrap()
    }

    fn usage_count(&self) -> i64 {
        self.f
            .calls
            .inputs
            .store
            .lock()
            .unwrap()
            .connection()
            .query_row("SELECT count(*) FROM usage_entries", [], |row| row.get(0))
            .unwrap()
    }
}

pub(super) fn binding(record: &Record) -> &GeminiBinding {
    let Work::Gemini(binding) = &record.work else {
        panic!("expected a Gemini binding");
    };
    binding
}

pub(super) fn mint(
    f: &CleanupFixture,
    record: &Record,
    marker: &str,
    phone: u64,
    vendor: u64,
) -> Record {
    let minted = MintedPass {
        pass: PhoneSecret::new("phone-value-not-for-storage".into()),
        connect_url: PhoneSecret::new("connection-address-not-for-storage".into()),
        revoke_id: RevokeId::from_suffix(&marker.repeat(64)).unwrap(),
        expires_at_ms: phone,
        vendor_expires_at_ms: vendor,
    };
    f.f.calls
        .persist_gemini_pass(&record.usage.record_id, &minted)
        .unwrap()
}

#[tokio::test]
async fn gemini_pending_end_is_atomic_and_uses_vendor_pass_expiry() {
    let f = CleanupFixture::new();
    let calls = &f.f.calls;
    let pending = f.pending(Some(colliculus_core::budget::Hold::legacy(HOLD)));
    let id = &pending.usage.record_id;
    assert!(binding(&f.row()).interaction_id.is_none());
    assert!(calls
        .store
        .gemini_binding("other-reader", CALL)
        .unwrap()
        .is_none());
    assert!(calls.store.retired_call(PRINCIPAL, CALL).unwrap().is_none());
    let known = f.interaction(&pending);
    mint(&f, &known, "a", 1_800, 2_000);
    f.f.set(1_800);
    let two = mint(&f, &known, "b", 2_500, 3_000);
    assert_eq!(binding(&two).passes.len(), 2);
    assert!(!format!("{two:?}").contains(&"a".repeat(64)));
    let serialized = serde_json::to_value(f.row()).unwrap();
    let serialized = serialized.to_string();
    assert!(!serialized.contains("phone-value-not-for-storage"));
    assert!(!serialized.contains("connection-address-not-for-storage"));

    f.f.set(2_000);
    let trimmed = mint(&f, &known, "c", 3_200, 4_000);
    assert_eq!(
        binding(&trimmed)
            .passes
            .iter()
            .map(|pass| pass.vendor_expires_at_ms)
            .collect::<Vec<_>>(),
        [3_000, 4_000]
    );

    f.f.set(3_000);
    f.f.sql("CREATE TRIGGER fail_binding_end BEFORE UPDATE ON realtime_records BEGIN SELECT RAISE(FAIL, 'invented failure'); END;");
    let mut permit = Some(f.f.lane.acquire().unwrap());
    assert!(calls
        .end_gemini_pending(
            id,
            GeminiPendingEnd::CallEnded,
            None,
            &mut permit,
            None,
            None
        )
        .is_err());
    assert_eq!(f.f.lane.in_use(), 1);
    assert!(!f.row().terminal);
    assert!(calls
        .store
        .call_ended_answer(PRINCIPAL, CALL)
        .unwrap()
        .is_none());
    f.f.sql("DROP TRIGGER fail_binding_end;");

    let ended = calls
        .store
        .end_pending_gemini(id, GeminiPendingEnd::CallEnded, None, calls.now())
        .unwrap()
        .unwrap();
    let work = binding(&ended);
    assert!(ended.terminal && ended.cleanup_pending && work.slot_pending);
    assert_eq!(work.end_reason, Some(GeminiPendingEnd::CallEnded));
    assert_eq!(
        work.hold_id.as_ref().map(|hold| hold.id.as_str()),
        Some(HOLD)
    );
    assert_eq!(work.cancel.unwrap().window_start_ms, 3_000);
    assert_eq!(work.passes.len(), 1);
    assert_eq!(work.passes[0].vendor_expires_at_ms, 4_000);
    assert!(!ended.admission_released && !ended.admission_served);
    assert_eq!(ended.forks, pending.forks);
    assert!(calls
        .store
        .call_ended_answer(PRINCIPAL, CALL)
        .unwrap()
        .is_some());
    assert!(calls
        .store
        .end_pending_gemini(id, GeminiPendingEnd::ModuleRestarted, None, 3_100)
        .unwrap()
        .is_none());
    assert_eq!(calls.store.recover(3_100).unwrap(), [ended]);
    assert_eq!(f.usage_count(), 0);
}

#[tokio::test]
async fn gemini_restart_returns_pending_binding_and_releases_recorded_resources() {
    let f = CleanupFixture::new();
    let pending = f.interaction(&f.pending(Some(colliculus_core::budget::Hold::legacy(HOLD))));
    mint(&f, &pending, "a", 59_100, 60_000);
    let expected = mint(&f, &pending, "b", 60_200, 61_000);
    f.f.set(59_500);
    let calls = f.restart();
    let recovered = calls.store.recover(calls.now()).unwrap();
    assert_eq!(recovered, [expected]);
    assert!(!f.row().terminal);
    assert_eq!(f.usage_count(), 0);

    let engine = Arc::new(super::cancel::Vendor::new(f.f.peers.now.clone()));
    calls
        .recover_gemini_pending(recovered.into_iter().next().unwrap(), Some(engine.clone()))
        .unwrap();
    until(|| !f.row().cleanup_pending).await;
    assert_eq!(
        binding(&f.row()).end_reason,
        Some(GeminiPendingEnd::ModuleRestarted)
    );
    assert!(binding(&f.row()).passes.is_empty());
    assert_eq!(engine.revokes.lock().unwrap().as_slice(), [b'a', b'b']);
    assert_eq!(f.vault_ids.lock().unwrap().as_slice(), [CREDENTIAL; 3]);
    assert_eq!(f.budget.releases.lock().unwrap().as_slice(), [HOLD]);
    assert_eq!(f.f.releases(), 1);
    let forks = f.runner.calls();
    assert_eq!(forks.len(), 1);
    assert_eq!(forks[0].params["fork_id"], "original-fork");
    assert_eq!(f.usage_count(), 0);
    calls.shutdown().await;
    assert!(f.restart().store.recover(calls.now()).unwrap().is_empty());
}

#[tokio::test]
async fn gemini_late_create_keeps_original_end_anchor_and_does_not_reopen_duties() {
    let f = CleanupFixture::new();
    let pending = f.pending(None);
    f.f.set(2_000);
    let calls = &f.f.calls;
    calls
        .end_gemini_pending(
            &pending.usage.record_id,
            GeminiPendingEnd::CallEnded,
            None,
            &mut None,
            None,
            None,
        )
        .unwrap();
    until(|| !f.row().cleanup_pending).await;
    f.f.set(32_000);
    let late = f.interaction(&pending);
    assert_eq!(binding(&late).cancel.unwrap().window_start_ms, 2_000);
    assert_eq!(binding(&late).end_reason, Some(GeminiPendingEnd::CallEnded));
    assert!(late.admission_released && late.forks.is_empty());
    let engine = Arc::new(super::cancel::Vendor::new(f.f.peers.now.clone()));
    calls.spawn_gemini_cancel(&late, engine);
    until(|| !f.row().cleanup_pending).await;
    f.interaction(&pending);
    assert!(!f.row().cleanup_pending);
    assert_eq!(f.f.releases(), 1);
    assert_eq!(f.runner.calls().len(), 1);
    calls.shutdown().await;
}

#[tokio::test]
async fn gemini_transferred_hold_extends_without_releasing_on_its_own() {
    let owner = BudgetFake::new([
        Verdict::allow_with_hold("durable-hold", 60_000),
        Verdict::allow_with_hold("durable-hold", 120_000),
        Verdict::allow_with_hold("durable-drop-hold", 60_000),
        Verdict::allow_with_hold("drop-owned-hold", 60_000),
    ]);
    let budget: Budget = owner.client();
    let reserve = |id: &str| {
        LiveHold::start(
            &budget,
            Attribution::default().request(id.into(), Some(10), None),
            false,
        )
    };
    let mut hold = reserve("durable-request").await.unwrap();
    assert_eq!(
        hold.take_hold(),
        Some(colliculus_core::budget::Hold::legacy("durable-hold"))
    );
    hold.admitted(0);
    hold.extend(30_000).await.unwrap();
    assert_eq!(
        owner.requests.lock().unwrap()[1].hold_id.as_deref(),
        Some("durable-hold")
    );
    assert!(hold.take_hold().is_none());
    hold.release().await;
    let mut transferred = reserve("durable-drop-request").await.unwrap();
    assert_eq!(
        transferred.take_hold(),
        Some(colliculus_core::budget::Hold::legacy("durable-drop-hold"))
    );
    drop(transferred);
    drop(reserve("drop-owned-request").await.unwrap());
    until(|| {
        owner
            .releases
            .lock()
            .unwrap()
            .contains(&"drop-owned-hold".to_owned())
    })
    .await;
    assert_eq!(
        owner.releases.lock().unwrap().as_slice(),
        ["drop-owned-hold"]
    );
}
