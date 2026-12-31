use super::*;
use async_trait::async_trait;
use colliculus_core::{
    clock::{Clock, SystemClock},
    context::ContextService,
    jobs::JobService,
    objects::{ObjectService, UploadAppendHead},
    routing::RoutingService,
    usage::UsageService,
};
use cortexkit_role_media::{bias::*, jobs::*, objects::*, usage::*};
use cortexkit_role_routing::describe::RoleDescribe;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use subc_client_rs::{HealthStatus, ModuleHandler};

mod bus_health;
#[cfg(feature = "test-fakes")]
mod failure_causes;
mod peer_contracts;
mod realtime;
mod settings;

#[cfg(feature = "test-fakes")]
#[tokio::test]
async fn queued_cancel_finishes_admission_before_answer_and_never_renews_or_records() {
    use crate::{
        config::Config,
        peers::fake::{RecordingVault, RoutingPeerFake},
        vault::ScopedVault,
    };
    use colliculus_core::{clock::Clock, context::StubContext, store::Store};
    use colliculus_engines::engine::fake::ScriptedEngine;
    use cortexkit_role_media::describe::{Engine, Kind, LatencyClass};
    use cortexkit_role_media_conformance::peers::RecordingRoutingPeer;
    struct PeerClock(RecordingRoutingPeer);
    impl Clock for PeerClock {
        fn now_ms(&self) -> u64 {
            self.0.now_ms()
        }
    }
    let mut store = Store::in_memory().unwrap();
    migrate(&mut store).unwrap();
    let peer = RecordingRoutingPeer::new();
    let vault = Arc::new(RecordingVault::new());
    let (rows, bases) = colliculus_engines::rows::synthetic_inventory(&[Engine::new(
        Kind::Image,
        "fixture".into(),
        "image".into(),
        false,
        vec!["image/png".into()],
        LatencyClass::Batch,
    )]);
    let store = Arc::new(Mutex::new(store));
    let catalog = fake::synthetic_catalog(store.clone(), &rows, bases.as_ref());
    let services = assemble(AssemblyInputs {
        voice_front: None,
        stream_engines: None,
        store,
        clock: Arc::new(PeerClock(peer.clone())),
        routing: Arc::new(RoutingPeerFake::new(peer.clone()).client()),
        vault: Arc::new(ScopedVault::new(vault.clone())),
        inventory: fake::synthetic_inventory(&vault, &rows).await,
        context: Arc::new(StubContext),
        engines: [(
            (Kind::Image, "fixture".into(), "image".into()),
            Arc::new(ScriptedEngine::new()) as Arc<dyn colliculus_engines::engine::Engine>,
        )]
        .into(),
        rows,
        catalog,
        facts: vec![Engine::new(
            Kind::Image,
            "fixture".into(),
            "image".into(),
            false,
            vec!["image/png".into()],
            LatencyClass::Batch,
        )
        .with_sizes(vec!["small".into()])],
        config: Config::default(),
    })
    .unwrap();
    services.routing.role_describe().await.unwrap();
    services.jobs.startup().await.unwrap();
    services.usage.startup().await.unwrap();
    services.routing.startup().await.unwrap();
    services
        .jobs
        .set_model_available("image", false)
        .await
        .unwrap();
    let id = services
        .jobs
        .submit(
            "alice",
            SubmitRequest::new(
                "queued".into(),
                Kind::Image,
                JobInput::Image(ImageInput::new("shape".into()).with_size("small".into())),
                "image".into(),
            )
            .with_decision_id("fixture-decision".into()),
        )
        .await
        .unwrap()
        .job_id;
    let cancelled = services
        .jobs
        .cancel("alice", CancelRequest::new(id.clone()))
        .await
        .unwrap();
    assert_eq!(cancelled.status, JobStatus::Cancelled);
    let calls = peer.calls();
    let observations: Vec<_> = calls
        .iter()
        .filter(|(method, _)| method == "route.account_observe")
        .map(|(_, value)| value)
        .collect();
    assert_eq!(observations.len(), 1);
    assert_eq!(observations[0]["kind"], "run_finished");
    assert_eq!(observations[0]["admission_id"], format!("{id}/1"));
    peer.advance_clock(1_500);
    services.routing.fire_timer(1_500).await.unwrap();
    services.routing.settle().await.unwrap();
    assert_eq!(peer.calls(), calls);
    assert_eq!(vault.calls(), [crate::peers::fake::VaultCall::List]);
    assert_eq!(
        services
            .usage
            .read("reader", UsageReadRequest::new(100))
            .await
            .unwrap_err()
            .code,
        "feed_not_admitted"
    );
    assert!(services
        .usage
        .read("reserved:astrocyte", UsageReadRequest::new(100))
        .await
        .unwrap()
        .entries
        .is_empty());
    services.jobs.shutdown().await.unwrap();
}

#[derive(Default)]
struct Recording {
    calls: Mutex<Vec<String>>,
    requests: Mutex<Vec<(String, Value)>>,
    payload: Mutex<Vec<u8>>,
    block_job: tokio::sync::Mutex<()>,
    job_entered: tokio::sync::Notify,
    fail_at: Mutex<Option<String>>,
    describe_unavailable: Mutex<u32>,
    feed_witness_stale: Mutex<bool>,
}

impl Recording {
    fn call(&self, name: &str) -> Result<(), Refusal> {
        self.calls.lock().unwrap().push(name.into());
        if self.fail_at.lock().unwrap().as_deref() == Some(name) {
            return Err(internal_error(name));
        }
        Ok(())
    }
    fn request<T: serde::Serialize>(&self, name: &str, principal: &str, request: T) -> Refusal {
        self.call(name).unwrap();
        self.requests
            .lock()
            .unwrap()
            .push((principal.into(), serde_json::to_value(&request).unwrap()));
        let mut detail = RefusalDetail::new(RefusalClass::Permanent);
        detail.members.insert("principal".into(), json!(principal));
        detail
            .members
            .insert("request".into(), serde_json::to_value(request).unwrap());
        if name == "upload_append_framed" {
            detail
                .members
                .insert("payload".into(), json!(*self.payload.lock().unwrap()));
        }
        Refusal::new(name.into(), "recorded request".into(), detail)
    }
}

macro_rules! recording_impl {
    ($trait:ident, $( $method:ident($request:ty) -> $answer:ty = $name:literal ),* $(,)?) => {
        #[async_trait]
        impl $trait for Recording {
            async fn shutdown(&self) -> Result<(), Refusal> { Ok(()) }
            $(async fn $method(&self, principal: &str, request: $request) -> Result<$answer, Refusal> {
                Err(self.request($name, principal, request))
            })*
        }
    };
}

#[async_trait]
impl ObjectService for Recording {
    async fn startup(&self) -> Result<(), Refusal> {
        self.call("objects.startup")
    }
    async fn upload_begin(
        &self,
        p: &str,
        r: UploadBeginRequest,
    ) -> Result<UploadBeginAnswer, Refusal> {
        Err(self.request("media.upload_begin", p, r))
    }
    async fn upload_append(
        &self,
        p: &str,
        r: UploadAppendRequest,
    ) -> Result<UploadAppendAnswer, Refusal> {
        Err(self.request("media.upload_append", p, r))
    }
    async fn upload_append_framed(
        &self,
        p: &str,
        r: UploadAppendHead,
        payload: &[u8],
    ) -> Result<UploadAppendAnswer, Refusal> {
        *self.payload.lock().unwrap() = payload.to_vec();
        Err(self.request("upload_append_framed", p, r))
    }
    async fn upload_status(
        &self,
        p: &str,
        r: UploadStatusRequest,
    ) -> Result<UploadStatusAnswer, Refusal> {
        Err(self.request("media.upload_status", p, r))
    }
    async fn upload_commit(
        &self,
        p: &str,
        r: UploadCommitRequest,
    ) -> Result<UploadCommitAnswer, Refusal> {
        Err(self.request("media.upload_commit", p, r))
    }
    async fn read(&self, p: &str, r: ReadRequest) -> Result<ReadAnswer, Refusal> {
        Err(self.request("media.read", p, r))
    }
}

#[async_trait]
impl JobService for Recording {
    fn health(&self) -> colliculus_core::jobs::LaneHealth {
        colliculus_core::jobs::LaneHealth {
            queued: 2,
            running: 1,
        }
    }
    async fn startup(&self) -> Result<(), Refusal> {
        self.call("jobs.startup")
    }
    async fn settle(&self) -> Result<(), Refusal> {
        Ok(())
    }
    async fn next_timer_ms(&self) -> Result<Option<u64>, Refusal> {
        Ok(None)
    }
    async fn shutdown(&self) -> Result<(), Refusal> {
        Ok(())
    }
    async fn submit(&self, p: &str, r: SubmitRequest) -> Result<SubmitAnswer, Refusal> {
        Err(self.request("media.submit", p, r))
    }
    async fn status(&self, p: &str, r: StatusRequest) -> Result<StatusAnswer, Refusal> {
        self.job_entered.notify_one();
        let _guard = self.block_job.lock().await;
        Err(self.request("media.status", p, r))
    }
    async fn result(&self, p: &str, r: ResultRequest) -> Result<JobOutput, Refusal> {
        Err(self.request("media.result", p, r))
    }
    async fn cancel(&self, p: &str, r: CancelRequest) -> Result<CancelAnswer, Refusal> {
        Err(self.request("media.cancel", p, r))
    }
}

#[async_trait]
impl UsageService for Recording {
    fn feed_witness_stale(&self) -> bool {
        *self.feed_witness_stale.lock().unwrap()
    }

    async fn startup(&self) -> Result<(), Refusal> {
        self.call("usage.startup")
    }
    async fn shutdown(&self) -> Result<(), Refusal> {
        Ok(())
    }
    async fn read(&self, p: &str, r: UsageReadRequest) -> Result<UsageReadAnswer, Refusal> {
        Err(self.request("usage.read", p, r))
    }
    async fn ack(&self, p: &str, r: UsageAckRequest) -> Result<UsageAckAnswer, Refusal> {
        Err(self.request("usage.ack", p, r))
    }
}

recording_impl!(ContextService, for_agent(ContextRequest) -> ContextAnswer = "context.for_agent");

#[async_trait]
impl RoutingService for Recording {
    async fn startup(&self) -> Result<(), Refusal> {
        self.call("routing.startup")
    }
    async fn settle(&self) -> Result<(), Refusal> {
        self.call("routing.settle")
    }
    async fn next_timer_ms(&self) -> Result<Option<u64>, Refusal> {
        Ok(None)
    }
    async fn shutdown(&self) -> Result<(), Refusal> {
        Ok(())
    }
}
#[async_trait]
impl crate::peers::RoutingPeer for Recording {
    async fn role_describe(&self) -> Result<RoleDescribe, Refusal> {
        let mut unavailable = self.describe_unavailable.lock().unwrap();
        if *unavailable > 0 {
            *unavailable -= 1;
            self.calls.lock().unwrap().push("routing.describe".into());
            return Err(internal_error("routing still starting"));
        }
        drop(unavailable);
        // A scripted failure is permanent, which the background describe
        // asks again only after a minute rather than on the transient backoff.
        self.call("routing.describe").map_err(|refusal| {
            Refusal::new(
                refusal.code,
                refusal.message,
                RefusalDetail::new(RefusalClass::Permanent),
            )
        })?;
        Ok(RoleDescribe::new(vec![], false))
    }
}

fn assembly(recording: &Arc<Recording>) -> Handler {
    assembly_with_clock(recording, Arc::new(SystemClock))
}

pub(super) fn fake_handler() -> Handler {
    assembly(&Arc::new(Recording::default()))
}

fn assembly_with_clock(recording: &Arc<Recording>, clock: Arc<dyn Clock>) -> Handler {
    Handler::new(recording_services(recording, clock))
}

fn recording_services(recording: &Arc<Recording>, clock: Arc<dyn Clock>) -> Services {
    Services {
        calls: None,
        streams: None,
        objects: recording.clone(),
        jobs: recording.clone(),
        usage: recording.clone(),
        context: recording.clone(),
        routing: recording.clone(),
        clock,
    }
}

#[test]
fn manifest_declares_the_stamped_commit_or_why_it_has_none() {
    // Placement compares this against the declared revision, so a clean build
    // must name its commit and any other build must say why it cannot.
    let value = serde_json::to_value(manifest().unwrap()).unwrap();
    let provenance = value["provenance"].as_object().expect("provenance block");
    let stamped = crate::version::BUILD_GIT_SHA;
    if stamped.len() == 40 && stamped.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        assert_eq!(provenance["build_git_sha"], stamped);
        assert!(provenance.get("build_git_sha_absence_reason").is_none());
    } else {
        assert!(provenance.get("build_git_sha").is_none());
        assert_eq!(provenance["build_git_sha_absence_reason"], "declined_dirty");
    }
}

#[test]
fn served_manifest_passes_the_daemons_hello_checks() {
    use subc_protocol::manifest as m;
    // The test daemons here accept any manifest; the real daemon refuses the
    // whole registration when one check fails, and the module exits.
    let mut manifests: Vec<_> = [false, true]
        .into_iter()
        .map(|enabled| {
            super::manifest::manifest_for(
                &crate::describe::EngineCatalog::default(),
                enabled,
                crate::config::DEFAULT_CALL_MODEL,
                None,
            )
            .unwrap()
        })
        .collect();
    manifests.push(manifest().unwrap());
    for manifest in manifests {
        manifest.validate_capability_grammar().unwrap();
        manifest.validate_operation_payload().unwrap();
        manifest.validate_flow_operations().unwrap();
        manifest.validate_operation_deferral().unwrap();
        let hello = serde_json::to_value(&manifest).unwrap();
        m::validate_hello_role_declarations(&hello).unwrap();
        m::validate_hello_display_name(&hello).unwrap();
        m::validate_hello_module_name(&hello).unwrap();
        m::validate_hello_icon(&hello).unwrap();
        m::validate_hello_operation_metadata(&hello).unwrap();
        m::validate_hello_rich_ui_descriptor(&hello).unwrap();
        m::validate_hello_event_declarations(&hello).unwrap();
        m::validate_hello_self_signal_declarations(&hello).unwrap();
        m::validate_hello_capability_grammar(&hello).unwrap();
        m::validate_hello_flow_operations(&hello).unwrap();
    }
}

#[test]
fn manifest_and_describe_share_facts_and_honest_operations() {
    use subc_protocol::manifest::{Concurrency, ManagementOperationKind, ProviderRole};
    let manifest = manifest().unwrap();
    // The name the apps show for this module, from the fleet's naming list.
    assert_eq!(manifest.display_name.as_deref(), Some("Voice and Media"));
    assert_eq!(manifest.module_name.as_deref(), Some("Colliculus"));
    // The Lucide icon the apps show beside that name.
    assert_eq!(manifest.icon.as_deref(), Some("mic"));
    assert_eq!(manifest.registration_channel, Some(true));
    let declaration = &manifest.role_declarations["media-provider/v1"];
    let describe = serde_json::to_value(crate::describe::describe().unwrap()).unwrap();
    assert_eq!(declaration, describe.as_object().unwrap());
    assert_eq!(manifest.operation_payload.len(), 3);
    assert_eq!(
        manifest.operation_payload["media.upload_append"].max_bytes(),
        2_097_152
    );
    let ProviderRole::ManagementSurface {
        operations,
        concurrency,
        ..
    } = &manifest.provides[0]
    else {
        panic!("management surface absent")
    };
    assert_eq!(concurrency, &Concurrency::ModuleManaged);
    let mut mutations = vec![];
    let mut queries = vec![];
    for operation in operations {
        match operation.kind {
            ManagementOperationKind::Mutate => mutations.push(operation.name.as_str()),
            ManagementOperationKind::Query => queries.push(operation.name.as_str()),
        }
    }
    assert_eq!(
        mutations,
        [
            "media.stream_transcribe",
            "media.stream_audio",
            "realtime.call_started",
            "realtime.call_ended",
            "realtime.tool_call",
            "realtime.call_report",
            "media.upload_begin",
            "media.upload_append",
            "media.upload_commit",
            "media.submit",
            "media.cancel",
            "usage.ack",
            "colliculus.eval_start",
            "voice_front.reply",
        ]
    );
    assert_eq!(
        queries,
        [
            "realtime.token",
            "realtime.watch",
            "media.upload_status",
            "media.read",
            "media.status",
            "media.result",
            "media.prepare",
            "context.for_agent",
            "colliculus.engines",
            "usage.read",
            "role.describe",
            "colliculus.eval_status",
            "colliculus.unpriced_engines"
        ]
    );
    assert_eq!(
        manifest.capabilities.as_ref().unwrap().provides,
        [
            "media-provider/v1",
            "doctor/v1",
            "scope-federated/v1",
            "operator-app/v1",
            "head-session-voice-front/v1",
            "realtime-languages/v1",
            "notice-record-writer/v1",
            "tool-provider/v1",
            "tool-views/v1",
            "call-modes/v1",
            "image-generate/v1",
            "worker-runs/v1",
        ]
    );
    // Calls made inside a Basal flow (an automation acting for an agent) must
    // not reach colliculus until its handler refuses them on every other
    // operation.
    assert_eq!(
        manifest.flow_operations.unwrap(),
        ["role.describe", "colliculus.unpriced_engines"]
    );
}

#[test]
fn static_manifest_keeps_legacy_fields_and_declares_served_streams() {
    let mut manifest = serde_json::to_value(manifest().unwrap()).unwrap();
    let object = manifest.as_object_mut().unwrap();
    // Provenance describes the build, not which engines are available at startup.
    assert!(object.remove("provenance").is_some());
    let mut operations = vec![];
    for (kind, names) in [
        (
            "mutate",
            vec![
                "media.stream_transcribe",
                "media.stream_audio",
                "realtime.call_started",
                "realtime.call_ended",
                "realtime.tool_call",
                "realtime.call_report",
                "media.upload_begin",
                "media.upload_append",
                "media.upload_commit",
                "media.submit",
                "media.cancel",
                "usage.ack",
                "colliculus.eval_start",
                "voice_front.reply",
            ],
        ),
        (
            "query",
            vec![
                "realtime.token",
                "realtime.watch",
                "media.upload_status",
                "media.read",
                "media.status",
                "media.result",
                "media.prepare",
                "context.for_agent",
                "colliculus.engines",
                "usage.read",
                "role.describe",
                "colliculus.eval_status",
                "colliculus.unpriced_engines",
            ],
        ),
    ] {
        operations.extend(
            names
                .into_iter()
                .map(|name| json!({"name":name,"kind":kind})),
        );
    }
    let phone: Vec<Value> = [
        "colliculus.engines",
        "context.for_agent",
        "media.cancel",
        "media.prepare",
        "media.read",
        "media.result",
        "media.status",
        "media.submit",
        "media.upload_append",
        "media.upload_begin",
        "media.upload_commit",
        "media.upload_status",
        "realtime.call_ended",
        "realtime.call_report",
        "realtime.call_started",
        "realtime.token",
        "realtime.tool_call",
        "realtime.watch",
        "role.describe",
    ]
    .map(|name| {
        let operation = super::manifest::PHONE_OPERATIONS
            .iter()
            .find(|operation| operation.name == name)
            .unwrap();
        // Connected Devices shows both on a phone and refuses longer ones.
        assert!((1..=60).contains(&operation.title.len()), "{name}");
        assert!((1..=120).contains(&operation.description.len()), "{name}");
        if name == "colliculus.engines" {
            assert_eq!(operation.title, "See which models are available");
            assert_eq!(operation.description, "Which speech, call and media models this computer can use, and what's missing for the others.");
        }
        json!({"surface":"management", "name":name, "audience":["app", "phone"],
            "title":operation.title, "description":operation.description})
    })
    .into();
    // The daemon checks the declarations' size and shape at registration.
    subc_protocol::provider_declarations::validate_hello_provider_declarations(
        &json!({"manifest": manifest}),
    )
    .unwrap();
    let tools = [json!({
        "name":"media", "execution_mode":"unfenceable", "schema":super::media_tools::schema(),
        "description":super::media_tools::catalog::description(),
    })];
    assert_eq!(
        manifest,
        json!({
            "module_id":"colliculus", "display_name":"Voice and Media", "module_name":"Colliculus", "icon":"mic", "module_version":env!("CARGO_PKG_VERSION"),
            "protocol_ver":subc_protocol::PROTOCOL_VERSION,
            "registration_channel":true,
            "hosts_third_party_code":false,
            // Exactly the operations Connected Devices granted the phone and
            // the desktop app by hand.
            "provider_declarations":{"callosum":{"version":1, "phone_operations":phone},
                "claustrum":{"v":1, "grants":[{"category":"media-provider", "operation":"read"}]}},
            "provides":[{"role":"management_surface", "operations":operations, "config_schema":{},
                "observability":[], "identity_scope":[], "concurrency":"module_managed"},
                {"role":"tool_provider", "tools":tools, "identity_scope":[], "concurrency":"module_managed",
                    "emits_push":false, "sub_supervises":false}],
            "capabilities":{"provides":["media-provider/v1", "doctor/v1", "scope-federated/v1", "operator-app/v1", "head-session-voice-front/v1", "realtime-languages/v1", "notice-record-writer/v1", "tool-provider/v1", "tool-views/v1", "call-modes/v1", "image-generate/v1", "worker-runs/v1"], "requires":[],"must_never_reach":[]},
            "role_declarations":{
                "media-provider/v1":crate::describe::describe().unwrap(),
                "routing/v1":expected_consumer_slot(),
            },
            "operation_payload":{
                "media.upload_append":{"max_bytes":2_097_152},
                "realtime.call_report":{"max_bytes":262_144},
                "realtime.call_ended":{"max_bytes":1_048_576}
            },
            "operation_delivery":{"realtime.watch":"watch"},
            "flow_operations":["role.describe", "colliculus.unpriced_engines"]
        })
    );
}

/// The exact routing names Colliculus declares, pinned so a
/// rename or a dropped selector shows up here before it reaches routing.
fn expected_consumer_slot() -> Value {
    json!({"consumers": [
        // Voice messages declare a quality level, so routing's bar excludes the
        // phone's own recognizer whenever a remote engine is allowed.
        json!({"name": "colliculus.voice_message", "kind": "transcribe", "selectors": ["callosum", "operator_app:alfonso-desktop"], "iq": 75}),
        json!({"name": "colliculus.agent.image", "kind": "image", "selectors": ["colliculus"]}),
        json!({"name": "colliculus.agent.video", "kind": "video", "selectors": ["colliculus"]}),
        json!({"name": "colliculus.agent.speech", "kind": "synthesize", "selectors": ["colliculus"]}),
        json!({"name": "colliculus.agent.transcription", "kind": "transcribe", "selectors": ["colliculus"]}),
        json!({"name": "colliculus.voice_front_token", "kind": "realtime", "selectors": ["callosum"],
            "ladder": ["openai-platform/gpt-live-1.2", "openai/gpt-live-1.2"]}),
    ]})
}

#[test]
fn tools_off_manifest_keeps_routing_declarations_but_advertises_no_tools() {
    let manifest = super::manifest::manifest_for(
        &crate::describe::EngineCatalog::default(),
        false,
        crate::config::DEFAULT_CALL_MODEL,
        None,
    )
    .unwrap();
    let manifest = serde_json::to_value(manifest).unwrap();
    assert_eq!(manifest["provides"][1]["role"], "tool_provider");
    assert_eq!(manifest["provides"][1]["tools"], json!([]));
    assert_eq!(
        manifest["role_declarations"]["routing/v1"],
        expected_consumer_slot()
    );
}

#[test]
fn consumer_slot_passes_a_declaring_routers_validation() {
    let slot = super::manifest::consumer_declarations(crate::config::DEFAULT_CALL_MODEL, None);
    slot.validate_serving(&["consumer_declarations"]).unwrap();
    let decoded = cortexkit_role_routing::parse_consumer_declarations_serving(
        &expected_consumer_slot(),
        &["consumer_declarations"],
    )
    .unwrap();
    assert_eq!(decoded, slot);
    assert!(decoded
        .consumers
        .iter()
        .all(|consumer| consumer.name.starts_with("colliculus.")));
}

#[test]
fn voice_message_ladder_lists_every_compiled_transcriber_for_each_online_pick() {
    use crate::config::{DEFAULT_CALL_MODEL, ONLINE_VOICE_MODELS};
    use cortexkit_role_media::describe::Kind;
    let rows = colliculus_engines::rows::compiled_rows().unwrap();
    let mut expected = vec!["local/qwen3-asr-1.7b".to_owned()];
    for row in rows
        .iter()
        .filter(|row| row.engine.kind == Kind::Transcribe)
    {
        expected.push(format!("{}/{}", row.engine.provider, row.engine.model));
        if row.engine.provider == "openai" {
            expected.push(format!("openai-platform/{}", row.engine.model));
        }
    }
    expected.extend([
        "apple/phone-transcriber".into(),
        "apple/mac-transcriber".into(),
    ]);
    expected.sort();

    for (model, _) in ONLINE_VOICE_MODELS {
        let slot = super::manifest::consumer_declarations(DEFAULT_CALL_MODEL, Some(*model));
        slot.validate_serving(&["consumer_declarations"]).unwrap();
        let value = serde_json::to_value(slot).unwrap();
        let consumer = &value["consumers"][0];
        assert_eq!(consumer["name"], "colliculus.voice_message");
        assert_eq!(consumer["iq"], 75);
        let ladder: Vec<String> = serde_json::from_value(consumer["ladder"].clone()).unwrap();
        match model.route() {
            "openai/gpt-transcribe" => assert_eq!(
                &ladder[..3],
                [
                    "openai-platform/gpt-transcribe",
                    "openai/gpt-transcribe",
                    "local/qwen3-asr-1.7b",
                ]
            ),
            route => assert_eq!(&ladder[..2], [route, "local/qwen3-asr-1.7b"]),
        }
        assert_eq!(
            &ladder[ladder.len() - 2..],
            ["apple/phone-transcriber", "apple/mac-transcriber"]
        );
        let mut routes = ladder;
        routes.sort();
        assert_eq!(routes, expected, "{}", model.route());
    }
}

#[test]
fn call_model_switches_only_the_live_voice_front_ladder_with_gemini_available() {
    use colliculus_engines::rows::compiled_rows;

    let row = compiled_rows()
        .unwrap()
        .into_iter()
        .find(|row| row.engine.provider == "google" && row.engine.model == "gemini-live-1")
        .expect("Live 1 is in the startup inventory");
    let catalog = crate::describe::EngineCatalog::from_engines(vec![row.engine]);
    for (model, expected) in [
        ("openai/gpt-live-1.2", expected_consumer_slot()),
        (
            "google/gemini-live-1",
            expected_gemini_consumer_slot("google/gemini-live-1"),
        ),
        (
            "google/gemini-live-duplex-1",
            expected_gemini_consumer_slot("google/gemini-live-duplex-1"),
        ),
    ] {
        let services = recording_services(&Arc::new(Recording::default()), Arc::new(SystemClock));
        let handler =
            Handler::with_catalog(services, catalog.clone()).with_call_model(model.into());
        let live = serde_json::to_value(handler.manifest().unwrap()).unwrap();
        assert_eq!(live["role_declarations"]["routing/v1"], expected);
        assert_eq!(
            live["role_declarations"]["media-provider/v1"]["engines"][0]["model"],
            "gemini-live-1"
        );
    }
}

/// The ladder names exactly the picked model.
fn expected_gemini_consumer_slot(model: &str) -> Value {
    let mut slot = expected_consumer_slot();
    let voice = slot["consumers"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|consumer| consumer["name"] == "colliculus.voice_front_token")
        .unwrap();
    voice["ladder"] = json!([model]);
    slot
}

/// With GPT-Live in the inventory, the voice-front ladder still follows the
/// call model alone.
#[test]
fn call_model_selects_the_gpt_live_voice_front_ladder_and_leaves_the_others() {
    use colliculus_engines::rows::compiled_rows;

    let row = compiled_rows()
        .unwrap()
        .into_iter()
        .find(|row| row.engine.provider == "openai" && row.engine.model == "gpt-live-1.2")
        .expect("GPT-Live is in the startup inventory");
    let catalog = crate::describe::EngineCatalog::from_engines(vec![row.engine]);
    for (model, expected) in [
        (crate::config::GPT_LIVE_CALL_MODEL, expected_consumer_slot()),
        (
            "google/gemini-live-1",
            expected_gemini_consumer_slot("google/gemini-live-1"),
        ),
        (
            "google/gemini-live-duplex-1",
            expected_gemini_consumer_slot("google/gemini-live-duplex-1"),
        ),
    ] {
        let services = recording_services(&Arc::new(Recording::default()), Arc::new(SystemClock));
        let handler =
            Handler::with_catalog(services, catalog.clone()).with_call_model(model.into());
        let live = serde_json::to_value(handler.manifest().unwrap()).unwrap();
        assert_eq!(live["role_declarations"]["routing/v1"], expected, "{model}");
        assert_eq!(
            live["role_declarations"]["media-provider/v1"]["engines"][0]["model"],
            "gpt-live-1.2"
        );
    }
    super::manifest::consumer_declarations(crate::config::GPT_LIVE_CALL_MODEL, None)
        .validate_serving(&["consumer_declarations"])
        .unwrap();
}

/// A handler given no call model and the manifest registered before the
/// settings arrive both route calls to GPT-Live.
#[test]
fn an_unset_call_model_declares_the_gpt_live_voice_front_ladder() {
    let handler = Handler::new(recording_services(
        &Arc::new(Recording::default()),
        Arc::new(SystemClock),
    ));
    for manifest in [handler.manifest().unwrap(), manifest().unwrap()] {
        let declared = serde_json::to_value(&manifest.role_declarations).unwrap();
        let voice = declared["routing/v1"]["consumers"]
            .as_array()
            .unwrap()
            .iter()
            .find(|consumer| consumer["name"] == "colliculus.voice_front_token")
            .unwrap();
        assert_eq!(
            voice["ladder"],
            json!(["openai-platform/gpt-live-1.2", "openai/gpt-live-1.2"])
        );
        assert!(!declared.to_string().contains("dictation"));
    }
}

#[test]
fn live_manifest_matches_the_static_manifest_for_agent_tools() {
    let handler = Handler::with_image_tools_for_test(recording_services(
        &Arc::new(Recording::default()),
        Arc::new(SystemClock),
    ));
    let live = serde_json::to_value(handler.manifest().unwrap()).unwrap();
    let static_manifest = serde_json::to_value(manifest().unwrap()).unwrap();
    assert_eq!(live["provides"][1], static_manifest["provides"][1]);
    assert_eq!(
        live["role_declarations"]["routing/v1"],
        expected_consumer_slot()
    );
}

/// Recovery's owner hooks in call order, without what goes on in the background.
const OWNER_HOOKS: [&str; 4] = [
    "jobs.startup",
    "usage.startup",
    "routing.startup",
    "objects.startup",
];

fn owner_hooks(recording: &Recording) -> Vec<String> {
    recording
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|call| !["routing.describe", "routing.settle"].contains(&call.as_str()))
        .cloned()
        .collect()
}

fn describes(recording: &Recording) -> usize {
    count(recording, "routing.describe")
}

fn count(recording: &Recording, name: &str) -> usize {
    let calls = recording.calls.lock().unwrap();
    calls.iter().filter(|call| *call == name).count()
}

#[tokio::test]
async fn recovery_orders_owner_hooks_and_talks_to_routing_in_the_background() {
    let recording = Arc::new(Recording::default());
    let handler = assembly(&recording);
    let starting = handler.health().await;
    assert_eq!(starting.status, HealthStatus::Ok);
    assert_eq!(starting.summary.as_deref(), Some("Starting up"));
    handler.recover().await.unwrap();
    assert_eq!(owner_hooks(&recording), OWNER_HOOKS);
    // Ready, although routing hasn't heard yet how the last process ended.
    assert_eq!(count(&recording, "routing.settle"), 0);
    assert_eq!(handler.health().await.summary, None);
    // Routing's describe is learned in the background, apart from the hooks.
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while describes(&recording) == 0 || count(&recording, "routing.settle") == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the describe and the reports must follow in the background");
    assert_eq!(describes(&recording), 1);
    assert_eq!(owner_hooks(&recording), OWNER_HOOKS);
}

#[tokio::test]
async fn health_reports_a_stale_usage_witness_without_removing_readiness() {
    let recording = Arc::new(Recording::default());
    *recording.feed_witness_stale.lock().unwrap() = true;
    let handler = assembly(&recording);
    handler.recover().await.unwrap();

    let health = handler.health().await;
    assert_eq!(health.status, HealthStatus::Ok);
    assert_eq!(health.metrics.unwrap()["feed_witness_stale"], true);

    *recording.feed_witness_stale.lock().unwrap() = false;
    let health = handler.health().await;
    assert_eq!(health.metrics.unwrap()["feed_witness_stale"], false);
    // What an update would cut off now.
    let detail = health.detail.unwrap();
    assert!(detail.contains("; jobs waiting 2 running 1"), "{detail}");
}

#[tokio::test]
async fn a_caller_that_nobody_vouches_for_gets_no_route() {
    use subc_client_rs::{RouteBindRequest, RouteHandle};
    use subc_protocol::{BindIdentity, Principal, RouteTarget};

    let handler = fake_handler();
    handler.recover().await.unwrap();
    for (principal, admitted) in [
        (Some(Principal::Direct), true),
        (Some(Principal::Unverified), false),
        (None, false),
    ] {
        let mut request = RouteBindRequest::new(
            RouteHandle::detached(7, 1),
            RouteTarget::ManagementSurface {
                module_id: "colliculus".into(),
            },
            BindIdentity::new("fixture", "media"),
        );
        request.principal = principal;
        let decision = format!("{:?}", handler.on_bind(&request).await);
        assert_eq!(!decision.contains("not_admitted"), admitted, "{decision}");
    }
}

#[tokio::test]
async fn recovery_stops_at_each_failed_hook_without_marking_ready() {
    for (index, hook) in OWNER_HOOKS.iter().enumerate() {
        let recording = Arc::new(Recording::default());
        *recording.fail_at.lock().unwrap() = Some((*hook).into());
        let handler = assembly(&recording);
        assert!(handler.recover().await.is_err());
        assert_eq!(owner_hooks(&recording), OWNER_HOOKS[..=index]);
        let summary = handler.health().await.summary;
        assert_eq!(summary.as_deref(), Some("Starting up"));
    }
}

pub(super) mod wire;

#[tokio::test(start_paused = true)]
async fn recovery_accepts_work_before_routing_answers() {
    let recording = Arc::new(Recording::default());
    *recording.describe_unavailable.lock().unwrap() = 3;
    let handler = assembly(&recording);
    let started = tokio::time::Instant::now();
    handler.recover().await.unwrap();
    // Local recovery needs no answer from routing, so no time passes waiting.
    assert_eq!(started.elapsed(), std::time::Duration::ZERO);
    assert_eq!(owner_hooks(&recording), OWNER_HOOKS);
    let health = handler.health().await;
    assert_eq!(health.status, HealthStatus::Ok);
    assert!(health
        .detail
        .unwrap()
        .starts_with("startup recovery complete"));
    // Three transient refusals wait 250, 500 and 1000 ms before the fourth
    // describe answers, at 1750 ms.
    tokio::time::sleep(std::time::Duration::from_millis(1_749)).await;
    assert_eq!(describes(&recording), 3);
    assert_eq!(handler.health().await.status, HealthStatus::Ok);
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    assert_eq!(describes(&recording), 4);
    assert_eq!(owner_hooks(&recording), OWNER_HOOKS);
}

#[tokio::test(start_paused = true)]
async fn permanent_describe_refusal_at_startup_does_not_end_the_module() {
    let recording = Arc::new(Recording::default());
    *recording.fail_at.lock().unwrap() = Some("routing.describe".into());
    let handler = assembly(&recording);
    handler.recover().await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(1_000)).await;
    assert_eq!(describes(&recording), 1);
    assert_eq!(handler.health().await.status, HealthStatus::Ok);
    // The refused describe is asked again a minute later.
    *recording.fail_at.lock().unwrap() = None;
    tokio::time::sleep(std::time::Duration::from_millis(58_999)).await;
    assert_eq!(describes(&recording), 1);
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    assert_eq!(describes(&recording), 2);
    assert_eq!(handler.health().await.status, HealthStatus::Ok);
}

#[tokio::test]
async fn only_the_desktop_app_reads_name_lists_under_its_own_entry() {
    let recording = Arc::new(Recording::default());
    let handler = assembly(&recording);
    let request = json!({"agent_id":"invented-agent", "purpose":"bias"});
    for desktop_app in [true, false] {
        let _ = handler
            .dispatch_scoped(
                "direct",
                None,
                desktop_app,
                "context.for_agent",
                request.clone(),
                None,
            )
            .await;
        // Uploads and jobs keep the route's own principal either way.
        let _ = handler
            .dispatch_scoped(
                "direct",
                None,
                desktop_app,
                "media.status",
                json!({"job_id":"invented-job"}),
                None,
            )
            .await;
    }
    let principals: Vec<String> = recording
        .requests
        .lock()
        .unwrap()
        .iter()
        .map(|(principal, _)| principal.clone())
        .collect();
    assert_eq!(
        principals,
        ["operator_app:alfonso-desktop", "direct", "direct", "direct"]
    );
}

#[tokio::test]
async fn unqualified_operation_names_are_not_wire_aliases() {
    let recording = Arc::new(Recording::default());
    let handler = assembly(&recording);
    for method in [
        "describe",
        "upload_begin",
        "upload_append",
        "upload_commit",
        "upload_status",
        "read",
        "submit",
        "status",
        "result",
        "cancel",
    ] {
        let refusal = handler
            .dispatch("direct", method, json!({}), None)
            .await
            .unwrap_err();
        assert_eq!(refusal.code, "unknown_operation", "{method}");
    }
    assert!(recording.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn health_never_waits_for_a_job_owned_lock() {
    let recording = Arc::new(Recording::default());
    let handler = assembly(&recording);
    handler.recover().await.unwrap();
    let guard = recording.block_job.lock().await;
    let caller = handler.clone();
    let request = tokio::spawn(async move {
        caller
            .dispatch(
                "direct",
                "media.status",
                json!({"job_id":"invented-job"}),
                None,
            )
            .await
    });
    recording.job_entered.notified().await;
    assert_eq!(
        tokio::time::timeout(std::time::Duration::from_millis(200), handler.health())
            .await
            .unwrap()
            .status,
        HealthStatus::Ok
    );
    assert!(!request.is_finished());
    drop(guard);
    assert_eq!(request.await.unwrap().unwrap_err().code, "media.status");
}

#[cfg(unix)]
#[test]
fn store_folder_and_files_are_owner_only_even_when_created_open() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    let folder = root.path().join("cortexkit/colliculus");
    let path = folder.join("media.sqlite");
    // The layout earlier builds left behind: a 0755 folder and 0644 files.
    std::fs::create_dir_all(&folder).unwrap();
    std::fs::set_permissions(&folder, std::fs::Permissions::from_mode(0o755)).unwrap();
    for name in ["media.sqlite", "media.sqlite-wal"] {
        std::fs::write(folder.join(name), b"").unwrap();
        std::fs::set_permissions(folder.join(name), std::fs::Permissions::from_mode(0o644))
            .unwrap();
    }
    super::lifecycle::secure_store_path(&path).unwrap();
    let mode =
        |path: &std::path::Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(&folder), 0o700);
    assert_eq!(mode(&path), 0o600);
    assert_eq!(mode(&folder.join("media.sqlite-wal")), 0o600);

    // A fresh install creates both owner-only from the start.
    let fresh = root.path().join("fresh/colliculus/media.sqlite");
    super::lifecycle::secure_store_path(&fresh).unwrap();
    assert_eq!(mode(fresh.parent().unwrap()), 0o700);
    assert_eq!(mode(&fresh), 0o600);
}

#[test]
fn doctor_knows_the_migrations_owners_apply_at_start() {
    // The doctor compares a store against store_migrations(); a migration an
    // owner applies on its own but that is missing here reads as a store from
    // a newer version.
    for migration in super::media_tools::migrations {
        assert!(
            super::store_migrations()
                .any(|known| known.module == migration.module && known.version == migration.version),
            "{} {}",
            migration.module,
            migration.version
        );
    }
}

#[test]
fn the_release_manifest_names_the_store_with_the_steps_that_a_program_has_to_know() {
    // An update keeps a copy of the store when this number rises. Each part of the
    // store counts its own migrations, so only their total grows with every change
    // that isn't harmless. Raise the number in the file when this fails, or name the
    // new step in `HARMLESS_STEPS` if an older program can go on with the store.
    let stores: serde_json::Value =
        serde_json::from_str(include_str!("../../../../scripts/release/stores.json")).unwrap();
    assert_eq!(
        stores,
        serde_json::json!({"media.sqlite": colliculus_core::store::needed_steps(super::store_migrations())})
    );
    for step in colliculus_core::store::HARMLESS_STEPS {
        assert!(
            super::store_migrations()
                .any(|known| known.module == step.module && known.version == step.version),
            "{step:?} isn't a step"
        );
    }
}

#[test]
fn the_backup_catalog_leaves_everything_out_and_replaces_an_older_one() {
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().join("engram-catalog.json");
    for before in [None, Some("{}")] {
        if let Some(before) = before {
            std::fs::write(&path, before).unwrap();
        }
        super::lifecycle::write_backup_catalog(folder.path()).unwrap();
        let catalog: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(catalog["module_id"], "colliculus");
        let entries = catalog["entries"].as_array().unwrap();
        assert_eq!(entries[0]["path"], "media.sqlite");
        // Recordings and transcripts must never enter a backup.
        assert!(entries
            .iter()
            .all(|entry| entry["class"] == "excluded" && entry["reason"].is_string()));
    }
    assert_eq!(std::fs::read_dir(folder.path()).unwrap().count(), 1);
}
