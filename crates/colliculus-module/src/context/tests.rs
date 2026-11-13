use super::*;
use crate::peers::{fake::RecordingContextInputs, PeerError};
use colliculus_core::{clock::Clock, context::ContextInputs};
use cortexkit_role_media::{
    bias::{BiasPack, ContextAnswer, ContextRequest, MediaPrivacy, PackPurpose},
    describe::Kind,
};
use serde_json::{json, Value};

fn fleet(token: &str, name: &str) -> Value {
    json!({"result": {
        "generation": 1, "incarnation": "directory-instance", "logPosition": 0,
        "token": token, "unchanged": false,
        "agents": [
            {"agentId": "agent", "displayName": name, "tag": "a", "labels": [],
             "role": "assistant", "workspace": {"id": "workspace", "name": "Home"}},
            {"agentId": "other", "displayName": "Beryl", "tag": "b", "labels": [],
             "role": "assistant"}
        ]
    }})
}

fn unchanged(token: &str) -> Value {
    json!({"result": {
        "generation": 1, "incarnation": "directory-instance", "logPosition": 0,
        "token": token, "unchanged": true
    }})
}

fn root(remotes: Value) -> Value {
    json!({"root": "/invented/project", "remotes": remotes, "identity": "bound",
        "approval": {"state": "approved", "journalSeq": 1}})
}

fn projects(incarnation: &str, generation: i64, name: &str) -> Value {
    let mut broken = root(json!([
        {"name": "origin", "owner": "invented", "repo": "Broken", "owned": true}
    ]));
    broken["remotesError"] = json!("remote discovery unavailable");
    json!({"result": {
        "incarnation": incarnation, "generation": generation, "workspaces": [],
        "projects": [{"projectId": "project", "name": name, "roots": [],
            "implicit": false, "refKind": "local", "workspaceId": "workspace",
            "rootRecords": [root(json!([
                {"name": "origin", "owner": "invented", "repo": "Cedar", "owned": true},
                {"name": "upstream", "owner": "outside", "repo": "Unowned", "owned": false}
            ])), broken]
        }]
    }})
}

fn catalog() -> Value {
    json!({"modules": [
        {"module_id": "verified-module", "nonce_verified": true},
        {"module_id": "unverified-module", "nonce_verified": false}
    ]})
}

fn head(session: &str) -> Value {
    json!({"result": {"runner_module": "invented-runner", "harness": "invented-harness",
        "session": session, "residence_epoch": 1}})
}

fn summaries() -> Value {
    json!({"result": {"token_family": "cl100k_base", "exact": true, "summaries": [
        {"id": "summary", "start": 1, "end": 2, "title": "Beryl",
         "text": "Unregistered phrase is not a registered name.", "tokens": 10}
    ]}})
}

fn memories() -> Value {
    json!({"result": {"token_family": "cl100k_base", "exact": true, "memories": [
        {"id": "memory", "category": "fact", "text": "verified-module", "tokens": 2}
    ]}})
}

fn refusal(code: &str) -> Value {
    json!({"code": code, "message": "invented refusal"})
}

fn directory(fake: &RecordingContextInputs, count: usize) {
    fake.script(
        "agent.fleet_identity",
        (0..count)
            .map(|i| {
                Ok(if i == 0 {
                    fleet("cache-one", "Aster")
                } else {
                    unchanged("cache-one")
                })
            })
            .collect(),
    );
    fake.script(
        "enumerate",
        vec![Ok(projects("projects-one", 1, "Garden")); count],
    );
    fake.script("catalog_list", vec![Ok(catalog()); count]);
}

fn service_for(fake: &RecordingContextInputs) -> colliculus_core::context::PackContextService {
    with_inputs(
        Arc::new(fake.clone()),
        Arc::new(FixedClock),
        &crate::config::Config::default(),
    )
}

struct FixedClock;
impl Clock for FixedClock {
    fn now_ms(&self) -> u64 {
        7
    }
}

async fn bias(service: &dyn ContextService) -> BiasPack {
    match service
        .for_agent(
            "reserved:callosum",
            ContextRequest::new("agent".into(), PackPurpose::Bias),
        )
        .await
        .unwrap()
    {
        ContextAnswer::Bias(pack) => pack,
        answer => panic!("expected bias pack, got {answer:?}"),
    }
}

fn weight(pack: &BiasPack, text: &str) -> f64 {
    pack.terms
        .iter()
        .find(|term| term.text == text)
        .unwrap()
        .weight
}

#[tokio::test]
async fn stream_transcribe_privacy_is_served_from_empty_and_transcribe_only_configs() {
    for (text, media, bias_remote) in [
        ("", MediaPrivacy::RemoteAllowed, true),
        (
            "[privacy.transcribe]\nmedia = 'local_only'\nbias_remote = false",
            MediaPrivacy::LocalOnly,
            false,
        ),
    ] {
        let config = crate::config::Config::from_toml(text).unwrap();
        let fake = RecordingContextInputs::new();
        directory(&fake, 2);
        let service = with_inputs(Arc::new(fake), Arc::new(FixedClock), &config);
        for purpose in [PackPurpose::Bias, PackPurpose::Front] {
            let answer = service
                .for_agent(
                    "reserved:callosum",
                    ContextRequest::new("agent".into(), purpose),
                )
                .await
                .unwrap();
            let privacy = match answer {
                ContextAnswer::Bias(pack) => pack.privacy,
                ContextAnswer::Front(pack) => pack.privacy,
                answer => panic!("expected full pack, got {answer:?}"),
            };
            for kind in [Kind::Transcribe, Kind::StreamTranscribe] {
                let rule = &privacy[&kind];
                assert_eq!(rule.media, media, "{text:?}: {purpose:?}, {kind:?}");
                assert_eq!(
                    rule.bias_remote, bias_remote,
                    "{text:?}: {purpose:?}, {kind:?}"
                );
            }
        }
    }
}

#[tokio::test]
async fn each_build_locates_the_current_session_and_reads_exact_magic_context_params() {
    let fake = RecordingContextInputs::new();
    directory(&fake, 2);
    fake.script(
        "runner_head.locate",
        vec![Ok(head("head-one")), Ok(head("head-two"))],
    );
    fake.script("context.summaries", vec![Ok(summaries()); 2]);
    fake.script("context.memories", vec![Ok(memories()); 2]);
    let service = service_for(&fake);
    let first = bias(&service).await;
    let second = bias(&service).await;
    assert_eq!(first.version, second.version);
    assert_eq!(weight(&first, "Aster"), 1.0);
    assert_eq!(weight(&first, "Beryl"), 0.8);
    assert_eq!(weight(&first, "verified-module"), 0.6);
    assert_eq!(weight(&first, "Garden"), 1.0);
    assert_eq!(weight(&first, "invented/Cedar"), 1.0);
    assert_eq!(weight(&first, "Cedar"), 1.0);
    assert_eq!(first.terms.len(), 6);
    assert!(first.prompt.is_none());
    assert_eq!(
        serde_json::to_value(&first.privacy).unwrap(),
        json!({
            "transcribe": {"media": "remote_allowed", "bias_remote": true},
            "stream_transcribe": {"media": "remote_allowed", "bias_remote": true}
        })
    );
    let calls = fake.calls();
    let fleet_calls: Vec<_> = calls
        .iter()
        .filter(|call| call.method == "agent.fleet_identity")
        .collect();
    assert_eq!(fleet_calls[0].params, json!({}));
    assert_eq!(fleet_calls[1].params, json!({"token": "cache-one"}));
    let locates: Vec<_> = calls
        .iter()
        .filter(|call| call.method == "runner_head.locate")
        .collect();
    assert_eq!(locates.len(), 2);
    assert!(locates
        .iter()
        .all(|call| call.params == json!({"agent_id": "agent"})));
    for method in ["context.summaries", "context.memories"] {
        let reads: Vec<_> = calls.iter().filter(|call| call.method == method).collect();
        assert_eq!(reads.len(), 2);
        for (call, session) in reads.iter().zip(["head-one", "head-two"]) {
            let mut expected = json!({"session": {"harness": "invented-harness", "session": session}, "budget_tokens": 4096});
            if method == "context.memories" {
                expected["purpose"] = json!("bias");
            }
            assert_eq!(call.params, expected);
        }
    }
}

#[tokio::test]
async fn refused_head_on_fresh_and_previously_ranked_builds_never_reuses_magic_context() {
    for code in ["no_head", "not_on_runner"] {
        let fake = RecordingContextInputs::new();
        directory(&fake, 3);
        fake.script(
            "runner_head.locate",
            vec![
                Err(PeerError::Refused(refusal(code))),
                Ok(head("head-one")),
                Ok(refusal(code)),
            ],
        );
        fake.script("context.summaries", vec![Ok(summaries())]);
        fake.script("context.memories", vec![Ok(memories())]);
        let service = service_for(&fake);
        let fresh = bias(&service).await;
        let ranked = bias(&service).await;
        let refused = bias(&service).await;
        assert_eq!(fresh.version, refused.version);
        assert_ne!(ranked.version, refused.version);
        assert_eq!(weight(&ranked, "Beryl"), 0.8);
        assert_eq!(weight(&ranked, "verified-module"), 0.6);
        assert!(refused
            .terms
            .iter()
            .all(|term| term.weight == 1.0 || term.weight == 0.4));
        assert_eq!(
            fake.calls()
                .iter()
                .filter(|call| call.method == "context.memories")
                .count(),
            1
        );
        assert_eq!(
            fake.calls()
                .iter()
                .filter(|call| call.method == "context.summaries")
                .count(),
            1
        );
    }
}

#[tokio::test]
async fn pending_memories_return_summaries_at_once_and_are_read_on_the_next_build() {
    let fake = RecordingContextInputs::new();
    directory(&fake, 2);
    fake.script("runner_head.locate", vec![Ok(head("head-one")); 2]);
    fake.script("context.summaries", vec![Ok(summaries()); 2]);
    fake.script(
        "context.memories",
        vec![Ok(refusal("project_pending")), Ok(memories())],
    );
    let service = service_for(&fake);
    let pending = tokio::time::timeout(std::time::Duration::from_millis(100), bias(&service))
        .await
        .unwrap();
    assert_eq!(weight(&pending, "Beryl"), 0.8);
    assert_eq!(weight(&pending, "verified-module"), 0.4);
    let ready = bias(&service).await;
    assert_eq!(weight(&ready, "Beryl"), 0.8);
    assert_eq!(weight(&ready, "verified-module"), 0.6);
    assert_ne!(pending.version, ready.version);
    assert_eq!(
        fake.calls()
            .iter()
            .filter(|call| call.method == "context.memories")
            .count(),
        2
    );
}

#[tokio::test]
async fn unknown_session_from_either_read_discards_both_inputs_even_after_a_success() {
    for unknown_read in ["context.summaries", "context.memories"] {
        let fake = RecordingContextInputs::new();
        directory(&fake, 2);
        fake.script("runner_head.locate", vec![Ok(head("head-one")); 2]);
        fake.script("context.summaries", vec![Ok(summaries()); 2]);
        fake.script("context.memories", vec![Ok(memories()); 2]);
        let good = if unknown_read == "context.summaries" {
            summaries()
        } else {
            memories()
        };
        fake.script(
            unknown_read,
            vec![
                Ok(good),
                Err(PeerError::Refused(refusal("unknown_session"))),
            ],
        );
        let service = service_for(&fake);
        let first = bias(&service).await;
        let unknown = bias(&service).await;
        assert_ne!(first.version, unknown.version);
        assert_eq!(weight(&unknown, "Beryl"), 0.4);
        assert_eq!(weight(&unknown, "verified-module"), 0.4);
    }
}

#[tokio::test]
async fn project_cache_keys_include_incarnation_and_generation_and_fleet_is_polled_with_its_token()
{
    let fake = RecordingContextInputs::new();
    fake.script(
        "agent.fleet_identity",
        vec![
            Ok(fleet("cache-one", "Aster")),
            Ok(unchanged("cache-one")),
            Ok(fleet("cache-two", "Dahlia")),
            Ok(unchanged("cache-two")),
        ],
    );
    fake.script(
        "enumerate",
        vec![
            Ok(projects("projects-one", 1, "Garden")),
            Ok(projects("projects-one", 1, "Not a new generation")),
            Ok(projects("projects-one", 2, "Orchard")),
            Ok(projects("projects-two", 2, "Meadow")),
        ],
    );
    fake.script("catalog_list", vec![Ok(catalog()); 4]);
    let inputs = DirectoryInputs::new(Arc::new(fake.clone()));
    let first = inputs.registered_names().await.unwrap();
    assert_eq!(first.projects[0].name, "Garden");
    assert_eq!(first.projects[0].owned_repositories.len(), 1);
    assert_eq!(first.projects[0].owned_repositories[0].repo, "Cedar");
    assert_eq!(first.module_ids, ["verified-module"]);
    let cached = inputs.registered_names().await.unwrap();
    assert_eq!(cached.projects[0].name, "Garden");
    assert_eq!(cached.agents[0].display_name, "Aster");
    let generation = inputs.registered_names().await.unwrap();
    assert_eq!(generation.projects[0].name, "Orchard");
    assert_eq!(generation.agents[0].display_name, "Dahlia");
    let incarnation = inputs.registered_names().await.unwrap();
    assert_eq!(incarnation.projects[0].name, "Meadow");
    let calls = fake.calls();
    let polls: Vec<_> = calls
        .iter()
        .filter(|call| call.method == "agent.fleet_identity")
        .map(|call| &call.params)
        .collect();
    assert_eq!(
        polls,
        [
            &json!({}),
            &json!({"token": "cache-one"}),
            &json!({"token": "cache-one"}),
            &json!({"token": "cache-two"})
        ]
    );
    assert!(calls
        .iter()
        .filter(|call| call.method == "enumerate")
        .all(|call| call.params == json!({})));
}

#[tokio::test]
async fn terms_and_versions_rebuild_on_each_fleet_token_and_project_generation_change() {
    let fake = RecordingContextInputs::new();
    fake.script(
        "agent.fleet_identity",
        vec![
            Ok(fleet("cache-one", "Aster")),
            Ok(fleet("cache-two", "Dahlia")),
            Ok(unchanged("cache-two")),
        ],
    );
    fake.script(
        "enumerate",
        vec![
            Ok(projects("projects-one", 1, "Garden")),
            Ok(projects("projects-one", 1, "Garden")),
            Ok(projects("projects-one", 2, "Orchard")),
        ],
    );
    fake.script("catalog_list", vec![Ok(catalog()); 3]);
    let service = service_for(&fake);
    let original = bias(&service).await;
    let fleet_changed = bias(&service).await;
    assert_ne!(original.version, fleet_changed.version);
    assert!(!fleet_changed.terms.iter().any(|term| term.text == "Aster"));
    assert_eq!(weight(&fleet_changed, "Dahlia"), 1.0);
    let projects_changed = bias(&service).await;
    assert_ne!(fleet_changed.version, projects_changed.version);
    assert!(!projects_changed
        .terms
        .iter()
        .any(|term| term.text == "Garden"));
    assert_eq!(weight(&projects_changed, "Orchard"), 1.0);
}

#[tokio::test]
async fn admission_precedes_reads_and_uncached_directory_failure_is_transient() {
    use cortexkit_role_media::errors::RefusalClass;
    let fake = RecordingContextInputs::new();
    let service = service_for(&fake);
    let request = ContextRequest::new("agent".into(), PackPurpose::Bias);
    assert_eq!(
        service
            .for_agent("outsider", request.clone())
            .await
            .unwrap_err()
            .code,
        "unknown_agent"
    );
    assert!(fake.calls().is_empty());
    let unavailable = service
        .for_agent("reserved:callosum", request.clone())
        .await
        .unwrap_err();
    assert_eq!(unavailable.code, "agent_directory_unavailable");
    assert_eq!(unavailable.detail.class, RefusalClass::Transient);
    assert_eq!(unavailable.detail.retry_after_ms, Some(5000));
    assert_eq!(fake.calls().len(), 1);
    directory(&fake, 1);
    let missing = ContextRequest::new("missing".into(), PackPurpose::Bias);
    assert_eq!(
        service
            .for_agent("reserved:callosum", missing)
            .await
            .unwrap_err()
            .code,
        "unknown_agent"
    );
    assert!(!fake
        .calls()
        .iter()
        .any(|call| call.method == "runner_head.locate" || call.method.starts_with("context.")));
    // A transport outage can use an earlier directory answer, not invent a new agent.
    let cached = bias(&service).await;
    assert_eq!(weight(&cached, "Aster"), 1.0);
}

#[tokio::test]
async fn front_is_minimal_and_matching_versions_return_only_unchanged_and_version() {
    let fake = RecordingContextInputs::new();
    directory(&fake, 4);
    let service = service_for(&fake);
    let request = ContextRequest::new("agent".into(), PackPurpose::Front);
    let full = service
        .for_agent("reserved:callosum", request.clone())
        .await
        .unwrap();
    let ContextAnswer::Front(pack) = full else {
        panic!("expected front pack");
    };
    assert_eq!(pack.persona, "Aster");
    assert!(pack.memories.is_empty());
    assert_eq!(pack.board, json!({}));
    assert_eq!(pack.recent, json!({}));
    assert_eq!(pack.built_at_ms, 7);
    let same = service
        .for_agent(
            "reserved:callosum",
            request.with_if_version(pack.version.clone()),
        )
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(same).unwrap(),
        json!({"unchanged": true, "version": pack.version})
    );
    let first = bias(&service).await;
    let same = service
        .for_agent(
            "reserved:callosum",
            ContextRequest::new("agent".into(), PackPurpose::Bias)
                .with_if_version(first.version.clone()),
        )
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(same).unwrap(),
        json!({"unchanged": true, "version": first.version})
    );
}
