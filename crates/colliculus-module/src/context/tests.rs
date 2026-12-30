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
async fn stream_transcribe_privacy_is_served_from_empty_and_explicit_configs() {
    use serde_json::json;
    for (text, media, bias_remote) in [
        (json!({}), MediaPrivacy::RemoteAllowed, true),
        (
            json!({"privacy": {"transcribe": {"media": "local_only", "bias_remote": false},
                                "stream_transcribe": {"media": "local_only", "bias_remote": false}}}),
            MediaPrivacy::LocalOnly,
            false,
        ),
    ] {
        let config = crate::config::Config::from_document(&text).unwrap();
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

/// Apps read a missing kind as "keep local", so a pack must say for every kind
/// what the module would do with a request for a cloud engine.
#[tokio::test]
async fn packs_name_every_kind_with_the_rule_the_module_enforces() {
    use serde_json::json;
    for kind in [
        Kind::Transcribe,
        Kind::StreamTranscribe,
        Kind::Synthesize,
        Kind::Image,
        Kind::Video,
        Kind::Realtime,
    ] {
        let speech = matches!(kind, Kind::Transcribe | Kind::StreamTranscribe);
        for (setting, media) in [
            (None, MediaPrivacy::RemoteAllowed),
            (Some("remote_allowed"), MediaPrivacy::RemoteAllowed),
            (Some("local_only"), MediaPrivacy::LocalOnly),
        ] {
            let document = setting.map_or_else(
                || json!({}),
                |setting| {
                    let mut rule = json!({"media": setting});
                    if speech {
                        rule["bias_remote"] = json!(true);
                    }
                    json!({"privacy": {(kind.as_str()): rule}})
                },
            );
            let config = crate::config::Config::from_document(&document).unwrap();
            let enforced = colliculus_core::privacy::MediaRules::from(config.privacy.clone());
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
                assert_eq!(privacy.len(), 6, "{document}: {purpose:?}");
                assert_eq!(privacy[&kind].media, media, "{document}: {purpose:?}");
                assert_eq!(privacy[&kind].bias_remote, speech, "{document}");
                for (kind, rule) in &privacy {
                    assert_eq!(
                        enforced.check(kind, false).is_err(),
                        rule.media == MediaPrivacy::LocalOnly,
                        "{document}: {purpose:?}, {kind:?}"
                    );
                }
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
    assert_eq!(weight(&first, "Garden"), 0.4);
    assert_eq!(weight(&first, "Cedar"), 0.4);
    // The five others are CortexKit's own words.
    assert_eq!(first.terms.len(), 10);
    assert!(first.prompt.is_none());
    assert_eq!(
        serde_json::to_value(&first.privacy).unwrap(),
        json!({
            "transcribe": {"media": "remote_allowed", "bias_remote": true},
            "stream_transcribe": {"media": "remote_allowed", "bias_remote": true},
            "synthesize": {"media": "remote_allowed", "bias_remote": false},
            "image": {"media": "remote_allowed", "bias_remote": false},
            "video": {"media": "remote_allowed", "bias_remote": false},
            "realtime": {"media": "remote_allowed", "bias_remote": false}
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
            } else {
                expected["newest"] = json!(16);
            }
            assert_eq!(call.params, expected);
        }
    }
}

#[tokio::test]
async fn a_call_starts_with_as_many_summary_tokens_as_its_model_has_room_for() {
    for (model, tokens) in [
        ("openai/gpt-live-1.2", 16_384),
        ("google/gemini-live-1", 8_192),
    ] {
        let fake = RecordingContextInputs::new();
        directory(&fake, 1);
        fake.script("runner_head.locate", vec![Ok(head("head-one"))]);
        fake.script("context.summaries", vec![Ok(summaries())]);
        let config = crate::config::Config {
            call_model: model.into(),
            ..Default::default()
        };
        with_inputs(Arc::new(fake.clone()), Arc::new(FixedClock), &config)
            .for_agent(
                "reserved:callosum",
                ContextRequest::new("agent".into(), PackPurpose::Front),
            )
            .await
            .unwrap();
        let calls = fake.calls();
        let read = calls
            .iter()
            .find(|call| call.method == "context.summaries")
            .unwrap();
        assert_eq!(read.params["budget_tokens"], tokens, "{model}");
        assert_eq!(read.params["newest"], 4);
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
    assert_eq!(weight(&projects_changed, "Orchard"), 0.4);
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

/// Magic Context's own `mc-context-read/v1` replies, generated from its real
/// handlers and copied unchanged; `SHA256SUMS` pins every file.
fn mc_samples() -> std::path::PathBuf {
    use sha2::{Digest, Sha256};
    let root =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/mc-context-read-v1");
    let sums = std::fs::read_to_string(root.join("SHA256SUMS")).unwrap();
    for line in sums.lines() {
        let (expected, name) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(root.join(name)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(&bytes)), expected, "{name}");
    }
    root
}

/// Script one sample's reply as the route carries it: a result arrives as the
/// reply body, a refusal as the module error.
fn script_sample(fake: &RecordingContextInputs, name: &str) -> Value {
    let sample: Value =
        serde_json::from_slice(&std::fs::read(mc_samples().join(name)).unwrap()).unwrap();
    let reply = match sample["response"].get("error") {
        Some(error) => Err(PeerError::Refused(error.clone())),
        None => Ok(sample["response"].clone()),
    };
    fake.script(sample["request"]["method"].as_str().unwrap(), vec![reply]);
    sample
}

fn sample_head(sample: &Value) -> colliculus_core::context::HeadSession {
    let session = &sample["request"]["params"]["session"];
    colliculus_core::context::HeadSession {
        runner_module: "invented-runner".into(),
        harness: session["harness"].as_str().unwrap().into(),
        session: session["session"].as_str().unwrap().into(),
        residence_epoch: 1,
    }
}

#[tokio::test]
async fn magic_context_recent_and_newest_summaries_decode_real_samples_and_refusals() {
    use colliculus_core::context::{ContextInputError, RecentLines};
    let fake = RecordingContextInputs::new();
    let inputs = DirectoryInputs::new(Arc::new(fake.clone()));

    let sample = script_sample(&fake, "summaries-newest.json");
    let params = &sample["request"]["params"];
    let summaries = inputs
        .summaries(
            &sample_head(&sample),
            params["budget_tokens"].as_u64().unwrap(),
            Some(params["newest"].as_u64().unwrap() as u32),
        )
        .await
        .unwrap();
    assert_eq!(fake.calls().last().unwrap().params, *params);
    assert_eq!(
        summaries
            .iter()
            .map(|summary| summary.text.as_str())
            .collect::<Vec<_>>(),
        [
            "## 5-6 · The off-by-one fix\nThe off-by-one fix: the full account.",
            "## 3-4 · Reading and testing the parser\nReading and testing the parser: the full account.",
        ]
    );

    for name in ["recent.json", "recent-cut.json"] {
        let sample = script_sample(&fake, name);
        let params = &sample["request"]["params"];
        let recent = inputs
            .recent(
                &sample_head(&sample),
                params["budget_tokens"].as_u64().unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(fake.calls().last().unwrap().params, *params);
        let result = &sample["response"]["result"];
        assert_eq!(
            recent,
            RecentLines {
                text: result["text"].as_str().unwrap().into(),
                from_message: result["from_message"].as_u64(),
                through_message: result["through_message"].as_u64(),
                tokens: result["tokens"].as_u64().unwrap(),
                summarized_through: Some(6),
                cut: name == "recent-cut.json",
            }
        );
        let kept = recent.after(recent.summarized_through);
        if name == "recent.json" {
            // Messages 1-6 are covered by the newest summary.
            assert!(kept.starts_with("[7] U: Now explain the fix:"));
            assert!(!kept.contains("[1] U:") && !kept.contains("[2-6] A:"));
            assert_eq!(kept.lines().count(), 4);
        } else {
            assert_eq!(kept, recent.text);
            assert!(kept.starts_with("[10] A: … "));
        }
    }

    let sample = script_sample(&fake, "recent-unknown-session.json");
    assert_eq!(
        inputs.recent(&sample_head(&sample), 1000).await,
        Err(ContextInputError::UnknownSession)
    );
    let sample = script_sample(&fake, "recent-transient.json");
    assert_eq!(
        inputs.recent(&sample_head(&sample), 1000).await,
        Err(ContextInputError::Transient {
            retry_after_ms: Some(2000)
        })
    );
}

/// Prefrontal's own `head_reader.board` replies, generated from its real handler
/// and copied unchanged; `SHA256SUMS` pins every file.
fn board_sample(name: &str) -> Value {
    use sha2::{Digest, Sha256};
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/head-reader-board-v1");
    let sums = std::fs::read_to_string(root.join("SHA256SUMS")).unwrap();
    for line in sums.lines() {
        let (expected, file) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(root.join(file)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(&bytes)), expected, "{file}");
    }
    serde_json::from_slice(&std::fs::read(root.join(name)).unwrap()).unwrap()
}

#[tokio::test]
async fn prefrontal_board_replays_prefrontal_samples() {
    use colliculus_core::context::{Board, BoardItem, BoardLane, ContextInputError};
    let names = [
        "admitted.json",
        "empty-board.json",
        "refused-call-mismatch.json",
        "refused-expired.json",
        "refused-no-lease.json",
        "refused-principal.json",
    ];
    let samples: Vec<Value> = names.iter().map(|name| board_sample(name)).collect();
    let fake = RecordingContextInputs::new();
    let inputs = DirectoryInputs::new(Arc::new(fake.clone()));
    fake.script(
        "head_reader.board",
        samples
            .iter()
            .map(|sample| match sample["reply"].get("error") {
                Some(error) => Err(PeerError::Refused(error.clone())),
                None => Ok(sample["reply"].clone()),
            })
            .collect(),
    );
    let mut replies = Vec::new();
    for sample in &samples {
        let params = &sample["request"]["params"];
        replies.push(
            inputs
                .board(
                    params["agent_id"].as_str().unwrap(),
                    params["call_id"].as_str().unwrap(),
                )
                .await,
        );
    }
    for (call, sample) in fake.calls().iter().zip(&samples) {
        assert_eq!(call.method, "head_reader.board");
        assert_eq!(call.params, sample["request"]["params"]);
    }
    let board = replies[0].clone().unwrap();
    assert_eq!(
        board,
        Board {
            board_seq: 6,
            lanes: vec![
                BoardLane {
                    title: "Finished planning".into(),
                    status: "Working".into(),
                    done: 1,
                    items: vec![],
                },
                BoardLane {
                    title: "Ship board".into(),
                    status: "Working".into(),
                    done: 2,
                    items: vec![
                        BoardItem {
                            text: "Plan".into(),
                            state: "pending".into(),
                            waiting_on: None,
                            eta: None,
                        },
                        BoardItem {
                            text: "Implement".into(),
                            state: "active".into(),
                            waiting_on: None,
                            eta: Some(json!("1970-01-01T00:05:00Z")),
                        },
                        BoardItem {
                            text: "Review".into(),
                            state: "blocked".into(),
                            waiting_on: Some(json!("BUILD")),
                            eta: Some(json!("1970-01-01T06:00:00.300Z")),
                        },
                    ],
                },
            ],
        }
    );
    assert_eq!(
        board.render(),
        "Each item names a goal. None of them is reached yet, also where it reads like a fact.\n- Finished planning (Working, 1 done)\n- Ship board (Working, 2 done)\n  - [pending] Plan\n  - [active] Implement (eta 1970-01-01T00:05:00Z)\n  - [blocked] Review (waiting on BUILD) (eta 1970-01-01T06:00:00.300Z)"
    );
    let empty = replies[1].clone().unwrap();
    assert_eq!((empty.board_seq, empty.lanes.len()), (2, 0));
    // Every refusal leaves the call's context without a board; none is retried.
    for reply in &replies[2..] {
        assert_eq!(reply, &Err(ContextInputError::Unavailable));
    }
}
