use super::*;
use cortexkit_role_media::{
    bias::{BiasPack, ContextAnswer},
    describe::Kind,
};

mod front;
mod ranking;
mod service;

fn names() -> RegisteredNames {
    RegisteredNames {
        agents: vec![RegisteredAgent {
            agent_id: "agent".into(),
            display_name: "Agent".into(),
            workspace_id: Some("home".into()),
        }],
        ..Default::default()
    }
}

fn bias(answer: ContextAnswer) -> BiasPack {
    match answer {
        ContextAnswer::Bias(pack) => pack,
        _ => panic!("expected bias pack"),
    }
}

fn terms(pack: &BiasPack) -> Vec<(&str, f64)> {
    pack.terms
        .iter()
        .map(|term| (term.text.as_str(), term.weight))
        .collect()
}

fn build(names: &RegisteredNames, magic: &MagicContext) -> BiasPack {
    bias(
        ContextBuilder::new(ContextConfig::default())
            .build_bias("agent", names, magic, 100)
            .unwrap(),
    )
}

#[test]
fn registered_names_only_have_four_tiers_in_first_appearance_order() {
    let mut names = names();
    names.agents.push(RegisteredAgent {
        agent_id: "other".into(),
        display_name: "Neighbor".into(),
        workspace_id: Some("away".into()),
    });
    names.projects = vec![
        RegisteredProject {
            name: "SameProject".into(),
            workspace_id: Some("home".into()),
            owned_repositories: vec![OwnedRepository {
                owner: "team".into(),
                repo: "prefrontal-core".into(),
            }],
        },
        RegisteredProject {
            name: "Elsewhere".into(),
            workspace_id: Some("away".into()),
            owned_repositories: vec![],
        },
    ];
    names.module_ids = ["zeta", "ModZulu", "Cortex", "MemoryMod", "ModAlpha"]
        .map(String::from)
        .into();
    let magic = MagicContext {
        summaries: vec![Summary {
            title: "Neighbor then CORTEX and team/prefrontal-core".into(),
            text: "ModAlpha Elsewhere unregistered invention".into(),
        }],
        memories: vec!["MemoryMod then ModZulu and another invention".into()],
    };
    let pack = build(&names, &magic);
    assert_eq!(
        terms(&pack),
        vec![
            ("team/prefrontal-core", 1.0),
            ("prefrontal-core", 1.0),
            ("Agent", 1.0),
            ("SameProject", 1.0),
            ("Neighbor", 0.8),
            ("Cortex", 0.8),
            ("ModAlpha", 0.8),
            ("Elsewhere", 0.8),
            ("MemoryMod", 0.6),
            ("ModZulu", 0.6),
            ("zeta", 0.4),
        ]
    );
    assert!(pack.prompt.is_none());
}

#[test]
fn summary_title_then_text_then_answer_order_then_memory_and_offsets() {
    let mut names = names();
    names.module_ids = [
        "Later",
        "Alpha",
        "Zulu",
        "Beta",
        "MemorySecond",
        "MemoryFirst",
        "Unseen",
    ]
    .map(String::from)
    .into();
    let magic = MagicContext {
        summaries: vec![
            Summary {
                title: "Beta Alpha".into(),
                text: "Zulu".into(),
            },
            Summary {
                title: "Later Alpha".into(),
                text: String::new(),
            },
        ],
        memories: vec!["MemoryFirst".into(), "MemorySecond".into()],
    };
    assert_eq!(
        terms(&build(&names, &magic)),
        vec![
            ("Agent", 1.0),
            ("Beta", 0.8),
            ("Alpha", 0.8),
            ("Zulu", 0.8),
            ("Later", 0.8),
            ("MemoryFirst", 0.6),
            ("MemorySecond", 0.6),
            ("Unseen", 0.4),
        ]
    );
}

#[test]
fn whole_word_matching_uses_unicode_alphanumeric_boundaries_and_overlaps() {
    let mut names = names();
    names.module_ids = [
        "repo",
        "prefrontal-core",
        "owner/repo",
        "a-a",
        "word",
        "東京",
        "end",
    ]
    .map(String::from)
    .into();
    let magic = MagicContext {
        summaries: vec![Summary {
            title: "éword word2 _WORD_ x東京y (東京) xa-a-a (OWNER/REPO) PREFRONTAL-CORE end"
                .into(),
            text: String::new(),
        }],
        ..Default::default()
    };
    assert_eq!(
        terms(&build(&names, &magic)),
        vec![
            ("Agent", 1.0),
            ("word", 0.8),
            ("東京", 0.8),
            ("a-a", 0.8),
            ("owner/repo", 0.8),
            ("repo", 0.8),
            ("prefrontal-core", 0.8),
            ("end", 0.8),
        ]
    );
}

#[test]
fn dedup_keeps_highest_rank_and_unseen_names_use_lowercase_code_point_order() {
    let mut names = names();
    names.agents[0].display_name = "ALPHA".into();
    names.module_ids = ["alpha", "ß", "Zebra", "éclair", "Äther", "ALPHA", "äther"]
        .map(String::from)
        .into();
    let pack = build(
        &names,
        &MagicContext {
            memories: vec!["alpha".into()],
            ..Default::default()
        },
    );
    assert_eq!(
        terms(&pack),
        vec![
            ("ALPHA", 1.0),
            ("Zebra", 0.4),
            ("ß", 0.4),
            ("Äther", 0.4),
            ("éclair", 0.4)
        ]
    );
    names.module_ids.reverse();
    assert_eq!(
        pack.version,
        build(
            &names,
            &MagicContext {
                memories: vec!["alpha".into()],
                ..Default::default()
            }
        )
        .version
    );
}

#[test]
fn names_longer_than_256_characters_are_dropped_not_truncated() {
    let mut names = names();
    names.module_ids = vec![
        "é".repeat(256),
        "q".repeat(257),
        "é".repeat(257),
        String::new(),
    ];
    let pack = build(&names, &MagicContext::default());
    assert_eq!(pack.terms.len(), 2);
    assert_eq!(pack.terms[1].text, "é".repeat(256));
}

#[test]
fn absent_workspaces_do_not_make_unassigned_projects_tier_one() {
    let mut names = names();
    names.agents[0].workspace_id = None;
    names.projects.push(RegisteredProject {
        name: "Unassigned".into(),
        workspace_id: None,
        owned_repositories: vec![],
    });
    assert_eq!(
        terms(&build(&names, &MagicContext::default())),
        vec![("Agent", 1.0), ("Unassigned", 0.4)]
    );
}

#[test]
fn no_magic_context_uses_only_tiers_one_and_four() {
    let mut names = names();
    names.module_ids = vec!["Zulu".into(), "Alpha".into()];
    assert_eq!(
        terms(&build(&names, &MagicContext::default())),
        vec![("Agent", 1.0), ("Alpha", 0.4), ("Zulu", 0.4)]
    );
}

#[test]
fn byte_cap_measures_complete_serialized_answer_and_hashes_after_trimming() {
    let mut names = names();
    names.module_ids = vec!["A\"quoted\n名".into(), "Zulu".into()];
    let full = build(&names, &MagicContext::default());
    let full_size = serde_json::to_vec(&ContextAnswer::Bias(full.clone()))
        .unwrap()
        .len();
    let mut config = ContextConfig {
        pack_max_bytes: full_size,
        ..Default::default()
    };
    let exact = ContextBuilder::new(config.clone())
        .build_bias("agent", &names, &MagicContext::default(), 100)
        .unwrap();
    assert_eq!(bias(exact).terms, full.terms);
    config.pack_max_bytes -= 1;
    let trimmed = ContextBuilder::new(config.clone())
        .build_bias("agent", &names, &MagicContext::default(), 100)
        .unwrap();
    assert!(serde_json::to_vec(&trimmed).unwrap().len() <= config.pack_max_bytes);
    let trimmed = bias(trimmed);
    assert_eq!(trimmed.terms, full.terms[..2]);
    names.module_ids.pop();
    assert_eq!(
        trimmed.version,
        build(&names, &MagicContext::default()).version
    );
    assert_ne!(trimmed.version, full.version);
    config.pack_max_bytes = 0;
    assert_eq!(
        ContextBuilder::new(config)
            .build_bias("agent", &names, &MagicContext::default(), 100)
            .unwrap_err()
            .code,
        "pack_too_large"
    );
}

#[test]
fn independent_version_vectors_pin_fixed_decimal_weights_and_front_content() {
    let builder = ContextBuilder::new(ContextConfig::default());
    let pack = bias(
        builder
            .build_bias("agent", &names(), &MagicContext::default(), 100)
            .unwrap(),
    );
    assert_eq!(
        pack.version,
        "30a7c53035e05ab685066f0ac5eb2fc6d5ef868a20d4fcb0b4e66235fbcdb9d8"
    );
    assert_eq!(
        pack.version,
        bias(
            builder
                .build_bias("agent", &names(), &MagicContext::default(), u64::MAX)
                .unwrap()
        )
        .version
    );
    assert_eq!(pack.privacy.len(), 6);
    for kind in [Kind::Image, Kind::Synthesize, Kind::Video, Kind::Realtime] {
        assert_eq!(
            pack.privacy[&kind],
            cortexkit_role_media::bias::PrivacyRule::new(
                cortexkit_role_media::bias::MediaPrivacy::RemoteAllowed,
                false
            ),
            "{kind:?}"
        );
    }
    for kind in [Kind::Transcribe, Kind::StreamTranscribe] {
        let rule = &pack.privacy[&kind];
        assert_eq!(
            rule.media,
            cortexkit_role_media::bias::MediaPrivacy::RemoteAllowed
        );
        assert!(rule.bias_remote);
    }
    let front = builder
        .build_front("Agent", &FrontParts::default(), 100)
        .unwrap();
    let ContextAnswer::Front(front) = front else {
        panic!("expected front pack")
    };
    assert_eq!(
        front.version,
        "a3a5eba6362ef5893c88ee1676942d239a21b8589954d6a938eb1644101d9b63"
    );
    assert_eq!(front.privacy, pack.privacy);
    assert!(front.memories.is_empty());
    assert_eq!(front.board, serde_json::json!({}));
    assert_eq!(front.recent, serde_json::json!({}));
    assert_ne!(front.version, pack.version);
    let ContextAnswer::Front(changed) = builder
        .build_front("Other", &FrontParts::default(), 100)
        .unwrap()
    else {
        panic!("expected front pack")
    };
    assert_ne!(changed.version, front.version);
}

#[test]
fn privacy_version_keys_sort_by_utf16_not_rust_code_point_order() {
    use cortexkit_role_media::bias::{MediaPrivacy, PrivacyRule};
    let config = ContextConfig {
        privacy: std::collections::BTreeMap::from([
            (
                Kind::new("\u{e000}"),
                PrivacyRule::new(MediaPrivacy::RemoteAllowed, true),
            ),
            (
                Kind::new("😀"),
                PrivacyRule::new(MediaPrivacy::LocalOnly, false),
            ),
        ]),
        ..Default::default()
    };
    let pack = bias(
        ContextBuilder::new(config)
            .build_bias("agent", &names(), &MagicContext::default(), 100)
            .unwrap(),
    );
    assert_eq!(
        pack.version,
        "c422aa81fe915b7b2dc3121b0ec39b0c773dd3dd83c852c4f954626580d8abb6"
    );
}
