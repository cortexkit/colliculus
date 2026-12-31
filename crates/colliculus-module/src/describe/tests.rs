use super::*;
use cortexkit_role_media::describe::check_describe;
use cortexkit_role_media::{
    bias::{BiasLimit, BiasUnit},
    describe::{Kind, LatencyClass},
};

fn transcription_engines(facts: &cortexkit_role_media::describe::Describe) -> [&Engine; 3] {
    [
        ("openai", "gpt-transcribe"),
        ("google", "gemini-4-hydrogen"),
        ("google", "gemini-3.5-transcribe"),
    ]
    .map(|(provider, model)| {
        facts
            .engines
            .iter()
            .find(|engine| engine.provider == provider && engine.model == model)
            .expect("compiled transcription engine must be declared")
    })
}

#[test]
fn compiled_kind_and_model_never_repeat_across_providers() {
    // Routers older than role-routing 0.7.12 reject a whole declaration when
    // two providers share a kind/model pair. Drop this guard once routing runs
    // 0.7.12 or later everywhere that consumes these declarations.
    let mut providers = std::collections::BTreeMap::new();
    for row in colliculus_engines::rows::compiled_rows().unwrap() {
        let engine = row.engine;
        if let Some(previous) =
            providers.insert((engine.kind, engine.model), engine.provider.clone())
        {
            assert_eq!(
                previous, engine.provider,
                "kind/model repeats across providers"
            );
        }
    }
}

#[test]
fn default_catalog_keeps_production_groups_and_engines() {
    let catalog = EngineCatalog::default();
    assert_eq!(catalog.facts, describe().unwrap());
    assert_eq!(
        catalog.facts.groups,
        [
            Group::Jobs,
            Group::UsageFeed,
            Group::BiasPacks,
            Group::StreamTranscribe,
            Group::Realtime,
            Group::VoiceFront,
            Group::WordTimes,
            Group::RealtimeLanguages,
        ]
    );
    assert_eq!(
        transcription_engines(&catalog.facts)
            .into_iter()
            .map(|engine| (engine.provider.as_str(), engine.model.as_str()))
            .collect::<Vec<_>>(),
        [
            ("openai", "gpt-transcribe"),
            ("google", "gemini-4-hydrogen"),
            ("google", "gemini-3.5-transcribe")
        ]
    );
    assert_eq!(catalog.facts.jobs_survive_restart, Some(true));
}

#[test]
fn production_facts_pass_the_contract_checker() {
    let describe = describe().unwrap();
    check_describe(&describe).unwrap();
    assert_eq!(
        describe.groups,
        vec![
            Group::Jobs,
            Group::UsageFeed,
            Group::BiasPacks,
            Group::StreamTranscribe,
            Group::Realtime,
            Group::VoiceFront,
            Group::WordTimes,
            Group::RealtimeLanguages,
        ]
    );
    assert_eq!(describe.jobs_survive_restart, Some(true));
    let [first, second, third] = transcription_engines(&describe);
    assert_eq!(
        (&*first.provider, &*first.model),
        ("openai", "gpt-transcribe")
    );
    assert_eq!(
        (&*second.provider, &*second.model),
        ("google", "gemini-4-hydrogen")
    );
    assert_eq!(
        first.formats,
        ["audio/mp4", "audio/mpeg", "audio/wav", "audio/flac"]
    );
    assert_eq!(second.formats, ["audio/wav", "audio/mpeg", "audio/flac"]);
    assert_eq!(first.max_input_bytes, Some(26_214_400));
    assert_eq!(second.max_input_bytes, Some(14_680_064));
    assert_eq!(first.max_duration_ms, Some(1_500_000));
    assert_eq!(second.max_duration_ms, Some(3_600_000));
    assert_eq!(first.bias_limit, Some(BiasLimit::new(BiasUnit::Phrase, 50)));
    assert_eq!(
        second.bias_limit,
        Some(BiasLimit::new(BiasUnit::Phrase, 100))
    );
    for engine in [first, second] {
        assert!(!engine.local);
        assert_eq!(engine.kind, Kind::Transcribe);
        assert_eq!(engine.latency_class, LatencyClass::Interactive);
        assert_eq!(
            engine.languages.as_ref().unwrap(),
            &["en", "tr", "de", "fr", "es", "it", "pt", "nl"]
        );
    }
    assert_eq!(third.model, "gemini-3.5-transcribe");
    assert_eq!(third.kind, Kind::Transcribe);
    assert!(!third.local);
    assert_eq!(third.latency_class, LatencyClass::Interactive);
    assert_eq!(third.max_input_bytes, Some(73_400_320));
    assert_eq!(third.max_duration_ms, Some(3_600_000));
    assert_eq!(
        third.bias_limit,
        Some(BiasLimit::new(BiasUnit::Phrase, 1000))
    );
    assert_eq!(
        third.formats,
        [
            "audio/wav",
            "audio/mp3",
            "audio/aiff",
            "audio/aac",
            "audio/ogg",
            "audio/flac",
            "audio/mpeg",
            "audio/m4a",
            "audio/l16",
            "audio/opus",
            "audio/webm"
        ]
    );
    // Primary subtags of Google's documented codes, so `en` and `en-GB` are
    // both admitted; the adapter maps a tag to a documented code or none.
    let languages = third.languages.as_ref().unwrap();
    assert!(languages.iter().any(|language| language == "en"));
    assert!(languages.iter().any(|language| language == "tr"));
}
