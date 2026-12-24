use super::*;
use colliculus_core::budget::Budget;
use colliculus_engines::engine::Engine as EngineAdapter;
use colliculus_module::{
    service::{assemble, assemble_with_usage_reader, AssemblyInputs},
    vault::ScopedVault,
};

pub(super) fn services(fixtures: &Fixtures) -> Services {
    services_with_options(fixtures, true, None, false)
}

pub(super) fn sample_services(fixtures: &Fixtures, budget: Option<Budget>) -> Services {
    services_with_options(fixtures, true, budget, true)
}

pub(super) fn services_with_injection(fixtures: &Fixtures, inject: bool) -> Services {
    services_with_options(fixtures, inject, None, false)
}

fn services_with_options(
    fixtures: &Fixtures,
    inject: bool,
    budget: Option<Budget>,
    samples: bool,
) -> Services {
    if !inject {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    }
    let config = fixtures.config.read().unwrap().clone();
    let clock: Arc<dyn Clock> = Arc::new(fixtures.clock.clone());
    let facts = fixtures.catalog.read().unwrap().facts.engines.clone();
    let engine: Arc<dyn EngineAdapter> = fixtures.engine.clone();
    let engines = facts
        .iter()
        .map(|fact| {
            (
                (fact.kind.clone(), fact.provider.clone(), fact.model.clone()),
                engine.clone(),
            )
        })
        .collect();
    let (mut rows, _) = colliculus_engines::rows::synthetic_inventory(&facts);
    for row in &mut rows {
        if super::openai_live::is_live(&row.engine) {
            row.family = colliculus_engines::rows::Family::OpenaiLive;
            row.transcription_model = None;
            row.purposes = vec![cortexkit_role_media::realtime::RealtimePurpose::VoiceFront];
        } else if super::gemini::is_live(&row.engine) {
            row.family = colliculus_engines::rows::Family::GeminiLive;
            row.transcription_model = None;
            row.rate_keys = colliculus_engines::rows::compiled_rows()
                .unwrap()
                .into_iter()
                .find(|compiled| compiled.engine.model == row.engine.model)
                .unwrap()
                .rate_keys;
            row.purposes = vec![cortexkit_role_media::realtime::RealtimePurpose::VoiceFront];
        } else if row.engine.kind == cortexkit_role_media::describe::Kind::Realtime
            && row.engine.provider == "fixture"
        {
            row.transcription_model = Some("companion-transcribe".into());
        }
    }
    let mut priced_rows = rows.clone();
    for row in rows
        .iter()
        .filter(|row| row.engine.kind == cortexkit_role_media::describe::Kind::Realtime)
    {
        if let Some(model) = &row.transcription_model {
            let mut transcription = row.clone();
            transcription.engine.model = model.clone();
            transcription.rate_keys = vec!["rate.input_audio.per_second".into()];
            priced_rows.push(transcription);
        }
    }
    let bases: BTreeMap<_, _> = priced_rows
        .iter()
        .map(|row| {
            (
                row.key(),
                colliculus_engines::rows::seed_wire_api(&row.engine.provider)
                    .unwrap_or("https://127.0.0.1")
                    .to_owned(),
            )
        })
        .collect();
    let catalog = colliculus_module::service::fake::synthetic_catalog(
        fixtures.store.clone(),
        &priced_rows,
        &bases,
    );
    let context = Arc::new(colliculus_module::context::with_inputs(
        fixtures.inputs.clone(),
        clock.clone(),
        &config,
    ));
    let runner = fixtures.runner.clone();
    let inputs = AssemblyInputs {
        voice_front: Some(colliculus_module::realtime::VoiceFrontInputs {
            directory: Arc::new(colliculus_module::context::DirectoryInputs::new(
                fixtures.inputs.clone(),
            )),
            context: context.clone(),
            runner: Arc::new(move |_| runner.client(std::time::Duration::from_secs(1))),
            leases: fixtures.inputs.clone(),
            notice_display: Arc::new(fixtures.display.clone()),
        }),
        stream_engines: inject.then(|| {
            facts
                .iter()
                .filter(|engine| {
                    engine.kind == cortexkit_role_media::describe::Kind::StreamTranscribe
                })
                .map(|engine| {
                    (
                        (
                            engine.kind.clone(),
                            engine.provider.clone(),
                            engine.model.clone(),
                        ),
                        Arc::new(super::live::Adapter {
                            model: engine.model.clone(),
                            state: fixtures.live.clone(),
                            fixtures: fixtures.clone(),
                        })
                            as Arc<dyn colliculus_engines::engine::stream::StreamEngine>,
                    )
                })
                .collect()
        }),
        realtime_engines: inject.then(|| {
            facts
                .iter()
                .filter(|engine| engine.kind == cortexkit_role_media::describe::Kind::Realtime)
                .map(|engine| {
                    (
                        (
                            engine.kind.clone(),
                            engine.provider.clone(),
                            engine.model.clone(),
                        ),
                        Arc::new(super::live::Adapter {
                            model: engine.model.clone(),
                            state: fixtures.live.clone(),
                            fixtures: fixtures.clone(),
                        })
                            as Arc<dyn colliculus_engines::engine::realtime::RealtimeEngine>,
                    )
                })
                .collect()
        }),
        store: fixtures.store.clone(),
        clock: clock.clone(),
        routing: Arc::new(
            fixtures
                .routing
                .read()
                .unwrap()
                .client()
                .with_bus(fixtures.bus.clone()),
        ),
        vault: Arc::new(ScopedVault::new(fixtures.vault.clone())),
        inventory: fixtures.inventory.read().unwrap().clone(),
        context,
        engines,
        rows,
        catalog,
        facts,
        config,
    };
    let adapters = inject.then(|| {
        inputs
            .rows
            .iter()
            .filter(|row| super::gemini::is_live(&row.engine))
            .map(|row| {
                (
                    row.key(),
                    Arc::new(if samples {
                        super::gemini::Adapter::sample()
                    } else {
                        super::gemini::Adapter::default()
                    })
                        as Arc<dyn colliculus_engines::gemini_live::GeminiLiveEngine>,
                )
            })
            .collect()
    });
    let mut services = match (fixtures.usage_reader.read().unwrap().clone(), budget) {
        (Some(reader), None) => assemble_with_usage_reader(inputs, reader),
        (None, None) => assemble(inputs),
        // Scripted-budget samples do not read the usage feed; keep its configured
        // principal separate from the spending owner used by the real supervisor.
        (_, Some(budget)) => colliculus_module::service::assemble_with_budget(inputs, budget),
    }
    .expect("real service assembly");
    *fixtures.media_rules.write().unwrap() = Some(
        services
            .calls
            .as_ref()
            .expect("assembled calls")
            .media_rules(),
    );
    if let Some(adapters) = adapters {
        let calls = Arc::get_mut(services.calls.as_mut().expect("assembled calls"))
            .expect("calls not shared before handler startup");
        calls.set_gemini_adapters(adapters);
        calls.set_openai_live_adapter(Arc::new(super::openai_live::Adapter::new(fixtures)));
    }
    services
}
