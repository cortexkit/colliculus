use super::*;
use colliculus_engines::engine::Engine as EngineAdapter;
use colliculus_module::{
    service::{assemble, assemble_with_usage_reader, AssemblyInputs},
    vault::ScopedVault,
};

pub(super) fn services(fixtures: &Fixtures) -> Services {
    services_with_injection(fixtures, true)
}

pub(super) fn services_with_injection(fixtures: &Fixtures, inject: bool) -> Services {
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
        if row.engine.kind == cortexkit_role_media::describe::Kind::Realtime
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
        let mut transcription = row.clone();
        transcription.engine.model = row.transcription_model.clone().unwrap();
        transcription.rate_keys = vec!["rate.input_audio.per_second".into()];
        priced_rows.push(transcription);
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
            notice_display: Arc::new(colliculus_module::peers::fake::RunnerFake::new()),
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
    match fixtures.usage_reader.read().unwrap().clone() {
        Some(reader) => assemble_with_usage_reader(inputs, reader),
        None => assemble(inputs),
    }
    .expect("real service assembly")
}
