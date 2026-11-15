use super::*;
use colliculus_engines::engine::Engine as EngineAdapter;
use colliculus_module::{
    service::{assemble, AssemblyInputs},
    vault::ScopedVault,
};

pub(super) fn services(fixtures: &Fixtures) -> Services {
    services_with_injection(fixtures, true)
}

pub(super) fn services_with_injection(fixtures: &Fixtures, inject: bool) -> Services {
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
    let (rows, bases) = colliculus_engines::rows::synthetic_inventory(&facts);
    let catalog = colliculus_module::service::fake::synthetic_catalog(
        fixtures.store.clone(),
        &rows,
        bases.as_ref(),
    );
    assemble(AssemblyInputs {
        voice_front: None,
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
        routing: Arc::new(fixtures.routing.read().unwrap().client()),
        vault: Arc::new(ScopedVault::new(fixtures.vault.clone())),
        inventory: fixtures.inventory.read().unwrap().clone(),
        context: Arc::new(colliculus_module::context::with_inputs(
            fixtures.inputs.clone(),
            clock,
            &config,
        )),
        engines,
        rows,
        catalog,
        facts,
        config,
    })
    .expect("real service assembly")
}
