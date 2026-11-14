use super::*;
use colliculus_engines::engine::Engine as EngineAdapter;
use colliculus_module::{
    service::{assemble, AssemblyInputs},
    vault::ScopedVault,
};

pub(super) fn services(fixtures: &Fixtures) -> Services {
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
