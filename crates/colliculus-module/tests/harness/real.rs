use super::*;
use colliculus_core::budget::Budget;
use colliculus_engines::{engine::Engine as EngineAdapter, gemini_live::LiveModel};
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

pub(crate) fn services_with_injection(fixtures: &Fixtures, inject: bool) -> Services {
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
    fixtures
        .engine
        .set_vendor(fixtures.vendor.read().unwrap().clone());
    let engine: Arc<dyn EngineAdapter> = fixtures.engine.clone();
    let mut engines: BTreeMap<_, _> = facts
        .iter()
        .map(|fact| {
            (
                (fact.kind.clone(), fact.provider.clone(), fact.model.clone()),
                engine.clone(),
            )
        })
        .collect();
    if let Some(speech) = fixtures.local_speech.read().unwrap().as_ref() {
        engines.extend(speech.engines());
    }
    let compiled = colliculus_engines::rows::compiled_rows().unwrap();
    let (mut rows, _) = colliculus_engines::rows::synthetic_inventory(&facts);
    for row in &mut rows {
        if super::openai_live::is_live(&row.engine) {
            row.family = colliculus_engines::rows::Family::OpenaiLive;
        } else if super::gemini::is_live(&row.engine) {
            row.family = colliculus_engines::rows::Family::GeminiLive;
        }
        // The kit also declares the model under another kind; its one catalog entry
        // needs the live call's prices either way.
        if let Some(live) = LiveModel::from_name(&row.engine.model) {
            row.rate_keys = compiled
                .iter()
                .find(|compiled| compiled.engine.model == live.name())
                .unwrap()
                .rate_keys
                .clone();
        }
    }
    let bases: BTreeMap<_, _> = rows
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
    let catalog =
        colliculus_module::service::fake::synthetic_catalog(fixtures.store.clone(), &rows, &bases);
    let context = Arc::new(colliculus_module::context::with_inputs(
        fixtures.inputs.clone(),
        clock.clone(),
        &config,
    ));
    let runner = fixtures.runner.clone();
    let inputs = AssemblyInputs {
        voice_front: Some(colliculus_module::realtime::VoiceFrontInputs {
            call_delivery: fixtures.call_delivery.read().unwrap().clone().map(|peer| {
                peer as Arc<dyn colliculus_module::peers::voice_call_delivery::CallDeliveryPeer>
            }),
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
                        })
                            as Arc<dyn colliculus_engines::engine::stream::StreamEngine>,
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
        (Some(reader), None) => {
            assemble_with_usage_reader(inputs, reader, fixtures.inputs.recording.clone())
        }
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
