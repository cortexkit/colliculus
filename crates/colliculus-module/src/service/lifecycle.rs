use super::{
    assembly::assemble_with_declared, internal_error, migrate, AssemblyInputs, EngineSets, Handler,
    LivePublisher,
};
use crate::{
    catalog::{CatalogClient, CatalogService},
    config::Config,
    peers::RoutingClient,
    vault::ScopedVault,
};
use colliculus_core::{
    clock::{Clock, SystemClock},
    store::Store,
};
use colliculus_engines::rows::compiled_rows;
use cortexkit_role_media::errors::Refusal;
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use subc_client_rs::{
    consumer::{CallOptions, ConsumerOptions, SubcConsumer},
    ModuleStopHandle, ServeOptions,
};

fn connection_path() -> Result<PathBuf, Refusal> {
    let mut args = std::env::args_os().skip(1);
    while let Some(arg) = args.next() {
        if arg == "--subc" {
            return args
                .next()
                .map(PathBuf::from)
                .ok_or_else(|| internal_error("missing --subc path"));
        }
        if let Some(path) = arg.to_str().and_then(|arg| arg.strip_prefix("--subc=")) {
            return Ok(path.into());
        }
    }
    Err(internal_error("missing --subc path"))
}

pub(super) fn launch_call_options() -> Result<CallOptions, Refusal> {
    let module_id =
        std::env::var("SUBC_MODULE_ID").map_err(|_| internal_error("missing launch module id"))?;
    if module_id.is_empty() {
        return Err(internal_error("empty launch module id"));
    }
    // Read and cache the launch nonce before connecting; the SDK uses it for
    // the module handshake and binds peer consumers without per-call identities.
    subc_client_rs::launch_nonce()
        .map_err(|_| internal_error("launch identity unavailable"))?
        .ok_or_else(|| internal_error("launch identity absent"))?;
    Ok(CallOptions::default())
}

fn store_path() -> Result<PathBuf, Refusal> {
    let root = std::env::var_os("XDG_DATA_HOME")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".local/share")))
        .ok_or_else(|| internal_error("data directory unavailable"))?;
    Ok(root.join("cortexkit/colliculus/media.sqlite"))
}

/// The store holds transcripts and uploaded audio, so its folder is owner-only
/// (0700) and the database owner-only (0600), like every other module's store.
/// Existing paths are tightened too, because builds before this one created
/// them world-readable. SQLite gives its -wal and -shm files the database's
/// mode; existing ones are tightened here as well.
pub(super) fn secure_store_path(path: &std::path::Path) -> std::io::Result<()> {
    let folder = path
        .parent()
        .ok_or_else(|| std::io::Error::other("store path has no folder"))?;
    std::fs::create_dir_all(folder)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
        std::fs::set_permissions(folder, std::fs::Permissions::from_mode(0o700))?;
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .mode(0o600)
            .open(path)?;
        let name = path.file_name().unwrap_or_default().to_string_lossy();
        for suffix in ["", "-wal", "-shm"] {
            let file = path.with_file_name(format!("{name}{suffix}"));
            if file.exists() {
                std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600))?;
            }
        }
    }
    Ok(())
}

pub(super) async fn startup(config: Config, started_ms: u64) -> Result<(), Refusal> {
    let rows = compiled_rows().map_err(|_| internal_error("compiled engine rows do not parse"))?;
    let options = launch_call_options()?;
    let consumer = Arc::new(
        SubcConsumer::connect(&connection_path()?, ConsumerOptions::default())
            .await
            .map_err(|_| internal_error("consumer connection unavailable"))?,
    );
    let bus = Arc::new(crate::peers::bus::BusSession::starting_at(started_ms));
    let routing = Arc::new(
        RoutingClient::new(Arc::new(
            super::routing_transport::RoutingTransport::with_consumer(
                consumer.clone(),
                options.clone(),
            ),
        ))
        .with_bus(bus.clone())
        .with_observation_timeout(config.renewal_retry_ms),
    );
    let routing_refresh = routing.clone();
    let clock: Arc<dyn Clock> = Arc::new(SystemClock);
    let path = store_path()?;
    secure_store_path(&path).map_err(|_| internal_error("data directory unavailable"))?;
    let mut store = Store::open(path).map_err(|_| internal_error("store unavailable"))?;
    migrate(&mut store).map_err(|_| internal_error("store migration failed"))?;
    let timeout = Duration::from_secs(config.vendor_timeout_s);
    let engines: BTreeMap<_, _> = rows
        .iter()
        .map(|row| (row.key(), row.adapter(timeout)))
        .collect();
    let core = Arc::new(crate::context::SubcContextInputs::new(
        consumer.clone(),
        options.clone(),
        timeout,
    ));
    let directory = Arc::new(crate::context::DirectoryInputs::new(core.clone()));
    let context = Arc::new(crate::context::with_directory(
        directory.clone(),
        clock.clone(),
        &config,
    ));
    let vault = Arc::new(ScopedVault::with_consumer(
        consumer.clone(),
        options.clone(),
    ));
    let store = Arc::new(Mutex::new(store));
    let token_checks = Arc::new(crate::realtime::DirectoryTokenChecks {
        readers: config.context_readers.clone(),
        directory: directory.clone(),
        store: colliculus_core::realtime::RealtimeStore::new(store.clone()),
    });
    let catalog = Arc::new(CatalogService::new(
        store.clone(),
        Arc::new(CatalogClient::with_consumer(
            consumer.clone(),
            options.clone(),
        )),
    ));
    let sets = Arc::new(EngineSets::new(
        rows.clone(),
        vault.clone(),
        catalog.clone(),
        Arc::new(LivePublisher::default()),
    ));
    let declared = sets.initialize().await?;
    let facts = declared.facts.engines.clone();
    let lane = crate::realtime::Lane::new(
        std::num::NonZeroUsize::new(config.realtime_concurrency)
            .ok_or_else(|| internal_error("realtime_concurrency must be at least 1"))?,
        clock.clone(),
    );
    let handler = Handler::with_realtime(
        assemble_with_declared(
            AssemblyInputs {
                voice_front: Some(crate::realtime::VoiceFrontInputs {
                    directory,
                    context: context.clone(),
                    leases: core,
                    notice_display: Arc::new(
                        super::routing_transport::NoticeDisplayTransport::new(
                            consumer.clone(),
                            options.clone(),
                        ),
                    ),
                    runner: Arc::new({
                        let consumer = consumer.clone();
                        move |head| {
                            crate::peers::runner::RunnerClient::live(
                                consumer.clone(),
                                head,
                                options.clone(),
                                timeout,
                            )
                        }
                    }),
                }),
                stream_engines: None,
                realtime_engines: None,
                store,
                clock: clock.clone(),
                routing,
                vault,
                inventory: sets.inventory.clone(),
                context,
                engines,
                rows,
                catalog,
                facts,
                config,
            },
            sets.declared(),
        )?,
        declared,
        lane,
        token_checks,
    )
    .with_engine_sets(sets)
    .with_orchestrator_catalog(Arc::new(super::routing_transport::DaemonCatalog(
        consumer.clone(),
    )))
    .with_bus(bus.clone());
    let refresh = async {
        let mut tick = tokio::time::interval(Duration::from_secs(60));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tick.tick().await;
            routing_refresh.refresh_capabilities().await;
        }
    };
    let result = tokio::select! {
        result = serve(handler) => result,
        _ = super::bus::connect(bus, consumer.clone(), clock.as_ref()) => Ok(()),
        _ = refresh => Ok(()),
    };
    consumer.close().await;
    result
}

pub async fn serve(handler: Handler) -> Result<(), Refusal> {
    let _signals = Signals::install().map_err(|_| internal_error("signal registration failed"))?;
    let stop = ModuleStopHandle::new();
    let manifest = handler.manifest()?;
    let (registered, registration) = tokio::sync::oneshot::channel();
    // Recovery still runs while connecting, so an acknowledged module does not
    // newly reject routes merely because HELLO finished before recovery began.
    let serving = async {
        if let Some((handle, serving)) = ServeOptions::default()
            .with_stop_handle(stop.clone())
            .serve_from_env_with_handle(manifest, handler.clone())
            .await?
        {
            handler.set_module_handle(handle);
            let _ = registered.send(());
            serving.await?;
        }
        Ok::<(), subc_client_rs::SubcModuleError>(())
    };
    tokio::pin!(serving);
    let recovered = tokio::select! {
        result = &mut serving => return result.map_err(|_| internal_error("module connection failed")),
        result = handler.recover() => result,
    };
    if let Err(error) = recovered {
        stop.stop();
        let _ = serving.await;
        return Err(error);
    }
    let result = tokio::select! {
        result = &mut serving => result.map_err(|_| internal_error("module connection failed")),
        result = async {
            // Inventory changes must not be consumed before a publisher has
            // the handle needed to acknowledge their declaration replacement.
            registration.await.map_err(|_| internal_error("module connection failed"))?;
            handler.drive().await
        } => {
            stop.stop();
            let _ = serving.await;
            result
        },
    };
    let drained = handler.shutdown().await;
    result.and(drained)
}

#[cfg(unix)]
struct Signals {
    handle: signal_hook::iterator::Handle,
    thread: Option<std::thread::JoinHandle<()>>,
}

#[cfg(unix)]
impl Signals {
    fn install() -> std::io::Result<Self> {
        let mut signals = signal_hook::iterator::Signals::new([
            signal_hook::consts::SIGTERM,
            signal_hook::consts::SIGINT,
        ])?;
        let handle = signals.handle();
        let thread = std::thread::spawn(move || {
            if let Some(signal) = signals.forever().next() {
                // Preserve the supervisor's signal exit status, not a successful main return.
                let _ = signal_hook::low_level::emulate_default_handler(signal);
            }
        });
        Ok(Self {
            handle,
            thread: Some(thread),
        })
    }
}

#[cfg(unix)]
impl Drop for Signals {
    fn drop(&mut self) {
        self.handle.close();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

#[cfg(not(unix))]
struct Signals;
#[cfg(not(unix))]
impl Signals {
    fn install() -> std::io::Result<Self> {
        Ok(Self)
    }
}
