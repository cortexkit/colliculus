use super::{
    internal_error, manifest::manifest_for, migrate, AssemblyInputs, EngineSets, Handler,
    LivePublisher,
};
use crate::{
    catalog::{CatalogClient, CatalogService, TrustReader},
    config::{self, Applied, Config},
    describe::EngineCatalog,
    peers::{local_speech::LocalSpeech, RoutingClient},
    vault::ScopedVault,
};
use async_trait::async_trait;
use colliculus_core::{
    clock::{Clock, SystemClock},
    store::{sqlite_refusal, Store, UpgradeError},
    usage::trials,
};
use colliculus_engines::rows::{compiled_rows, EngineRow};
use cortexkit_role_media::errors::Refusal;
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use subc_client_rs::{
    config::{
        ConfigDeclareRequest, ConfigError, ConfigReviewReply, ConfigReviewRequest, ConfigState,
        ConfigView, CONFIG_GATE_CAPABILITY,
    },
    consumer::{CallOptions, ConsumerOptions, SubcConsumer},
    BindDecision, HandlerOutcome, HealthAnswer, HealthReport, HealthStatus, ModuleHandle,
    ModuleHandler, ModuleStopHandle, RequestCtx, RouteBindRequest, RouteHandle, ServeOptions,
};
use tokio::sync::watch;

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
    // The daemon starts a module with an inherited registration connection, with a
    // launch nonce, or with both. The SDK proves every connection by itself from
    // either one. Reading the nonce also caches it and closes its descriptor.
    let nonce = subc_client_rs::launch_nonce()
        .map_err(|_| internal_error("launch identity unavailable"))?;
    if nonce.is_none() && !subc_os::registration_channel::supervised() {
        return Err(internal_error("launch identity absent"));
    }
    Ok(CallOptions::default())
}

/// The CortexKit data folder for this module, the one its logs also use, so
/// the store resolves on every system (local app data on Windows, where `HOME`
/// is usually unset).
fn store_path() -> Result<PathBuf, Refusal> {
    Ok(module_dir().join("media.sqlite"))
}

fn module_dir() -> PathBuf {
    PathBuf::from(cortexkit_store_types::module_data_dir("colliculus"))
}

/// The folder that holds every module's own data folder.
fn shared_data_dir() -> Result<PathBuf, Refusal> {
    module_dir()
        .parent()
        .map(PathBuf::from)
        .ok_or_else(|| internal_error("data directory has no parent"))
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

/// Tells Backup and Restore what in this folder belongs in a backup. Nothing
/// does; without the file, it can't tell that from a module it doesn't know.
const BACKUP_CATALOG: &str = include_str!("../../engram-catalog.json");

pub(super) fn write_backup_catalog(folder: &std::path::Path) -> std::io::Result<()> {
    use std::io::Write;

    let path = folder.join("engram-catalog.json");
    if std::fs::read(&path).is_ok_and(|current| current == BACKUP_CATALOG.as_bytes()) {
        return Ok(());
    }
    let mut file = tempfile::NamedTempFile::new_in(folder)?;
    file.write_all(BACKUP_CATALOG.as_bytes())?;
    file.persist(path)?;
    Ok(())
}

pub(super) async fn startup(started_ms: u64) -> Result<(), Refusal> {
    let config_home = PathBuf::from(cortexkit_store_types::resolve_config_home());
    let rows = compiled_rows().map_err(|_| internal_error("compiled engine rows do not parse"))?;
    let options = launch_call_options()?;
    let connection = connection_path()?;
    let path = store_path()?;
    secure_store_path(&path).map_err(|_| internal_error("data directory unavailable"))?;
    if let Some(Err(error)) = path.parent().map(write_backup_catalog) {
        tracing::warn!(kind = ?error.kind(), "could not write the backup catalog");
    }
    trials::set_commit(crate::version::BUILD_GIT_SHA);
    let store = match open_store(&path) {
        Ok(store) => Some(store),
        Err(error) if database_damaged(&error) => None,
        Err(error) => return Err(error),
    };
    // Which engines can run depends on the vault's keys and on prices, and both can
    // be read only after registration: until then the daemon can't tell whose
    // connection asks. So registration names no engine, and they are declared as
    // soon as they are known. The settings arrive later as well, so the default
    // call model stands in for the chosen one.
    let manifest = manifest_for(
        &EngineCatalog::from_engines(Vec::new()),
        super::IMAGE_TOOLS_ENABLED,
        config::DEFAULT_CALL_MODEL,
        None,
    )?;
    let module_id =
        std::env::var("SUBC_MODULE_ID").map_err(|_| internal_error("missing launch module id"))?;
    let module = ManagedHandler::new(config_home, module_id);
    let launch = store.map(|store| Launch {
        connection,
        options,
        bus: Arc::new(crate::peers::bus::BusSession::starting_at(started_ms)),
        store: Arc::new(Mutex::new(store)),
        database: path,
        rows,
    });
    if launch.is_none() {
        module.0.mark_damaged();
    }
    let result = serve_managed(manifest, module.clone(), launch).await;
    let boot = module.0.boot.borrow().clone();
    if let Some(boot) = boot {
        boot.consumer.close().await;
    }
    result
}

fn open_store(path: &std::path::Path) -> Result<Store, Refusal> {
    let mut store = Store::open(path)
        .map_err(|error| sqlite_refusal(internal_error("store unavailable"), &error))?;
    migrate(&mut store).map_err(|error| match error {
        UpgradeError::Newer(newer) => internal_error(&newer.to_string()),
        UpgradeError::Store(error) => {
            sqlite_refusal(internal_error("store migration failed"), &error)
        }
    })?;
    Ok(store)
}

pub(super) const DATABASE_DAMAGED: &str = "database_damaged";
/// Not "not ready", which the daemon and callers take as "ask again": nothing here
/// gets better before the person acts.
const STORE_DAMAGED: &str = "store_damaged";
const DAMAGED_SUMMARY: &str = "Voice messages, calls and media don't work, because the database of Voice and Media is damaged. Run `ck doctor`.";

pub(super) fn database_damaged(error: &Refusal) -> bool {
    error
        .detail
        .members
        .get("reason")
        .and_then(serde_json::Value::as_str)
        == Some(DATABASE_DAMAGED)
}

/// What is ready before the module registers.
struct Launch {
    connection: PathBuf,
    options: CallOptions,
    bus: Arc<crate::peers::bus::BusSession>,
    store: Arc<Mutex<Store>>,
    database: PathBuf,
    rows: Vec<EngineRow>,
}

struct Bootstrap {
    handle: ModuleHandle,
    consumer: Arc<SubcConsumer>,
    options: CallOptions,
    bus: Arc<crate::peers::bus::BusSession>,
    store: Arc<Mutex<Store>>,
    database: PathBuf,
    catalog_changed: tokio::sync::watch::Receiver<()>,
    rows: Vec<EngineRow>,
    vault: Arc<ScopedVault>,
    catalog: Arc<CatalogService>,
    sets: Arc<EngineSets>,
    local_speech: Arc<LocalSpeech>,
    declared: EngineCatalog,
    publisher: Arc<LivePublisher>,
}

struct Running {
    handler: Handler,
    routing: Arc<RoutingClient>,
    local_speech: Arc<LocalSpeech>,
    budget: colliculus_core::budget::Budget,
    catalog_changed: tokio::sync::watch::Receiver<()>,
}

impl Bootstrap {
    /// Connects to the other modules, reads which engines can run and declares them.
    /// The caller keeps polling the module's own connection meanwhile: the daemon's
    /// proof for this one comes over it.
    async fn connect(launch: Launch, handle: ModuleHandle) -> Result<Self, Refusal> {
        let Launch {
            connection,
            options,
            bus,
            store,
            database,
            rows,
        } = launch;
        let consumer = Arc::new(
            SubcConsumer::connect(&connection, ConsumerOptions::default())
                .await
                .map_err(|_| internal_error("consumer connection unavailable"))?,
        );
        let vault = Arc::new(ScopedVault::with_consumer(
            consumer.clone(),
            options.clone(),
        ));
        let catalog = Arc::new(
            CatalogService::new(
                store.clone(),
                Arc::new(CatalogClient::with_consumer(
                    consumer.clone(),
                    options.clone(),
                )),
                Arc::new(TrustReader::with_consumer(
                    &shared_data_dir()?,
                    consumer.clone(),
                    options.clone(),
                )),
            )
            .with_rows(&rows),
        );
        let publisher = Arc::new(LivePublisher::default());
        let (catalog_signal, catalog_changed) = tokio::sync::watch::channel(());
        let local_speech = Arc::new(LocalSpeech::new(Arc::new(
            super::routing_transport::LocalAiTransport::with_consumer(
                consumer.clone(),
                options.clone(),
                catalog_signal,
            ),
        )));
        let sets = Arc::new(
            EngineSets::new(
                rows.clone(),
                vault.clone(),
                catalog.clone(),
                publisher.clone(),
            )
            .with_local_speech(local_speech.clone()),
        );
        sets.set_module_handle(handle.clone());
        let declared = async {
            sets.initialize().await?;
            sets.declare().await
        }
        .await;
        if declared.as_ref().is_err_and(database_damaged) {
            catalog.stop_store_updates();
        }
        Ok(Self {
            handle,
            consumer,
            options,
            bus,
            store,
            database,
            catalog_changed,
            rows,
            vault,
            catalog,
            sets,
            local_speech,
            declared: declared?,
            publisher,
        })
    }

    fn assemble(&self, config: Config) -> Result<Running, Refusal> {
        let Self {
            handle,
            consumer,
            options,
            bus,
            store,
            database,
            catalog_changed,
            rows,
            vault,
            catalog,
            sets,
            local_speech,
            declared,
            publisher: _,
        } = self;
        let routing = Arc::new(
            RoutingClient::new(Arc::new(
                super::routing_transport::RoutingTransport::with_consumer(
                    consumer.clone(),
                    options.clone(),
                ),
            ))
            .with_bus(bus.clone()),
        );
        let clock: Arc<dyn Clock> = Arc::new(SystemClock);
        let timeout = Duration::from_secs(config.vendor_timeout_s);
        let engines: BTreeMap<_, _> = rows
            .iter()
            .map(|row| (row.key(), row.adapter(timeout)))
            .chain(local_speech.engines())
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
        let token_checks = Arc::new(crate::realtime::DirectoryTokenChecks::new(
            directory.clone(),
            colliculus_core::realtime::RealtimeStore::new(store.clone()),
        ));
        let facts = declared.facts.engines.clone();
        let lane = crate::realtime::Lane::new(
            std::num::NonZeroUsize::new(config.realtime_concurrency)
                .ok_or_else(|| internal_error("realtime_concurrency must be at least 1"))?,
        );
        let tracker = Arc::new(crate::context::UsageReaderCatalog(core.clone()));
        let budget =
            crate::budget::with_consumer(consumer.clone(), options.clone(), tracker.clone())
                .with_limits_file(database)
                .with_keys(Arc::new(sets.inventory.clone()));
        let (services, image_lane) = super::assembly::assemble_with_image_lane(
            AssemblyInputs {
                voice_front: Some(crate::realtime::VoiceFrontInputs {
                    call_delivery: Some(Arc::new(
                        super::routing_transport::VoiceCallDeliveryTransport::new(
                            consumer.clone(),
                            options.clone(),
                        ),
                    )),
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
                        let options = options.clone();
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
                store: store.clone(),
                clock: clock.clone(),
                routing: routing.clone(),
                vault: vault.clone(),
                inventory: sets.inventory.clone(),
                context: context.clone(),
                engines,
                rows: rows.clone(),
                catalog: catalog.clone(),
                facts,
                config: config.clone(),
            },
            sets.clone(),
            budget.clone(),
            tracker,
        )?;
        let media_jobs = services.jobs.clone();
        let media_objects = services.objects.clone();
        let handler = Handler::with_realtime(services, declared.clone(), lane, token_checks)
            .with_call_model(config.call_model.clone())
            .with_engine_sets(sets.clone())
            .with_local_speech(local_speech.clone())
            .with_orchestrator_catalog(Arc::new(super::routing_transport::DaemonCatalog(
                consumer.clone(),
            )))
            .with_bus(bus.clone());
        let handler = if super::IMAGE_TOOLS_ENABLED {
            use super::media_tools::admission::{Inputs, MediaTools};
            handler.with_media_tools(Arc::new(
                MediaTools::daemon(
                    Inputs {
                        config,
                        clock,
                        store: store.clone(),
                        budget: budget.clone(),
                        bindings: image_lane.bindings,
                        known_engines: rows.iter().map(|row| row.engine.clone()).collect(),
                        inventory: sets.inventory.clone(),
                        catalog: catalog.clone(),
                        context,
                    },
                    consumer.clone(),
                    handle.clone(),
                    super::media_tools::runner::RunLane::new(
                        image_lane.jobs,
                        media_jobs,
                        media_objects,
                    ),
                )?
                .with_engine_sets(sets.clone()),
            ))
        } else {
            handler
        };
        Ok(Running {
            handler,
            routing,
            local_speech: local_speech.clone(),
            budget,
            catalog_changed: catalog_changed.clone(),
        })
    }
}

/// How long the module waits before it asks for its settings again.
pub(super) const ASK_AGAIN_AFTER: Duration = Duration::from_secs(5);

/// How many questions for the settings may go wrong in a row before the module
/// ends. The SDK declares the settings once per connection and doesn't say
/// whether the declaration or a later question failed. After a refused
/// declaration every further question on this connection can fail as well, and
/// only a restart declares again. Five give a busy daemon about twenty seconds
/// when it refuses, and over a minute when it doesn't answer at all.
pub(super) const UNANSWERED_LIMIT: u32 = 5;

/// What the start waits for until the services run.
enum Start {
    /// The settings are declared, and the daemon hasn't answered yet.
    Asked,
    /// The daemon's answer was missing or useless this many times in a row.
    Unanswered { failures: u32, reason: String },
    /// The daemon answered, but without settings the module can use: a person has
    /// to approve or correct them. The daemon says when they change. The text says
    /// what is wrong, if that's known.
    Settings(Option<String>),
    /// The daemon refused the settings file itself, for this reason. A person has
    /// to correct it, so a restart wouldn't help. The question is repeated until then.
    Refused(String),
    /// The settings are good, and the services are being built from them.
    Recovery,
    /// The services could not be built or recovered.
    Failed(Refusal),
    /// Only a new process may try opening or recovering the store again.
    Damaged,
}

struct Registration {
    started: tokio::time::Instant,
    config_home: PathBuf,
    module_id: String,
    boot: watch::Sender<Option<Arc<Bootstrap>>>,
    start: watch::Sender<Start>,
    applied: Applied<Option<Running>>,
}

impl Registration {
    fn update_start(&self, update: impl FnOnce(&mut Start)) {
        self.start.send_if_modified(|start| {
            if matches!(start, Start::Damaged) {
                return false;
            }
            update(start);
            true
        });
    }

    fn mark_damaged(&self) {
        self.update_start(|start| {
            tracing::error!(
                code = DATABASE_DAMAGED,
                "Voice and Media cannot use its damaged database"
            );
            *start = Start::Damaged;
        });
    }

    fn is_damaged(&self) -> bool {
        matches!(*self.start.borrow(), Start::Damaged)
    }

    fn running(&self) -> Option<&Running> {
        self.applied.get().and_then(Option::as_ref)
    }

    /// Waits for bootstrap unless store damage prevents it from finishing.
    async fn boot(&self) -> Option<Arc<Bootstrap>> {
        let mut boot = self.boot.subscribe();
        let mut start = self.start.subscribe();
        tokio::select! {
            _ = start.wait_for(|start| matches!(start, Start::Damaged)) => None,
            ready = boot.wait_for(Option::is_some) => ready.expect("registration owns the sender").clone(),
        }
    }

    async fn run(&self, config: Config) -> Result<Option<Running>, Refusal> {
        let Some(boot) = self.boot().await else {
            return Ok(None);
        };
        let running = match boot.assemble(config) {
            Ok(running) => running,
            Err(error) => {
                if database_damaged(&error) {
                    boot.catalog.stop_store_updates();
                }
                return Err(error);
            }
        };
        let recovered = running
            .handler
            .recover_managed(boot.handle.clone(), &boot.publisher, &boot.declared)
            .await;
        if recovered.as_ref().is_err_and(database_damaged) {
            boot.catalog.stop_store_updates();
            running.handler.abort_realtime_recovery().await;
        }
        recovered?;
        Ok(Some(running))
    }
}

// The daemon sends the settings view only after registration. Until it arrives
// and the services built from it recover, there is no media handler to delegate to.
#[derive(Clone)]
pub(super) struct ManagedHandler(Arc<Registration>);

impl ManagedHandler {
    pub(super) fn new(config_home: PathBuf, module_id: String) -> Self {
        Self(Arc::new(Registration {
            started: tokio::time::Instant::now(),
            config_home,
            module_id,
            boot: watch::Sender::new(None),
            start: watch::Sender::new(Start::Asked),
            applied: Applied::default(),
        }))
    }

    /// Asks for the settings again while the daemon doesn't give any, because the SDK
    /// asks again only when they change. Returns only when this process can't start
    /// any more. The daemon doesn't restart a module that says it is degraded, so
    /// the caller ends the program, and the daemon starts it anew.
    pub(super) async fn cannot_start(&self, handle: &ModuleHandle) -> Refusal {
        let mut start = self.0.start.subscribe();
        loop {
            let ask = match &*start.borrow_and_update() {
                Start::Failed(error) => return error.clone(),
                Start::Unanswered { failures, reason } if *failures >= UNANSWERED_LIMIT => {
                    return internal_error(&format!(
                        "the CortexKit service gave no settings after {failures} tries: {reason}"
                    ));
                }
                Start::Unanswered { .. } | Start::Refused(_) => true,
                Start::Asked | Start::Settings(_) | Start::Recovery | Start::Damaged => false,
            };
            let ask_again = async {
                if ask {
                    tokio::time::sleep(ASK_AGAIN_AFTER).await;
                    // This fails only when the connection is closing. Then the
                    // module ends, or its next connection declares and asks anew.
                    handle.refresh_config();
                }
                std::future::pending::<()>().await;
            };
            tokio::select! {
                _ = start.changed() => {},
                () = ask_again => {},
            }
        }
    }
}

#[async_trait]
impl ModuleHandler for ManagedHandler {
    async fn on_draining_notice(&self, notice: subc_client_rs::DrainNotice) {
        if !notice.accepting {
            if let Some(running) = self.0.running() {
                running.budget.stop_waits();
            }
        }
    }

    fn config_declaration(&self) -> Option<ConfigDeclareRequest> {
        Some(config::declaration(&self.0.config_home))
    }

    async fn config_review(&self, request: ConfigReviewRequest) -> ConfigReviewReply {
        config::review(&self.0.module_id, request)
    }

    async fn config_apply(&self, view: ConfigView) -> Result<(), Vec<String>> {
        let registration = &self.0;
        if registration.is_damaged() {
            return Ok(());
        }
        let config = registration
            .applied
            .apply(view, |config| async move {
                registration.update_start(|start| *start = Start::Recovery);
                match registration.run(config).await {
                    Ok(running) => running,
                    Err(error) if database_damaged(&error) => {
                        registration.mark_damaged();
                        None
                    }
                    Err(error) => {
                        // Nothing is wrong with the settings, so the daemon must not
                        // hear that they failed. The module ends with this error
                        // instead, and that drops the wait here.
                        registration.update_start(|start| *start = Start::Failed(error));
                        std::future::pending().await
                    }
                }
            })
            .await?;
        if let Some(running) = registration.running() {
            running.local_speech.configure(config.voice_message_model());
        }
        Ok(())
    }

    async fn on_config_state(&self, state: ConfigState) {
        if self.0.is_damaged() {
            return;
        }
        let problem = match &state {
            ConfigState::Failed { reasons, .. } => Some(one_line(&reasons.join("; "))),
            ConfigState::ConfigGated { refusal, .. } => Some(one_line(&refusal.message)),
            _ => None,
        };
        if let Some(problem) = &problem {
            not_applied(state.as_str(), problem);
        }
        self.0
            .update_start(|start| *start = Start::Settings(problem));
    }

    async fn on_config_error(&self, error: ConfigError) {
        if self.0.is_damaged() {
            return;
        }
        if let ConfigError::Refused(refusal) = &error {
            // Only these two codes are about the text of the settings file.
            let problem = match refusal.code.as_str() {
                "value_invalid" => Some(one_line(&config::refused_by_daemon(
                    &self.0.module_id,
                    &refusal.message,
                ))),
                "input_unavailable" => {
                    Some("colliculus.jsonc can't be read or isn't valid JSON".to_owned())
                }
                _ => None,
            };
            if let Some(problem) = problem {
                if self.0.running().is_some() {
                    // The module goes on with the settings it started with.
                    not_applied(&refusal.code, &problem);
                    return;
                }
                self.0.update_start(|start| {
                    // The same answer comes every few seconds until someone acts.
                    if !matches!(start, Start::Refused(known) if *known == problem) {
                        not_applied(&refusal.code, &problem);
                    }
                    *start = Start::Refused(problem);
                });
                return;
            }
        }
        tracing::warn!(%error, "module configuration request failed");
        if self.0.running().is_some() {
            return;
        }
        self.0.update_start(|start| {
            let earlier = match start {
                Start::Unanswered { failures, .. } => *failures,
                _ => 0,
            };
            *start = Start::Unanswered {
                failures: earlier + 1,
                reason: error.to_string(),
            };
        });
    }

    async fn on_bind(&self, request: &RouteBindRequest) -> BindDecision {
        match self.0.running() {
            Some(running) => running.handler.on_bind(request).await,
            None if self.0.is_damaged() => {
                BindDecision::reject_with_detail(STORE_DAMAGED, DAMAGED_SUMMARY, damaged_detail())
            }
            None => BindDecision::reject("not_ready", "startup recovery has not completed"),
        }
    }

    async fn on_route_gone(&self, handle: &RouteHandle) {
        if let Some(running) = self.0.running() {
            running.handler.on_route_gone(handle).await;
        }
    }

    async fn health(&self) -> HealthReport {
        self.health_answer().await.into_parts().0
    }

    async fn health_answer(&self) -> HealthAnswer {
        if let Some(running) = self.0.running() {
            return running.handler.health_answer().await;
        }
        let starting = super::starting_status(self.0.started.elapsed());
        // Settings that can't be used wait for a person, however short that is.
        let (status, detail): (_, String) = match &*self.0.start.borrow() {
            Start::Asked | Start::Unanswered { .. } => (
                starting,
                "Waiting for the CortexKit service to answer".into(),
            ),
            Start::Settings(None) => (starting, "Waiting for settings".into()),
            Start::Settings(Some(problem)) | Start::Refused(problem) => (
                HealthStatus::Degraded,
                format!("Waiting for settings: {problem}"),
            ),
            Start::Recovery | Start::Failed(_) => (starting, "Waiting for startup recovery".into()),
            Start::Damaged => return damaged_health(),
        };
        HealthAnswer::new(HealthReport {
            status,
            summary: Some(super::STARTING.into()),
            detail: Some(detail),
            metrics: None,
        })
        .with_causes(crate::causes::for_health(true, false, None, false, []))
    }

    async fn handle(&self, ctx: RequestCtx, body: Vec<u8>) -> HandlerOutcome {
        match self.0.running() {
            Some(running) => running.handler.handle(ctx, body).await,
            None if self.0.is_damaged() => HandlerOutcome::ErrorWithDetail {
                code: STORE_DAMAGED.into(),
                message: DAMAGED_SUMMARY.into(),
                detail: damaged_detail(),
            },
            None => HandlerOutcome::Error {
                code: "not_ready".into(),
                message: "startup recovery has not completed".into(),
            },
        }
    }
}

fn damaged_detail() -> serde_json::Value {
    let detail = serde_json::json!({
        "class": "permanent", "retryable": false, "reason": DATABASE_DAMAGED,
    });
    match crate::causes::damaged_store() {
        Some(causes) => causes.add_to_detail(Some(detail)),
        None => detail,
    }
}

fn damaged_health() -> HealthAnswer {
    HealthAnswer::new(HealthReport {
        status: HealthStatus::Failing,
        summary: Some(DAMAGED_SUMMARY.into()),
        detail: None,
        metrics: None,
    })
    .with_causes(crate::causes::damaged_store())
}

/// `problem` names settings and what is wrong with them, never their values.
fn not_applied(status: &str, problem: &str) {
    tracing::warn!(status, problem, "Voice and Media settings were not applied");
}

/// A reason names keys that a person wrote, so they can hold any characters and
/// be of any length.
fn one_line(reason: &str) -> String {
    reason
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .take(300)
        .collect()
}

/// The daemon's reason is the only clue when registration fails (for example
/// a manifest the daemon refuses), so it is logged before the caller exits.
fn connection_failed(error: subc_client_rs::SubcModuleError) -> Refusal {
    tracing::error!(%error, "module connection failed");
    internal_error("module connection failed")
}

async fn serve_managed(
    manifest: subc_protocol::manifest::ModuleManifest,
    module: ManagedHandler,
    launch: Option<Launch>,
) -> Result<(), Refusal> {
    let _signals = Signals::install().map_err(|_| internal_error("signal registration failed"))?;
    let stop = ModuleStopHandle::new();
    let Some((handle, mut serving)) = ServeOptions::default()
        .with_stop_handle(stop.clone())
        .serve_from_env_with_handle(manifest, module.clone())
        .await
        .map_err(connection_failed)?
    else {
        return Ok(());
    };
    if !handle.daemon_supports(CONFIG_GATE_CAPABILITY) {
        stop.stop();
        let _ = serving.await;
        return Err(internal_error(
            "daemon is missing config.gate; upgrade the CortexKit daemon",
        ));
    }
    let started = async {
        let Some(launch) = launch else {
            return std::future::pending().await;
        };
        let boot = match Bootstrap::connect(launch, handle.clone()).await {
            Ok(boot) => Arc::new(boot),
            Err(error) if database_damaged(&error) => {
                module.0.mark_damaged();
                return std::future::pending().await;
            }
            Err(error) => return Err(error),
        };
        module.0.boot.send_replace(Some(boot.clone()));
        let mut start = module.0.start.subscribe();
        tokio::select! {
            result = drive(&module.0) => return result,
            () = super::bus::connect(boot.bus.clone(), boot.consumer.clone(), &SystemClock) => return Ok(()),
            _ = start.wait_for(|start| matches!(start, Start::Damaged)) => {}
        }
        boot.publisher.withdraw_engines().await;
        std::future::pending().await
    };
    let result = tokio::select! {
        result = &mut serving => result.map_err(connection_failed),
        result = async {
            tokio::select! {
                result = started => result,
                error = module.cannot_start(&handle) => Err(error),
            }
        } => {
            if let Some(running) = module.0.running() {
                running.budget.stop_waits();
            }
            stop.stop();
            let _ = serving.await;
            result
        },
    };
    let drained = match module.0.running() {
        Some(running) => {
            running.budget.stop_waits();
            running.handler.shutdown().await
        }
        None => Ok(()),
    };
    result.and(drained)
}

async fn drive(registration: &Registration) -> Result<(), Refusal> {
    let Some(running) = registration.applied.wait().await else {
        return std::future::pending().await;
    };
    let refresh = async {
        let mut tick = tokio::time::interval(Duration::from_secs(60));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tick.tick().await;
            running.routing.refresh_capabilities().await;
        }
    };
    let budgets = async {
        let mut catalog_changed = running.catalog_changed.clone();
        while catalog_changed.changed().await.is_ok() {
            running.budget.catalog_changed().await;
        }
    };
    tokio::select! {
        result = running.handler.drive() => result,
        () = refresh => Ok(()),
        () = budgets => Ok(()),
    }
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
        result = &mut serving => return result.map_err(connection_failed),
        result = handler.recover() => result,
    };
    if let Err(error) = recovered {
        stop.stop();
        let _ = serving.await;
        return Err(error);
    }
    let result = tokio::select! {
        result = &mut serving => result.map_err(connection_failed),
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
