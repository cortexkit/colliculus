use super::{assemble, internal_error, migrate, AssemblyInputs, Handler};
use crate::{config::Config, peers::RoutingClient, vault::ScopedVault};
use colliculus_core::{
    clock::{Clock, SystemClock},
    store::Store,
};
use colliculus_engines::{engine::Engine, gemini::Gemini, openai::OpenAi};
use cortexkit_role_media::errors::Refusal;
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use subc_client_rs::{
    consumer::{CallOptions, ConsumerOptions, SubcConsumer},
    ConsumerIdentity, ModuleStopHandle, ServeOptions,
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
    // HELLO and peer route opens share the SDK's cached, single-read pipe accessor.
    let nonce = subc_client_rs::launch_nonce()
        .map_err(|_| internal_error("launch identity unavailable"))?
        .ok_or_else(|| internal_error("launch identity absent"))?;
    Ok(CallOptions {
        consumer_identity: Some(ConsumerIdentity {
            module_id,
            launch_nonce: nonce.value().into(),
        }),
        ..CallOptions::default()
    })
}

fn store_path() -> Result<PathBuf, Refusal> {
    let root = std::env::var_os("XDG_DATA_HOME")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".local/share")))
        .ok_or_else(|| internal_error("data directory unavailable"))?;
    Ok(root.join("cortexkit/colliculus/media.sqlite"))
}

pub(super) async fn startup(config: Config) -> Result<(), Refusal> {
    let options = launch_call_options()?;
    let consumer = Arc::new(
        SubcConsumer::connect(&connection_path()?, ConsumerOptions::default())
            .await
            .map_err(|_| internal_error("consumer connection unavailable"))?,
    );
    let routing = Arc::new(RoutingClient::new(Arc::new(
        super::routing_transport::RoutingTransport::with_consumer(
            consumer.clone(),
            options.clone(),
        ),
    )));
    let clock: Arc<dyn Clock> = Arc::new(SystemClock);
    let path = store_path()?;
    std::fs::create_dir_all(path.parent().unwrap())
        .map_err(|_| internal_error("data directory unavailable"))?;
    let mut store = Store::open(path).map_err(|_| internal_error("store unavailable"))?;
    migrate(&mut store).map_err(|_| internal_error("store migration failed"))?;
    let timeout = Duration::from_secs(config.vendor_timeout_s);
    let openai: Arc<dyn Engine> =
        Arc::new(OpenAi::new("https://api.openai.com").with_timeout(timeout));
    let gemini: Arc<dyn Engine> =
        Arc::new(Gemini::new("https://generativelanguage.googleapis.com").with_timeout(timeout));
    let facts = crate::describe::engines();
    let engines: BTreeMap<_, _> = facts
        .iter()
        .map(|fact| {
            (
                fact.model.clone(),
                if fact.provider == "openai" {
                    openai.clone()
                } else {
                    gemini.clone()
                },
            )
        })
        .collect();
    let context = Arc::new(crate::context::service(
        consumer.clone(),
        options.clone(),
        clock.clone(),
        &config,
    ));
    let vault = Arc::new(ScopedVault::with_consumer(consumer.clone(), options));
    let handler = Handler::new(assemble(AssemblyInputs {
        store: Arc::new(Mutex::new(store)),
        clock,
        routing,
        vault,
        context,
        engines,
        facts,
        config,
    })?);
    let result = serve(handler).await;
    consumer.close().await;
    result
}

pub async fn serve(handler: Handler) -> Result<(), Refusal> {
    let _signals = Signals::install().map_err(|_| internal_error("signal registration failed"))?;
    let stop = ModuleStopHandle::new();
    let serving = ServeOptions::default()
        .with_stop_handle(stop.clone())
        .serve(handler.manifest()?, handler.clone());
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
        result = handler.drive() => {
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
