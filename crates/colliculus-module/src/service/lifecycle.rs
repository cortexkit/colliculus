use super::{internal_error, Handler, Services};
use crate::peers::{RoutingClient, SubcPeerTransport};
use colliculus_core::{
    context::StubContext, jobs::StubJobs, objects::StubObjects, usage::StubUsage,
};
use cortexkit_role_media::errors::Refusal;
use std::{path::PathBuf, sync::Arc};
use subc_client_rs::{
    consumer::{CallOptions, ConsumerOptions, SubcConsumer},
    ConsumerIdentity, ModuleStopHandle, ServeOptions,
};
use subc_protocol::{BindIdentity, RouteTarget};

/// The deployed routing module's daemon id. Its vault grant and phone exposure
/// are both issued to this id, so a call to any other name never reaches routing.
const ROUTING_MODULE_ID: &str = "prefrontal-routing";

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

pub(super) async fn startup() -> Result<(), Refusal> {
    let options = launch_call_options()?;
    let consumer = Arc::new(
        SubcConsumer::connect(&connection_path()?, ConsumerOptions::default())
            .await
            .map_err(|_| internal_error("consumer connection unavailable"))?,
    );
    let routing = Arc::new(RoutingClient::new(Arc::new(SubcPeerTransport::new(
        consumer.clone(),
        RouteTarget::ManagementSurface {
            module_id: ROUTING_MODULE_ID.into(),
        },
        BindIdentity::new("colliculus", "peers"),
        options,
    ))));
    // These placeholders refuse startup rather than bypass durable recovery.
    let handler = Handler::new(Services {
        objects: Arc::new(StubObjects),
        jobs: Arc::new(StubJobs),
        usage: Arc::new(StubUsage),
        context: Arc::new(StubContext),
        routing,
        clock: Arc::new(colliculus_core::clock::SystemClock),
    });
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
    serving
        .await
        .map_err(|_| internal_error("module connection failed"))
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
