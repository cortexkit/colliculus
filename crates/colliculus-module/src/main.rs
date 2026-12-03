use colliculus_core::clock::{Clock, SystemClock};

fn main() -> std::process::ExitCode {
    // Both vendor clients use this provider even though the bus also links ring.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    // On Windows, other programs running as the same user could otherwise
    // suspend or rewrite this module's threads. Protect the main thread before
    // building the runtime, and each worker as it starts. Stop rather than run
    // unprotected if this fails. Elsewhere these calls do nothing.
    if let Err(error) = subc_os::protect_current_thread() {
        eprintln!("could not protect the main thread: {error}");
        return std::process::ExitCode::FAILURE;
    }
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .on_thread_start(|| subc_os::protect_current_thread().expect("protect runtime thread"))
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("could not start the async runtime: {error}");
            return std::process::ExitCode::FAILURE;
        }
    };
    runtime.block_on(run())
}

async fn run() -> std::process::ExitCode {
    let started_ms = SystemClock.now_ms();
    if std::env::args().nth(1).as_deref() == Some("--version") {
        println!("{}", colliculus_module::version::version());
        return std::process::ExitCode::SUCCESS;
    }
    let crates = cortexkit_log::Crates::new()
        .own(["colliculus_module", "colliculus_core", "colliculus_engines"])
        .ceiling("async_nats", cortexkit_log::LevelFilter::WARN)
        // The bus client reports a dropped and restored link itself, once
        // each; the connector's per-retry lines would only repeat that.
        .ceiling("async_nats::connector", cortexkit_log::LevelFilter::OFF)
        .ceiling("hyper", cortexkit_log::LevelFilter::WARN)
        .ceiling("hyper_util", cortexkit_log::LevelFilter::WARN)
        .ceiling("reqwest", cortexkit_log::LevelFilter::WARN)
        .ceiling("tungstenite", cortexkit_log::LevelFilter::WARN)
        .ceiling("rustls", cortexkit_log::LevelFilter::WARN)
        .ceiling("h2", cortexkit_log::LevelFilter::WARN);
    // Initialization also installs the panic hook; retain the handle through shutdown.
    let _log = match cortexkit_log::init_from_env_with_crates(crates) {
        Ok(log) => Some(log),
        Err(error) => {
            eprintln!("colliculus logging unavailable: {error}");
            None
        }
    };
    match colliculus_module::service::startup(started_ms).await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(refusal) => {
            eprintln!("{}: {}", refusal.code, refusal.message);
            std::process::ExitCode::FAILURE
        }
    }
}
