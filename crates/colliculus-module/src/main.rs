use colliculus_core::clock::{Clock, SystemClock};

#[tokio::main]
async fn main() -> std::process::ExitCode {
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
    let config = match colliculus_module::config::Config::load() {
        Ok(config) => config,
        Err(error) => {
            eprintln!("{error}");
            return std::process::ExitCode::FAILURE;
        }
    };
    match colliculus_module::service::startup(config, started_ms).await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(refusal) => {
            eprintln!("{}: {}", refusal.code, refusal.message);
            std::process::ExitCode::FAILURE
        }
    }
}
