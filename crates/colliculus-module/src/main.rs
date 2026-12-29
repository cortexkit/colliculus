use colliculus_core::clock::{Clock, SystemClock};
use colliculus_module::doctor;
use std::io::Write;
use std::{ffi::OsString, process::ExitCode};

pub(crate) fn main() -> ExitCode {
    let mut args = std::env::args_os().skip(1);
    match args.next().as_deref().and_then(std::ffi::OsStr::to_str) {
        Some("doctor") => return run_doctor(&args.collect::<Vec<_>>()),
        Some("--causes") => {
            return match std::io::stdout().write_all(colliculus_module::causes::JSON) {
                Ok(()) => ExitCode::SUCCESS,
                Err(error) => {
                    eprintln!("could not write causes: {error}");
                    ExitCode::FAILURE
                }
            };
        }
        _ => {}
    }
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

fn run_doctor(args: &[OsString]) -> ExitCode {
    use cortexkit_doctor::module;

    #[cfg(test)]
    if std::env::var_os("CORTEXKIT_DOCTOR_CONFORMANCE").is_some_and(|value| value == "1")
        && std::env::var_os("CORTEXKIT_DOCTOR_TEST_PRESENCE")
            .is_some_and(|value| value == "no_presence")
    {
        return module::run_with(
            args,
            doctor::check,
            doctor::preflight,
            doctor::apply,
            doctor::MANIFEST,
            module::Hooks {
                presence: std::sync::Arc::new(|_, _| module::Outcome::NoPresence),
                ..module::Hooks::default()
            },
        );
    }

    module::run(
        args,
        doctor::check,
        doctor::preflight,
        doctor::apply,
        doctor::MANIFEST,
    )
}

async fn run() -> std::process::ExitCode {
    let started_ms = SystemClock.now_ms();
    if std::env::args().nth(1).as_deref() == Some("--version") {
        // A reader such as `head` may close the pipe first. That is no failure here.
        return match writeln!(
            std::io::stdout(),
            "{}",
            colliculus_module::version::version()
        ) {
            Err(error) if error.kind() != std::io::ErrorKind::BrokenPipe => {
                eprintln!("could not write the version: {error}");
                ExitCode::FAILURE
            }
            _ => ExitCode::SUCCESS,
        };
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
