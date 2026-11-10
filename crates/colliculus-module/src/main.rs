#[tokio::main]
async fn main() -> std::process::ExitCode {
    if std::env::args().nth(1).as_deref() == Some("--version") {
        println!("{}", colliculus_module::version::version());
        return std::process::ExitCode::SUCCESS;
    }
    let config = match colliculus_module::config::Config::load() {
        Ok(config) => config,
        Err(error) => {
            eprintln!("{error}");
            return std::process::ExitCode::FAILURE;
        }
    };
    match colliculus_module::service::startup(config).await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(refusal) => {
            eprintln!("{}: {}", refusal.code, refusal.message);
            std::process::ExitCode::FAILURE
        }
    }
}
