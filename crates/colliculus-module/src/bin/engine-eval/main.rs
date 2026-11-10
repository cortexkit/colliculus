#[tokio::main]
async fn main() -> std::process::ExitCode {
    match colliculus_module::eval::run().await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("{message}");
            std::process::ExitCode::FAILURE
        }
    }
}
