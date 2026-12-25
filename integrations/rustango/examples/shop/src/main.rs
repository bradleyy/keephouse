//! A shop with its products in SQLite and its page views in ClickHouse.
#![allow(clippy::print_stderr, reason = "every main of a rustango project says it so")]

mod models;

#[rustango::main]
async fn main() -> std::process::ExitCode {
    if let Err(error) = rustango::manage::Cli::new().with_settings_from_env().run().await {
        eprintln!("Error: {error}");
        return rustango::manage::exit_code(&*error);
    }
    std::process::ExitCode::SUCCESS
}
