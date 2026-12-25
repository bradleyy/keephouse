//! `kh` over a made-up cluster, so that tests can send real signals and use real terminals and pipes.
//!
//! `FAKE` chooses what the second step does.

#[path = "../tests/common/mod.rs"]
mod common;

use common::{Does, FakeBackend};
use keephouse_cli::config::Environment;
use keephouse_cli::terminal::{Terminal, signals};
use keephouse_cli::{Shell, run};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let does = match std::env::var("FAKE").unwrap_or_default().as_str() {
        "waits-for-stop" => Does::WaitsForStop,
        "hangs" => Does::Hangs,
        _ => Does::Works,
    };
    let shell = Shell {
        backend: &FakeBackend::replacement().but("launch", does),
        terminal: Terminal::process(),
        environment: Environment::of_process(),
        signals: signals()?,
    };
    let code = run(std::env::args_os().collect(), shell).await;
    std::process::exit(code as i32)
}
