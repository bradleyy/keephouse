//! The `kh` command.

use std::process::exit;

use keephouse_cli::config::Environment;
use keephouse_cli::operations::Operations;
use keephouse_cli::terminal::{Terminal, signals};
use keephouse_cli::{Shell, run};

#[tokio::main]
async fn main() {
    let terminal = Terminal::process();
    let code = match signals() {
        Ok(signals) => {
            let shell =
                Shell { backend: &Operations::default(), terminal, environment: Environment::of_process(), signals };
            run(std::env::args_os().collect(), shell).await
        }
        Err(error) => {
            terminal.err(&format!("Error: {error}\n")).await;
            (&error).into()
        }
    };
    // Not a return: a thread may still wait for an answer or for a reader, and would keep the process alive.
    exit(code as i32)
}
