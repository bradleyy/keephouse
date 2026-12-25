//! The engine of django-keephouse.
//!
//! The Python package starts this program for each piece of work on ClickHouse. It reads one JSON object from its
//! standard input, which says what to do, and answers with one JSON object on each line of its standard output. The
//! last line has the event `end` or `failed`. The input stays open during the work. When it closes, whoever started
//! this program is gone, and the work stops at the next point from which it can go on later.

mod chain;
mod past;
mod test_database;
mod verbs;
mod wire;

use keephouse_core::plan::StopFlag;
use keephouse_core::{Error, ExitCode, Result};
use tokio::io::{AsyncBufReadExt as _, BufReader};

use crate::wire::{Turns, Wire};

fn main() -> std::process::ExitCode {
    let runtime = match tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build() {
        Ok(runtime) => runtime,
        Err(error) => return Wire::default().end(Err(Error::Other(error.into()))).into(),
    };
    let code = runtime.block_on(work());
    // A read of the standard input cannot be interrupted, and nothing waits for it any more.
    runtime.shutdown_background();
    code.into()
}

async fn work() -> Code {
    let wire = Wire::default();
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    let first = lines.next_line().await;
    let stop = StopFlag::default();
    let signals = tokio::spawn(heed_signals(stop.clone()));
    let result = async {
        let line = first.map_err(|e| Error::Other(e.into()))?.ok_or_else(|| {
            Error::Config("this program belongs to django-keephouse, which starts it itself. Use manage.py".into())
        })?;
        let request = serde_json::from_str(&line)
            .map_err(|e| Error::Config(format!("the package and its engine do not fit together: {e}")))?;
        verbs::run(request, &wire, Turns::listen(lines, stop.clone()), stop.clone()).await
    };
    let result: Result<verbs::Answer> = result.await;
    let code = wire.end(result);
    signals.abort();
    code
}

/// A terminal sends ctrl-c to this program as well as to `manage.py`. That one closes the input, which is what counts,
/// so the signal does nothing here. Whoever ends this program itself wants it to stop in good order.
#[cfg(unix)]
async fn heed_signals(stop: StopFlag) {
    use tokio::signal::unix::{SignalKind, signal};

    let (Ok(mut interrupt), Ok(mut terminate), Ok(mut hang_up)) =
        (signal(SignalKind::interrupt()), signal(SignalKind::terminate()), signal(SignalKind::hangup()))
    else {
        return;
    };
    loop {
        tokio::select! {
            _ = interrupt.recv() => (),
            _ = terminate.recv() => stop.stop(),
            _ = hang_up.recv() => stop.stop(),
        }
    }
}

#[cfg(not(unix))]
async fn heed_signals(_: StopFlag) {
    while tokio::signal::ctrl_c().await.is_ok() {}
}

/// How the program ends. Numbers as in [`ExitCode`].
#[derive(Debug, Clone, Copy)]
struct Code(ExitCode);

impl From<Code> for std::process::ExitCode {
    fn from(code: Code) -> Self {
        Self::from(code.0 as u8)
    }
}
