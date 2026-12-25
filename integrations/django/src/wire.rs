//! What goes to the Python package, and what it says while the work is going on.

use std::collections::BTreeSet;
use std::io::Write as _;
use std::sync::{Arc, Mutex, PoisonError};

use keephouse_core::plan::StopFlag;
use keephouse_core::{Error, ExitCode, Result};
use keephouse_migrate::report::{Event, Problem};
use keephouse_migrate::{Listener, StepId};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{BufReader, Lines, Stdin};
use tokio::sync::mpsc;

use crate::Code;
use crate::verbs::Answer;

/// The standard output, one JSON object on each line.
#[derive(Clone, Default)]
pub(crate) struct Wire {
    /// How the engine said that it failed. It may know at which step, which the error does not say in a form for
    /// programs.
    told: Arc<Mutex<Option<Event>>>,
}

impl Wire {
    pub fn send(&self, value: &impl Serialize) {
        if let Ok(line) = serde_json::to_string(value) {
            let mut out = std::io::stdout().lock();
            // A reader that has gone away closes the input too, and that ends the work in good order.
            let _ = writeln!(out, "{line}").and_then(|()| out.flush());
        }
    }

    /// For the engine. The start and the end of the work are ours to tell, because the engine may do only a part.
    /// Nobody has to hear of `marks`, which are names in the ledger without statements.
    pub fn listener(&self, marks: BTreeSet<String>) -> Listener {
        let this = self.clone();
        Arc::new(move |event| match event {
            Event::Failed { .. } => {
                *this.told.lock().unwrap_or_else(PoisonError::into_inner) = Some(event.clone());
            }
            Event::Started { .. } | Event::Finished { .. } => (),
            Event::MigrationStarted { migration, .. } | Event::MigrationFinished { migration }
                if marks.contains(migration) => {}
            Event::StepStarted { id, .. } | Event::StepWaiting { id, .. } | Event::StepFinished { id, .. }
                if marks.contains(&id.migration) => {}
            _ => this.send(event),
        })
    }

    /// The last line.
    pub fn end(&self, result: Result<Answer>) -> Code {
        match result {
            Ok(Answer { result, code }) => {
                self.send(&json!({ "event": "end", "result": result }));
                Code(code)
            }
            Err(error) => {
                let code = ExitCode::from(&error);
                let told = self.told.lock().unwrap_or_else(PoisonError::into_inner).take();
                let (id, problem) = match told {
                    Some(Event::Failed { id: Some(id), problem, .. }) => last_words(id, problem, &error),
                    _ => (None, Problem::from(&error)),
                };
                self.send(&Event::Failed { id, problem, exit_code: code as u8 });
                Code(code)
            }
        }
    }
}

/// The error may know better where the run was and what to do about it: of code that runs, the engine only knows the step
/// before it.
fn last_words(id: StepId, mut told: Problem, error: &Error) -> (Option<StepId>, Problem) {
    if let Error::Halted { next, refusals } = error {
        if *next != id.to_string() {
            return (None, error.into());
        }
        if let Some(first) = refusals.first() {
            told.fix.clone_from(&first.fix);
        }
    }
    (Some(id), told)
}

/// What the package says when it was given its turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum Reply {
    /// It starts with code of the user now. It says so before it does.
    Begun,
    /// It has done its part, or somebody agreed.
    Go,
    /// It could not, or nobody agreed.
    No,
}

/// The standard input after the request.
pub(crate) struct Turns(mpsc::Receiver<Reply>);

impl Turns {
    /// Sets `stop` when the input closes.
    pub fn listen(mut lines: Lines<BufReader<Stdin>>, stop: StopFlag) -> Self {
        let (sender, receiver) = mpsc::channel(1);
        tokio::spawn(async move {
            while let Ok(Some(line)) = lines.next_line().await {
                let Ok(reply) = serde_json::from_str(&line) else { break };
                if sender.send(reply).await.is_err() {
                    break;
                }
            }
            stop.stop();
        });
        Self(receiver)
    }

    /// Give the package its turn and wait for the first thing that it says. `None` if it is gone.
    pub async fn give(&mut self, wire: &Wire, what: &Value) -> Option<Reply> {
        wire.send(what);
        self.next().await
    }

    pub async fn next(&mut self) -> Option<Reply> {
        self.0.recv().await
    }
}

#[cfg(test)]
mod tests {
    use keephouse_core::Refusal;
    use keephouse_migrate::Direction;

    use super::*;

    #[test]
    fn the_step_before_the_code_is_not_the_one_that_failed() {
        let id = StepId { migration: "s/1#1".into(), direction: Direction::Up, step: 1, part: None };
        let halted = |next: &str| {
            let refusals = vec![Refusal::new("no-connection", "gone").with_fix("Look at the data")];
            last_words(
                id.clone(),
                Refusal::new("no-connection", "gone").into(),
                &Error::Halted { next: next.into(), refusals },
            )
        };
        let (at, problem) = halted("s/1#1, step 1");
        assert_eq!(
            (at, problem.message.as_str(), problem.fix.as_deref()),
            (Some(id.clone()), "gone", Some("Look at the data"))
        );
        let (at, problem) = halted("s/1#2");
        assert_eq!(
            (at, problem.message.as_str(), problem.fix.as_deref()),
            (None, "s/1#2: gone", Some("Look at the data"))
        );
    }
}
