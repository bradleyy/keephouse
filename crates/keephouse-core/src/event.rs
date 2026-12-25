//! Progress events. The CLI renders them; `--json` prints them one per line.

use serde::Serialize;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "event", rename_all = "kebab-case")]
pub enum Event {
    PlanStarted { operation: String, steps: usize },
    StepSkipped { step: String, title: String },
    StepStarted { step: String, title: String },
    StepProgress { step: String, message: String },
    StepFinished { step: String },
    StepFailed { step: String, error: String },
    PlanFinished { operation: String },
    Warning { message: String },
}

pub trait EventSink: Send + Sync {
    fn emit(&self, event: Event);
}

/// Drops every event.
pub struct Silent;

impl EventSink for Silent {
    fn emit(&self, _event: Event) {}
}
