//! Events of a running plan, shown as they happen.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use keephouse_core::event::{Event, EventSink};

use crate::render::{Page, Tone, json};
use crate::terminal::Terminal;

pub struct Progress {
    terminal: Arc<Terminal>,
    json: bool,
    seen: Mutex<Seen>,
}

#[derive(Debug, Default)]
struct Seen {
    steps: usize,
    reached: usize,
    /// Title of the step that is running now.
    running: Option<String>,
    failed: bool,
}

impl Progress {
    pub fn new(terminal: Arc<Terminal>, json: bool) -> Self {
        Self { terminal, json, seen: Mutex::default() }
    }

    /// Title of the step that is running now. While there is none, the plan only looks at the cluster.
    pub fn running(&self) -> Option<String> {
        self.seen().running.clone()
    }

    /// Whether a step ran and failed, as opposed to a plan that ended between two steps.
    pub fn step_failed(&self) -> bool {
        self.seen().failed
    }

    /// How many steps began or were skipped. That is the place in the plan of the next one.
    pub fn reached(&self) -> usize {
        self.seen().reached
    }

    fn seen(&self) -> MutexGuard<'_, Seen> {
        self.seen.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn record(&self, event: &Event) {
        let mut seen = self.seen();
        match event {
            Event::PlanStarted { steps, .. } => *seen = Seen { steps: *steps, ..Seen::default() },
            Event::StepSkipped { .. } => seen.reached += 1,
            Event::StepStarted { title, .. } => {
                seen.reached += 1;
                seen.running = Some(title.clone());
            }
            Event::StepFinished { .. } => seen.running = None,
            Event::StepFailed { .. } => {
                seen.running = None;
                seen.failed = true;
            }
            Event::StepProgress { .. } | Event::PlanFinished { .. } | Event::Warning { .. } => {}
        }
    }

    fn words(&self, event: &Event) -> String {
        const UNDER_THE_STEP: &str = "      ";
        let mut page = Page::new(self.terminal.out_look);
        let position = {
            let seen = self.seen();
            format!("[{}/{}] ", seen.reached, seen.steps)
        };
        let (lead, text) = match event {
            Event::PlanStarted { steps, .. } => {
                page.blank();
                ("", format!("Running {steps} step{}.", if *steps == 1 { "" } else { "s" }))
            }
            Event::StepSkipped { title, .. } => (position.as_str(), format!("Already done: {title}")),
            Event::StepStarted { title, .. } => (position.as_str(), title.clone()),
            Event::StepProgress { message, .. } => (UNDER_THE_STEP, message.clone()),
            Event::StepFinished { .. } => (UNDER_THE_STEP, "Done.".into()),
            // The error itself follows on standard error.
            Event::StepFailed { .. } => (UNDER_THE_STEP, "Failed.".into()),
            Event::PlanFinished { .. } => ("", "All steps are done.".into()),
            Event::Warning { message } => ("Warning: ", message.clone()),
        };
        page.item(Tone::Plain, lead, &text);
        page.finish()
    }
}

impl EventSink for Progress {
    fn emit(&self, event: Event) {
        self.record(&event);
        self.terminal.queue(&if self.json { json(&event) } else { self.words(&event) });
    }
}
