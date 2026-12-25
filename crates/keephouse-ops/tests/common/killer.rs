//! Runs a command again and again, and kills it once in every step. keephouse-docker uses this file too.

use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use keephouse_core::event::{Event, EventSink};
use keephouse_core::plan::OpCx;
use keephouse_core::{Error, Refusal, Result};
use tokio::sync::mpsc;
use tokio::time::{Instant, sleep, timeout};

/// Passes all events on to a test as well.
pub struct Watch(pub Arc<dyn EventSink>, pub mpsc::UnboundedSender<Event>);

impl EventSink for Watch {
    fn emit(&self, event: Event) {
        self.0.emit(event.clone());
        let _ = self.1.send(event);
    }
}

type Then = Pin<Box<dyn Future<Output = ()> + Send>>;

/// Kills a command once in every step that it starts, after another delay each time. A step that is over before
/// that is killed right at its end.
pub struct Killer<'a> {
    cx: Box<dyn Fn() -> OpCx + 'a>,
    /// The steps that were killed, and whether they were still at work.
    pub killed: BTreeMap<String, bool>,
    /// Never kill the last step. This is for a command that would begin anew after its end.
    pub spares_the_end: bool,
    after: Vec<(&'static str, Then)>,
}

impl<'a> Killer<'a> {
    pub fn new(cx: impl Fn() -> OpCx + 'a) -> Self {
        Self { cx: Box::new(cx), killed: BTreeMap::new(), spares_the_end: false, after: vec![] }
    }

    /// What happens in the cluster once a run was killed in this step, before the next one begins. It can end what held
    /// the step up, or get in the way of a later one. The run gets a little longer in such a step, so that it has done
    /// what it can.
    pub fn after(&mut self, step: &'static str, then: impl Future<Output = ()> + Send + 'static) {
        self.after.push((step, Box::pin(then)));
    }

    /// Once, and again as long as only the crowded host is in its way.
    pub async fn patiently(
        &self,
        command: impl AsyncFn(OpCx) -> Result<()>,
        events: mpsc::UnboundedSender<Event>,
    ) -> Result<()> {
        let once = async || {
            let cx = (self.cx)();
            command(OpCx { events: Arc::new(Watch(cx.events.clone(), events.clone())), ..cx }).await
        };
        for _ in 0..12 {
            match once().await {
                Err(error) if is_crowded(&error) => eprintln!("---- {error} ----"),
                ended => return ended,
            }
            sleep(Duration::from_secs(5)).await;
        }
        once().await
    }

    pub async fn run(&mut self, command: impl AsyncFn(OpCx) -> Result<()>) -> Result<()> {
        let began = Instant::now();
        loop {
            let (sender, mut events) = mpsc::unbounded_channel();
            let (killed, held) = (&self.killed, self.after.iter().map(|(step, _)| *step).collect::<Vec<_>>());
            let is_spared = |step: &str| self.spares_the_end && step.starts_with("mark-finished");
            let crash = async {
                loop {
                    let step = match events.recv().await {
                        Some(Event::StepStarted { step, .. }) if !killed.contains_key(&step) && !is_spared(&step) => {
                            step
                        }
                        Some(_) => continue,
                        None => std::future::pending().await,
                    };
                    // The last step is short, and right after it there is nothing left to kill.
                    let delay = if step.starts_with("mark-finished") {
                        50
                    } else if held.iter().any(|held| step.starts_with(held)) {
                        3000
                    } else {
                        [50, 400, 1500, 3000][killed.len() % 4]
                    };
                    let is_over = async {
                        loop {
                            match events.recv().await {
                                Some(Event::StepFinished { .. }) => return true,
                                Some(Event::StepFailed { .. }) => return false,
                                Some(_) => {}
                                None => std::future::pending().await,
                            }
                        }
                    };
                    match timeout(Duration::from_millis(delay), is_over).await {
                        Err(_) => return (step, true),
                        Ok(true) => return (step, false),
                        // It ended by itself, so its turn comes when it runs again.
                        Ok(false) => {}
                    }
                }
            };
            tokio::select! {
                biased;
                (step, is_inside) = crash => {
                    let at = began.elapsed().as_secs_f32();
                    eprintln!("---- killed {} {step} ---- {at:.0}s", if is_inside { "in" } else { "right after" });
                    let found = self.after.iter().position(|(after, _)| step.starts_with(after));
                    if let Some((_, then)) = found.map(|found| self.after.remove(found)) {
                        then.await;
                    }
                    self.killed.insert(step, is_inside);
                }
                ended = self.patiently(&command, sender) => return ended,
            }
        }
    }

    /// Every one of these steps ran and was killed, in it or right at its end.
    pub fn assert_killed_in(&self, steps: &[&str]) {
        eprintln!("---- killed in {}: {:?} ----", self.killed.len(), self.killed);
        for step in steps {
            assert!(self.killed.keys().any(|k| k.starts_with(step)), "never killed in {step}: {:?}", self.killed);
        }
    }

    /// Every one of these steps was killed while it was still at work.
    pub fn assert_killed_inside(&self, steps: &[&str]) {
        for step in steps {
            let is_inside = self.killed.iter().any(|(k, is_inside)| k.starts_with(step) && *is_inside);
            assert!(is_inside, "never killed inside {step}: {:?}", self.killed);
        }
        assert!(self.after.is_empty(), "never killed in {:?}", self.after.iter().map(|(k, _)| k).collect::<Vec<_>>());
    }
}

/// An operator who reads such an error waits a moment and runs the command again: the servers are small and the
/// Docker host is crowded, so a query gets no memory or no answer in time, a look at the cluster takes too long to be
/// relied on, or Keeper has no leader for a moment. And the tables of a test have only just been made.
pub fn is_crowded(error: &Error) -> bool {
    match error {
        Error::Sql { code, .. } => *code == Some(241),
        // Of one question. A step that runs out of its own time is no such thing.
        Error::Timeout { what, .. } => what.starts_with("query "),
        Error::Refused(refusals) | Error::Halted { refusals, .. } => {
            let rules = ["stale-observation", "keeper-quorum", "keeper-member-down", "ddl-running"];
            let is_slow = |why: &str| why.contains("no answer within") || why.contains("waiting for Keeper");
            let no_memory = |r: &Refusal| r.rule == "not-emptied" && r.reason.contains("MEMORY_LIMIT_EXCEEDED");
            refusals.iter().all(|r| rules.contains(&r.rule.as_str()) || is_slow(&r.reason) || no_memory(r))
        }
        _ => false,
    }
}
