//! What a run may do with the nodes that are left, when something speaks against the whole operation.

use std::time::Duration;

use async_trait::async_trait;
use keephouse_core::plan::{Danger, OpCx, Step, StepState};
use keephouse_core::{Error, Refusal, Result};

use super::empty::give_back;
use super::survey::Survey;
use super::{MINUTE, boxed};
use crate::begin::OperationId;
use crate::observe::{Activity, Service};
use crate::steps::{Mark, Target};

/// The nodes that may be worked on now, and how the plan ends when others have to wait.
pub(super) struct Permit<'a> {
    pub left: Vec<&'a Survey>,
    /// Empty when nothing has to wait. Goes to the end of the plan.
    pub rest: Vec<Box<dyn Step>>,
    pub will_not: Option<String>,
}

/// Refuses, unless an interrupted run of this operation has left nodes out of service. Those come back in
/// any case, and only then the plan ends with the refusals.
///
/// A node that has been stopped goes through the rest of its turn. One that was only on its way out gets
/// its clients back as it is.
pub(super) fn permit<'a>(
    operation: &OperationId,
    service: Service,
    left: Vec<&'a Survey>,
    refusals: Vec<Refusal>,
) -> Result<Permit<'a>> {
    if refusals.is_empty() {
        return Ok(Permit { left, rest: vec![], will_not: None });
    }
    let (own, others): (Vec<_>, Vec<_>) = left.into_iter().partition(|s| operation.owns(&s.node));
    if own.is_empty() {
        return Err(Error::Refused(refusals));
    }
    let is_past = |s: &&Survey| s.state.activity != Activity::Running || s.state.was_stopped_by(operation.as_str());
    let (past, running): (Vec<_>, Vec<_>) = own.into_iter().partition(is_past);

    let mut rest: Vec<_> = running
        .iter()
        .map(|s| {
            let target = Target::of(&s.node);
            match service {
                Service::Server => boxed(GiveBack::new(&target, operation)),
                // The servers find another member by themselves, so nothing but the mark holds it.
                Service::Keeper => boxed(Mark::finished(target)),
            }
        })
        .collect();
    let waiting: Vec<_> = running.iter().chain(&others).map(|s| s.node.name.as_str()).collect();
    let go_on = if waiting.is_empty() { "Go on".to_owned() } else { format!("Go on with {}", waiting.join(", ")) };
    let why: Vec<_> = refusals.iter().map(ToString::to_string).collect();
    let will_not = Some(format!("{go_on} before this is solved: {}", why.join("; ")));
    rest.push(boxed(Waiting { title: go_on, refusals }));
    Ok(Permit { left: past, rest, will_not })
}

/// Undoes what a drain has done to a server that was not stopped in the end.
struct GiveBack {
    id: String,
    target: Target,
    operation: OperationId,
}

impl GiveBack {
    fn new(target: &Target, operation: &OperationId) -> Self {
        Self { id: format!("give-back:{}", target.name()), target: target.clone(), operation: operation.clone() }
    }
}

#[async_trait]
impl Step for GiveBack {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        format!("Give {} its clients back", self.target.name())
    }

    fn danger(&self) -> Danger {
        Danger::Reversible
    }

    fn timeout(&self) -> Duration {
        30 * MINUTE
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        // The mark goes last.
        let node = self.target.get(cx).await?;
        Ok(if self.operation.owns(&node) { StepState::Ready } else { StepState::Done })
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        give_back(cx, &self.id, &self.target, &self.operation).await
    }
}

/// The end of a plan that leaves nodes out, so that nobody takes it for a success.
struct Waiting {
    title: String,
    refusals: Vec<Refusal>,
}

#[async_trait]
impl Step for Waiting {
    fn id(&self) -> &str {
        "go-on"
    }

    fn title(&self) -> String {
        self.title.clone()
    }

    fn danger(&self) -> Danger {
        Danger::None
    }

    async fn state(&self, _: &OpCx) -> Result<StepState> {
        Ok(StepState::Blocked(self.refusals.clone()))
    }

    async fn run(&self, _: &OpCx) -> Result<()> {
        // `state` never asks for it.
        Err(Error::Refused(self.refusals.clone()))
    }
}
