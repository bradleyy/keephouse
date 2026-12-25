//! Which nodes an interrupted restart has done already. Versions and pins tell that about an upgrade.

use std::time::Duration;

use async_trait::async_trait;
use keephouse_core::plan::{Danger, OpCx, Step, StepState};
use keephouse_core::{Node, Result};

use super::empty::{has_note, write_note};
use super::survey::Survey;
use crate::begin::OperationId;
use crate::observe::Service;
use crate::steps::Target;

/// A run that stopped between two nodes leaves only notes on the machines. Older ones do not count.
const UNFINISHED: Duration = Duration::from_secs(24 * 3600);

/// How far a rolling restart has got.
pub(super) struct Progress<'a> {
    /// They need no other restart.
    pub done: Vec<&'a Node>,
    /// The run that stopped the first of them. Each run that goes on with it has an id of its own.
    pub first: OperationId,
}

/// Read it from the notes that each stop leaves on the machine.
pub(super) fn progress<'a>(surveys: &'a [Survey], operation: &OperationId) -> Progress<'a> {
    let nothing = Progress { done: vec![], first: operation.clone() };
    let same = |id: &OperationId| id.kind() == operation.kind() && id.subject() == operation.subject();
    let stopped_by = |s: &Survey| s.stopped_by().filter(same);
    // Their ids start with the time.
    let last = surveys.iter().filter_map(stopped_by).max();
    let Some(last) = last.filter(|id| id == operation || id.age() < UNFINISHED) else {
        return nothing;
    };
    let goes_on_with =
        surveys.iter().filter(|s| stopped_by(s).as_ref() == Some(&last)).filter_map(|s| s.goes_on_with());
    let first = goes_on_with.filter(same).min().unwrap_or_else(|| last.clone());
    let since = first.age();
    // A restart that got through has started every process.
    let is_over = surveys.iter().all(|s| s.age().is_some_and(|age| age <= since));
    if last != *operation && is_over {
        return nothing;
    }
    let done = surveys.iter().filter(|s| {
        // A node that this very run has restarted cannot be stopped by it again.
        let has_changed = |id: &OperationId| s.fact("changed").is_some() && id != operation;
        stopped_by(s).is_some_and(|id| id >= first && !has_changed(&id)) && !operation.owns(&s.node)
    });
    let done: Vec<_> = done.map(|s| &s.node).collect();
    // The ages above come from two clocks. When they do not agree, a restart that got through can look like one that did
    // not. Nothing is left of it, so this is a new one.
    if last != *operation && done.len() == surveys.len() {
        return nothing;
    }
    Progress { done, first }
}

/// Notes on a machine, before its service stops, which run this one goes on with. Without that, the run
/// after this one would take the nodes of the first for nodes that are still to be restarted.
pub(super) struct NoteFirst {
    id: String,
    target: Target,
    path: String,
    note: String,
}

impl NoteFirst {
    pub fn new(target: &Target, service: Service, operation: &OperationId, first: &OperationId) -> Self {
        Self {
            id: format!("note-first-run:{}", target.name()),
            target: target.clone(),
            path: format!("/run/keephouse/{}.goes-on-with", service.unit()),
            note: format!("{}\n{}\n", operation.as_str(), first.as_str()),
        }
    }
}

#[async_trait]
impl Step for NoteFirst {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        format!("Note on {} which interrupted run this one goes on with", self.target.name())
    }

    fn danger(&self) -> Danger {
        Danger::None
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let node = self.target.get(cx).await?;
        Ok(if has_note(cx, &node, &self.path, &self.note).await? { StepState::Done } else { StepState::Ready })
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let node = self.target.get(cx).await?;
        write_note(cx, &node, &self.path, &self.note).await
    }
}
