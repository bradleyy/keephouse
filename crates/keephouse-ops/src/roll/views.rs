//! Refreshable views. They start queries of their own, so a server that has some may never get quiet.

use std::collections::BTreeSet;
use std::time::Duration;

use async_trait::async_trait;
use keephouse_bootstrap::Version;
use keephouse_core::exec::Script;
use keephouse_core::plan::{Danger, OpCx, Step, StepState};
use keephouse_core::sql::{Query, ident};
use keephouse_core::text::brief;
use keephouse_core::{Error, Node, Refusal, Result};
use serde::{Deserialize, Serialize};
use tokio::time::{Instant, sleep};

use super::empty::{NOTE_LABEL, write_note};
use super::survey::Survey;
use super::{MINUTE, QUERIES, SECOND, line, said};
use crate::begin::OperationId;
use crate::steps::Target;

/// The first line that does not refresh every view when the server starts.
const REFRESHES_LESS: (u32, u32) = (26, 12);

/// `appends` tells whether each refresh adds its rows to those that are there.
pub(super) const VIEWS: &str = "SELECT r.database AS database, r.view AS view, toString(r.status) AS status, \
     ifNull(match(t.create_table_query, ' REFRESH (EVERY|AFTER) [^(]* APPEND '), 0) AS appends \
     FROM system.view_refreshes AS r LEFT JOIN system.tables AS t ON t.database = r.database AND t.name = r.view";

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
struct Name {
    database: String,
    view: String,
}

impl Name {
    fn quoted(&self) -> String {
        format!("{}.{}", ident(&self.database), ident(&self.view))
    }
}

#[derive(Debug, Deserialize)]
struct View {
    #[serde(flatten)]
    name: Name,
    status: String,
    appends: u8,
}

impl View {
    /// Stopped or paused. No refresh is under way, and none will start.
    fn is_at_rest(&self) -> bool {
        self.status == "Disabled"
    }

    fn is_refreshing(&self) -> bool {
        self.status == "Running"
    }
}

async fn views(cx: &OpCx, node: &Node) -> Result<Vec<View>> {
    cx.sql.query(node, &Query::new(VIEWS)).await?.decode()
}

/// The operation, and one view per line that it has paused. All others were at rest before.
const PAUSED: &str = "/run/keephouse/clickhouse-server.paused-views";

/// The views that this operation has paused on the server.
async fn paused(cx: &OpCx, node: &Node, operation: &OperationId) -> Result<BTreeSet<Name>> {
    let look = Script::new(NOTE_LABEL, format!("cat {PAUSED} 2>/dev/null\nexit 0\n"));
    let note = said(cx, node, &look).await?;
    let mut lines = note.lines();
    if lines.next() != Some(operation.as_str()) {
        return Ok(BTreeSet::new());
    }
    let unclear = |error| Error::Config(format!("{PAUSED} on {} cannot be read: {error}", node.name));
    lines.map(|line| serde_json::from_str(line).map_err(unclear)).collect()
}

/// Start the views that this operation has paused, and no others: the operator may have stopped some.
pub(super) async fn start_paused(cx: &OpCx, node: &Node, operation: &OperationId) -> Result<()> {
    let paused = paused(cx, node, operation).await?;
    if paused.is_empty() {
        return Ok(());
    }
    for view in views(cx, node).await?.iter().filter(|view| paused.contains(&view.name)) {
        cx.sql.execute(node, &Query::new(format!("SYSTEM START VIEW {}", view.name.quoted()))).await?;
    }
    said(cx, node, &Script::new("forget the paused views", format!("rm -f {PAUSED}\n"))).await?;
    Ok(())
}

/// Starts them again on a server that was not stopped in the end, when the operation is given up.
pub(crate) struct StartViews {
    id: String,
    target: Target,
    operation: OperationId,
}

impl StartViews {
    pub fn new(target: &Target, operation: &OperationId) -> Self {
        Self { id: format!("start-views:{}", target.name()), target: target.clone(), operation: operation.clone() }
    }
}

#[async_trait]
impl Step for StartViews {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        format!("Start the refreshable views on {} again that were paused", self.target.name())
    }

    fn danger(&self) -> Danger {
        Danger::Reversible
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let node = self.target.get(cx).await?;
        Ok(if paused(cx, &node, &self.operation).await?.is_empty() { StepState::Done } else { StepState::Ready })
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        start_paused(cx, &self.target.get(cx).await?, &self.operation).await
    }
}

/// Lets no refresh start any more, and waits for those under way. The restart ends the pause.
pub(super) struct PauseViews {
    id: String,
    target: Target,
    operation: OperationId,
}

impl PauseViews {
    pub fn new(target: &Target, operation: &OperationId) -> Self {
        Self { id: format!("pause-views:{}", target.name()), target: target.clone(), operation: operation.clone() }
    }

    /// The views that are not at rest yet.
    async fn pause(&self, cx: &OpCx, node: &Node, paused: &mut BTreeSet<Name>) -> Result<Vec<String>> {
        let mut active = views(cx, node).await?;
        active.retain(|view| !view.is_at_rest());
        let known = paused.len();
        paused.extend(active.iter().map(|view| view.name.clone()));
        if paused.len() > known {
            // First the note: whoever finds a paused view has to know that it was running before.
            let mut note = vec![self.operation.as_str().to_owned()];
            for name in paused.iter() {
                note.push(serde_json::to_string(name).map_err(|error| Error::Other(Box::new(error)))?);
            }
            write_note(cx, node, PAUSED, &note.join("\n")).await?;
        }
        for view in &active {
            let name = view.name.quoted();
            // Lets a refresh that is under way get to its end. STOP VIEW cuts it off.
            match cx.sql.execute(node, &Query::new(format!("SYSTEM PAUSE VIEW {name}"))).await {
                // The first patches of 26.3 do not know the statement.
                Err(Error::Sql { code: Some(62), .. }) if view.is_refreshing() => {}
                Err(Error::Sql { code: Some(62), .. }) => {
                    cx.sql.execute(node, &Query::new(format!("SYSTEM STOP VIEW {name}"))).await?;
                }
                done => done?,
            }
        }
        Ok(active.into_iter().map(|view| format!("{}.{}", view.name.database, view.name.view)).collect())
    }
}

#[async_trait]
impl Step for PauseViews {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        format!("Pause refreshable views on {}, and let refreshes end", self.target.name())
    }

    fn danger(&self) -> Danger {
        Danger::Reversible
    }

    fn timeout(&self) -> Duration {
        QUERIES + 5 * MINUTE
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let node = self.target.get(cx).await?;
        let is_quiet = views(cx, &node).await?.iter().all(View::is_at_rest);
        Ok(if is_quiet { StepState::Done } else { StepState::Ready })
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let node = self.target.get(cx).await?;
        let mut paused = paused(cx, &node, &self.operation).await?;
        let deadline = Instant::now() + QUERIES;
        let mut failures = 0;
        loop {
            match self.pause(cx, &node, &mut paused).await {
                Ok(active) if active.is_empty() => return Ok(()),
                Ok(active) if Instant::now() >= deadline => {
                    let minutes = QUERIES.as_secs() / 60;
                    let reason =
                        format!("on {}, {} still refresh after {minutes} minutes", node.name, active.join(", "));
                    let fix = "Wait for them, or cancel them with SYSTEM CANCEL VIEW";
                    return Err(Refusal::new("views-refreshing", reason).with_fix(fix).into());
                }
                Ok(_) => failures = 0,
                // One look among many may fail.
                Err(error) if failures == 5 => return Err(error),
                Err(_) => failures += 1,
            }
            sleep(2 * SECOND).await;
        }
    }
}

/// What a restart does to refreshable views and keephouse cannot prevent, for the list of what an
/// operation will not do. `starts` is the version that starts.
pub(super) async fn told(cx: &OpCx, surveys: &[&Survey], starts: Option<Version>) -> Vec<String> {
    let mut appending = BTreeSet::new();
    let mut lines = Vec::new();
    for Survey { node, .. } in surveys.iter().filter(|s| s.running.is_some()) {
        let views = match views(cx, node).await {
            Ok(views) => views,
            Err(error) => {
                lines.push(format!(
                    "Tell what the restart does to refreshable views on {}: {}",
                    node.name,
                    brief(error)
                ));
                continue;
            }
        };
        let name = |view: &View| format!("{}.{}", view.name.database, view.name.view);
        appending.extend(views.iter().filter(|v| v.appends == 1 && !v.is_at_rest()).map(name));
        let at_rest: Vec<_> = views.iter().filter(|v| v.is_at_rest()).map(name).collect();
        if !at_rest.is_empty() {
            lines.push(format!(
                "Keep the views stopped that are stopped on {} now: {}. ClickHouse starts them again with the server",
                node.name,
                at_rest.join(", ")
            ));
        }
    }
    if !appending.is_empty() && starts.is_none_or(|version| line(version) < REFRESHES_LESS) {
        let names: Vec<_> = appending.into_iter().collect();
        lines.push(format!(
            "Keep views with APPEND from adding rows once more: {}. ClickHouse before 26.12 refreshes every view when it \
             starts",
            names.join(", ")
        ));
    }
    lines
}
