//! The ClickHouse packages of a machine, through apt or dnf.

use std::collections::BTreeSet;
use std::time::Duration;

use async_trait::async_trait;
use futures_util::future::join_all;
use keephouse_bootstrap::Version;
use keephouse_core::exec::Script;
use keephouse_core::plan::{Danger, OpCx, Step, StepState};
use keephouse_core::{Node, Refusal, Result};

use super::{MINUTE, said};
use crate::observe::Service;
use crate::steps::{Target, halt};

/// The script for one task. A version has only digits and dots, so it needs no quotes.
fn script(task: &str, service: Service, version: Option<Version>, downgrade: bool) -> Script {
    let version = version.map(|v| v.to_string()).unwrap_or_default();
    let verb = if downgrade { "downgrade" } else { "install" };
    let unit = service.unit();
    let body = format!("task={task} unit={unit} version={version} verb={verb}\n{}", include_str!("packages.sh"));
    Script::new(format!("packages: {task}"), body).with_timeout(20 * MINUTE)
}

/// The versions that every one of these nodes can install.
pub(super) async fn available(cx: &OpCx, nodes: &[&Node]) -> Result<BTreeSet<Version>> {
    let script = script("list", Service::Server, None, false);
    let lists = join_all(nodes.iter().map(|node| said(cx, node, &script))).await;
    let mut common: Option<BTreeSet<Version>> = None;
    for list in lists {
        // Versions that keephouse does not support are in the list too.
        let list: BTreeSet<Version> = list?.lines().filter_map(|line| line.parse().ok()).collect();
        common = Some(match common {
            None => list,
            Some(common) => common.intersection(&list).copied().collect(),
        });
    }
    Ok(common.unwrap_or_default())
}

/// One thing to do with the packages of a machine.
pub(super) struct Packages {
    id: String,
    title: String,
    danger: Danger,
    target: Target,
    task: &'static str,
    /// Looks whether the task is done.
    check: Script,
    script: Script,
}

impl Packages {
    /// Fetch them, so that the server is away only for as long as the installation takes.
    pub fn download(target: &Target, service: Service, version: Version, downgrade: bool) -> Self {
        let title = format!("Download ClickHouse {version} on {}", target.name());
        Self::new(target, title, Danger::Reversible, ("is-downloaded", "download"), |task| {
            script(task, service, Some(version), downgrade)
        })
    }

    /// Put the new version in place of the old one. Configuration files stay as they are, and nobody
    /// is asked anything.
    pub fn install(target: &Target, service: Service, version: Version, downgrade: bool) -> Self {
        let title = format!("Install ClickHouse {version} on {}", target.name());
        Self::new(target, title, Danger::Disruptive, ("is-installed", "install"), |task| {
            script(task, service, Some(version), downgrade)
        })
    }

    /// Keep them at this version when the machine gets its updates, and remove what was downloaded.
    pub fn hold(target: &Target, service: Service, version: Version) -> Self {
        let title = format!("Hold ClickHouse on {} at {version}", target.name());
        Self::new(target, title, Danger::Reversible, ("is-held", "hold"), |task| {
            script(task, service, Some(version), false)
        })
    }

    fn new(
        target: &Target,
        title: String,
        danger: Danger,
        (check, task): (&str, &'static str),
        script: impl Fn(&str) -> Script,
    ) -> Self {
        let id = format!("{task}-packages:{}", target.name());
        Self { id, title, danger, target: target.clone(), task, check: script(check), script: script(task) }
    }
}

#[async_trait]
impl Step for Packages {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        self.title.clone()
    }

    fn danger(&self) -> Danger {
        self.danger
    }

    fn timeout(&self) -> Duration {
        25 * MINUTE
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let node = self.target.get(cx).await?;
        let done = said(cx, &node, &self.check).await?.trim() == "done";
        Ok(if done { StepState::Done } else { StepState::Ready })
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let node = self.target.get(cx).await?;
        let output = cx.exec.run(&node, &self.script).await?;
        if output.success() {
            return Ok(());
        }
        let reason = format!("cannot {} the ClickHouse packages on {}: {}", self.task, node.name, output.stderr.trim());
        let fix = "Repair that on the machine, then run the command again";
        Err(halt(&self.id, Refusal::new("packages", reason).with_fix(fix)))
    }
}
