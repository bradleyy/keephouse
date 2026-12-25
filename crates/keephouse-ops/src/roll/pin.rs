//! The files that keep a newer version from writing what the older one cannot read, while a cluster has
//! both, and the proof that they work.

use std::time::Duration;

use async_trait::async_trait;
use keephouse_bootstrap::NodeFile;
use keephouse_core::exec::Script;
use keephouse_core::plan::{Danger, OpCx, Step, StepState};
use keephouse_core::sql::Query;
use keephouse_core::{Error, Node, Refusal, Result};
use serde::Deserialize;

use super::{MINUTE, said, wait_until};
use crate::observe::{Activity, Service, service_state};
use crate::steps::{Target, halt};

/// Where the pin for servers is.
pub(crate) const PIN_PATH: &str = "/etc/clickhouse-server/users.d/zz-keephouse-compat.xml";

/// Where the files of Keeper are.
const KEEPER_FILES: &str = "/etc/clickhouse-keeper/";

/// Puts one configuration file on a machine, or takes it away.
pub(crate) struct ConfigFile {
    id: String,
    title: String,
    target: Target,
    path: &'static str,
    /// `None` when it has to go.
    file: Option<NodeFile>,
}

impl ConfigFile {
    pub fn place(target: &Target, what: &str, file: NodeFile) -> Self {
        let id = format!("place-{}:{}", what.replace(' ', "-"), target.name());
        let title = format!("Write the {what} on {}", target.name());
        Self { id, title, target: target.clone(), path: file.path, file: Some(file) }
    }

    pub fn remove(target: &Target, what: &str, path: &'static str) -> Self {
        let id = format!("remove-{}:{}", what.replace(' ', "-"), target.name());
        Self {
            id,
            title: format!("Remove the {what} from {}", target.name()),
            target: target.clone(),
            path,
            file: None,
        }
    }
}

/// Changes a file that counts only from the next start on, and so only while ClickHouse is stopped.
///
/// Tables read their settings once for each process. Somebody can start the server by hand after an earlier run has
/// stopped it. Without the pin on the disk nobody would see any more that this process still has it.
pub(super) struct WhileStopped {
    target: Target,
    step: ConfigFile,
}

impl WhileStopped {
    pub fn new(target: &Target, step: ConfigFile) -> Self {
        Self { target: target.clone(), step }
    }
}

pub(crate) const FORGET_STOP_LABEL: &str = "forget the stop";

#[async_trait]
impl Step for WhileStopped {
    fn id(&self) -> &str {
        self.step.id()
    }

    fn title(&self) -> String {
        self.step.title()
    }

    fn danger(&self) -> Danger {
        self.step.danger()
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        self.step.state(cx).await
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let node = self.target.get(cx).await?;
        if service_state(cx.exec.as_ref(), &node, Service::Server).await?.activity == Activity::Stopped {
            return self.step.run(cx).await;
        }
        // Without the note the next run takes it out of service again.
        let forget = Script::new(FORGET_STOP_LABEL, format!("rm -f {}\n", Service::Server.note_file()));
        said(cx, &node, &forget).await?;
        let reason = format!("somebody has started clickhouse-server on {} again, with its old files", node.name);
        Err(halt(self.id(), Refusal::new("started-again", reason).with_fix("Run the command once more")))
    }
}

pub(crate) const FILE_LABEL: &str = "look at a configuration file";

/// Prints the file, or `absent`.
pub(crate) fn look_at(path: &str) -> Script {
    Script::new(FILE_LABEL, format!("if [ -e {path} ]; then cat {path}; else echo absent; fi\n"))
}

#[async_trait]
impl Step for ConfigFile {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        self.title.clone()
    }

    fn danger(&self) -> Danger {
        Danger::Reversible
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let node = self.target.get(cx).await?;
        let found = said(cx, &node, &look_at(self.path)).await?;
        let wanted = self.file.as_ref().map_or("absent", |file| file.contents.trim());
        Ok(if found.trim() == wanted { StepState::Done } else { StepState::Ready })
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let node = self.target.get(cx).await?;
        if self.path.starts_with(KEEPER_FILES) {
            // Keeper reads its files anew while it runs, and does not say afterwards what it had started with.
            cx.keeper.remember_settings(&node).await?;
        }
        if let Some(file) = &self.file {
            return cx.exec.put_file(&node, file.path, file.contents.as_bytes(), file.mode, file.owner).await;
        }
        said(cx, &node, &Script::new("remove a configuration file", format!("rm -f {}\n", self.path))).await?;
        Ok(())
    }
}

/// Counts the settings of tables that have changed their default since a version, and are not held
/// back. ClickHouse lists what `compatibility` changed for them as `changed`. Queries report the setting
/// as active even when tables do not follow it, so only this proves anything.
///
/// Only the engine of ClickHouse Cloud reads the settings `shared_merge_tree_...`, and some of them do not
/// follow `compatibility`.
pub(crate) fn loose_settings((major, minor): (u32, u32)) -> String {
    format!(
        "WITH changes AS (SELECT c.name AS name, argMin(c.previous_value, line) AS old, argMax(c.new_value, line) AS new \
         FROM (SELECT changes, arrayMap(x -> toUInt32OrZero(x), splitByChar('.', version)) AS line \
         FROM system.settings_changes WHERE type = 'MergeTree') ARRAY JOIN changes AS c \
         WHERE line > [toUInt32({major}), toUInt32({minor})] GROUP BY name HAVING old != new) \
         SELECT count() AS total, arrayStringConcat(arraySort(groupUniqArrayIf(3)(s.name, NOT s.changed)), ', ') \
         AS examples, countIf(NOT s.changed) AS loose FROM (\
         SELECT name, changed FROM system.merge_tree_settings \
         UNION ALL SELECT name, changed FROM system.replicated_merge_tree_settings) AS s \
         INNER JOIN changes ON changes.name = s.name WHERE NOT startsWith(s.name, 'shared_merge_tree_')"
    )
}

#[derive(Debug, Clone, Copy, Deserialize)]
struct Loose {
    total: u64,
    loose: u64,
}

async fn count_loose(cx: &OpCx, node: &Node, line: (u32, u32)) -> Result<Loose> {
    let rows = cx.sql.query(node, &Query::new(loose_settings(line))).await?.decode::<Loose>()?;
    let missing = || Error::Sql { node: node.name.clone(), code: None, message: "no answer about settings".into() };
    rows.first().copied().ok_or_else(missing)
}

/// Whether the tables of this server follow the pin.
pub(crate) async fn is_pinned(cx: &OpCx, node: &Node, line: (u32, u32)) -> Result<bool> {
    Ok(count_loose(cx, node, line).await?.loose == 0)
}

/// Proves on the server that has just started that its tables follow the pin, or that they do no longer.
pub(crate) struct ProvePin {
    id: String,
    target: Target,
    line: (u32, u32),
    pinned: bool,
}

impl ProvePin {
    pub fn new(target: &Target, line: (u32, u32), pinned: bool) -> Self {
        Self { id: format!("prove-pin:{}", target.name()), target: target.clone(), line, pinned }
    }

    async fn fits(&self, cx: &OpCx, node: &Node) -> Result<bool> {
        let Loose { total, loose } = count_loose(cx, node, self.line).await?;
        // Without any change since that line, a server with the pin and one without it are the same.
        Ok(if self.pinned { loose == 0 } else { loose > 0 || total == 0 })
    }
}

#[async_trait]
impl Step for ProvePin {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        let (major, minor) = self.line;
        if self.pinned {
            format!("Prove that {} writes only what {major}.{minor} can read", self.target.name())
        } else {
            format!("Prove that {} has no compatibility pin any more", self.target.name())
        }
    }

    fn danger(&self) -> Danger {
        Danger::None
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let node = self.target.get(cx).await?;
        Ok(if self.fits(cx, &node).await.unwrap_or(false) { StepState::Done } else { StepState::Ready })
    }

    fn timeout(&self) -> Duration {
        3 * MINUTE
    }

    /// Nothing is to be done here. It waits for a server that does not answer yet.
    async fn run(&self, cx: &OpCx) -> Result<()> {
        let node = self.target.get(cx).await?;
        let ask = || async { Ok(Ok(self.fits(cx, &node).await?)) };
        if wait_until("the server to tell its settings", 2 * MINUTE, ask).await? {
            return Ok(());
        }
        let name = &node.name;
        let refusal = if self.pinned {
            let reason = format!(
                "the compatibility pin does nothing on {name}, so it writes parts that servers on the old version cannot \
                 read. It is out of client traffic"
            );
            Refusal::new("pin-not-effective", reason)
                .with_fix(format!("Stop clickhouse-server on {name}, and find out what overrides users.d there"))
        } else {
            Refusal::new("pin-still-active", format!("the tables of {name} still follow an old `compatibility`"))
                .with_fix("Look for `compatibility` in the settings profile on that machine")
        };
        Err(refusal.into())
    }
}
