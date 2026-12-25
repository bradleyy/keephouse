//! Which ClickHouse a new machine gets, and the proof that it has it.
//!
//! The image that a machine is made from can be older than what the cluster runs since an upgrade. An older ClickHouse
//! does not read everything that a newer one has written, and passes over some of it without an error. So the version
//! comes from the nodes that the new one joins, and is looked up on the machine before that gets any data.

#[cfg(test)]
pub(crate) mod tests;

use std::time::Duration;

use async_trait::async_trait;
use futures_util::future::join_all;
use keephouse_bootstrap::{NodeFile, Version, compatibility_pin, keeper_compatibility_pin};
use keephouse_core::exec::Script;
use keephouse_core::plan::{Danger, OpCx, Step, StepState};
use keephouse_core::{Error, Node, Refusal, Result, Role};
use keephouse_server::system;
use tokio::time::timeout;

use crate::observe::{PATIENCE, Service};
use crate::roll::keeper::NEW_SNAPSHOTS;
use crate::roll::pin::{ConfigFile, PIN_PATH, ProvePin, is_pinned, look_at};
use crate::roll::{line, said, wait_until};
use crate::steps::{Target, done_when};

/// Tag on a new machine with the version that was chosen for it. Once the old machine is gone, nobody else can say
/// what has written the disk.
pub(crate) const NOTED: &str = "keephouse-op:version";

const MINUTE: Duration = Duration::from_secs(60);

/// What those of the nodes run that answer.
pub(crate) async fn running<'a>(
    cx: &OpCx,
    nodes: impl IntoIterator<Item = &'a Node>,
    service: Service,
) -> Result<Vec<(&'a Node, Version)>> {
    let ask = async |node: &'a Node| {
        let version = async {
            Ok::<_, Error>(match service {
                Service::Server => system::server(cx.sql.as_ref(), node).await?.version,
                Service::Keeper => cx.keeper.status(node).await?.version,
            })
        };
        Some((node, timeout(PATIENCE, version).await.ok()?.ok()?))
    };
    let answers = join_all(nodes.into_iter().map(ask)).await.into_iter().flatten();
    answers.map(|(node, version)| Ok((node, version.parse()?))).collect()
}

/// What is installed on a machine that takes commands, whether or not ClickHouse runs there.
pub(crate) async fn installed(cx: &OpCx, node: &Node, service: Service) -> Result<String> {
    let ask = format!("{} -V | grep -m 1 -oE '[0-9]+(\\.[0-9]+){{3}}'\n", service.unit());
    Ok(said(cx, node, &Script::new(VERSION_LABEL, ask)).await?.trim().to_owned())
}

/// `whom` could not say what the new node has to run.
pub(crate) fn unknown(whom: &str) -> Error {
    Refusal::new("unknown-version", format!("no {whom} answers, so nobody knows which version the new node needs"))
        .with_fix(format!("Start a {whom} first"))
        .into()
}

struct Pin {
    file: NodeFile,
    /// The release line that has to be able to read everything.
    line: (u32, u32),
}

/// What a new machine has to run, and the files that it needs until an upgrade is finished.
pub(crate) struct Release {
    pub version: Version,
    pin: Option<Pin>,
    /// Another Keeper node runs this version, and cannot read the snapshots that a Keeper of the new one writes.
    old_keeper: Option<Version>,
}

impl Release {
    /// `servers` are those that can say whether an upgrade is unfinished, with their versions, and none for a machine
    /// that is only for Keeper. `keepers` are the others that a Keeper beside the server meets.
    pub async fn new(
        cx: &OpCx,
        version: Version,
        servers: &[(&Node, Version)],
        keepers: &[(&Node, Version)],
    ) -> Result<Self> {
        let is_new = |version: Version| line(version) >= NEW_SNAPSHOTS;
        for (keeper, runs) in keepers.iter().filter(|(_, runs)| is_new(*runs) && !is_new(version)) {
            if file_on(cx, keeper, keeper_compatibility_pin().path).await?.is_none() {
                let reason = format!(
                    "the new node would run {version} like its shard, and its Keeper could not read what the one on {} \
                     writes, which runs {runs}",
                    keeper.name
                );
                return Err(Refusal::new("mixed-versions", reason)
                    .with_fix(format!(
                        "Run `kh upgrade {runs}` first. When a lost node is in the way of that, remove it with `kh node \
                         remove`, and add another one after the upgrade"
                    ))
                    .into());
            }
        }
        let oldest = keepers.iter().map(|(_, runs)| *runs).min();
        let old_keeper = oldest.filter(|oldest| is_new(version) && !is_new(*oldest));
        Ok(Self { version, pin: find_pin(cx, version, servers).await?, old_keeper })
    }

    /// The steps for a machine that is installed and has no data yet. `is_up`: its server has started already, and
    /// has nothing.
    pub fn prepare(&self, new: &Target, service: Service, is_up: bool) -> Vec<Box<dyn Step>> {
        let mut steps: Vec<Box<dyn Step>> = vec![Box::new(CheckVersion::new(new, service, self.version))];
        if let Some(Pin { file, line }) = &self.pin {
            steps.push(Box::new(ConfigFile::place(new, "compatibility pin", file.clone())));
            if is_up {
                steps.push(Box::new(FollowPin::new(new, *line)));
            }
        }
        if self.old_keeper.is_some() {
            // Keeper follows this file while it runs.
            steps.push(Box::new(ConfigFile::place(new, "Keeper compatibility pin", keeper_compatibility_pin())));
        }
        steps
    }

    /// For a server that runs, before another one gets parts from it.
    pub fn proof(&self, new: &Target) -> Option<Box<dyn Step>> {
        self.pin.as_ref().map(|pin| Box::new(ProvePin::new(new, pin.line, true)) as Box<dyn Step>)
    }

    pub fn will_not(&self) -> Option<String> {
        let (old, new) = (self.old_keeper?, self.version);
        Some(format!("Upgrade the Keeper nodes that run {old}. `kh upgrade {new} --keeper` does that"))
    }
}

/// An upgrade puts its pin on every server before it touches the first one. The file depends a little on the version
/// that reads it, so it comes from a server with the same one if there is one.
async fn find_pin(cx: &OpCx, version: Version, servers: &[(&Node, Version)]) -> Result<Option<Pin>> {
    let look = async |(node, runs): &(&Node, Version)| Ok::<_, Error>((*runs, file_on(cx, node, PIN_PATH).await?));
    let (mut found, mut silence) = (Vec::new(), None);
    for answer in join_all(servers.iter().map(look)).await {
        match answer {
            Ok(answer) => found.push(answer),
            Err(error) => silence = Some(error),
        }
    }
    if let Some(error) = silence.filter(|_| found.is_empty()) {
        return Err(error);
    }
    let files = found.into_iter().filter_map(|(runs, file)| Some((runs, file?)));
    let best = files.max_by_key(|(runs, _)| (*runs == version, *runs < version, *runs));
    let Some((_, contents)) = best else { return Ok(None) };
    let Some(line) = pinned_line(&contents) else {
        let reason = format!("{PIN_PATH} on the servers is not what `kh upgrade` writes, and the new one needs it too");
        return Err(Refusal::new("unknown-pin", reason).with_fix("Finish the upgrade first").into());
    };
    let file = NodeFile { contents, ..compatibility_pin(version, "default", false, version) };
    Ok(Some(Pin { file, line }))
}

/// `None` when there is no such file.
async fn file_on(cx: &OpCx, node: &Node, path: &str) -> Result<Option<String>> {
    let late = |_| Error::Timeout { what: format!("{} to show {path}", node.name), after: PATIENCE };
    let text = timeout(PATIENCE, said(cx, node, &look_at(path))).await.map_err(late)??;
    Ok(Some(text).filter(|text| text.trim() != "absent"))
}

fn pinned_line(file: &str) -> Option<(u32, u32)> {
    let (_, rest) = file.split_once("<compatibility>")?;
    let (major, minor) = rest.split_once('<')?.0.split_once('.')?;
    Some((major.parse().ok()?, minor.parse().ok()?))
}

/// Refuses a new machine that has another ClickHouse than the one that was chosen for it.
struct CheckVersion {
    id: String,
    target: Target,
    service: Service,
    version: Version,
}

impl CheckVersion {
    fn new(target: &Target, service: Service, version: Version) -> Self {
        Self { id: format!("check-version:{}", target.name()), target: target.clone(), service, version }
    }
}

pub(crate) const VERSION_LABEL: &str = "look which ClickHouse is installed";

#[async_trait]
impl Step for CheckVersion {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        format!("Check that {} has ClickHouse {}", self.target.name(), self.version)
    }

    fn danger(&self) -> Danger {
        Danger::None
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let node = self.target.get(cx).await?;
        Ok(done_when(installed(cx, &node, self.service).await.is_ok_and(|has| has == self.version.to_string())))
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let node = self.target.get(cx).await?;
        let ask = || async { Ok(Ok(installed(cx, &node, self.service).await?)) };
        let has = wait_until("the new machine to tell its version", MINUTE, ask).await?;
        if has == self.version.to_string() {
            return Ok(());
        }
        let (name, id, wanted) = (&node.name, &node.id, self.version);
        let reason =
            format!("the new machine {name} ({id}) has ClickHouse {has}, and has to run {wanted} like the others");
        Err(Refusal::new("wrong-version", reason)
            .with_fix(format!(
                "It has no data yet. Find out what installs {has} there, such as a script in the image. Then terminate \
                 machine {id} and run the command again, which launches another one"
            ))
            .into())
    }
}

/// Starts a new server again when it had started before the pin was there.
struct FollowPin {
    id: String,
    target: Target,
    line: (u32, u32),
}

impl FollowPin {
    fn new(target: &Target, line: (u32, u32)) -> Self {
        Self { id: format!("follow-pin:{}", target.name()), target: target.clone(), line }
    }
}

pub(crate) const RESTART_LABEL: &str = "start the new ClickHouse again";

#[async_trait]
impl Step for FollowPin {
    fn id(&self) -> &str {
        &self.id
    }

    fn title(&self) -> String {
        format!("Start ClickHouse on {} again with the compatibility pin. It has no data yet", self.target.name())
    }

    fn danger(&self) -> Danger {
        Danger::Reversible
    }

    fn timeout(&self) -> Duration {
        12 * MINUTE
    }

    async fn state(&self, cx: &OpCx) -> Result<StepState> {
        let node = self.target.get(cx).await?;
        Ok(done_when(is_pinned(cx, &node, self.line).await.unwrap_or(false)))
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let node = self.target.get(cx).await?;
        // It may still be starting, and with the pin.
        let ask = || async { Ok(Ok(is_pinned(cx, &node, self.line).await?)) };
        if wait_until("the new server to tell its settings", 5 * MINUTE, ask).await? {
            return Ok(());
        }
        said(cx, &node, &Script::new(RESTART_LABEL, "systemctl restart clickhouse-server\n")).await?;
        ProvePin::new(&self.target, self.line, true).run(cx).await
    }
}

/// The service whose program says which version a machine has. A server brings the Keeper beside it.
pub(crate) fn service_of(node: &Node) -> Service {
    if node.has_role(Role::Server) { Service::Server } else { Service::Keeper }
}
