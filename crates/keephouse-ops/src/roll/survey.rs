//! What a look at one machine tells about ClickHouse or Keeper on it, on top of what they say themselves.

use std::collections::BTreeMap;
use std::time::Duration;

use futures_util::future::join_all;
use keephouse_bootstrap::Version;
use keephouse_core::exec::Script;
use keephouse_core::plan::OpCx;
use keephouse_core::text::brief;
use keephouse_core::{Error, Node, Refusal, Result, Role};
use keephouse_server::system;

use super::said;
use crate::begin::OperationId;
use crate::observe::{Activity, Note, Service, ServiceState, service_state};

pub(super) const LABEL: &str = "look at the installed ClickHouse";

pub(super) struct Survey {
    pub node: Node,
    pub state: ServiceState,
    /// The version that answers. `None` when nothing does.
    pub running: Option<Version>,
    facts: BTreeMap<String, String>,
}

impl Survey {
    pub fn fact(&self, key: &str) -> Option<&str> {
        self.facts.get(key).map(String::as_str).filter(|value| !value.is_empty())
    }

    /// How long the process runs.
    pub fn age(&self) -> Option<Duration> {
        self.fact("age")?.parse().ok().map(Duration::from_secs)
    }

    /// The version that the next start runs.
    pub fn binary(&self) -> Option<Version> {
        self.fact("binary")?.parse().ok()
    }

    /// The release line in the compatibility pin of an upgrade.
    pub fn pin(&self) -> Option<(u32, u32)> {
        let (major, minor) = self.fact("pin")?.split_once('.')?;
        Some((major.parse().ok()?, minor.parse().ok()?))
    }

    /// The operation that stopped the service before its last start.
    pub fn stopped_by(&self) -> Option<OperationId> {
        match self.state.note.as_ref()? {
            Note::Stopped(id) if self.state.activity == Activity::Running => OperationId::parse(id),
            _ => None,
        }
    }

    /// The first run of the rolling restart that the last stop belonged to, when that was another one.
    pub fn goes_on_with(&self) -> Option<OperationId> {
        let is_from_last = self.stopped_by().is_some_and(|id| self.fact("run") == Some(id.as_str()));
        OperationId::parse(self.fact("goes-on-with").filter(|_| is_from_last)?)
    }

    /// Why this service cannot be stopped and started in an orderly way.
    pub fn refusals(&self, service: Service, operation: &OperationId) -> Vec<Refusal> {
        let (name, unit) = (&self.node.name, service.unit());
        let mut refusals = Vec::new();
        // Whatever state an interrupted run of this operation has left, it goes on from there.
        let word = match self.state.activity {
            _ if operation.owns(&self.node) => None,
            Activity::Running => None,
            Activity::Starting => Some("starts at the moment, or fails to"),
            Activity::Stopping => Some("stops at the moment"),
            Activity::Stopped => Some("does not run"),
        };
        if let Some(word) = word {
            let fix = format!("Look at `systemctl status {unit}` on {name} and start it, then run the command again");
            refusals.push(Refusal::new("service-down", format!("{unit} on {name} {word}")).with_fix(fix));
        } else if self.running.is_none() && !operation.owns(&self.node) {
            let reason = format!("{unit} on {name} does not say which version it is, or one that is too old");
            refusals.push(Refusal::new("version-unknown", reason).with_fix("keephouse changes only 26.3 and newer"));
        }
        if service == Service::Server {
            if self.fact("stop-timeout") != Some("infinity") || self.fact("one-signal").is_none() {
                let reason = format!("systemd on {name} may kill {unit} before it has stopped in an orderly way");
                refusals.push(Refusal::new("unit-changed", reason).with_fix(
                    "Give the unit TimeoutStopSec=infinity and Environment=CLICKHOUSE_WATCHDOG_NO_FORWARD=1, as in the \
                     ClickHouse packages",
                ));
            }
            if self.node.has_role(Role::Keeper) && self.fact("keeper-unit") != Some("active") {
                let reason = format!("{name} is a Keeper member, and clickhouse-keeper does not run there");
                refusals.push(Refusal::new("keeper-embedded", reason).with_fix(
                    "Start clickhouse-keeper. A Keeper inside of clickhouse-server would stop with it, and keephouse \
                     does not support that",
                ));
            }
        }
        refusals
    }
}

/// Look at the service on each of these machines. One that does not answer is left out, with the reason.
pub(super) async fn survey(cx: &OpCx, nodes: &[&Node], service: Service) -> (Vec<Survey>, Vec<Refusal>) {
    let found = join_all(nodes.iter().map(|node| survey_one(cx, node, service))).await;
    let (mut surveys, mut refusals) = (Vec::new(), Vec::new());
    for (node, found) in nodes.iter().zip(found) {
        match found {
            Ok(survey) => surveys.push(survey),
            Err(error) => {
                let reason = format!("nobody knows what runs on {}: {}", node.name, brief(error));
                refusals.push(Refusal::new("node-unknown", reason).with_fix("Repair or replace the node first"));
            }
        }
    }
    (surveys, refusals)
}

async fn survey_one(cx: &OpCx, node: &Node, service: Service) -> Result<Survey> {
    let script = Script::new(LABEL, format!("unit={}\n{}", service.unit(), include_str!("survey.sh")));
    let (state, output) = tokio::try_join!(service_state(cx.exec.as_ref(), node, service), said(cx, node, &script))?;
    if output.lines().next_back() != Some("end") {
        let stderr = format!("the answer to `{LABEL}` is cut short");
        return Err(Error::Exec { node: node.name.clone(), status: "0".into(), stderr });
    }
    let facts = output.lines().filter_map(|line| line.split_once(' '));
    let facts = facts.map(|(key, value)| (key.to_owned(), value.trim().to_owned())).collect();
    // A service that is down has no version, and that is no error here.
    let running = match service {
        Service::Server => system::server(cx.sql.as_ref(), node).await.ok().map(|server| server.version),
        Service::Keeper => cx.keeper.status(node).await.ok().map(|keeper| keeper.version),
    };
    Ok(Survey { node: node.clone(), state, running: running.and_then(|v| v.parse().ok()), facts })
}
