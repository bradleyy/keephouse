//! Making sure that a machine is the node its tags say it is.
//!
//! Tags can be old, swapped or copied, names can lead to another machine, and the way to run commands
//! and the way to run SQL are configured apart. So before a node is touched, three things have to
//! agree: the provider's id, the id that the machine itself reports, and what ClickHouse on it takes
//! itself for.

use futures_util::future::join_all;
use keephouse_core::exec::Script;
use keephouse_core::plan::OpCx;
use keephouse_core::text::brief;
use keephouse_core::{Error, Node, NodeState, Phase, Refusal, Result, Role, Topology, tags};
use keephouse_server::system;

use super::{Activity, Service, service_state};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Identity {
    /// The machine and the ClickHouse on it are this node. When an operation keeps ClickHouse down,
    /// the machine's own id has to do.
    Proven,
    /// It did not answer, or not enough to tell.
    Unknown(String),
    /// It answered, and is something else.
    Mismatch(String),
}

/// Every id the machine has for itself, one per line, then its host name. The asset tag is the
/// instance id on Nitro machines. A container finds its id in the paths that Docker mounts into it, and also sees the
/// asset tag of the machine below it.
const OWN_ID: &str = r#"own=$(grep -s '^i-' /sys/devices/virtual/dmi/id/board_asset_tag || true
  grep -oE '/containers/[0-9a-f]{64}/' /proc/self/mountinfo | cut -d/ -f3 | sort -u)
if [ -z "$own" ]; then
  token=$(curl -sf -m 3 -X PUT -H 'X-aws-ec2-metadata-token-ttl-seconds: 60' http://169.254.169.254/latest/api/token) &&
    own=$(curl -sf -m 3 -H "X-aws-ec2-metadata-token: $token" http://169.254.169.254/latest/meta-data/instance-id)
fi
echo "host $(hostname)"
printf '%s\n' "$own" | sed 's/^/id /'
"#;

/// The label is what the simulator answers to.
pub(crate) const OWN_ID_LABEL: &str = "ask the machine for its id";

/// What a machine says it is.
struct Machine {
    host: String,
    ids: Vec<String>,
}

impl Machine {
    /// Docker accepts a shortened id, and shows 12 characters itself.
    fn is(&self, node: &Node) -> bool {
        let id = node.id.as_str();
        let shortened = |own: &String| id.len() >= 12 && own.len() == 64 && own.starts_with(id);
        self.ids.iter().any(|own| own == id || shortened(own))
    }
}

async fn machine(cx: &OpCx, node: &Node) -> Result<Machine> {
    let output = cx.exec.run(node, &Script::new(OWN_ID_LABEL, OWN_ID)).await?;
    let after = |key: &str| {
        let lines = output.stdout.lines().filter_map(|line| line.strip_prefix(key));
        lines.map(|value| value.trim().to_owned()).filter(|value| !value.is_empty()).collect::<Vec<_>>()
    };
    match (after("host ").pop(), after("id ")) {
        (Some(host), ids) if !ids.is_empty() => Ok(Machine { host, ids }),
        _ => Err(Error::Exec {
            node: node.name.clone(),
            status: output.status.to_string(),
            stderr: format!("the machine does not say which one it is: {}", output.stderr.trim()),
        }),
    }
}

/// Find out whether each of these machines is the node it should be, in the same order. A Keeper has no
/// name for itself that could be compared, so for a Keeper-only node the machine's own id has to do.
pub async fn identify(cx: &OpCx, topology: &Topology, nodes: &[&Node]) -> Vec<Identity> {
    let known = join_all(nodes.iter().copied().map(|node| identify_one(cx, topology, node))).await;
    known.into_iter().map(|known| known.unwrap_or_else(|error| Identity::Unknown(brief(error)))).collect()
}

async fn identify_one(cx: &OpCx, topology: &Topology, node: &Node) -> Result<Identity> {
    let machine = machine(cx, node).await?;
    if !machine.is(node) {
        return Ok(Identity::Mismatch(format!("a command for {} ran on machine {}", node.id, machine.ids.join(", "))));
    }
    if !node.has_role(Role::Server) {
        return Ok(Identity::Proven);
    }
    let sql = cx.sql.as_ref();
    let answers = tokio::try_join!(system::server(sql, node), system::macros(sql, node), system::clusters(sql, node));
    let (server, macros, clusters) = match answers {
        Ok(answers) => answers,
        Err(_) if is_silent_on_purpose(cx, node).await? => return Ok(Identity::Proven),
        Err(error) => return Err(error),
    };
    if server.host_name != machine.host {
        return Ok(Identity::Mismatch(format!(
            "SQL for {} is answered by a server on `{}`, and commands run on `{}`",
            node.name, server.host_name, machine.host
        )));
    }
    for (name, tag) in [("shard", &node.shard), ("replica", &node.replica)] {
        match (macros.get(name), tag) {
            (Some(own), Some(tag)) if own == tag => {}
            (Some(own), Some(tag)) => {
                return Ok(Identity::Mismatch(format!("its {name} is `{own}`, and its tag says `{tag}`")));
            }
            (None, _) => return Ok(Identity::Unknown(format!("its configuration has no macro `{name}`"))),
            (_, None) => return Ok(Identity::Unknown(format!("the machine has no tag for its {name}"))),
        }
    }
    // The name may have moved to a replacement already, and a new node may not be listed yet. But a
    // server that finds itself behind the name of another node is that other node.
    let itself = clusters.iter().filter(|c| c.cluster == cx.clickhouse_cluster && c.is_local);
    let others = topology.live().filter(|other| other.id != node.id && other.host != node.host);
    let others: Vec<_> = others.map(|other| other.host.as_str()).collect();
    for entry in itself {
        if entry.host_name != node.host && others.contains(&entry.host_name.as_str()) {
            return Ok(Identity::Mismatch(format!(
                "it takes itself for `{}`, and its tag says `{}`",
                entry.host_name, node.host
            )));
        }
    }
    Ok(Identity::Proven)
}

/// ClickHouse is down because the operation that has its mark on the node stopped it, and that had
/// asked it before. Or the operation has launched this machine and not started ClickHouse yet.
async fn is_silent_on_purpose(cx: &OpCx, node: &Node) -> Result<bool> {
    let Some(operation) = node.operation.as_deref().filter(|id| !id.is_empty()) else { return Ok(false) };
    let server = service_state(cx.exec.as_ref(), node, Service::Server).await?;
    let is_new = node.phase == Phase::Joining;
    Ok(server.activity == Activity::Stopped && (is_new || server.was_stopped_by(operation)))
}

/// A machine that an unfinished operation has launched cannot be asked yet, as a rule because it boots.
pub(crate) const NEW_IS_SILENT: &str = "new-machine-silent";

/// Check that `target` is the node it should be. Empty means that it may be touched.
///
/// A dead machine cannot be asked. Then every other node has to be identified, and none of them may be
/// the replica that is believed dead. What cannot be found out is a refusal.
pub async fn confirm_target(cx: &OpCx, topology: &Topology, target: &Node) -> Vec<Refusal> {
    let own = if target.state == NodeState::Running {
        match identify_one(cx, topology, target).await {
            Ok(Identity::Proven) => return vec![],
            Ok(Identity::Mismatch(why)) => return vec![mistaken(target, &why)],
            Ok(Identity::Unknown(why)) => why,
            Err(error) => brief(error),
        }
    } else {
        format!("the machine is {}", format!("{:?}", target.state).to_lowercase())
    };
    let others: Vec<_> = topology.live().filter(|n| n.id != target.id && n.state == NodeState::Running).collect();
    let mut refusals = Vec::new();
    for (node, identity) in others.iter().zip(identify(cx, topology, &others).await) {
        // A replacement has the same name and shard on purpose.
        let replaces = node.tags.get(tags::OP_REPLACES).is_some_and(|id| id == target.id.as_str());
        let same = node.replica.is_some() && (&node.shard, &node.replica) == (&target.shard, &target.replica);
        match identity {
            Identity::Proven if same && !replaces => refusals.push(mistaken(
                target,
                &format!("{} ({}) is the same replica of the same shard, and it is alive", node.name, node.id),
            )),
            Identity::Proven => {}
            Identity::Mismatch(why) => refusals.push(mistaken(node, &why)),
            Identity::Unknown(why) => {
                let is_new = node.phase == Phase::Joining && node.operation.is_some();
                let (rule, fix) = if is_new {
                    (NEW_IS_SILENT, "An operation has launched it. Run the command again when it has booted")
                } else {
                    ("identity-unknown", "Every other node must answer before one that is silent is given up")
                };
                let reason = format!("{} cannot be asked ({own}), and neither can {}: {why}", target.name, node.name);
                refusals.push(Refusal::new(rule, reason).with_fix(fix));
            }
        }
    }
    refusals
}

fn mistaken(node: &Node, why: &str) -> Refusal {
    Refusal::new("wrong-machine", format!("{} ({}) is not what its tags say: {why}", node.name, node.id))
        .with_fix("Correct the tags of the machines, then run the command again")
}
