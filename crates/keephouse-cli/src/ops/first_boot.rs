//! What a new machine runs when it starts for the first time.

use keephouse_bootstrap::NodeSpec;
use keephouse_core::config::{NewNodes, Provider, SqlObjects};
use keephouse_core::{Error, Phase, Result, Topology};
use keephouse_docker::{LocalRole, user_data};

use crate::backend::Target;
use crate::config::setting;

/// What the nodes of this cluster have in common.
pub(super) fn settings(target: &Target) -> Result<NewNodes> {
    match (&target.config.new_nodes, target.config.provider) {
        (Some(settings), _) => Ok(settings.clone()),
        // They have no secrets, and `first_boot` uses nothing of this.
        (None, Provider::Docker) => Ok(NewNodes {
            interserver_password: String::new(),
            cluster_secret: String::new(),
            sql_objects: SqlObjects::default(),
            metrics: false,
        }),
        (None, Provider::Aws) => Err(Error::Config(format!("a new node needs {}", setting(target, "new_nodes")))),
    }
}

/// The script. `leaves` is the name of the node whose place the new one takes. The same machine must always get the same
/// text, or a launch whose answer was lost cannot be repeated.
pub(super) fn first_boot(
    target: &Target,
    topology: &Topology,
    leaves: Option<&str>,
    spec: &NodeSpec,
) -> Result<String> {
    if target.config.provider == Provider::Aws {
        return spec.user_data();
    }
    let role = match (&spec.server, spec.keeper_id) {
        (Some(server), None) => LocalRole::Server { shard: server.shard.clone(), replica: server.replica.clone() },
        (None, Some(id)) => LocalRole::Keeper { id },
        _ => return Err(one_role()),
    };
    let mut others = topology.clone();
    // As in `NodeSpec::layout`. A machine that comes or goes would make another text of it in the next run.
    others.nodes.retain(|node| node.phase == Phase::Active && Some(node.name.as_str()) != leaves);
    Ok(user_data(&others, &role, &spec.host))
}

/// Why there is no such node in Docker.
pub(crate) fn one_role() -> Error {
    Error::Config(
        "a node in Docker is a server or a member of Keeper, and never both. Add two: one with --shard and one with \
         --keeper"
            .into(),
    )
}
