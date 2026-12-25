//! What a new machine runs when it starts for the first time.

use keephouse_bootstrap::NodeSpec;
use keephouse_core::config::{NewNodes, Provider, SqlObjects};
use keephouse_core::{Error, Result};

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

/// The script. The same machine must always get the same text, or a launch whose answer was lost cannot be repeated.
pub(super) fn first_boot(target: &Target, spec: &NodeSpec) -> Result<String> {
    match target.config.provider {
        Provider::Aws => spec.user_data(),
        Provider::Docker => keephouse_docker::user_data(spec),
    }
}

/// Why there is no such node in Docker.
pub(crate) fn one_role() -> Error {
    Error::Config(
        "a node in Docker is a server or a member of Keeper, and never both. Add two: one with --shard and one with \
         --keeper"
            .into(),
    )
}
