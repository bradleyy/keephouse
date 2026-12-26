//! Containers as machines, for every test here that needs Docker.

use keephouse_core::{Node, Role};

/// A running server, with Keeper too when it has an id for it.
pub fn node(container: &str, name: &str, shard: &str, keeper: Option<u32>) -> Node {
    Node {
        roles: [Some(Role::Server), keeper.map(|_| Role::Keeper)].into_iter().flatten().collect(),
        shard: Some(shard.into()),
        replica: Some(name.into()),
        keeper_id: keeper,
        ..Node::new(container, "test", name)
    }
}
