//! Host names that lead to a node, and can move to another one.
//!
//! Docker's name server knows the aliases of a container, and Docker changes those only by taking the
//! container out of the network and putting it back. The names are therefore noted with the node's tags
//! first: whoever comes after an interruption between the two sees what is missing.

use keephouse_core::{Error, NodeId, Result};

use crate::command::docker;
use crate::container::{Container, NAMES, Tags, change_tags, one};
use crate::machine::{check_host, neighbours};

/// Let `host` lead to the node `id` and to no other.
pub(crate) async fn point(host: &str, id: &NodeId) -> Result<()> {
    check_host(host)?;
    let target = one(id).await?;
    let nodes = neighbours(target.base()).await?;
    let (target_node, others): (Vec<_>, Vec<_>) = nodes.into_iter().partition(|(node, _)| node.id == target.id);
    // The others first: for a moment the name leads nowhere, and never to two machines.
    for (node, seen) in others.iter().chain(&target_node) {
        let mut names = seen.names();
        let changed = if node.id == target.id { names.insert(host.into()) } else { names.remove(host) };
        let done = async {
            if changed {
                let names = names.into_iter().collect::<Vec<_>>().join(" ");
                change_tags(&node.id, &Tags::from([(NAMES.into(), names)])).await?;
            }
            settle(node).await
        };
        match done.await {
            // A node that is gone has no names.
            Err(Error::NotFound(_)) if node.id != target.id => {}
            done => done?,
        }
    }
    let now = one(id).await?;
    if now.endpoint().and_then(|e| e.aliases.as_ref()).is_some_and(|names| names.contains(host)) {
        return Ok(());
    }
    Err(Error::Cloud {
        operation: format!("point {host} at {}", now.config.hostname),
        message: "the node does not have the name. If it is cut off from the network, heal it, then try again".into(),
        retryable: true,
    })
}

/// Give the node the names that are noted for it, and only those. The node is out of its network for a
/// moment if that changes anything.
pub(crate) async fn settle(container: &Container) -> Result<()> {
    let names = container.look().await?.names();
    let container = one(&NodeId::new(&container.id)).await?;
    let (id, base) = (&container.id, container.base());
    if container.endpoint().is_some_and(|e| e.aliases.clone().unwrap_or_default() == names) {
        return Ok(());
    }
    // A node that `partition` cut off must not come back through this. `heal` calls it again.
    let cut_off = container.running() && docker(&["exec", id, "ls", "/run"]).await?.lines().any(|f| f == "kh-route");
    if container.endpoint().is_some() {
        docker(&["network", "disconnect", base, id]).await?;
    }
    if cut_off {
        return Ok(());
    }
    let mut args = vec!["network", "connect"];
    for name in &names {
        args.extend(["--alias", name]);
    }
    args.extend([base, id]);
    docker(&args).await?;
    Ok(())
}
