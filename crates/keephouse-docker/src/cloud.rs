//! Machines: make, list, tag, put in and out of traffic, stop, destroy.

use std::collections::BTreeMap;
use std::time::Duration;

use async_trait::async_trait;
use futures_util::future::try_join_all;
use keephouse_core::cloud::{Cloud, LaunchRequest, NameUpdate, Traffic};
use keephouse_core::guard::RemovalPermit;
use keephouse_core::{ClusterName, Error, Node, NodeId, Refusal, Result, Topology, tags};

use crate::command::{failure, run};
use crate::container::{
    BASE, Container, SWITCHED_OFF, Seen, Tags, change_tags, check_tags, list, one, traffic_network,
};
use crate::{disk, image, machine, names, notes, traffic};

/// The local Docker engine: the one that the `docker` command talks to.
#[derive(Debug, Clone, Copy, Default)]
pub struct Docker;

#[async_trait]
impl Cloud for Docker {
    /// Lists a machine that is gone for an hour, as `Terminated`. Its disks are not known then.
    async fn topology(&self, cluster: &ClusterName) -> Result<Topology> {
        let nodes = members(cluster).await?.into_iter().map(|(container, seen)| container.node(&seen));
        let mut nodes = nodes.collect::<Result<Vec<Node>>>()?;
        disk::describe(&mut nodes).await?;
        for note in notes::read(BASE).await? {
            if note.node.cluster == *cluster && note.is_recent() && nodes.iter().all(|n| n.id != note.node.id) {
                nodes.push(note.node);
            }
        }
        nodes.sort_by(|a, b| (&a.name, &a.id).cmp(&(&b.name, &b.id)));
        Ok(Topology { cluster: cluster.clone(), nodes })
    }

    /// A container has no address, permission or timer of its own that a copy would lack. What can stand in
    /// the way is an image that was removed, a network that somebody connected by hand, and a disk that is
    /// not known.
    async fn mirror_blockers(&self, id: &NodeId) -> Result<Vec<Refusal>> {
        let container = one(id).await?;
        let name = &container.config.hostname;
        let unknown = container.disks(&container.look().await?).err().map(|why| disk::unknown(&container, &why));
        let mut blockers = Vec::from_iter(unknown);
        match image::check(&container.config.image).await {
            Err(Error::Refused(why)) => blockers.extend(why),
            checked => checked?,
        }
        let ours = [container.base(), &traffic_network(container.base())];
        for network in container.network_settings.networks.keys().filter(|n| !ours.contains(&n.as_str())) {
            blockers.push(
                Refusal::new(
                    "extra-network",
                    format!("{name} is also in the network {network}, and a copy would not be"),
                )
                .with_fix(format!("Take it out with `docker network disconnect {network} {name}`")),
            );
        }
        Ok(blockers)
    }

    /// A node keeps the image it was made from when somebody upgrades the ClickHouse in it. So a copy of it needs
    /// the image of [`LocalCluster::node_image`](crate::LocalCluster::node_image) for the version that it runs now.
    async fn image_for(&self, like: &NodeId, version: &str) -> Result<Option<String>> {
        image::with_version(&one(like).await?.config.image, version).await.map(Some)
    }

    /// The new node still boots, and takes commands only after [`Cloud::wait_ready`]. It is not in traffic:
    /// [`Cloud::attach_traffic`] does that. The name in its tag
    /// `keephouse:host` leads to it at once when no other node has that name, and otherwise only after
    /// [`Cloud::point_name`]. Like the machine type on EC2, a local disk comes with every copy.
    ///
    /// The image has to be a node image, from [`LocalCluster::node_image`](crate::LocalCluster::node_image).
    async fn launch(&self, request: &LaunchRequest) -> Result<Node> {
        machine::launch(request).await
    }

    async fn wait_ready(&self, id: &NodeId, timeout: Duration) -> Result<Node> {
        machine::wait_up(id, timeout).await?;
        machine::node(id).await
    }

    async fn set_tags(&self, id: &NodeId, tags: &BTreeMap<String, String>) -> Result<()> {
        check_tags(tags)?;
        let container = one(id).await?;
        change_tags(&container.id, tags).await
    }

    /// The load balancer is the network that [`LocalCluster::traffic_network`](crate::LocalCluster::traffic_network)
    /// names. A node that is off keeps its place there, and gets clients again as soon as it answers.
    async fn traffic(&self, id: &NodeId) -> Result<Traffic> {
        traffic::state(id).await
    }

    /// From now on the node turns new clients away, and they go to the next address of the name. The
    /// connections that are open may finish. `Timeout` means that some did not in time: they were cut off, and
    /// the node is out of traffic. After any other error nobody knows whether clients are left, and the node may be on
    /// its way out: it goes when somebody asks for its state and it has none any more. Calling this again waits for that.
    async fn detach_traffic(&self, id: &NodeId, timeout: Duration) -> Result<()> {
        traffic::detach(id, timeout).await
    }

    /// Waits until ClickHouse answers, as a target group does, and only then lets clients in.
    async fn attach_traffic(&self, id: &NodeId, timeout: Duration) -> Result<()> {
        traffic::attach(id, timeout).await
    }

    /// The name becomes an alias in the network of the cluster, and every node sees that at once. Both nodes
    /// are out of that network for a moment: what is connected may break off, and the address and the ports
    /// published on this computer may change.
    async fn point_name(&self, host: &str, id: &NodeId) -> Result<NameUpdate> {
        names::point(host, id).await.map(|()| NameUpdate::Updated)
    }

    /// The machine stays off, also when [`LocalCluster::up`](crate::LocalCluster::up) starts the others.
    async fn stop(&self, id: &NodeId, timeout: Duration) -> Result<()> {
        let container = one(id).await?;
        if !container.stopped() {
            disk::check_stop(&container).await?;
        }
        // Also for a machine that has crashed: whoever wants it off does not want it back.
        let this_run = Tags::from([(SWITCHED_OFF.into(), container.state.started_at.to_string())]);
        change_tags(&container.id, &this_run).await?;
        if container.stopped() {
            return Ok(());
        }
        let name = &container.config.hostname;
        let args = ["stop", &container.id];
        let stopped = disk::within(timeout, format!("{name} to stop"), run(&args, None, Duration::MAX)).await?;
        let now = one(id).await?;
        if now.stopped() {
            return Ok(());
        }
        Err(failure(&args, format!("{name} is {}: {}", now.state.status, stopped.stderr)))
    }

    async fn detach_disk(&self, id: &NodeId, disk: &str, timeout: Duration) -> Result<()> {
        disk::within(timeout, format!("disk {disk} to be detached from {id}"), disk::detach(id, disk)).await
    }

    /// Docker gives a container its disks when it starts. So a node that runs is started again, and its
    /// address may change; a node that is stopped stays so and has the disk when it starts.
    async fn attach_disk(&self, id: &NodeId, disk: &str, timeout: Duration) -> Result<()> {
        disk::within(timeout, format!("disk {disk} to be attached to {id}"), disk::attach(id, disk)).await
    }

    async fn terminate(&self, permit: RemovalPermit) -> Result<()> {
        let container = one(permit.node()).await?;
        let seen = container.look().await?;
        let cluster = seen.tags.get(tags::CLUSTER);
        if cluster.map(String::as_str) != Some(permit.cluster().as_str()) {
            return Err(Refusal::new(
                "wrong-cluster",
                format!("node {} is tagged for cluster {cluster:?}, not `{}`", permit.node(), permit.cluster()),
            )
            .into());
        }
        notes::write(&container, &seen, notes::End::Removed).await?;
        // Nothing but the destruction itself may come after this line.
        let id = permit.redeem()?;
        machine::destroy(&id, &container, &seen, false).await
    }
}

/// The containers of a cluster as they are now.
pub(crate) async fn members(cluster: &ClusterName) -> Result<Vec<(Container, Seen)>> {
    let in_cluster = |tags: &Tags| tags.get(tags::CLUSTER).is_some_and(|tag| tag == cluster.as_str());
    let containers = list(BASE).await?.into_iter().map(|container| async {
        match container.look().await {
            Ok(seen) => Ok(in_cluster(&seen.tags).then_some((container, seen))),
            Err(Error::NotFound(_)) => Ok(None),
            // What the machine was made with says whose trouble this is. It must not stop the others.
            Err(_) if !in_cluster(&container.first_tags()?) => Ok(None),
            Err(error) => Err(error),
        }
    });
    Ok(try_join_all(containers).await?.into_iter().flatten().collect())
}
