//! Local containers as keephouse nodes, for trying kh out and for end-to-end tests.
//!
//! [`Docker`] implements [`Cloud`](keephouse_core::cloud::Cloud) and
//! [`NodeExec`](keephouse_core::exec::NodeExec) by running the `docker` command. A container stands in
//! for an EC2 instance: its id is the node id, a label holds its tags, and a folder on a volume is the data disk. In it
//! runs systemd with the unit files of the ClickHouse packages, so a node stays up when ClickHouse stops, and
//! takes the same commands as a real machine. [`LocalCluster`] starts a whole cluster of them and can break it.
//!
//! What differs from EC2:
//!
//! - A node has one data disk at most, always at `/var/lib/clickhouse`. Attaching one to a node that runs
//!   starts the node again. Without a disk, ClickHouse and Keeper do not start, and user data waits.
//! - A machine boots in about a second, not in a minute or more.
//! - Docker starts nothing by itself. When a launch is cut short before the start, the node stays pending
//!   until the launch is repeated or somebody calls `wait_ready` for it. After the computer was off,
//!   [`LocalCluster::up`] starts the nodes.
//! - A local disk is a small one in memory. Every node of a cluster has the same kind; see [`Shape`].
//! - A host name is an alias in the network of the cluster. It moves at once, but both nodes are out of the
//!   network for a moment. Addresses and published ports may change with that, and with every start.
//! - A launch gives the new node its host name when no other node has it. On EC2 the name leads nowhere
//!   before `point_name`, so an operation that forgets that call works here and fails there.
//! - A Keeper session ends 6 seconds after its server died, whatever the server asked for. On EC2 that takes
//!   up to 30 seconds with the usual settings, so a wait that is long enough here may be too short there.
//! - The load balancer is a second network, where clients find the servers under the name `clickhouse`. It looks
//!   only at the moment when a server joins. One that stops answering later gets clients all the same, and
//!   `traffic` calls it registered.
//! - A detach that was cut short is finished when somebody calls `traffic` or `up`. On EC2 the load balancer
//!   goes on by itself.
//! - The output of a script is never cut short, however long it is.
//! - `docker volume prune --all` leaves the data of a cluster alone, but removes what is known about it: which disks
//!   there are and how old they are, and which machines are gone. No disk can move after that, so do not use it next to
//!   a cluster.
//! - There are no zones, and no protection against stopping or terminating.
//!
//! It needs Docker 28 or later, with cgroups v2 and the `local` volume driver. Nodes are not privileged.
//!
//! Kiri (tried with 0.3.4) will do as well. What differs there:
//!
//! - A container may mount until systemd starts, and after that it has the same rights as elsewhere.
//! - The name `clickhouse` leads every new client to the same server for as long as that one is in traffic. Docker mixes
//!   the order of the servers, so there the clients spread.
//! - A node that is off keeps the memory of its local disk until it is removed. The data in it is erased before
//!   anything runs on the node again.

mod cloud;
mod command;
mod container;
mod disk;
mod engine;
mod exec;
mod image;
mod local;
mod machine;
mod names;
mod notes;
mod traffic;
mod user_data;

pub use cloud::Docker;
pub use local::{DEFAULT_VERSION, Health, LocalCluster, LocalNode, Shape, Up, Wanted};
pub use user_data::{CLICKHOUSE_CLUSTER, LocalRole, user_data};
