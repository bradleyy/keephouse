//! Local containers as keephouse nodes, for trying kh out and for end-to-end tests.
//!
//! A container stands in for an EC2 instance, its labels for the tags, and a folder on a volume for the data disk. In it
//! runs systemd with the unit files of the ClickHouse packages, so a node takes the same commands as a real machine.
//! [`LocalCluster`] starts a whole cluster of them.
//!
//! What differs from EC2:
//!
//! - A node has one data disk at most, a network disk at `/var/lib/clickhouse`. To attach one starts the node again.
//! - Docker starts nothing by itself. A launch that was cut short stays pending until it is repeated or somebody calls
//!   `wait_ready`. After the computer was off, [`LocalCluster::up`] starts the nodes.
//! - A host name moves at once, but both nodes are out of the network for a moment, and addresses may change.
//! - A launch gives the new node its host name when no other node has it. On EC2 the name leads nowhere before
//!   `point_name`, so an operation that forgets that call works here and fails there.
//! - A Keeper session ends 6 seconds after its server died, and on EC2 after up to 30. A wait that is long enough here
//!   may be too short there.
//! - The load balancer is a second network. It looks only when a server joins, and one that stops answering later gets
//!   clients all the same.
//! - A detach that was cut short is finished when somebody calls `traffic` or `up`.
//! - `docker volume prune --all` leaves the data alone, but forgets which disks there are and which machines are gone.
//!   No disk can move after that.
//! - There are no zones, and no protection against stopping or terminating.
//!
//! It needs Docker 28 or later, with cgroups v2 and the `local` volume driver. Nodes are not privileged.
//!
//! Kiri (tried with 0.3.4) will do as well. What differs there:
//!
//! - A container may mount until systemd starts, and after that it has the same rights as elsewhere.
//! - The name `clickhouse` leads every new client to the same server for as long as that one is in traffic. Docker mixes
//!   the order of the servers, so there the clients spread.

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
pub use user_data::{CLICKHOUSE_CLUSTER, user_data};
