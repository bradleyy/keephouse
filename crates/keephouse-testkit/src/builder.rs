//! Common cluster shapes in one line.

use std::collections::BTreeMap;
use std::time::Duration;

use keephouse_core::keeper::Member;
use keephouse_core::{ClusterName, DiskKind, NodeState, Role, tags};
use tokio::time::Instant;

use crate::keeper::RAFT_PORT;
use crate::sim::SimCluster;
use crate::state::{State, Timing};

/// The version every node starts with. `tests/docker.rs` compares the simulator with this one.
pub const VERSION: &str = "26.8.74.6";

/// Makes a healthy cluster named `sim`. Servers are called `s1r1` for shard 1, replica 1, and
/// Keeper-only nodes `k1`; their host names end in `.sim`. All servers take client traffic. The
/// replicas of a shard are in different zones, and every node has one network disk of its own that
/// outlives it.
#[derive(Debug, Clone)]
pub struct Builder {
    shards: u32,
    replicas: u32,
    keepers: u32,
    colocated: bool,
    version: String,
    tables: Vec<(String, u64)>,
    disk: DiskKind,
    timing: Timing,
}

impl SimCluster {
    /// `shards` x `replicas` servers. The first three also run Keeper. With fewer than three servers,
    /// Keeper runs on three nodes of its own, so that one of them can always go.
    #[must_use]
    pub fn shape(shards: u32, replicas: u32) -> Builder {
        Builder {
            shards,
            replicas,
            keepers: 3,
            colocated: shards * replicas >= 3,
            version: VERSION.into(),
            tables: Vec::new(),
            disk: DiskKind::Network,
            timing: Timing::default(),
        }
    }
}

impl Builder {
    /// Run Keeper on this many nodes of its own.
    #[must_use]
    pub fn separate_keepers(mut self, keepers: u32) -> Self {
        (self.keepers, self.colocated) = (keepers, false);
        self
    }

    /// Run Keeper on this many of the servers.
    #[must_use]
    pub fn colocated_keepers(mut self, keepers: u32) -> Self {
        (self.keepers, self.colocated) = (keepers, true);
        self
    }

    #[must_use]
    pub fn version(mut self, version: impl Into<String>) -> Self {
        self.version = version.into();
        self
    }

    /// A replicated table on every server, with this many parts of 1000 rows in each shard.
    #[must_use]
    pub fn table(mut self, name: impl Into<String>, parts: u64) -> Self {
        self.tables.push((name.into(), parts));
        self
    }

    /// Keep the data on disks that are part of the machine, so that stopping it erases them.
    #[must_use]
    pub fn local_disks(mut self) -> Self {
        self.disk = DiskKind::Local;
        self
    }

    /// How long things take. See [`Timing`].
    #[must_use]
    pub fn timing(mut self, timing: Timing) -> Self {
        self.timing = timing;
        self
    }

    /// Realistic durations. Use it with a paused clock.
    #[must_use]
    pub fn slow(self) -> Self {
        self.timing(Timing {
            boot: Duration::from_secs(45),
            stop: Duration::from_secs(40),
            disk: Duration::from_secs(8),
            start: Duration::from_secs(12),
            traffic: Duration::from_secs(30),
            fetch: Duration::from_secs(120),
            keeper_change: Duration::from_secs(3),
            keeper_catch_up: Duration::from_secs(5),
            keeper_session: Duration::from_secs(30),
            topology_lag: Duration::from_secs(5),
        })
    }

    /// # Panics
    /// When more Keepers are asked for than there are servers to run them on.
    #[must_use]
    pub fn build(self) -> SimCluster {
        let servers = self.shards * self.replicas;
        assert!(!self.colocated || self.keepers <= servers, "{} Keepers on {servers} servers", self.keepers);
        let mut state = State::new(ClusterName::new("sim"));
        let now = Instant::now();
        let mut keeper_ids = 1..=self.keepers;
        let mut remote_servers = Vec::new();
        for shard in 1..=self.shards {
            let mut hosts = Vec::new();
            for replica in 1..=self.replicas {
                let name = format!("s{shard}r{replica}");
                let keeper = if self.colocated { keeper_ids.next() } else { None };
                let roles = if keeper.is_some() { "server+keeper" } else { "server" };
                let node = BTreeMap::from([(tags::SHARD, shard.to_string()), (tags::REPLICA, name.clone())]);
                self.start(&mut state, &name, roles, replica, keeper, node, now);
                let server = state.machine_mut(&name);
                server.in_traffic = true;
                hosts.push(server.host().to_owned());
            }
            remote_servers.push(hosts);
        }
        if !self.colocated {
            for id in keeper_ids {
                self.start(&mut state, &format!("k{id}"), "keeper", id, Some(id), BTreeMap::new(), now);
            }
        }
        // An ensemble that has formed has written something. A log of 0 entries is an empty disk.
        state.keeper.committed = 1;
        for keeper in state.machines.iter_mut().filter_map(|m| m.keeper.as_mut()) {
            keeper.committed = 1;
            keeper.lists = state.keeper.members.keys().copied().collect();
        }
        state.refresh(now);
        for server in state.machines.iter_mut().filter(|m| m.has_role(Role::Server)) {
            server.clickhouse.remote_servers.clone_from(&remote_servers);
        }
        for (name, parts) in &self.tables {
            state.add_replicated_table(name, *parts);
        }
        state.timing = self.timing;
        SimCluster::new(state)
    }

    #[allow(clippy::too_many_arguments)]
    fn start(
        &self,
        state: &mut State,
        name: &str,
        roles: &str,
        number: u32,
        keeper: Option<u32>,
        mut node: BTreeMap<&str, String>,
        now: Instant,
    ) {
        let host = format!("{name}.sim");
        node.insert(tags::NAME, name.to_owned());
        node.insert(tags::CLUSTER, state.cluster.to_string());
        node.insert(tags::ROLES, roles.to_owned());
        node.insert(tags::HOST, host.clone());
        node.extend(keeper.map(|id| (tags::KEEPER_ID, id.to_string())));
        let node = node.into_iter().map(|(k, v)| (k.to_owned(), v)).collect();
        let zone = format!("sim-1{}", ["a", "b", "c"][(number as usize - 1) % 3]);
        let disk = state.new_disk(self.disk, false, &zone);
        let machine = state.boot(node, &self.version, "ami-sim", &zone, Some(disk), now);
        machine.state = NodeState::Running;
        let id = machine.id.clone();
        state.names.insert(host.clone(), id);
        if let Some(id) = keeper {
            state.keeper.members.insert(id, Member { id, host, raft_port: RAFT_PORT, votes: true });
        }
    }
}
