//! What the simulated cluster is made of. Tests may read and change all of it.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;

use keephouse_core::cloud::{LaunchRequest, Traffic};
use keephouse_core::error::{Error, Refusal, Result};
use keephouse_core::identity::Identity;
use keephouse_core::{ClusterName, DataDisk, DiskKind, Node, NodeId, NodeState, Role, Topology, tags};
use tokio::time::Instant;

pub use crate::keeper::{Keeper, KeeperNode};

/// The unit names the simulator starts and stops.
pub const SERVER_UNIT: &str = "clickhouse-server";
pub const KEEPER_UNIT: &str = "clickhouse-keeper";

/// How long things take, on tokio's clock. All zero unless a test says otherwise.
#[derive(Debug, Clone, Copy, Default)]
pub struct Timing {
    /// From launch until the machine runs and accepts commands.
    pub boot: Duration,
    /// Until a machine that was told to stop has stopped.
    pub stop: Duration,
    /// To attach or detach a disk.
    pub disk: Duration,
    /// From the start of a ClickHouse or Keeper unit until it answers. `systemctl` waits for
    /// ClickHouse, which reports when it is ready, and does not wait for Keeper.
    pub start: Duration,
    /// For connections to drain, or for a new target to pass its first health check.
    pub traffic: Duration,
    /// For a new replica to fetch everything its peers hold.
    pub fetch: Duration,
    /// From an accepted change of the Keeper members until the member list shows it.
    pub keeper_change: Duration,
    /// From joining the Keeper ensemble until the new member has the data.
    pub keeper_catch_up: Duration,
    /// How long a Keeper session outlives the connection. Until then the replicas of a server that
    /// died count as active, so that a peer cannot drop them, and a server that lost Keeper does not
    /// call its tables read-only. `systemctl stop` ends the session at once. Every other way to lose a
    /// server counts as a sudden death here, because no provider promises a clean shutdown.
    pub keeper_session: Duration,
    /// How far `Cloud::topology` trails the truth: new machines are missing and changed tags show
    /// their old value until this much time has passed.
    pub topology_lag: Duration,
}

pub struct State {
    pub cluster: ClusterName,
    /// In launch order. Terminated machines stay, as they do on EC2 for a while.
    pub machines: Vec<Machine>,
    /// Data disks that no machine uses, with what is on them.
    pub loose_disks: Vec<Disk>,
    /// Host name to machine, as DNS answers.
    pub names: BTreeMap<String, NodeId>,
    /// `false` when the provider does not manage the names, so that `point_name` changes nothing.
    pub manages_names: bool,
    /// `false` when the provider knows no load balancer.
    pub has_load_balancer: bool,
    pub keeper: Keeper,
    /// `request_add` asks the new node first and refuses one that is not fit to join, as keephouse-keeper does. `false`
    /// sends every request on, to see what Keeper itself makes of it.
    pub checks_joiners: bool,
    pub timing: Timing,
    history: VecDeque<(Instant, Vec<Listed>)>,
    /// The same moment on tokio's clock and on the calendar.
    epoch: (Instant, jiff::Timestamp),
}

/// A machine as the provider lists it: the cluster in its tag, and the node, if its tags say what it is.
type Listed = (Option<String>, Result<Node, Refusal>);

pub struct Machine {
    pub id: NodeId,
    /// The only source for the name, roles, host, shard, replica, Keeper id and phase that `topology`
    /// reports. When they do not say what the machine is, `topology` refuses with `identity-tags`. The
    /// truth on the node itself is in [`ClickHouse::macros`] and [`KeeperNode::id`], so they can disagree.
    pub tags: BTreeMap<String, String>,
    /// Address of this very machine.
    pub address: String,
    pub zone: String,
    pub image: String,
    pub state: NodeState,
    pub launched_at: jiff::Timestamp,
    /// `false` cuts the machine off from the operator and from every other node. The provider still
    /// reports it as running.
    pub reachable: bool,
    /// `attach_traffic` sets it once the health check has passed, and `detach_traffic` clears it once
    /// the connections have drained.
    pub in_traffic: bool,
    /// Why new clients do not reach a machine that is in traffic, such as a health check that fails.
    pub traffic_problem: Option<String>,
    /// What [`Cloud::mirror_blockers`](keephouse_core::cloud::Cloud::mirror_blockers) reports.
    pub mirror_blockers: Vec<Refusal>,
    /// Data disks. The first one holds the data of ClickHouse and Keeper; without it neither runs.
    pub disks: Vec<Disk>,
    /// The provider cannot tell which disks there are.
    pub disks_unknown: bool,
    /// By path, as `put_file` wrote them.
    pub files: BTreeMap<String, File>,
    /// Unit name to "is running".
    pub services: BTreeMap<String, bool>,
    /// When ClickHouse last started. `systemctl start` and `restart` set it.
    pub server_started_at: Instant,
    pub clickhouse: ClickHouse,
    pub keeper: Option<KeeperNode>,
    /// What launched it. `None` for the machines the test started with. The user data is kept here
    /// to look at; the simulator does not run it.
    pub request: Option<LaunchRequest>,
    boots_at: Instant,
    /// When a machine that is stopping will have stopped.
    pub(crate) stopped_at: Instant,
    /// Units that were started and do not answer yet, and when they will.
    starting: BTreeMap<String, Instant>,
    session: Session,
    /// What ClickHouse has seen of the keys of its tables since it started.
    keys: BTreeMap<ReplicaKey, Keys>,
    /// The switch under way: into traffic or out of it, and when it is done.
    pub(crate) traffic_switch: Option<(bool, Instant)>,
}

/// The Keeper session of a ClickHouse server, as the server sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Session {
    None,
    Held,
    /// Keeper does not answer. The server gives up at this moment.
    Silent(Instant),
}

/// Keeper path and replica name.
pub(crate) type ReplicaKey = (String, String);

/// The keys of one table in Keeper, as the server knows them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Keys {
    There,
    /// They went under the running server. It looks for them only when a session begins, so until the
    /// next one it does not notice, and does not say that the table is read-only.
    Gone {
        since: Instant,
        noticed: bool,
    },
    /// They were gone when the server started.
    NeverSeen,
}

/// A data disk, of a machine or in [`State::loose_disks`].
#[derive(Clone)]
pub struct Disk {
    pub id: String,
    pub kind: DiskKind,
    pub zone: String,
    pub dies_with_node: bool,
    /// `None` when the provider does not say, like `from_snapshot`.
    pub created_at: Option<jiff::Timestamp>,
    /// Whether it began as a copy. A new one is empty, so `false`.
    pub from_snapshot: Option<bool>,
    /// What is on it. Empty for the first disk of a machine, whose data is in
    /// [`Machine::clickhouse`] and [`Machine::keeper`].
    pub data: DiskData,
    /// When the last attach or detach is done.
    pub(crate) settled_at: Instant,
}

/// The part of a node that lives on its data disk. The rest, such as macros, versions, the user `default` and
/// everything of Keeper, is on the machine itself: it survives a stop, and stays behind when the disk moves.
#[derive(Clone, Default)]
pub struct DiskData {
    pub server_uuid: String,
    pub databases: BTreeMap<String, Database>,
    pub dropped: Vec<DroppedTable>,
    pub users: BTreeMap<String, Login>,
    pub roles: BTreeSet<String>,
}

/// Has no `Debug`: files may hold secrets.
#[derive(Clone, PartialEq, Eq)]
pub struct File {
    pub contents: Vec<u8>,
    pub mode: u32,
    /// `user:group`
    pub owner: String,
}

/// Has no `Debug`: users have password hashes.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct ClickHouse {
    pub version: String,
    /// `serverUUID()`. Equal on two nodes only when both were made from one disk image.
    pub server_uuid: String,
    pub macros: BTreeMap<String, String>,
    /// What `remote_servers` says: the hosts of each shard. The cluster has the name of the
    /// simulated one. As on a real node it does not follow the machines by itself: a launched
    /// machine starts with the list of the machine it copies, and is not in it.
    pub remote_servers: Vec<Vec<String>>,
    pub databases: BTreeMap<String, Database>,
    /// `DROP ... SYNC` does not return before its tables are gone from here.
    pub dropped: Vec<DroppedTable>,
    pub users: BTreeMap<String, Login>,
    pub roles: BTreeSet<String>,
    /// The server setting `display_secrets_in_show_and_select`. Off by default, and then no query
    /// can see a password hash.
    pub display_secrets: bool,
}

/// How long a dropped table stays on the disk and in Keeper: `database_atomic_delay_before_drop_table_sec`.
pub(crate) const DROP_DELAY: Duration = Duration::from_secs(480);

/// A table after `DROP`, before the server deletes it for good. No query finds it any more, but its UUID is still
/// taken, and its replica is still registered in Keeper. Keeper knows a replica by its path and its name only, so when a
/// new table has taken the same ones in the meantime, it loses its keys at the end.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DroppedTable {
    pub database: String,
    pub name: String,
    pub table: Table,
    /// When the server deletes it. A replicated table then waits until Keeper answers.
    pub goes_at: Instant,
}

/// How a user logs in. Has no `Debug`: it holds the password hash.
#[derive(Clone, PartialEq, Eq)]
pub enum Login {
    /// The user `default`. It comes from the configuration files, so SQL cannot change it.
    Configured,
    NoPassword,
    Sha256 {
        /// In upper-case hex.
        hash: String,
        salt: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Database {
    pub engine: String,
    pub uuid: String,
    pub tables: BTreeMap<String, Table>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Table {
    pub engine: String,
    pub uuid: String,
    pub create_query: String,
    /// Active parts on this node.
    pub parts: Vec<Part>,
    /// Set for `Replicated*MergeTree` tables.
    pub replica: Option<Replica>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Part {
    pub name: String,
    pub rows: u64,
    pub bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Replica {
    /// Keeper path, with macros filled in.
    pub path: String,
    pub name: String,
    /// Force read-only mode. [`Machine::is_readonly`] knows when a table is read-only without it.
    pub readonly: bool,
    pub backlog: Option<Backlog>,
}

/// Parts a replica knows it lacks. Each one arrives when its time has come and a running peer has it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Backlog {
    /// `absolute_delay` when the backlog began. It falls to zero over `drains_over`.
    pub delay: Duration,
    pub since: Instant,
    /// `None` never drains.
    pub drains_over: Option<Duration>,
    pub parts: Vec<Part>,
    /// Parts at the start, to space out the arrivals.
    total: usize,
}

impl State {
    pub(crate) fn new(cluster: ClusterName) -> Self {
        Self {
            cluster,
            machines: Vec::new(),
            loose_disks: Vec::new(),
            names: BTreeMap::new(),
            manages_names: true,
            has_load_balancer: true,
            keeper: Keeper::default(),
            checks_joiners: true,
            timing: Timing::default(),
            history: VecDeque::new(),
            epoch: (Instant::now(), jiff::Timestamp::now()),
        }
    }

    /// The calendar time at a moment of tokio's clock, so that ages follow a paused clock.
    pub(crate) fn calendar(&self, at: Instant) -> jiff::Timestamp {
        let (start, date) = self.epoch;
        date.checked_add(at.duration_since(start)).unwrap_or(jiff::Timestamp::MAX)
    }

    /// Find a machine by id, or by name among the live ones, else among the terminated ones.
    #[must_use]
    pub fn find(&self, id_or_name: &str) -> Option<&Machine> {
        self.position(id_or_name).map(|i| &self.machines[i])
    }

    /// Like [`State::find`].
    ///
    /// # Panics
    /// When there is no such machine, or more than one live machine has that name.
    #[must_use]
    pub fn machine(&self, id_or_name: &str) -> &Machine {
        let i = self.position(id_or_name).unwrap_or_else(|| self.no_such_machine(id_or_name));
        &self.machines[i]
    }

    /// Like [`State::machine`].
    ///
    /// # Panics
    /// When there is no such machine, or more than one live machine has that name.
    pub fn machine_mut(&mut self, id_or_name: &str) -> &mut Machine {
        let i = self.position(id_or_name).unwrap_or_else(|| self.no_such_machine(id_or_name));
        &mut self.machines[i]
    }

    fn position(&self, id_or_name: &str) -> Option<usize> {
        let by_id = self.machines.iter().position(|m| m.id.as_str() == id_or_name);
        by_id.or_else(|| {
            let named = |live: bool| {
                self.machines.iter().enumerate().filter(move |(_, m)| m.name() == id_or_name && m.is_live() == live)
            };
            assert!(named(true).count() < 2, "two live machines are named `{id_or_name}`; use the id");
            named(true).next().or_else(|| named(false).next_back()).map(|(i, _)| i)
        })
    }

    fn no_such_machine(&self, wanted: &str) -> ! {
        let known: Vec<_> = self.machines.iter().map(|m| format!("{} ({})", m.name(), m.id)).collect();
        panic!("no machine `{wanted}`; there are: {}", known.join(", "))
    }

    /// Machines whose ClickHouse answers.
    pub fn serving(&self) -> impl Iterator<Item = &Machine> {
        self.machines.iter().filter(|m| m.runs(SERVER_UNIT))
    }

    /// The machine that a host name leads to.
    #[must_use]
    pub fn resolve(&self, host: &str) -> Option<&Machine> {
        self.names.get(host).and_then(|id| self.find(id.as_str()))
    }

    /// A data disk, and the machine that uses it.
    #[must_use]
    pub fn disk(&self, id: &str) -> Option<(&Disk, Option<&Machine>)> {
        let used = self.machines.iter().flat_map(|m| m.disks.iter().map(move |d| (d, Some(m))));
        used.chain(self.loose_disks.iter().map(|d| (d, None))).find(|(d, _)| d.id == id)
    }

    /// Stop a machine as somebody would do it in the provider's console, without asking keephouse.
    /// That erases its local disks.
    ///
    /// # Panics
    /// When there is no such machine, or it was terminated.
    pub fn stop_machine(&mut self, node: &str) {
        let machine = self.machine_mut(node);
        assert!(machine.is_live(), "{node} was terminated, so nobody can stop it");
        if machine.disks.first().is_some_and(|d| d.kind == DiskKind::Local) {
            machine.take_data();
        }
        for disk in machine.disks.iter_mut().filter(|d| d.kind == DiskKind::Local) {
            disk.data = DiskData::default();
        }
        machine.state = NodeState::Stopped;
        machine.starting.clear();
        self.run_keeper(Instant::now());
    }

    /// Start a stopped machine again, in the same way. Its units start with it.
    ///
    /// # Panics
    /// When there is no such machine, or it is not stopped.
    pub fn start_machine(&mut self, node: &str) {
        let (now, start) = (Instant::now(), self.timing.start);
        let machine = self.machine_mut(node);
        assert_eq!(machine.state, NodeState::Stopped, "{node} is not stopped");
        machine.state = NodeState::Running;
        machine.start_enabled(now, start);
    }

    /// Lose a machine for good, as in a hardware failure or a termination by somebody else.
    ///
    /// # Panics
    /// When there is no such machine.
    pub fn terminate_machine(&mut self, node: &str) {
        let machine = self.machine_mut(node);
        let left = machine.destroy();
        self.loose_disks.extend(left);
        self.run_keeper(Instant::now());
    }

    /// Create a `ReplicatedMergeTree` table on every server, with `parts` parts of 1000 rows in each shard.
    ///
    /// # Panics
    /// When `name` is not `database.table`.
    pub fn add_replicated_table(&mut self, name: &str, parts: u64) {
        let (database, table) = split_name(name);
        let uuid = uuid::Uuid::new_v4().to_string();
        let Self { machines, keeper, .. } = self;
        for machine in machines.iter_mut().filter(|m| m.has_role(Role::Server) && m.is_live()) {
            let shard = machine.clickhouse.macros.get("shard").cloned().unwrap_or_default();
            let replica = machine.clickhouse.macros.get("replica").cloned().unwrap_or_default();
            let path = format!("/clickhouse/tables/{uuid}/{shard}");
            keeper.replicas.entry(path.clone()).or_default().insert(replica.clone());
            machine.clickhouse.database(database).tables.insert(
                table.to_owned(),
                Table {
                    engine: "ReplicatedMergeTree".into(),
                    uuid: uuid.clone(),
                    create_query: format!(
                        "CREATE TABLE {database}.{table} UUID '{uuid}' (`id` UInt64) \
                         ENGINE = ReplicatedMergeTree('/clickhouse/tables/{{uuid}}/{{shard}}', '{{replica}}') ORDER BY id"
                    ),
                    parts: (0..parts).map(Part::numbered).collect(),
                    replica: Some(Replica { path, name: replica, readonly: false, backlog: None }),
                },
            );
        }
    }

    /// Create a plain `MergeTree` table on one node, holding `rows` rows.
    ///
    /// # Panics
    /// When there is no such node or `name` is not `database.table`.
    pub fn add_local_table(&mut self, node: &str, name: &str, rows: u64) {
        let (database, table) = split_name(name);
        let uuid = uuid::Uuid::new_v4().to_string();
        let create_query =
            format!("CREATE TABLE {database}.{table} UUID '{uuid}' (`id` UInt64) ENGINE = MergeTree ORDER BY id");
        let parts = if rows == 0 { vec![] } else { vec![Part { rows, ..Part::numbered(0) }] };
        let table_state = Table { engine: "MergeTree".into(), uuid, create_query, parts, replica: None };
        self.machine_mut(node).clickhouse.database(database).tables.insert(table.to_owned(), table_state);
    }

    /// Insert one part of `rows` rows into a table on one node. The other replicas get it as soon as
    /// they can, after what they already lag behind.
    ///
    /// # Panics
    /// When the node has no such table.
    pub fn insert(&mut self, node: &str, name: &str, rows: u64) {
        let now = Instant::now();
        let machine = self.machine_mut(node);
        let table = machine.clickhouse.table_mut(name).unwrap_or_else(|| panic!("{node} has no table {name}"));
        let block = table.known_parts().filter_map(Part::max_block).max().map_or(0, |b| b + 1);
        let part = Part { rows, ..Part::numbered(block) };
        table.parts.push(part.clone());
        let Some(from) = table.replica.as_ref().map(|r| (r.path.clone(), r.name.clone())) else { return };
        for table in self.machines.iter_mut().flat_map(|m| m.clickhouse.tables_mut()) {
            if let Some(replica) = &mut table.replica
                && replica.path == from.0
                && replica.name != from.1
            {
                replica.backlog.get_or_insert_with(|| Backlog::due(now, vec![])).add(part.clone());
            }
        }
    }

    /// Put every replicated table of a node `delay` behind. The delay falls to zero over
    /// `drains_over`, or never when that is `None`. The newest part of each table goes missing until
    /// it is fetched again, unless no other replica has it.
    ///
    /// # Panics
    /// When there is no such node.
    pub fn lag(&mut self, node: &str, delay: Duration, drains_over: Option<Duration>) {
        let now = Instant::now();
        let id = self.machine(node).id.clone();
        let elsewhere = offered(self.machines.iter().filter(|m| m.id != id));
        for table in self.machine_mut(node).clickhouse.tables_mut() {
            let Some(replica) = &mut table.replica else { continue };
            let mut missing = replica.backlog.take().map(|b| b.parts).unwrap_or_default();
            missing.extend(table.parts.pop_if(|p| elsewhere.contains(&(replica.path.clone(), p.name.clone()))));
            replica.backlog = Some(Backlog::new(now, delay, drains_over, missing));
        }
    }

    /// Registered replicas of a Keeper path, and whether each is active. One whose server died stays
    /// active for [`Timing::keeper_session`].
    #[must_use]
    pub fn replicas_of(&self, path: &str) -> BTreeMap<String, bool> {
        let quorum = self.has_quorum();
        let serves = |name: &str| {
            let mut tables = self.serving().flat_map(|m| m.clickhouse.tables());
            tables.any(|(_, _, t)| t.replica.as_ref().is_some_and(|r| r.path == path && r.name == name))
        };
        let remembered = |name: &str| self.keeper.sessions.contains_key(&(path.to_owned(), name.to_owned()));
        let active = |name: &str| quorum && (serves(name) || remembered(name));
        let names = self.keeper.replicas.get(path).into_iter().flatten();
        names.map(|name| (name.clone(), active(name))).collect()
    }

    /// Catch up with the clock: finish boots, stops and traffic switches, run the Keeper ensemble, delete dropped
    /// tables, fetch parts.
    pub(crate) fn refresh(&mut self, now: Instant) {
        for machine in &mut self.machines {
            if machine.state == NodeState::Pending && now >= machine.boots_at {
                machine.state = NodeState::Running;
            }
            if machine.state == NodeState::Stopping && now >= machine.stopped_at {
                machine.state = NodeState::Stopped;
            }
            machine.starting.retain(|_, ready_at| now < *ready_at);
            if let Some((on, done_at)) = machine.traffic_switch
                && now >= done_at
                && (!on || machine.is_healthy())
            {
                machine.in_traffic = on;
                machine.traffic_switch = None;
            }
        }
        self.run_keeper(now);
        self.run_sessions(now);
        self.delete_dropped(now);
        self.fetch_parts(now);
    }

    /// Delete the dropped tables whose time has come.
    pub(crate) fn delete_dropped(&mut self, now: Instant) {
        let quorum = self.has_quorum();
        let Self { machines, keeper, .. } = self;
        for machine in machines.iter_mut().filter(|m| m.is_up(SERVER_UNIT)) {
            let connected = quorum && machine.reachable;
            let goes = |d: &mut DroppedTable| d.goes_at <= now && (connected || d.table.replica.is_none());
            for replica in machine.clickhouse.dropped.extract_if(.., goes).filter_map(|d| d.table.replica) {
                keeper.unregister(&replica.path, &replica.name);
            }
        }
    }

    /// Begin, renew and end the Keeper sessions of the servers. Runs before and after each change, so
    /// that a session runs out from the moment of the loss.
    pub(crate) fn run_sessions(&mut self, now: Instant) {
        let (quorum, over_at) = (self.has_quorum(), now + self.timing.keeper_session);
        let Self { machines, keeper, .. } = self;
        if !quorum {
            // Only a leader counts the time, and a new one starts from the beginning.
            keeper.sessions.values_mut().for_each(|at| *at = over_at);
        }
        for machine in machines {
            let (up, connected) = (machine.is_up(SERVER_UNIT), quorum && machine.reachable);
            if machine.session == Session::Held && !connected {
                machine.session = Session::Silent(over_at);
            }
            if !up || matches!(machine.session, Session::Silent(over_at) if over_at <= now) {
                machine.session = Session::None;
            }
            if !up || !connected {
                continue;
            }
            let is_new = std::mem::replace(&mut machine.session, Session::Held) == Session::None;
            let look = |r: &Replica| match machine.keys.get(&r.key()) {
                _ if keeper.knows(r) => Keys::There,
                Some(Keys::There) => Keys::Gone { since: now, noticed: is_new },
                Some(Keys::Gone { since, noticed }) => Keys::Gone { since: *since, noticed: *noticed || is_new },
                Some(Keys::NeverSeen) | None => Keys::NeverSeen,
            };
            let replicas = machine.clickhouse.tables().filter_map(|(_, _, t)| t.replica.as_ref());
            machine.keys = replicas.map(|r| (r.key(), look(r))).collect();
            let there = machine.keys.iter().filter(|(_, keys)| **keys == Keys::There);
            keeper.sessions.extend(there.map(|(key, _)| (key.clone(), over_at)));
        }
        keeper.sessions.retain(|_, over_at| *over_at > now);
    }

    /// ClickHouse on this machine shuts down in good order and tells Keeper.
    pub(crate) fn close_session(&mut self, node: &NodeId) {
        let tables = self.machines.iter().filter(|m| m.id == *node && m.runs(SERVER_UNIT));
        let keys = tables.flat_map(|m| m.clickhouse.tables()).filter_map(|(_, _, t)| t.replica.as_ref());
        for key in keys.map(Replica::key) {
            self.keeper.sessions.remove(&key);
        }
    }

    /// Keeper has lost its data, and with it every session.
    pub(crate) fn end_all_sessions(&mut self) {
        self.keeper.sessions.clear();
        self.machines.iter_mut().for_each(|m| m.session = Session::None);
    }

    fn fetch_parts(&mut self, now: Instant) {
        if !self.has_quorum() {
            return;
        }
        let offered = offered(self.serving());
        let Self { machines, keeper, .. } = self;
        for machine in machines.iter_mut().filter(|m| m.runs(SERVER_UNIT)) {
            for table in machine.clickhouse.tables_mut() {
                let Some(replica) = &mut table.replica else { continue };
                if replica.readonly || !keeper.knows(replica) {
                    continue;
                }
                let Some(backlog) = &mut replica.backlog else { continue };
                let waiting = backlog.waiting(now);
                let mut kept = Vec::new();
                let arrived = backlog.parts.len().saturating_sub(waiting);
                for (i, part) in std::mem::take(&mut backlog.parts).into_iter().enumerate() {
                    if i < arrived && offered.contains(&(replica.path.clone(), part.name.clone())) {
                        table.parts.push(part);
                    } else {
                        kept.push(part);
                    }
                }
                backlog.parts = kept;
                if backlog.parts.is_empty() && backlog.remaining(now) == 0.0 {
                    replica.backlog = None;
                }
            }
        }
    }

    /// Remember what `topology` showed before a change, so it can go on showing it for a while.
    pub(crate) fn keep_history(&mut self, now: Instant) {
        if !self.timing.topology_lag.is_zero() {
            self.history.push_back((now, self.list()));
        }
    }

    fn list(&self) -> Vec<Listed> {
        self.machines.iter().map(|m| (m.tags.get(tags::CLUSTER).cloned(), m.read())).collect()
    }

    /// The cluster as the provider's API would list it now.
    pub(crate) fn topology(&mut self, cluster: &ClusterName, now: Instant) -> Result<Topology> {
        let lag = self.timing.topology_lag;
        self.history.retain(|(replaced_at, _)| *replaced_at + lag > now);
        let listed = self.history.front().map_or_else(|| self.list(), |(_, listed)| listed.clone());
        let ours = listed.into_iter().filter(|(tag, _)| tag.as_deref() == Some(cluster.as_str()));
        let (mut nodes, mut odd) = (Vec::new(), Vec::new());
        for (_, node) in ours {
            match node {
                Ok(node) => nodes.push(node),
                Err(refusal) => odd.push(refusal),
            }
        }
        if odd.is_empty() { Ok(Topology { cluster: cluster.clone(), nodes }) } else { Err(Error::Refused(odd)) }
    }

    pub(crate) fn boot(
        &mut self,
        tags: BTreeMap<String, String>,
        version: &str,
        image: &str,
        zone: &str,
        disk: Option<Disk>,
        now: Instant,
    ) -> &mut Machine {
        let number = self.machines.len() + 1;
        let launched_at = self.calendar(now);
        let tag = |key: &str| tags.get(key).cloned();
        let mut macros = BTreeMap::from([("cluster".to_owned(), self.cluster.to_string())]);
        macros.extend(tag(tags::SHARD).map(|v| ("shard".to_owned(), v)));
        macros.extend(tag(tags::REPLICA).map(|v| ("replica".to_owned(), v)));
        let keeper_id = tag(tags::KEEPER_ID).and_then(|id| id.parse().ok());
        let boots_at = now + self.timing.boot;
        let mut machine = Machine {
            id: NodeId::new(format!("i-{number:04}")),
            address: format!("10.0.0.{number}"),
            zone: zone.to_owned(),
            image: image.to_owned(),
            state: NodeState::Pending,
            launched_at,
            reachable: true,
            in_traffic: false,
            traffic_problem: None,
            mirror_blockers: Vec::new(),
            disks: disk.into_iter().collect(),
            disks_unknown: false,
            files: BTreeMap::new(),
            services: BTreeMap::new(),
            server_started_at: boots_at,
            clickhouse: ClickHouse { version: version.to_owned(), macros, ..ClickHouse::default() },
            keeper: None,
            request: None,
            boots_at,
            stopped_at: now,
            starting: BTreeMap::new(),
            session: Session::None,
            keys: BTreeMap::new(),
            traffic_switch: None,
            tags,
        };
        if machine.has_role(Role::Server) {
            machine.services.insert(SERVER_UNIT.into(), true);
            machine.clickhouse.users.insert("default".into(), Login::Configured);
        }
        if machine.has_role(Role::Keeper) {
            machine.services.insert(KEEPER_UNIT.into(), true);
            machine.keeper = keeper_id.map(|id| KeeperNode::new(id, &self.keeper, now));
        }
        machine.start_enabled(boots_at, self.timing.start);
        self.machines.push(machine);
        let last = self.machines.len() - 1;
        &mut self.machines[last]
    }

    /// A new disk for a machine that is not there yet.
    pub(crate) fn new_disk(&self, kind: DiskKind, dies_with_node: bool, zone: &str) -> Disk {
        let (number, now) = (self.machines.len() + 1, Instant::now());
        Disk {
            id: format!("vol-{number:04}"),
            kind,
            zone: zone.to_owned(),
            dies_with_node: dies_with_node || kind == DiskKind::Local,
            created_at: Some(self.calendar(now)),
            from_snapshot: Some(false),
            data: DiskData::default(),
            settled_at: now,
        }
    }
}

/// Keeper path and part name of every replicated part on these machines.
fn offered<'a>(machines: impl Iterator<Item = &'a Machine>) -> BTreeSet<(String, String)> {
    let tables = machines.flat_map(|m| m.clickhouse.tables().map(|(_, _, table)| table));
    let of_table = |table: &'a Table| {
        let path = table.replica.as_ref().map(|r| r.path.clone());
        table.parts.iter().filter_map(move |p| Some((path.clone()?, p.name.clone())))
    };
    tables.flat_map(of_table).collect()
}

impl Machine {
    #[must_use]
    pub fn name(&self) -> &str {
        self.tags.get(tags::NAME).map_or("", String::as_str)
    }

    #[must_use]
    pub fn is_live(&self) -> bool {
        self.state != NodeState::Terminated
    }

    /// The host name in its tags. It may lead to another machine: see [`State::resolve`].
    #[must_use]
    pub fn host(&self) -> &str {
        self.tags.get(tags::HOST).map_or("", String::as_str)
    }

    /// Whether the machine is up and reachable, and this unit answers.
    #[must_use]
    pub fn runs(&self, unit: &str) -> bool {
        self.is_up(unit) && self.reachable
    }

    /// Whether the unit runs, on a machine that may be cut off from all others.
    fn is_up(&self, unit: &str) -> bool {
        self.state == NodeState::Running
            && !self.disks.is_empty()
            && self.services.get(unit) == Some(&true)
            && !self.starting.contains_key(unit)
    }

    /// Whether the unit was started and does not answer yet.
    #[must_use]
    pub fn is_starting(&self, unit: &str) -> bool {
        self.starting.contains_key(unit)
    }

    /// Start a unit that needs `takes` until it answers.
    pub(crate) fn start_unit(&mut self, unit: &str, now: Instant, takes: Duration) {
        self.services.insert(unit.to_owned(), true);
        if !takes.is_zero() {
            self.starting.insert(unit.to_owned(), now + takes);
        }
        if unit == SERVER_UNIT {
            self.server_started_at = now;
            self.session = Session::None;
            self.keys.clear();
            self.fill_empty_disk();
        }
    }

    fn start_enabled(&mut self, now: Instant, takes: Duration) {
        let enabled: Vec<_> = self.services.iter().filter(|(_, on)| **on).map(|(unit, _)| unit.clone()).collect();
        for unit in enabled {
            self.start_unit(&unit, now, takes);
        }
    }

    /// ClickHouse starts on an empty disk without a complaint, as a new server.
    fn fill_empty_disk(&mut self) {
        if self.disks.is_empty() || !self.clickhouse.server_uuid.is_empty() {
            return;
        }
        self.clickhouse.server_uuid = uuid::Uuid::new_v4().to_string();
        self.clickhouse.database("default");
        // Every real server has log tables like this one. They hold rows and do not replicate, so
        // code that looks for such tables must know to skip them.
        let create_query = "CREATE TABLE system.query_log (`event_time` DateTime) \
                            ENGINE = MergeTree ORDER BY event_time";
        self.clickhouse.database("system").tables.insert(
            "query_log".into(),
            Table {
                engine: "MergeTree".into(),
                uuid: uuid::Uuid::new_v4().to_string(),
                create_query: create_query.into(),
                parts: vec![Part::numbered(1)],
                replica: None,
            },
        );
    }

    /// Users from the configuration files are not on the disk, so they stay.
    fn take_data(&mut self) -> DiskData {
        let users = std::mem::take(&mut self.clickhouse.users);
        let (configured, users) = users.into_iter().partition(|(_, login)| *login == Login::Configured);
        self.clickhouse.users = configured;
        DiskData {
            server_uuid: std::mem::take(&mut self.clickhouse.server_uuid),
            databases: std::mem::take(&mut self.clickhouse.databases),
            dropped: std::mem::take(&mut self.clickhouse.dropped),
            users,
            roles: std::mem::take(&mut self.clickhouse.roles),
        }
    }

    /// Take a disk off, with what is on it.
    pub(crate) fn detach(&mut self, id: &str) -> Option<Disk> {
        let at = self.disks.iter().position(|d| d.id == id)?;
        let mut disk = self.disks.remove(at);
        if at == 0 {
            disk.data = self.take_data();
        }
        Some(disk)
    }

    /// Plug a disk in. The units that waited for it start.
    pub(crate) fn attach(&mut self, mut disk: Disk, now: Instant, start: Duration) {
        if self.disks.is_empty() {
            let data = std::mem::take(&mut disk.data);
            self.clickhouse.server_uuid = data.server_uuid;
            self.clickhouse.databases = data.databases;
            self.clickhouse.dropped = data.dropped;
            self.clickhouse.users.extend(data.users);
            self.clickhouse.roles = data.roles;
            self.disks.push(disk);
            self.start_enabled(now.max(self.boots_at), start);
        } else {
            self.disks.push(disk);
        }
    }

    /// Whether its ClickHouse has given up its Keeper session.
    pub(crate) fn session_expired(&self) -> bool {
        self.session == Session::None
    }

    /// Whether ClickHouse calls this table of its own read-only. When it does not, that proves little:
    /// writes fail from the moment that Keeper is lost, or the keys of the table.
    #[must_use]
    pub fn is_readonly(&self, replica: &Replica) -> bool {
        let missing = match self.keys.get(&replica.key()) {
            Some(Keys::There) => false,
            Some(Keys::Gone { noticed, .. }) => *noticed,
            Some(Keys::NeverSeen) | None => true,
        };
        replica.readonly || self.session_expired() || missing
    }

    /// `absolute_delay` in whole seconds. `None` when the table was never in sync since ClickHouse
    /// started; the real value is then the time since 1970.
    pub(crate) fn delay_secs(&self, replica: &Replica, now: Instant) -> Option<u64> {
        match self.keys.get(&replica.key())? {
            Keys::There => Some(replica.delay_secs(now)),
            Keys::Gone { since, .. } => Some(now.duration_since(*since).as_secs()),
            Keys::NeverSeen => None,
        }
    }

    /// How long its ClickHouse goes on waiting for a Keeper that does not answer.
    pub(crate) fn session_left(&self, now: Instant) -> Duration {
        match self.session {
            Session::Silent(over_at) => over_at.saturating_duration_since(now),
            Session::None | Session::Held => Duration::ZERO,
        }
    }

    /// `zookeeper_exception` in `system.replicas`. A server without a session does not ask Keeper, so
    /// there it is empty.
    pub(crate) fn keeper_exception(&self, replica: &Replica) -> &'static str {
        match self.session {
            Session::Silent(_) => "Code: 999. Coordination::Exception: Coordination error: Connection loss",
            Session::Held if self.keys.get(&replica.key()) != Some(&Keys::There) => {
                "Code: 999. Coordination::Exception: Transaction failed (No node)"
            }
            Session::Held | Session::None => "",
        }
    }

    pub(crate) fn keeper_version(&self) -> &str {
        &self.clickhouse.version
    }

    #[must_use]
    pub fn has_role(&self, role: Role) -> bool {
        let name = match role {
            Role::Server => "server",
            Role::Keeper => "keeper",
        };
        self.tags.get(tags::ROLES).is_some_and(|roles| roles.split('+').any(|r| r == name))
    }

    /// The node as `topology` reports it, read from the tags.
    ///
    /// # Panics
    /// When the tags do not say what the machine is.
    #[must_use]
    pub fn node(&self) -> Node {
        self.read().unwrap_or_else(|refusal| panic!("{refusal}"))
    }

    /// The same, for a provider that has to refuse.
    pub(crate) fn read(&self) -> Result<Node, Refusal> {
        let Identity { cluster, roles, shard, replica, keeper_id, host, phase, operation } =
            read_tags(&self.id.to_string(), &self.tags)?;
        Ok(Node {
            id: self.id.clone(),
            cluster,
            name: self.name().to_owned(),
            roles,
            shard,
            replica,
            keeper_id,
            host,
            address: self.is_live().then(|| self.address.clone()),
            phase,
            operation,
            data_disks: (!self.disks_unknown).then(|| self.disks.iter().map(Disk::seen).collect()),
            zone: Some(self.zone.clone()),
            machine_type: Some("sim.large".into()),
            image: Some(self.image.clone()),
            state: self.state,
            launched_at: Some(self.launched_at),
            tags: self.tags.clone(),
        })
    }

    /// A table by `database.table`.
    #[must_use]
    pub fn table(&self, name: &str) -> Option<&Table> {
        let (database, table) = split_name(name);
        self.clickhouse.databases.get(database)?.tables.get(table)
    }

    pub(crate) fn wait_until_booted(&self, now: Instant) -> Duration {
        self.boots_at.saturating_duration_since(now)
    }

    /// Begin to put the machine into traffic or take it out, unless that is done or under way.
    pub(crate) fn switch_traffic(&mut self, on: bool, done_at: Instant) {
        let under_way = self.traffic_switch.map(|(to, _)| to);
        if under_way.unwrap_or(self.in_traffic) != on {
            self.traffic_switch = Some((on, done_at));
        }
    }

    /// What the load balancer does with the machine.
    #[must_use]
    pub fn traffic(&self) -> Traffic {
        match (self.traffic_switch, &self.traffic_problem) {
            (Some((false, _)), _) => Traffic::Draining,
            (Some((true, _)), _) => Traffic::Registered("the health check has not passed yet".into()),
            (None, _) if !self.in_traffic => Traffic::Out,
            (None, Some(problem)) => Traffic::Registered(problem.clone()),
            (None, None) if !self.is_healthy() => Traffic::Registered("unhealthy: the health check fails".into()),
            (None, None) => Traffic::Serving,
        }
    }

    /// The health check asks ClickHouse, so a server that does not run never passes it.
    fn is_healthy(&self) -> bool {
        !self.has_role(Role::Server) || self.runs(SERVER_UNIT)
    }

    /// Everything on the machine goes with it. Returns the disks that stay.
    pub(crate) fn destroy(&mut self) -> Vec<Disk> {
        let ids: Vec<_> = self.disks.iter().map(|d| d.id.clone()).collect();
        let left = ids.iter().filter_map(|id| self.detach(id)).filter(|d| !d.dies_with_node).collect();
        self.state = NodeState::Terminated;
        self.in_traffic = false;
        self.traffic_switch = None;
        self.files.clear();
        self.services.clear();
        self.starting.clear();
        self.clickhouse = ClickHouse::default();
        self.keeper = None;
        left
    }
}

impl Disk {
    /// Whether an attach or detach is still under way.
    pub(crate) fn is_moving(&self, now: Instant) -> bool {
        self.settled_at > now
    }

    fn seen(&self) -> DataDisk {
        DataDisk {
            id: self.id.clone(),
            kind: self.kind,
            dies_with_node: self.dies_with_node,
            created_at: self.created_at,
            from_snapshot: self.from_snapshot,
        }
    }
}

impl ClickHouse {
    /// The database, created as `Atomic` when it is missing.
    pub fn database(&mut self, name: &str) -> &mut Database {
        self.databases.entry(name.to_owned()).or_insert_with(|| Database {
            engine: "Atomic".into(),
            uuid: uuid::Uuid::new_v4().to_string(),
            tables: BTreeMap::new(),
        })
    }

    /// Every table as database, name, table.
    pub fn tables(&self) -> impl Iterator<Item = (&str, &str, &Table)> {
        self.databases.iter().flat_map(|(d, db)| db.tables.iter().map(move |(n, t)| (d.as_str(), n.as_str(), t)))
    }

    pub fn tables_mut(&mut self) -> impl Iterator<Item = &mut Table> {
        self.databases.values_mut().flat_map(|db| db.tables.values_mut())
    }

    /// A table by `database.table`.
    pub fn table_mut(&mut self, name: &str) -> Option<&mut Table> {
        let (database, table) = split_name(name);
        self.databases.get_mut(database)?.tables.get_mut(table)
    }
}

impl Table {
    #[must_use]
    pub fn rows(&self) -> u64 {
        self.parts.iter().map(|p| p.rows).sum()
    }

    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.parts.iter().map(|p| p.bytes).sum()
    }

    /// Whether the engine keeps files on the node.
    #[must_use]
    pub fn has_own_data(&self) -> bool {
        self.engine.ends_with("MergeTree")
    }

    pub(crate) fn known_parts(&self) -> impl Iterator<Item = &Part> {
        let waiting = self.replica.iter().filter_map(|r| r.backlog.as_ref()).flat_map(|b| &b.parts);
        self.parts.iter().chain(waiting)
    }
}

impl Part {
    /// An unmerged part of 1000 rows, named as ClickHouse names the insert with this block number.
    #[must_use]
    pub fn numbered(block: u64) -> Self {
        Self { name: format!("all_{block}_{block}_0"), rows: 1000, bytes: 8000 }
    }

    #[must_use]
    pub fn partition(&self) -> &str {
        self.name.split('_').next().unwrap_or_default()
    }

    pub(crate) fn max_block(&self) -> Option<u64> {
        self.name.split('_').nth(2)?.parse().ok()
    }
}

impl Replica {
    pub(crate) fn key(&self) -> ReplicaKey {
        (self.path.clone(), self.name.clone())
    }

    /// `absolute_delay` in whole seconds.
    #[must_use]
    pub fn delay_secs(&self, now: Instant) -> u64 {
        self.backlog.as_ref().map_or(0, |b| b.delay_secs(now))
    }

    #[must_use]
    pub fn queue_size(&self) -> u64 {
        self.backlog.as_ref().map_or(0, |b| b.parts.len().max(1) as u64)
    }
}

impl Backlog {
    pub(crate) fn new(since: Instant, delay: Duration, drains_over: Option<Duration>, parts: Vec<Part>) -> Self {
        Self { delay, since, drains_over, total: parts.len(), parts }
    }

    fn due(now: Instant, parts: Vec<Part>) -> Self {
        Self::new(now, Duration::ZERO, Some(Duration::ZERO), parts)
    }

    fn add(&mut self, part: Part) {
        self.parts.push(part);
        self.total += 1;
    }

    /// 1.0 at the start, 0.0 once drained.
    fn remaining(&self, now: Instant) -> f64 {
        match self.drains_over {
            None => 1.0,
            Some(over) if now >= self.since + over => 0.0,
            Some(over) => 1.0 - now.duration_since(self.since).as_secs_f64() / over.as_secs_f64(),
        }
    }

    /// Parts whose time has not come yet.
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss, clippy::cast_precision_loss)]
    fn waiting(&self, now: Instant) -> usize {
        (self.total as f64 * self.remaining(now)).ceil() as usize
    }

    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    fn delay_secs(&self, now: Instant) -> u64 {
        let remaining = self.remaining(now);
        if remaining > 0.0 {
            (self.delay.as_secs_f64() * remaining).ceil() as u64
        } else {
            // Its time has come but no peer can send the parts, so the delay grows like the clock.
            now.duration_since(self.since).as_secs().max(1)
        }
    }

    /// How long until it is drained, provided that peers have the parts.
    pub(crate) fn time_left(&self, now: Instant) -> Option<Duration> {
        self.drains_over.map(|over| (self.since + over).saturating_duration_since(now))
    }
}

/// What the tags say, or a refusal that names every problem.
pub(crate) fn read_tags(machine: &str, tags: &BTreeMap<String, String>) -> Result<Identity, Refusal> {
    Identity::read(tags).map_err(|odd| Refusal::new("identity-tags", format!("machine {machine}: {}", odd.join("; "))))
}

pub(crate) fn split_name(name: &str) -> (&str, &str) {
    name.split_once('.').unwrap_or_else(|| panic!("write the table as `database.table`, not `{name}`"))
}
