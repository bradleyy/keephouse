//! The simulated Keeper ensemble, with the traps that experiments on real ones showed.
//!
//! - A removal that destroys the quorum is accepted. After that every client call hangs.
//! - An add is accepted and then forgotten when the joiner does not listen yet.
//! - A removed member goes on saying that it follows, and hangs its clients.
//! - Without a leader a member says no more than that it waits. The leader of two members is the
//!   exception: it never gives up, so it goes on saying that it leads, or that it is alone.
//! - The member needs a moment to notice. Until then its clients hang, and get their answer if a leader is back in
//!   time. After that it turns new ones away at once.
//! - One that is started and hears from no leader keeps its client port closed for three minutes. After that it
//!   answers, and says that it waits.
//! - A joiner calls itself a follower long before it has the data.
//! - A key that is deleted and created again starts at version 0 again.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use async_trait::async_trait;
use keephouse_core::error::{Error, Refusal, Result};
use keephouse_core::keeper::{Keeper as KeeperApi, Member, MemberRole, MemberStatus, Versioned};
use keephouse_core::{Node, NodeId};
use tokio::time::Instant;

use crate::journal::Kind;
use crate::sim::{Effect, POLL, SimCluster, reach};
use crate::state::{KEEPER_UNIT, Machine, Replica, ReplicaKey, State};

pub const RAFT_PORT: u16 = 9234;

/// How long a client waits for a Keeper that does not answer.
const PATIENCE: Duration = Duration::from_secs(10);

/// How long a member takes to notice that its leader is gone. Real ones need 2 to 14 seconds.
const NOTICES: Duration = Duration::from_secs(5);

/// `startup_timeout`: how long a Keeper waits for a leader before it opens its client port without one.
const STARTUP: Duration = Duration::from_secs(180);

/// What the ensemble has agreed on.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Keeper {
    /// The committed member list, by `server_id`.
    pub members: BTreeMap<u32, Member>,
    /// Keys that keephouse wrote, by path. What ClickHouse keeps there is in `replicas`.
    pub keys: BTreeMap<String, Versioned>,
    /// Replicas registered under each table's Keeper path.
    pub replicas: BTreeMap<String, BTreeSet<String>>,
    /// The replicas that Keeper takes for active, and until when if their servers stay silent.
    pub(crate) sessions: BTreeMap<ReplicaKey, Instant>,
    /// Index of the last committed log entry.
    pub committed: u64,
    /// A majority came together in which nobody had the newest entries, so acknowledged writes are
    /// gone. This is what replacing members carelessly leads to; it never goes back to `false`.
    pub lost_writes: bool,
    pub(crate) leader: Option<u32>,
    /// Since when nobody leads.
    leaderless: Option<Instant>,
    /// The leader that lost its followers. It is still up, and nobody else leads.
    stranded: Option<u32>,
    /// A membership change stranded it, and the followers were never lost.
    wedged: bool,
    /// Requested changes that have not taken effect yet.
    pending: Vec<(Instant, Change)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Change {
    Add(Member),
    Remove(u32),
}

/// One Keeper process, with what it keeps on its data disk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeeperNode {
    /// `server_id` in its own configuration.
    pub id: u32,
    /// `enable_reconfiguration` in its own configuration.
    pub reconfiguration: bool,
    /// The ids in `raft_configuration` in its own configuration. A new machine starts with the members of that moment
    /// and itself.
    pub lists: BTreeSet<u32>,
    /// Index of the last log entry it has. 0 is an empty disk.
    pub committed: u64,
    /// It has heard from a leader since it was started. Until then it serves no client.
    pub joined: bool,
    /// When it says that it waits, if no leader has turned up by then. `None` while it does not run.
    opens_at: Option<Instant>,
    catches_up_at: Instant,
}

impl KeeperNode {
    pub(crate) fn new(id: u32, ensemble: &Keeper, now: Instant) -> Self {
        let lists = ensemble.members.keys().copied().chain([id]).collect();
        Self { id, reconfiguration: true, lists, committed: 0, joined: false, opens_at: None, catches_up_at: now }
    }
}

impl Keeper {
    /// Whether the replica is registered.
    #[must_use]
    pub fn knows(&self, replica: &Replica) -> bool {
        self.replicas.get(&replica.path).is_some_and(|names| names.contains(&replica.name))
    }

    pub(crate) fn unregister(&mut self, path: &str, name: &str) {
        if let Some(names) = self.replicas.get_mut(path) {
            names.remove(name);
            if names.is_empty() {
                self.replicas.remove(path);
            }
        }
    }

    pub fn voters(&self) -> impl Iterator<Item = &Member> {
        self.members.values().filter(|m| m.votes)
    }

    /// The members as they will be when every accepted change has taken effect.
    fn projected(&self) -> BTreeMap<u32, Member> {
        let mut members = self.members.clone();
        self.pending.iter().for_each(|(_, change)| change.apply(&mut members));
        members
    }
}

impl Change {
    fn apply(&self, members: &mut BTreeMap<u32, Member>) {
        match self {
            Self::Add(member) => drop(members.insert(member.id, member.clone())),
            Self::Remove(id) => drop(members.remove(id)),
        }
    }
}

impl State {
    /// The machine whose Keeper process acts as this member now.
    #[must_use]
    pub fn machine_of(&self, member: &Member) -> Option<&Machine> {
        self.resolve(&member.host)
            .filter(|m| m.runs(KEEPER_UNIT) && m.keeper.as_ref().is_some_and(|k| k.id == member.id))
    }

    /// Keeper voters that are up now.
    #[must_use]
    pub fn keeper_up(&self) -> Vec<u32> {
        self.keeper.voters().filter(|m| self.machine_of(m).is_some()).map(|m| m.id).collect()
    }

    #[must_use]
    pub fn has_quorum(&self) -> bool {
        self.keeper_up().len() > self.keeper.voters().count() / 2
    }

    /// The Keeper leader's `server_id`, or `None` without a quorum. A leader stays until it goes
    /// down, restarts or is removed; then the voter with the newest data takes over.
    #[must_use]
    pub fn leader(&self) -> Option<u32> {
        if !self.has_quorum() {
            return None;
        }
        let up = self.keeper_up();
        let stays = self.keeper.leader.filter(|id| up.contains(id));
        stays.or_else(|| up.into_iter().max_by_key(|id| (self.log_of(*id), std::cmp::Reverse(*id))))
    }

    /// Make this voter the leader.
    ///
    /// # Panics
    /// When it is not a voter that is up.
    pub fn set_leader(&mut self, id: u32) {
        assert!(self.has_quorum() && self.keeper_up().contains(&id), "Keeper {id} cannot lead now");
        self.keeper.leader = Some(id);
    }

    fn log_of(&self, id: u32) -> u64 {
        let machine = self.keeper.members.get(&id).and_then(|m| self.machine_of(m));
        machine.and_then(|m| m.keeper.as_ref()).map_or(0, |k| k.committed)
    }

    /// Catch up with the clock: apply membership changes, elect a leader, copy the log.
    pub(crate) fn run_keeper(&mut self, now: Instant) {
        for machine in &mut self.machines {
            let runs = machine.runs(KEEPER_UNIT);
            let Some(keeper) = machine.keeper.as_mut() else { continue };
            keeper.joined &= runs;
            keeper.opens_at = if runs { keeper.opens_at.or(Some(now + STARTUP)) } else { None };
        }
        self.elect();
        while self.keeper.leader.is_some() && self.keeper.pending.first().is_some_and(|(at, _)| *at <= now) {
            let (at, change) = self.keeper.pending.remove(0);
            self.apply_change(at, &change);
        }
        let Some(leader) = self.keeper.leader else {
            self.keeper.leaderless.get_or_insert(now);
            return;
        };
        self.keeper.leaderless = None;
        let committed = self.keeper.committed;
        for id in self.keeper.members.keys().copied().collect::<Vec<_>>() {
            let Some(keeper) = self.keeper_of(id) else { continue };
            keeper.joined = true;
            if id == leader || now >= keeper.catches_up_at {
                keeper.committed = committed;
            }
        }
    }

    fn keeper_of(&mut self, id: u32) -> Option<&mut KeeperNode> {
        let machine = self.machine_of(self.keeper.members.get(&id)?)?.id.clone();
        self.machine_mut(machine.as_str()).keeper.as_mut()
    }

    fn apply_change(&mut self, at: Instant, change: &Change) {
        change.apply(&mut self.keeper.members);
        self.keeper.committed += 1;
        let catches_up_at = at + self.timing.keeper_catch_up;
        if let Change::Add(member) = change
            && let Some(machine) = self.machine_of(member).map(|m| m.id.clone())
        {
            let machine = self.machine_mut(machine.as_str());
            let aborts = aborts_when_added_again(machine.keeper_version());
            if let Some(joiner) = machine.keeper.as_mut() {
                joiner.catches_up_at = catches_up_at;
                if aborts && joiner.joined {
                    machine.services.insert(KEEPER_UNIT.to_owned(), false);
                }
            }
        }
        // The leader keeps the entry that it just committed, also when it is about to step down.
        let committed = self.keeper.committed;
        for id in self.keeper_up() {
            if let Some(keeper) = self.keeper_of(id).filter(|k| k.committed + 1 == committed) {
                keeper.committed = committed;
            }
        }
        self.elect();
        self.keeper.wedged = self.keeper.leader.is_none();
    }

    fn elect(&mut self) {
        let up = self.keeper_up();
        if !self.has_quorum() {
            self.keeper.stranded = self.keeper.leader.take().or(self.keeper.stranded).filter(|id| up.contains(id));
            return;
        }
        (self.keeper.stranded, self.keeper.wedged) = (None, false);
        let best = self.leader();
        if self.keeper.leader == best {
            return;
        }
        self.keeper.leader = best;
        let newest = best.map_or(0, |id| self.log_of(id));
        if newest < self.keeper.committed {
            self.keeper.lost_writes = true;
            self.keeper.committed = newest;
            if newest == 0 {
                self.keeper.keys.clear();
                self.keeper.replicas.clear();
                self.end_all_sessions();
            }
        }
    }

    /// The Keeper process on this machine went down for a moment, so another one leads now.
    pub(crate) fn keeper_restarted(&mut self, node: &NodeId) {
        let Some(keeper) = self.machine_mut(node.as_str()).keeper.as_mut() else { return };
        (keeper.joined, keeper.opens_at) = (false, None);
        let id = keeper.id;
        // An old machine can still have the id of a member that is on another one now.
        if self.keeper.members.get(&id).and_then(|m| self.machine_of(m)).is_none_or(|m| m.id != *node) {
            return;
        }
        if self.keeper.leader == Some(id) {
            let next = self.keeper_up().into_iter().filter(|other| *other != id);
            self.keeper.leader = next.max_by_key(|other| (self.log_of(*other), std::cmp::Reverse(*other)));
        }
    }

    fn set_key(&mut self, path: &str, data: &str, version: i64) {
        self.keeper.committed += 1;
        self.keeper.keys.insert(path.to_owned(), Versioned { data: data.to_owned(), version });
    }
}

/// Why a client gets no answer.
enum NoAnswer {
    Refused(Error),
    /// With this error for clients that come now. Those that are waiting already go on trying.
    TurnedAway(Error),
    Hangs,
}

fn failed(node: &Node, stderr: &str) -> Error {
    Error::Exec { node: node.name.clone(), status: "0".into(), stderr: stderr.into() }
}

/// The Keeper process on this node, when it answers at all.
fn process<'a>(state: &'a State, node: &Node) -> Result<&'a KeeperNode> {
    reach(state, node)?;
    let machine = state.find(node.id.as_str()).filter(|m| m.runs(KEEPER_UNIT));
    machine.and_then(|m| m.keeper.as_ref()).filter(|k| k.joined).ok_or_else(|| Error::Exec {
        node: node.name.clone(),
        status: "70".into(),
        stderr: "Connection refused (localhost:9181)".into(),
    })
}

/// What keephouse-keeper asks the new node, and then the member that is to add it. Keeper itself takes any joiner, and
/// then drops the request, keeps two histories apart or loses members.
fn check_joiner(state: &State, via: &Node, member: &Member, joiner: &Node) -> Result<()> {
    let refused = |why: String| Err(Refusal::new("keeper-joiner", why).into());
    let unfit = |why: &str| refused(format!("Keeper on {} cannot join: {why}", joiner.name));
    let Member { id, host, raft_port, .. } = member;
    if joiner.host != *host || joiner.keeper_id != Some(*id) {
        return unfit(&format!("its tags do not say that it is member {id} on {host}"));
    }
    reach(state, joiner)?;
    let machine = state.machine(joiner.id.as_str());
    let Some(keeper) = machine.keeper.as_ref().filter(|_| machine.runs(KEEPER_UNIT)) else {
        // It may still be starting.
        return Err(failed(joiner, "no Keeper runs there"));
    };
    if keeper.joined {
        return unfit("it is part of an ensemble, or was removed from one and not started again since");
    }
    if keeper.committed > 0 {
        return unfit("it was in an ensemble before and would keep the data of that one");
    }
    if !keeper.reconfiguration {
        return unfit("enable_reconfiguration is not true there");
    }
    if keeper.id != *id {
        return unfit(&format!("its server_id is {}, and its tag says {id}", keeper.id));
    }
    let (lists, current) = (&keeper.lists, state.keeper.projected().into_keys().collect::<BTreeSet<_>>());
    if !lists.contains(id) || !current.is_subset(lists) || lists.difference(&current).count() > lists.len() / 2 {
        return unfit(&format!("its raft_configuration lists {lists:?}, and the members are {current:?}"));
    }
    match state.resolve(host) {
        Some(found) if found.id == joiner.id => Ok(()),
        Some(other) if other.keeper.as_ref().is_some_and(|k| k.joined) => {
            refused(format!("{host} leads {} to {}, which is part of an ensemble", via.name, other.id))
        }
        // The name may point there in a moment.
        _ => Err(failed(via, &format!("no Keeper answers at {host}:{raft_port}"))),
    }
}

fn is_member(state: &State, node: &Node, keeper: &KeeperNode) -> bool {
    let member = state.keeper.members.get(&keeper.id);
    member.and_then(|m| state.machine_of(m)).is_some_and(|m| m.id == node.id)
}

/// A client request through this node.
fn connect<'a>(state: &'a State, via: &Node, now: Instant) -> Result<&'a KeeperNode, NoAnswer> {
    let keeper = process(state, via).map_err(NoAnswer::Refused)?;
    if is_member(state, via, keeper) && state.has_quorum() {
        return Ok(keeper);
    }
    let version = state.machine(via.id.as_str()).keeper_version();
    let noticed = state.keeper.leaderless.is_some_and(|since| since + NOTICES <= now);
    if noticed && role(state, via, keeper, version) == MemberRole::Waiting {
        return Err(NoAnswer::TurnedAway(Error::Exec {
            node: via.name.clone(),
            status: "70".into(),
            stderr: "Keeper server rejected the connection during the handshake. (KEEPER_EXCEPTION)".into(),
        }));
    }
    Err(NoAnswer::Hangs)
}

/// What the process says of itself.
fn role(state: &State, node: &Node, keeper: &KeeperNode, version: &str) -> MemberRole {
    let member = is_member(state, node, keeper).then(|| state.keeper.members.get(&keeper.id)).flatten();
    match member {
        _ if !keeper.joined => MemberRole::Waiting,
        Some(m) if !m.votes => MemberRole::Observer,
        Some(m) if state.keeper.leader == Some(m.id) && state.keeper.members.len() > 1 => MemberRole::Leader,
        Some(m) if state.keeper.leader == Some(m.id) => MemberRole::Alone,
        Some(m) if state.keeper.stranded == Some(m.id) && state.keeper.voters().count() <= 2 => {
            if state.keeper.wedged && counts_a_removed_follower(version) {
                MemberRole::Leader
            } else {
                MemberRole::Alone
            }
        }
        // A real leader of more than two still says `leader` for 10 seconds.
        Some(_) if state.keeper.leader.is_none() => MemberRole::Waiting,
        _ => MemberRole::Follower,
    }
}

/// The member that was just removed goes on answering the leader. This version takes it for a
/// follower, so it calls a stuck leader `leader`. 26.3, 26.8, 26.10 and 26.11 do not: see
/// `tests/keeper.rs`.
fn counts_a_removed_follower(version: &str) -> bool {
    version.starts_with("26.12.")
}

/// Whether a process that was a member before, and has not been started again since, aborts when it is
/// added again, however long after its removal: "Trying to commit a ZXID 1 while the next ZXID to
/// commit is 5". It works once it is started again. systemd may do that by itself, the simulator does
/// not. 26.8, 26.10, 26.11 and 26.12 have no such trouble.
fn aborts_when_added_again(version: &str) -> bool {
    version.starts_with("26.3.")
}

impl SimCluster {
    async fn keeper_call<T>(
        &self,
        kind: Kind,
        via: &Node,
        text: String,
        mut effect: impl FnMut(&mut State, Instant) -> Result<T>,
    ) -> Result<T> {
        let call = self.describe(kind, Some(&via.id), text, None);
        let mut waits = false;
        self.call(call, Some(PATIENCE), None, |state, now| match connect(state, via, now) {
            Err(NoAnswer::Refused(error)) => Err(error).into(),
            Err(NoAnswer::TurnedAway(error)) if !waits => Err(error).into(),
            // It answers if the quorum comes back in time.
            Err(_) => {
                waits = true;
                Effect::Wait(POLL)
            }
            Ok(_) => {
                let result = effect(state, now);
                // The next call sees what this one did, without a wait in between.
                state.refresh(now);
                result.into()
            }
        })
        .await
    }

    async fn reconfigure(
        &self,
        kind: Kind,
        via: &Node,
        text: String,
        change: Change,
        check: impl Fn(&State) -> Result<()>,
    ) -> Result<()> {
        self.keeper_call(kind, via, text, |state, now| {
            if process(state, via).is_ok_and(|k| !k.reconfiguration) {
                return Err(failed(via, "Coordination error: Unimplemented"));
            }
            let members = state.keeper.projected();
            let sound = match &change {
                Change::Add(new) => !members.values().any(|m| m.id == new.id || m.host == new.host),
                Change::Remove(id) => members.contains_key(id),
            };
            if !sound {
                return Err(failed(via, "Coordination error: Bad arguments"));
            }
            check(state)?;
            if let Change::Add(new) = &change
                && state.machine_of(new).is_none()
            {
                // Nobody listens there. Keeper says OK, tries once and forgets it.
                return Ok(());
            }
            let after = state.keeper.pending.last().map_or(now, |(at, _)| now.max(*at));
            let at = after + state.timing.keeper_change;
            state.keeper.pending.push((at, change.clone()));
            Ok(())
        })
        .await
    }
}

#[async_trait]
impl KeeperApi for SimCluster {
    async fn members(&self, via: &Node) -> Result<Vec<Member>> {
        let list = |state: &mut State, _| Ok(state.keeper.members.values().cloned().collect());
        self.keeper_call(Kind::KeeperMembers, via, String::new(), list).await
    }

    async fn status(&self, node: &Node) -> Result<MemberStatus> {
        let call = self.describe(Kind::KeeperStatus, Some(&node.id), "", None);
        self.call(call, Some(PATIENCE), None, |state, now| {
            let machine = state.find(node.id.as_str());
            let waits = machine.and_then(|m| m.keeper.as_ref()).filter(|k| k.opens_at.is_some_and(|at| at <= now));
            let keeper = match (process(state, node), waits) {
                (Ok(keeper), _) | (Err(Error::Exec { .. }), Some(keeper)) => keeper.clone(),
                (Err(error), _) => return Err(error).into(),
            };
            let version = state.find(node.id.as_str()).map(|m| m.keeper_version().to_owned()).unwrap_or_default();
            let role = role(state, node, &keeper, &version);
            if state.has_quorum() && state.serving().next().is_some() {
                // ClickHouse writes to Keeper all the time, so the index never stands still.
                state.keeper.committed += 1;
            }
            let last_committed = keeper.committed;
            Ok(MemberStatus {
                // `conf` says no more than `mntr` when there is no leader.
                server_id: (role != MemberRole::Waiting).then_some(keeper.id),
                role,
                last_committed,
                version,
                reconfiguration_enabled: Some(keeper.reconfiguration),
            })
            .into()
        })
        .await
    }

    async fn request_add(&self, via: &Node, member: &Member, joiner: &Node) -> Result<()> {
        let kind = if member.votes { "participant" } else { "learner" };
        let text = format!("server.{}={}:{};{kind}", member.id, member.host, member.raft_port);
        self.reconfigure(Kind::KeeperAdd, via, text, Change::Add(member.clone()), |state| {
            if state.checks_joiners { check_joiner(state, via, member, joiner) } else { Ok(()) }
        })
        .await
    }

    async fn request_remove(&self, via: &Node, id: u32) -> Result<()> {
        self.reconfigure(Kind::KeeperRemove, via, id.to_string(), Change::Remove(id), |_| Ok(())).await
    }

    async fn request_leadership(&self, node: &Node) -> Result<()> {
        self.keeper_call(Kind::KeeperLead, node, String::new(), |state, _| {
            let id = process(state, node)?.id;
            // A member that lags behind does not win the vote, and nobody says so.
            if state.keeper_up().contains(&id) && state.log_of(id) == state.keeper.committed {
                state.keeper.leader = Some(id);
            }
            Ok(())
        })
        .await
    }

    async fn get(&self, via: &Node, path: &str) -> Result<Option<Versioned>> {
        let read = |state: &mut State, _| Ok(state.keeper.keys.get(path).cloned());
        self.keeper_call(Kind::KeeperGet, via, path.into(), read).await
    }

    async fn create(&self, via: &Node, path: &str, data: &str) -> Result<bool> {
        self.keeper_call(Kind::KeeperCreate, via, path.into(), |state, _| {
            if state.keeper.keys.contains_key(path) {
                return Ok(false);
            }
            for (at, _) in path.match_indices('/').filter(|(at, _)| *at > 0) {
                if !state.keeper.keys.contains_key(&path[..at]) {
                    state.set_key(&path[..at], "", 0);
                }
            }
            state.set_key(path, data, 0);
            Ok(true)
        })
        .await
    }

    async fn set(&self, via: &Node, path: &str, data: &str, version: i64) -> Result<bool> {
        self.keeper_call(Kind::KeeperSet, via, path.into(), |state, _| {
            let same = state.keeper.keys.get(path).is_some_and(|key| key.version == version);
            if same {
                state.set_key(path, data, version + 1);
            }
            Ok(same)
        })
        .await
    }

    async fn remove(&self, via: &Node, path: &str, version: i64) -> Result<bool> {
        self.keeper_call(Kind::KeeperDelete, via, path.into(), |state, _| {
            if state.keeper.keys.get(path).is_none_or(|key| key.version != version) {
                return Ok(false);
            }
            let below = format!("{path}/");
            if state.keeper.keys.keys().any(|key| key.starts_with(&below)) {
                return Err(failed(via, "Coordination error: Directory not empty"));
            }
            state.keeper.committed += 1;
            state.keeper.keys.remove(path);
            Ok(true)
        })
        .await
    }
}
