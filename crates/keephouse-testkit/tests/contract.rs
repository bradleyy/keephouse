//! The simulator keeps the contract it is used to check others with, and the contract notices when
//! an implementation does not.

#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::time::Duration;

use async_trait::async_trait;
use futures_util::FutureExt;
use keephouse_core::cloud::{Cloud, LaunchRequest, NameUpdate, Traffic};
use keephouse_core::error::{Error, Refusal, Result};
use keephouse_core::exec::{NodeExec, Output, Script};
use keephouse_core::guard::RemovalPermit;
use keephouse_core::keeper::{Keeper, Member, MemberRole, MemberStatus, Versioned};
use keephouse_core::sql::{Query, Rows, Sql};
use keephouse_core::{ClusterName, Node, NodeId, NodeState, Phase, Topology, tags};
use keephouse_testkit::{SimCluster, contract, permit};
use serde_json::{Value, json};

/// The disk of `s1r1` goes with it, as one does that EC2 made at launch. An operation works on it.
fn sim() -> SimCluster {
    let sim = SimCluster::shape(1, 2).colocated_keepers(1).table("app.events", 2).slow().build();
    sim.with(|s| {
        let machine = s.machine_mut("s1r1");
        machine.disks[0].dies_with_node = true;
        machine.tags.insert("team".into(), "data".into());
        machine.tags.insert(tags::OP_ID.into(), "op-of-s1r1".into());
    });
    sim
}

fn sim_with_local_disks() -> SimCluster {
    SimCluster::shape(1, 2).table("app.events", 2).local_disks().slow().build()
}

fn request(sim: &SimCluster) -> LaunchRequest {
    LaunchRequest {
        like: sim.node("s1r1").id,
        name: "contract-1".into(),
        tags: BTreeMap::from([(tags::HOST.into(), "contract-1.sim".into())]),
        user_data: "#!/bin/sh\n".into(),
        new_data_disk: true,
        image: Some("ami-new".into()),
        idempotency_token: "token-1".into(),
    }
}

/// The members of the ensemble, and a node whose Keeper has not joined it.
async fn ensemble(sim: &SimCluster) -> (Vec<Node>, Node) {
    let names = [(tags::HOST, "k4.sim"), (tags::KEEPER_ID, "4")];
    let request = LaunchRequest {
        like: sim.node("k1").id,
        name: "k4".into(),
        tags: names.map(|(k, v)| (k.to_owned(), v.to_owned())).into(),
        idempotency_token: "k4".into(),
        ..request(sim)
    };
    let joiner = sim.launch(&request).await.unwrap();
    sim.point_name("k4.sim", &joiner.id).await.unwrap();
    let joiner = sim.wait_ready(&joiner.id, Duration::from_secs(300)).await.unwrap();
    (["k1", "k2", "k3"].map(|name| sim.node(name)).into(), joiner)
}

#[tokio::test(start_paused = true)]
async fn the_simulator_keeps_the_cloud_contract() {
    let sim = sim();
    contract::cloud::all(&sim, &ClusterName::new("sim"), &request(&sim)).await;
    let same_image = LaunchRequest { name: "contract-2".into(), image: None, ..request(&sim) };
    let same_image = LaunchRequest { idempotency_token: "token-2".into(), ..same_image };
    contract::cloud::all(&sim, &ClusterName::new("sim"), &same_image).await;
    let sim = sim_with_local_disks();
    contract::cloud::all(&sim, &ClusterName::new("sim"), &request(&sim)).await;
}

/// s1r2 is in traffic, and its load balancer has a problem with it.
fn half_registered() -> SimCluster {
    let sim = sim();
    sim.with(|s| s.machine_mut("s1r2").traffic_problem = Some("not in the target group for HTTPS".into()));
    sim
}

fn without_a_load_balancer() -> SimCluster {
    let sim = sim();
    sim.with(|s| s.has_load_balancer = false);
    sim
}

/// Only k1 still runs.
fn without_a_leader() -> SimCluster {
    let sim = SimCluster::shape(1, 2).slow().build();
    sim.with(|s| ["k2", "k3"].map(|name| s.stop_machine(name)));
    sim
}

#[tokio::test(start_paused = true)]
async fn the_simulator_keeps_the_traffic_contract() {
    let sim = half_registered();
    contract::cloud::a_half_registered_node_is_neither_in_nor_out(&sim, &sim.node("s1r2")).await;
    let sim = self::sim();
    contract::cloud::a_node_whose_clients_stay_is_draining(&sim, &sim.node("s1r2")).await;
    let sim = without_a_load_balancer();
    contract::cloud::all_without_a_load_balancer(&sim, &ClusterName::new("sim"), &request(&sim)).await;
}

/// Whoever runs the wrong suite hears of it. The other way round, a provider that forgot its load balancers would pass.
#[tokio::test(start_paused = true)]
async fn the_suite_must_fit_the_cluster() {
    let name = ClusterName::new("sim");
    let sim = without_a_load_balancer();
    let request = request(&sim);
    let all = contract::cloud::all(&sim, &name, &request);
    let panic = std::panic::AssertUnwindSafe(all).catch_unwind().await.unwrap_err();
    assert!(panic.downcast_ref::<String>().unwrap().contains("all_without_a_load_balancer"));
    let sim = self::sim();
    let all = contract::cloud::all_without_a_load_balancer(&sim, &name, &request);
    assert!(std::panic::AssertUnwindSafe(all).catch_unwind().await.is_err());
}

#[tokio::test(start_paused = true)]
async fn the_simulator_keeps_the_keeper_contract() {
    for version in ["26.3.84.3", "26.8.74.6", "26.12.5.12"] {
        let sim = SimCluster::shape(1, 2).version(version).slow().build();
        let (nodes, joiner) = ensemble(&sim).await;
        contract::keeper::all(&sim, &nodes).await;
        contract::keeper::membership(&sim, &nodes, &joiner).await;
        assert_eq!(sim.with(|s| (s.keeper.members.len(), s.keeper.lost_writes)), (3, false));
        for node in &nodes {
            sim.with(|s| s.stop_machine(node.id.as_str()));
        }
        contract::keeper::a_member_without_a_leader_waits(&sim, &joiner).await;
    }
}

#[tokio::test(start_paused = true)]
async fn the_simulator_keeps_the_exec_contract() {
    let sim = sim();
    contract::exec::all(&sim, &sim.node("s1r1")).await;
}

#[tokio::test(start_paused = true)]
async fn the_simulator_keeps_the_sql_contract() {
    let sim = sim();
    contract::sql::all(&sim, &sim.node("s1r1")).await;
}

/// A provider need not run secret statements, if it says so.
#[tokio::test(start_paused = true)]
async fn a_provider_may_refuse_secrets() {
    let broken = Broken(sim(), Bug::RefusesSecrets);
    contract::sql::all(&broken, &broken.0.node("s1r1")).await;
}

/// One way to break a promise.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Bug {
    IgnoresToken,
    LaunchesWithoutTags,
    ReturnsTheModel,
    ShowsOtherClusters,
    MixesClusters,
    NamesTheWrongCluster,
    MislabelsTheNewMachine,
    SecondLaunchGivesAnotherId,
    LosesTags,
    ReadyTooEarly,
    IgnoresStalePermit,
    IgnoresPermitCluster,
    TerminatesNothing,
    TerminatesTheOther,
    UnknownIsFine,
    SecondAttachFails,
    SecondDetachFails,
    SecondWaitFails,
    FirstWaitShowsPending,
    SecondWaitShowsPending,
    ReadyIsAnotherMachine,
    WaitsForUnknownMachine,
    SecondTerminateFails,
    IgnoresImage,
    ForgetsTagsOfTheOther,
    LosesRoles,
    LaunchesTwin,
    SetsNoTags,
    TagsUnknownMachine,
    AttachesUnknownMachine,
    DetachesUnknownMachine,
    LaunchesLikeUnknownMachine,
    AlwaysInTraffic,
    MissingMachineIsVague,
    ForgetsPhase,
    ForgetsHost,
    ListsNoDisks,
    AddsDiskAnyway,
    ErasesLocalDisk,
    SecondStopFails,
    PullsDiskFromRunningMachine,
    SecondDiskDetachFails,
    StealsDisk,
    DiskDiesWithNode,
    BlocksEveryCopy,
    SecondNameFails,
    CopiesOperationTags,
    EmptyTagIsAnOperation,
    NewDiskIsCopied,
    NewDiskIsOld,
    MovedDiskLooksNew,
    TerminatedIsOut,
    OwnDiskIsLeftToDie,
    TokenHidesOtherSettings,
    TokenOfTheDeadLaunches,

    ForgetsLoadBalancers,
    DrainingIsServing,
    DrainingIsOut,
    CutDetachIsDone,
    CutDetachIsForgotten,
    HalfIsServing,
    HalfIsOut,
    HalfWithoutReason,
    AttachIgnoresHealth,
    DetachIgnoresHalf,
    MissingBalancerIsOut,
    MissingBalancerIsServing,
    MissingBalancerIsAnError,

    KeeperErrorIsOk,
    NoAnswerIsNoKey,
    CreateOverwrites,
    SetIgnoresVersion,
    SetCreates,
    RemoveIgnoresVersion,
    VersionsStartAtOne,
    ManglesData,
    MembersWithoutHosts,
    EveryoneLeads,
    NothingCommitted,
    IgnoresLeadership,
    IgnoresAdd,
    IgnoresRemoval,
    AnswersForRemovedMember,
    DeafMemberJoins,
    SaysAnotherId,
    AddsUnfitJoiners,
    WaitingIsFollower,
    WaitingIsAnError,
    NoLeaderIsNoKey,

    StatusIsError,
    MixesStreams,
    NotRoot,
    KeepsExitStatusForItself,
    FillsInBraces,
    JoinsLines,
    CutsSilently,
    HangsForever,
    TextFilesOnly,
    IgnoresMode,
    IgnoresOwner,
    WritesInPlace,
    LeavesTemporaryFile,
    CutsStderrSilently,
    AlwaysSaysItWasCut,
    RunsTwice,
    GivesUpWithoutSending,
    CutsLargeFiles,
    BreaksOddPaths,
    WritesToUnknownNode,
    TimeoutIsNotSent,
    HasNoBash,
    HasATerminal,
    WantsParentFolders,

    QueryIsNotReadOnly,
    ParametersNotEscaped,
    FloatIntegers,
    StringIntegers,
    DropsSettings,
    HidesErrors,
    ErrorWithoutCode,
    LateErrorIsRows,
    DropsRows,
    UnsetParameterIsEmpty,
    ForgetsColumns,
    MakesUpColumnNames,
    SortsColumnNames,
    HidesTheCause,
    NamesTheHost,
    ChangesUnknownNode,
    ErrorIsNotSent,
    LeaksSecrets,
    LeaksComputedSecrets,
    LeaksSecretParameters,
    VagueAboutSecrets,
    LosesSecretAnswers,
    /// This one is allowed.
    RefusesSecrets,
}

struct Broken(SimCluster, Bug);

impl Broken {
    fn unknown(&self, id: &NodeId) -> bool {
        self.0.with(|s| s.find(id.as_str()).is_none())
    }
}

#[async_trait]
impl Cloud for Broken {
    async fn topology(&self, cluster: &ClusterName) -> Result<Topology> {
        let mut topology = self.0.topology(cluster).await?;
        let other = ClusterName::new("other");
        match self.1 {
            Bug::ShowsOtherClusters => topology.nodes = self.0.topology(&ClusterName::new("sim")).await?.nodes,
            Bug::MixesClusters if cluster.as_str() == "sim" => {
                topology.nodes.push(Node { cluster: other, ..self.0.node("s1r2") })
            }
            Bug::NamesTheWrongCluster => topology.cluster = other,
            Bug::MislabelsTheNewMachine => {
                topology.nodes.iter_mut().filter(|n| n.name == "contract-1").for_each(|n| n.cluster = other.clone());
            }
            _ => {}
        }
        for node in &mut topology.nodes {
            match self.1 {
                Bug::ForgetsPhase => node.phase = Phase::Active,
                Bug::ForgetsHost => node.host = "s1r1.sim".into(),
                Bug::EmptyTagIsAnOperation if node.tags.contains_key(tags::OP_ID) => {
                    node.operation.get_or_insert_default();
                }
                _ => {}
            }
            if self.1 == Bug::MovedDiskLooksNew && node.name != "contract-1" {
                node.data_disks.iter_mut().flatten().for_each(|disk| disk.from_snapshot = None);
            }
        }
        Ok(topology)
    }
    async fn mirror_blockers(&self, id: &NodeId) -> Result<Vec<Refusal>> {
        let mut blockers = self.0.mirror_blockers(id).await?;
        if self.1 == Bug::BlocksEveryCopy {
            blockers.push(Refusal::new("elastic-ip", "it has an Elastic IP"));
        }
        Ok(blockers)
    }
    async fn launch(&self, request: &LaunchRequest) -> Result<Node> {
        let mut request = request.clone();
        let earlier = self.0.with(|s| {
            let same = |r: &LaunchRequest| r.idempotency_token == request.idempotency_token;
            s.machines.iter().find(|m| m.request.as_ref().is_some_and(same)).map(|m| (m.is_live(), m.node()))
        });
        match (self.1, earlier) {
            (Bug::TokenHidesOtherSettings, Some((_, node))) => return Ok(node),
            (Bug::TokenOfTheDeadLaunches, Some((false, _))) => request.idempotency_token += "-again",
            _ => {}
        }
        match self.1 {
            Bug::IgnoresToken => {
                request.idempotency_token = format!("{}", self.0.with(|s| s.machines.len()));
            }
            Bug::LaunchesWithoutTags => request.tags.clear(),
            Bug::AddsDiskAnyway => request.new_data_disk = true,
            Bug::ReturnsTheModel => return Ok(self.0.node(request.like.as_str())),
            Bug::IgnoresImage => request.image = None,
            Bug::UnknownIsFine | Bug::LaunchesLikeUnknownMachine
                if self.0.with(|s| s.find(request.like.as_str()).is_none()) =>
            {
                return Ok(self.0.node("s1r1"));
            }
            _ => {}
        }
        let machines = self.0.with(|s| s.machines.len());
        let mut node = self.0.launch(&request).await?;
        self.0.with(|s| {
            let tags = s.machine(request.like.as_str()).tags.clone();
            let like: Vec<_> = tags.keys().cloned().collect();
            let machine = s.machine_mut(node.id.as_str());
            match self.1 {
                Bug::CopiesOperationTags => {
                    machine.tags.extend(tags.into_iter().filter(|(key, _)| key.starts_with(tags::OP_PREFIX)));
                }
                Bug::LosesRoles => drop(machine.tags.insert("keephouse:roles".into(), "server".into())),
                Bug::ForgetsTagsOfTheOther => {
                    machine.tags.retain(|k, _| k.contains(':') || !like.contains(k) || k == "Name")
                }
                _ => {}
            }
        });
        if self.1 == Bug::SecondLaunchGivesAnotherId && self.0.with(|s| s.machines.len()) == machines {
            node.id = NodeId::new("i-9999");
        }
        if self.1 == Bug::LaunchesTwin {
            request.idempotency_token += "-twin";
            self.0.launch(&request).await?;
        }
        Ok(node)
    }
    async fn wait_ready(&self, id: &NodeId, timeout: Duration) -> Result<Node> {
        if self.1 == Bug::ReadyTooEarly && self.0.with(|s| s.find(id.as_str()).is_some()) {
            return Ok(self.0.node(id.as_str()));
        }
        let runs = self.0.with(|s| s.find(id.as_str()).is_some_and(|m| m.state == NodeState::Running));
        match self.1 {
            Bug::SecondWaitFails if runs => Err(Error::Config("nothing to wait for".into())),
            Bug::SecondWaitShowsPending if runs => Ok(Node { state: NodeState::Pending, ..self.0.node(id.as_str()) }),
            Bug::FirstWaitShowsPending if !runs => {
                let ready = self.0.wait_ready(id, timeout).await?;
                Ok(Node { state: NodeState::Pending, ..ready })
            }
            Bug::ReadyIsAnotherMachine if !self.unknown(id) => Ok(self.0.node("s1r2")),
            Bug::WaitsForUnknownMachine if self.unknown(id) => Ok(self.0.node("s1r2")),
            Bug::ListsNoDisks => Ok(Node { data_disks: Some(vec![]), ..self.0.wait_ready(id, timeout).await? }),
            _ => {
                let mut ready = self.0.wait_ready(id, timeout).await?;
                for disk in ready.data_disks.iter_mut().flatten() {
                    match self.1 {
                        Bug::NewDiskIsCopied => disk.from_snapshot = Some(true),
                        Bug::NewDiskIsOld => disk.created_at = Some(jiff::Timestamp::UNIX_EPOCH),
                        _ => {}
                    }
                }
                Ok(ready)
            }
        }
    }
    async fn set_tags(&self, id: &NodeId, tags: &BTreeMap<String, String>) -> Result<()> {
        if self.1 == Bug::LosesTags && !self.unknown(id) {
            self.0.with(|s| s.machine_mut(id.as_str()).tags.remove("keephouse-contract"));
        }
        if self.1 == Bug::SetsNoTags && !self.unknown(id) || self.1 == Bug::TagsUnknownMachine && self.unknown(id) {
            return Ok(());
        }
        self.0.set_tags(id, tags).await
    }
    async fn traffic(&self, id: &NodeId) -> Result<Traffic> {
        let result = self.0.traffic(id).await;
        if self.1 == Bug::TerminatedIsOut && !self.unknown(id) && result.is_err() {
            return Ok(Traffic::Out);
        }
        Ok(match (self.1, result?) {
            (Bug::AlwaysInTraffic, _) => Traffic::Serving,
            (Bug::ForgetsLoadBalancers, _) => Traffic::NoLoadBalancer,
            (Bug::DrainingIsServing, Traffic::Draining) => Traffic::Serving,
            (Bug::DrainingIsOut, Traffic::Draining) => Traffic::Out,
            (Bug::HalfIsServing, Traffic::Registered(_)) => Traffic::Serving,
            (Bug::HalfIsOut, Traffic::Registered(_)) => Traffic::Out,
            (Bug::HalfWithoutReason, Traffic::Registered(_)) => Traffic::Registered(String::new()),
            (Bug::MissingBalancerIsOut, Traffic::NoLoadBalancer) => Traffic::Out,
            (Bug::MissingBalancerIsServing, Traffic::NoLoadBalancer) => Traffic::Serving,
            (_, traffic) => traffic,
        })
    }
    async fn detach_traffic(&self, id: &NodeId, timeout: Duration) -> Result<()> {
        if self.1 == Bug::DetachesUnknownMachine && self.unknown(id) {
            return Ok(());
        }
        if self.1 == Bug::SecondDetachFails && self.0.with(|s| s.find(id.as_str()).is_some_and(|m| !m.in_traffic)) {
            return Err(Error::Config("already detached".into()));
        }
        let before = self.0.traffic(id).await;
        match (self.1, &before) {
            (Bug::CutDetachIsForgotten, Ok(Traffic::Draining)) => return Ok(()),
            (Bug::DetachIgnoresHalf, Ok(Traffic::Registered(_))) => return Ok(()),
            (Bug::MissingBalancerIsAnError, Ok(Traffic::NoLoadBalancer)) => {
                return Err(Error::Config("no load balancer".into()));
            }
            _ => {}
        }
        let result = self.0.detach_traffic(id, timeout).await;
        if self.1 == Bug::CutDetachIsDone && matches!(result, Err(Error::Timeout { .. })) {
            return Ok(());
        }
        match result {
            Err(Error::NotFound(what)) if self.1 == Bug::MissingMachineIsVague => Err(Error::Config(what)),
            result => result,
        }
    }
    async fn attach_traffic(&self, id: &NodeId, timeout: Duration) -> Result<()> {
        if self.1 == Bug::AttachesUnknownMachine && self.unknown(id) {
            return Ok(());
        }
        if self.1 == Bug::SecondAttachFails && self.0.with(|s| s.find(id.as_str()).is_some_and(|m| m.in_traffic)) {
            return Err(Error::Config("already attached".into()));
        }
        let result = self.0.attach_traffic(id, timeout).await;
        if self.1 == Bug::AttachIgnoresHealth && !self.unknown(id) { Ok(()) } else { result }
    }
    async fn point_name(&self, host: &str, id: &NodeId) -> Result<NameUpdate> {
        if self.1 == Bug::SecondNameFails && self.0.with(|s| s.resolve(host).is_some_and(|m| m.id == *id)) {
            return Err(Error::Config("the name is there already".into()));
        }
        self.0.point_name(host, id).await
    }
    async fn stop(&self, id: &NodeId, timeout: Duration) -> Result<()> {
        let known = self.0.with(|s| s.find(id.as_str()).map(|m| m.state));
        match self.1 {
            Bug::ErasesLocalDisk if known.is_some() => {
                self.0.with(|s| s.stop_machine(id.as_str()));
                Ok(())
            }
            Bug::SecondStopFails if known == Some(NodeState::Stopped) => Err(Error::Config("not running".into())),
            _ => self.0.stop(id, timeout).await,
        }
    }
    async fn detach_disk(&self, id: &NodeId, disk: &str, timeout: Duration) -> Result<()> {
        let running = self.0.with(|s| s.find(id.as_str()).is_some_and(|m| m.state == NodeState::Running));
        let user = self.0.with(|s| s.disk(disk).and_then(|(_, user)| user).map(|m| m.id.clone()));
        match self.1 {
            Bug::PullsDiskFromRunningMachine if running => return Ok(()),
            Bug::SecondDiskDetachFails if user.is_none() => return Err(Error::Config("not attached".into())),
            _ => {}
        }
        self.0.detach_disk(id, disk, timeout).await
    }
    async fn attach_disk(&self, id: &NodeId, disk: &str, timeout: Duration) -> Result<()> {
        let user = self.0.with(|s| s.disk(disk).and_then(|(_, user)| user).map(|m| (m.id.clone(), m.state)));
        match (self.1, user) {
            (Bug::StealsDisk, Some((from, NodeState::Stopped))) => {
                self.0.detach_disk(&from, disk, timeout).await?;
                self.0.attach_disk(id, disk, timeout).await
            }
            (Bug::OwnDiskIsLeftToDie, Some((holder, _))) if holder == *id => Ok(()),
            (Bug::DiskDiesWithNode, _) => {
                self.0.attach_disk(id, disk, timeout).await?;
                self.0.with(|s| s.machine_mut(id.as_str()).disks[0].dies_with_node = true);
                Ok(())
            }
            _ => self.0.attach_disk(id, disk, timeout).await,
        }
    }
    async fn terminate(&self, given: RemovalPermit) -> Result<()> {
        let node = given.node().clone();
        // A permit can be tried only by using it up, so these look at the refusal and go on anyway.
        let anew = async || self.0.terminate(permit(&self.0.node(node.as_str()))).await;
        let refused = |result: &Result<()>, rule: &str| matches!(result, Err(Error::Refused(refusals)) if refusals.iter().any(|r| r.rule == rule));
        if self.1 == Bug::TerminatesNothing && given.cluster().as_str() == "sim" {
            return given.redeem().map(drop).map_err(Into::into);
        }
        let done = self.0.terminate(given).await;
        match self.1 {
            Bug::IgnoresStalePermit if refused(&done, "stale-observation") => anew().await,
            Bug::IgnoresPermitCluster if refused(&done, "wrong-cluster") => anew().await,
            Bug::SecondTerminateFails if matches!(done, Err(Error::NotFound(_))) => {
                Err(Error::Config("already gone".into()))
            }
            Bug::TerminatesTheOther if done.is_ok() => {
                self.0.with(|s| s.terminate_machine("s1r1"));
                done
            }
            _ => done,
        }
    }
}

#[async_trait]
impl Keeper for Broken {
    async fn members(&self, via: &Node) -> Result<Vec<Member>> {
        let mut members = self.0.members(via).await?;
        if self.1 == Bug::MembersWithoutHosts {
            members.iter_mut().for_each(|m| m.host = "localhost".into());
        }
        Ok(members)
    }
    async fn status(&self, node: &Node) -> Result<MemberStatus> {
        let mut status = self.0.status(node).await?;
        if self.1 == Bug::EveryoneLeads {
            status.role = MemberRole::Leader;
        }
        match self.1 {
            Bug::NothingCommitted => status.last_committed = 0,
            Bug::SaysAnotherId => status.server_id = status.server_id.map(|id| id + 1),
            Bug::WaitingIsFollower if status.role == MemberRole::Waiting => status.role = MemberRole::Follower,
            Bug::WaitingIsAnError if status.role == MemberRole::Waiting => {
                return Err(Error::Config("not currently serving requests".into()));
            }
            _ => {}
        }
        Ok(status)
    }
    async fn request_add(&self, via: &Node, member: &Member, joiner: &Node) -> Result<()> {
        if self.1 == Bug::IgnoresAdd && member.id == 4 {
            return Ok(());
        }
        self.0.with(|s| s.checks_joiners = self.1 != Bug::AddsUnfitJoiners);
        let result = self.0.request_add(via, member, joiner).await;
        if self.1 == Bug::DeafMemberJoins && self.unknown(&joiner.id) {
            self.0.with(|s| s.keeper.members.insert(member.id, member.clone()));
        }
        if self.1 == Bug::KeeperErrorIsOk { Ok(()) } else { result }
    }
    async fn request_remove(&self, via: &Node, id: u32) -> Result<()> {
        if self.1 == Bug::IgnoresRemoval && id < 9 && via.keeper_id != Some(id) {
            return Ok(());
        }
        self.0.request_remove(via, id).await
    }
    async fn request_leadership(&self, node: &Node) -> Result<()> {
        if self.1 == Bug::IgnoresLeadership { Ok(()) } else { self.0.request_leadership(node).await }
    }
    async fn get(&self, via: &Node, path: &str) -> Result<Option<Versioned>> {
        let result = self.0.get(via, path).await;
        let found = match self.1 {
            Bug::NoAnswerIsNoKey if matches!(result, Err(Error::NotSent { .. })) => return Ok(None),
            Bug::NoLeaderIsNoKey if self.0.with(|s| !s.has_quorum()) => return Ok(None),
            Bug::AnswersForRemovedMember if matches!(result, Err(Error::Timeout { .. })) => return Ok(None),
            _ => result?,
        };
        Ok(found.map(|mut key| {
            match self.1 {
                Bug::VersionsStartAtOne => key.version += 1,
                Bug::ManglesData => key.data = key.data.trim().to_owned(),
                _ => {}
            }
            key
        }))
    }
    async fn create(&self, via: &Node, path: &str, data: &str) -> Result<bool> {
        let created = self.0.create(via, path, data).await?;
        if self.1 == Bug::CreateOverwrites && !created {
            self.0.with(|s| s.keeper.keys.get_mut(path).unwrap().data = data.into());
        }
        Ok(created)
    }
    async fn set(&self, via: &Node, path: &str, data: &str, version: i64) -> Result<bool> {
        let done = self.0.set(via, path, data, version).await?;
        let now = self.0.with(|s| s.keeper.keys.get(path).map(|key| key.version));
        match (self.1, now) {
            (Bug::SetIgnoresVersion, Some(now)) if !done => self.0.set(via, path, data, now).await,
            (Bug::SetCreates, None) => self.0.create(via, path, data).await,
            _ => Ok(done),
        }
    }
    async fn remove(&self, via: &Node, path: &str, version: i64) -> Result<bool> {
        let done = self.0.remove(via, path, version).await?;
        let now = self.0.with(|s| s.keeper.keys.get(path).map(|key| key.version));
        match (self.1, now) {
            (Bug::RemoveIgnoresVersion, Some(now)) if !done => self.0.remove(via, path, now).await,
            _ => Ok(done),
        }
    }
}

#[async_trait]
impl NodeExec for Broken {
    async fn run(&self, node: &Node, script: &Script) -> Result<Output> {
        let mut script = script.clone();
        match self.1 {
            Bug::FillsInBraces => script.body = script.body.replace("{{ global:DATE }}", "2026-12-23"),
            Bug::JoinsLines => script.body = script.body.replace("\n\n", " "),
            Bug::HangsForever if script.body.contains("sleep") => std::future::pending().await,
            Bug::GivesUpWithoutSending if script.body.contains("sleep") => {
                return Err(Error::Timeout { what: script.label, after: script.timeout });
            }
            Bug::RunsTwice => drop(self.0.run(node, &script).await),
            Bug::UnknownIsFine if self.0.with(|s| s.find(node.id.as_str()).is_none()) => {
                return Ok(Output {
                    status: 255,
                    stdout: String::new(),
                    stderr: "no such node".into(),
                    truncated: false,
                });
            }
            _ => {}
        }
        let result = self.0.run(node, &script).await;
        let mut output = if self.1 == Bug::TimeoutIsNotSent { not_sent(result, &node.name)? } else { result? };
        match self.1 {
            Bug::HasNoBash if script.body.starts_with("[[") => output.status = 127,
            Bug::HasATerminal if script.body.contains("/dev/tty") => output.status = 0,
            Bug::StatusIsError if output.status != 0 => {
                return Err(Error::Exec { node: node.name.clone(), status: "3".into(), stderr: output.stderr });
            }
            Bug::KeepsExitStatusForItself if output.status == 194 => output.status = 0,
            Bug::AlwaysSaysItWasCut => output.truncated = true,
            Bug::MixesStreams => output.stdout.push_str(&output.stderr),
            Bug::NotRoot if script.body == "id -u" => output.stdout = "1000\n".into(),
            Bug::CutsSilently if !output.stdout.is_empty() => output.truncated = false,
            Bug::CutsStderrSilently if !output.stderr.is_empty() => output.truncated = false,
            _ => {}
        }
        Ok(output)
    }
    async fn put_file(&self, node: &Node, path: &str, contents: &[u8], mode: u32, owner: &str) -> Result<()> {
        let old = self.0.with(|s| s.find(node.id.as_str()).and_then(|m| m.files.get(path).cloned()));
        let (mut contents, mut mode, mut owner) = (contents.to_vec(), mode, owner.to_owned());
        match self.1 {
            Bug::TextFilesOnly => contents = String::from_utf8_lossy(&contents).into_owned().into_bytes(),
            Bug::IgnoresMode => mode = old.as_ref().map_or(mode, |f| f.mode),
            Bug::IgnoresOwner => owner = "root:root".into(),
            Bug::WritesToUnknownNode if self.unknown(&node.id) => return Ok(()),
            Bug::WantsParentFolders if path.contains("/new/") => {
                return Err(Error::Config("No such file or directory".into()));
            }
            Bug::BreaksOddPaths if path.contains(' ') => {
                return self.0.put_file(node, path.split(' ').next().unwrap(), &contents, mode, &owner).await;
            }
            Bug::CutsLargeFiles if contents.len() > 60_000 => {
                self.0.put_file(node, path, &contents[..60_000], mode, &owner).await?;
                return Err(Error::Exec { node: node.name.clone(), status: "lost".into(), stderr: String::new() });
            }
            Bug::LeavesTemporaryFile => {
                self.0.put_file(node, &format!("{path}.tmp"), &contents, mode, &owner).await?;
            }
            _ => {}
        }
        self.0.put_file(node, path, &contents, mode, &owner).await?;
        if self.1 == Bug::WritesInPlace {
            // Every other name of the same file changes with it.
            self.0.with(|s| {
                for file in s.machine_mut(node.id.as_str()).files.values_mut().filter(|f| Some(&**f) == old.as_ref()) {
                    file.contents.clone_from(&contents);
                }
            });
        }
        Ok(())
    }
}

#[async_trait]
impl Sql for Broken {
    async fn query(&self, node: &Node, query: &Query) -> Result<Rows> {
        let mut query = query.clone();
        match self.1 {
            Bug::QueryIsNotReadOnly if query.sql.starts_with("CREATE") => {
                return self.0.execute(node, &query).await.map(|()| Rows::default());
            }
            Bug::ParametersNotEscaped => {
                query.params.values_mut().for_each(|v| *v = v.replace("\\n", "\n").replace("\\\\", "\\"));
            }
            Bug::DropsSettings => {
                query.settings = BTreeMap::from([("max_block_size".into(), "65409".into())]);
            }
            Bug::HangsForever if query.sql.contains("sleep") => std::future::pending().await,
            Bug::UnknownIsFine if self.0.with(|s| s.find(node.id.as_str()).is_none()) => return Ok(Rows::default()),
            Bug::LateErrorIsRows if query.sql.contains("throwIf") => return Ok(Rows::default()),
            Bug::UnsetParameterIsEmpty if query.sql.contains("{v:String}") => {
                query.params.entry("v".into()).or_default();
            }
            Bug::LosesSecretAnswers if query.secret => return Ok(Rows::default()),
            _ => {}
        }
        let mut result = self.careless(node, &query, self.0.query(node, &query).await, false).await;
        if self.1 == Bug::TimeoutIsNotSent {
            result = not_sent(result, &node.name);
        }
        if let Err(Error::Sql { code, node, message }) = &mut result {
            match self.1 {
                Bug::ErrorWithoutCode => *code = None,
                Bug::HidesTheCause => *message = "the query failed".into(),
                Bug::NamesTheHost => *node = "10.0.0.1".into(),
                Bug::ErrorIsNotSent => return Err(Error::NotSent { node: node.clone(), message: message.clone() }),
                _ => {}
            }
        }
        let mut rows = result?;
        match self.1 {
            Bug::FloatIntegers | Bug::StringIntegers => {
                let bend = |n: u64| if self.1 == Bug::FloatIntegers { json!(n as f64) } else { json!(n.to_string()) };
                for value in rows.rows.iter_mut().flatten().filter(|v| v.as_u64().is_some_and(|n| n > 1 << 32)) {
                    *value = value.as_u64().map_or(Value::Null, bend);
                }
            }
            Bug::DropsRows => rows.rows.truncate(65_536),
            Bug::ForgetsColumns if rows.rows.is_empty() => rows.columns.clear(),
            Bug::MakesUpColumnNames if !rows.rows.is_empty() => rows.columns.fill("column".into()),
            // As a JSON object without an order does.
            Bug::SortsColumnNames => rows.columns.sort(),
            _ => {}
        }
        Ok(rows)
    }
    async fn execute(&self, node: &Node, query: &Query) -> Result<()> {
        if self.1 == Bug::ChangesUnknownNode && self.unknown(&node.id) {
            return Ok(());
        }
        let result = self.0.execute(node, query).await.map(|()| Rows::default());
        let result = self.careless(node, query, result, true).await.map(drop);
        if self.1 == Bug::HidesErrors && !self.unknown(&node.id) { Ok(()) } else { result }
    }
}

/// A provider that takes every timeout for a call that never left.
fn not_sent<T>(result: Result<T>, node: &str) -> Result<T> {
    result.map_err(|error| match error {
        Error::Timeout { what, .. } => Error::NotSent { node: node.to_owned(), message: what },
        error => error,
    })
}

impl Broken {
    /// What a provider makes of a secret statement when it takes too little care.
    async fn careless(&self, node: &Node, query: &Query, result: Result<Rows>, change: bool) -> Result<Rows> {
        if !query.secret {
            return result;
        }
        let open = Query { secret: false, ..query.clone() };
        let open = async || {
            if change { self.0.execute(node, &open).await.map(drop) } else { self.0.query(node, &open).await.map(drop) }
        };
        match self.1 {
            Bug::RefusesSecrets => {
                Err(Refusal::new("secret-in-transit", "this provider keeps a history of its commands").into())
            }
            Bug::VagueAboutSecrets if result.is_err() => Err(Error::Config("a secret statement failed".into())),
            Bug::LeaksSecrets => open().await.and(result),
            // It takes out what the statement has between quotes, or what the parameters hold, and not the other.
            Bug::LeaksComputedSecrets | Bug::LeaksSecretParameters => match open().await {
                Err(Error::Sql { node, code, mut message }) => {
                    if self.1 == Bug::LeaksComputedSecrets {
                        query.params.values().for_each(|value| message = message.replace(value, "***"));
                    }
                    for literal in query.sql.split('\'').skip(1).step_by(2) {
                        message = message.replace(literal, "***");
                    }
                    Err(Error::Sql { node, code, message })
                }
                _ => result,
            },
            _ => result,
        }
    }
}

/// Which suite notices the bug, if any.
async fn caught(bug: Bug) -> Vec<&'static str> {
    async fn fails(suite: impl Future<Output = ()>) -> bool {
        std::panic::AssertUnwindSafe(suite).catch_unwind().await.is_err()
    }
    let mut caught = Vec::new();
    let broken = Broken(sim(), bug);
    let (cluster, node) = (ClusterName::new("sim"), broken.0.node("s1r2"));
    if fails(contract::exec::all(&broken, &node)).await {
        caught.push("exec");
    }
    if fails(contract::sql::all(&broken, &node)).await {
        caught.push("sql");
    }
    let broken = Broken(SimCluster::shape(1, 2).slow().build(), bug);
    let (nodes, joiner) = ensemble(&broken.0).await;
    let keeper = async {
        contract::keeper::all(&broken, &nodes).await;
        contract::keeper::membership(&broken, &nodes, &joiner).await;
    };
    if fails(keeper).await {
        caught.push("keeper");
    }
    let broken = Broken(without_a_leader(), bug);
    if fails(contract::keeper::a_member_without_a_leader_waits(&broken, &broken.0.node("k1"))).await {
        caught.push("no leader");
    }
    let local = Broken(sim_with_local_disks(), bug);
    let mut cloud = false;
    for broken in [Broken(sim(), bug), local] {
        cloud |= fails(contract::cloud::all(&broken, &cluster, &request(&broken.0))).await;
    }
    if cloud {
        caught.push("cloud");
    }
    let broken = Broken(half_registered(), bug);
    if fails(contract::cloud::a_half_registered_node_is_neither_in_nor_out(&broken, &node)).await {
        caught.push("half");
    }
    let broken = Broken(sim(), bug);
    if fails(contract::cloud::a_node_whose_clients_stay_is_draining(&broken, &node)).await {
        caught.push("draining");
    }
    let broken = Broken(without_a_load_balancer(), bug);
    if fails(contract::cloud::without_a_load_balancer_there_is_nothing_to_switch(&broken, &node)).await {
        caught.push("no balancer");
    }
    caught
}

#[tokio::test(start_paused = true)]
async fn the_contract_notices_every_bug() {
    use Bug::*;
    let mut wrong = Vec::new();
    for (bugs, suites) in [
        (
            &[
                IgnoresToken,
                LaunchesWithoutTags,
                ReturnsTheModel,
                ShowsOtherClusters,
                MixesClusters,
                NamesTheWrongCluster,
                MislabelsTheNewMachine,
                SecondLaunchGivesAnotherId,
                LosesTags,
                ReadyTooEarly,
                IgnoresStalePermit,
                IgnoresPermitCluster,
                TerminatesNothing,
                TerminatesTheOther,
                SecondDetachFails,
                SecondWaitFails,
                FirstWaitShowsPending,
                SecondWaitShowsPending,
                ReadyIsAnotherMachine,
                WaitsForUnknownMachine,
                SecondTerminateFails,
                IgnoresImage,
                ForgetsTagsOfTheOther,
                LosesRoles,
                LaunchesTwin,
                SetsNoTags,
                TagsUnknownMachine,
                AttachesUnknownMachine,
                DetachesUnknownMachine,
                LaunchesLikeUnknownMachine,
                MissingMachineIsVague,
                ForgetsPhase,
                ForgetsHost,
                ListsNoDisks,
                AddsDiskAnyway,
                ErasesLocalDisk,
                SecondStopFails,
                PullsDiskFromRunningMachine,
                SecondDiskDetachFails,
                StealsDisk,
                DiskDiesWithNode,
                BlocksEveryCopy,
                SecondNameFails,
                CopiesOperationTags,
                EmptyTagIsAnOperation,
                NewDiskIsCopied,
                NewDiskIsOld,
                MovedDiskLooksNew,
                TerminatedIsOut,
                OwnDiskIsLeftToDie,
                TokenHidesOtherSettings,
                TokenOfTheDeadLaunches,
            ][..],
            &["cloud"][..],
        ),
        (&[SecondAttachFails], &["cloud", "draining", "no balancer"]),
        (&[AlwaysInTraffic], &["cloud", "half", "draining", "no balancer"]),
        (&[ForgetsLoadBalancers], &["cloud", "half", "draining"]),
        (&[DrainingIsServing, CutDetachIsDone], &["cloud", "draining"]),
        (&[CutDetachIsForgotten], &["cloud"]),
        (&[DrainingIsOut], &["draining"]),
        (&[HalfIsServing, HalfIsOut, HalfWithoutReason, AttachIgnoresHealth, DetachIgnoresHalf], &["half"]),
        (&[MissingBalancerIsOut, MissingBalancerIsServing, MissingBalancerIsAnError], &["no balancer"]),
        (&[WaitingIsAnError, WaitingIsFollower, NoLeaderIsNoKey], &["no leader"]),
        (&[EveryoneLeads], &["keeper", "no leader"]),
        (
            &[
                KeeperErrorIsOk,
                NoAnswerIsNoKey,
                CreateOverwrites,
                SetIgnoresVersion,
                SetCreates,
                RemoveIgnoresVersion,
                VersionsStartAtOne,
                ManglesData,
                MembersWithoutHosts,
                NothingCommitted,
                IgnoresLeadership,
                IgnoresAdd,
                IgnoresRemoval,
                AnswersForRemovedMember,
                DeafMemberJoins,
                SaysAnotherId,
                AddsUnfitJoiners,
            ],
            &["keeper"],
        ),
        (&[UnknownIsFine], &["exec", "sql", "cloud"]),
        (&[HangsForever, TimeoutIsNotSent], &["exec", "sql"]),
        (
            &[
                StatusIsError,
                MixesStreams,
                NotRoot,
                KeepsExitStatusForItself,
                FillsInBraces,
                JoinsLines,
                CutsSilently,
                TextFilesOnly,
                IgnoresMode,
                IgnoresOwner,
                WritesInPlace,
                LeavesTemporaryFile,
                CutsStderrSilently,
                AlwaysSaysItWasCut,
                RunsTwice,
                GivesUpWithoutSending,
                CutsLargeFiles,
                BreaksOddPaths,
                WritesToUnknownNode,
                HasNoBash,
                HasATerminal,
                WantsParentFolders,
            ],
            &["exec"],
        ),
        (
            &[
                QueryIsNotReadOnly,
                ParametersNotEscaped,
                FloatIntegers,
                StringIntegers,
                DropsSettings,
                HidesErrors,
                ErrorWithoutCode,
                LateErrorIsRows,
                DropsRows,
                UnsetParameterIsEmpty,
                ForgetsColumns,
                MakesUpColumnNames,
                SortsColumnNames,
                HidesTheCause,
                NamesTheHost,
                ChangesUnknownNode,
                ErrorIsNotSent,
                LeaksSecrets,
                LeaksComputedSecrets,
                LeaksSecretParameters,
                VagueAboutSecrets,
                LosesSecretAnswers,
            ],
            &["sql"],
        ),
    ] {
        for bug in bugs {
            let found = caught(*bug).await;
            if found != suites {
                wrong.push(format!("{bug:?}: expected {suites:?}, but {found:?} noticed"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
