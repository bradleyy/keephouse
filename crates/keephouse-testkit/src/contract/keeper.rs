//! Promises of [`Keeper`].
//!
//! What Keeper answers is only a hint, so these look at the member list and the keys afterwards.

use std::time::Duration;

use keephouse_core::keeper::{Keeper, Member, MemberRole, MemberStatus, Versioned};
use keephouse_core::{Error, Node};
use tokio::time::Instant;

use super::{fails_soon, nobody};

/// How long an ensemble may take to show a change.
const SETTLE: Duration = Duration::from_secs(60);

/// Run the suite on all members of a healthy ensemble of three or more. It writes and removes keys
/// below `/keephouse-contract`, and moves the leadership.
pub async fn all(keeper: &dyn Keeper, nodes: &[Node]) {
    every_member_lists_the_same_members(keeper, nodes).await;
    one_member_leads_and_the_others_follow(keeper, nodes).await;
    a_key_is_created_once(keeper, nodes).await;
    data_arrives_unchanged(keeper, nodes).await;
    a_key_changes_only_at_its_version(keeper, nodes).await;
    a_key_goes_only_at_its_version(keeper, nodes).await;
    a_node_that_does_not_answer_is_an_error(keeper, nodes).await;
    leadership_can_be_asked_for(keeper, nodes).await;
}

/// Run the suite that changes the members, on the same ensemble. `joiner` runs a Keeper that has the
/// others in its configuration and has not joined. At the end it is a member, and one of the
/// followers in `nodes` is not.
pub async fn membership(keeper: &dyn Keeper, nodes: &[Node], joiner: &Node) {
    a_request_that_makes_no_sense_is_an_error(keeper, nodes).await;
    a_machine_that_does_not_answer_cannot_join(keeper, nodes).await;
    a_joiner_under_another_id_or_name_is_refused(keeper, nodes, joiner).await;
    a_joiner_becomes_a_member_and_catches_up(keeper, nodes, joiner).await;
    let removed = a_removed_member_is_gone_and_does_not_know_it(keeper, nodes, joiner).await;
    let rest: Vec<Node> = nodes.iter().chain([joiner]).filter(|n| n.id != removed.id).cloned().collect();
    a_removed_member_cannot_come_back_with_its_data(keeper, &rest, removed).await;
}

async fn members(keeper: &dyn Keeper, via: &Node) -> Vec<Member> {
    let mut members = keeper.members(via).await.unwrap_or_else(|e| panic!("members through {}: {e}", via.name));
    members.sort_by_key(|m| m.id);
    members
}

async fn ids(keeper: &dyn Keeper, via: &Node) -> Vec<u32> {
    members(keeper, via).await.into_iter().map(|m| m.id).collect()
}

fn id_of(node: &Node) -> u32 {
    node.keeper_id.unwrap_or_else(|| panic!("{} has no Keeper id", node.name))
}

async fn get(keeper: &dyn Keeper, via: &Node, path: &str) -> Option<Versioned> {
    keeper.get(via, path).await.unwrap_or_else(|e| panic!("get {path} through {}: {e}", via.name))
}

/// Read a key until it has this version. A follower may be a moment behind the leader.
async fn at_version(keeper: &dyn Keeper, via: &Node, path: &str, version: i64) -> Versioned {
    let deadline = Instant::now() + SETTLE;
    loop {
        match get(keeper, via, path).await {
            Some(found) if found.version == version => return found,
            other => assert!(Instant::now() < deadline, "{path} through {}: not at {version}: {other:?}", via.name),
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn eventually(what: &str, mut done: impl AsyncFnMut() -> bool) {
    let deadline = Instant::now() + SETTLE;
    while !done().await {
        assert!(Instant::now() < deadline, "{what}: not so after {SETTLE:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// What every node says of itself, once one of them leads. Between two leaders a member is `Waiting`.
async fn statuses(keeper: &dyn Keeper, nodes: &[Node]) -> Vec<MemberStatus> {
    let deadline = Instant::now() + SETTLE;
    loop {
        let (mut seen, mut silent) = (Vec::new(), Vec::new());
        for node in nodes {
            match keeper.status(node).await {
                Ok(status) => seen.push(status),
                Err(error) => silent.push(format!("{}: {error}", node.name)),
            }
        }
        let leaders = seen.iter().filter(|s| s.role == MemberRole::Leader).count();
        if silent.is_empty() && leaders == 1 {
            return seen;
        }
        assert!(Instant::now() < deadline, "after {SETTLE:?} {leaders} lead: {seen:?}; no status: {silent:?}");
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// The leader and one of the others.
async fn leader_and_follower<'a>(keeper: &dyn Keeper, nodes: &'a [Node]) -> (&'a Node, &'a Node) {
    let statuses = statuses(keeper, nodes).await;
    let find = |leads: bool| {
        let mut found = nodes.iter().zip(&statuses).filter(|(_, s)| (s.role == MemberRole::Leader) == leads);
        found.next().unwrap_or_else(|| panic!("the suite needs a leader and a follower: {statuses:?}")).0
    };
    (find(true), find(false))
}

pub async fn every_member_lists_the_same_members(keeper: &dyn Keeper, nodes: &[Node]) {
    let mut expected: Vec<_> = nodes.iter().map(|n| (id_of(n), n.host.clone())).collect();
    expected.sort_unstable();
    for via in nodes {
        let seen = members(keeper, via).await;
        assert!(seen.iter().all(|m| m.votes && m.raft_port > 0), "{seen:?}");
        assert_eq!(seen.into_iter().map(|m| (m.id, m.host)).collect::<Vec<_>>(), expected, "through {}", via.name);
    }
}

pub async fn one_member_leads_and_the_others_follow(keeper: &dyn Keeper, nodes: &[Node]) {
    for (node, status) in nodes.iter().zip(statuses(keeper, nodes).await) {
        assert!(status.last_committed > 0, "{}: {status:?}", node.name);
        assert!(status.version.split('.').count() >= 3, "{}: {status:?}", node.name);
        assert_ne!(status.reconfiguration_enabled, Some(false), "the suite needs `enable_reconfiguration`");
        assert!(status.server_id.is_none_or(|id| id == id_of(node)), "{} runs with another id: {status:?}", node.name);
        assert!(matches!(status.role, MemberRole::Leader | MemberRole::Follower), "{} says {status:?}", node.name);
    }
}

pub async fn a_key_is_created_once(keeper: &dyn Keeper, nodes: &[Node]) {
    let path = "/keephouse-contract/once/key";
    clean(keeper, &nodes[0], path).await;
    assert_eq!(get(keeper, &nodes[0], path).await, None);
    let create =
        async |data: &str| keeper.create(&nodes[0], path, data).await.unwrap_or_else(|e| panic!("create: {e}"));
    assert!(create("first").await, "a new key, whose parents are missing too");
    assert!(!create("second").await, "the key exists already");
    for via in nodes {
        assert_eq!(at_version(keeper, via, path, 0).await.data, "first", "through {}", via.name);
    }
    clean(keeper, &nodes[0], path).await;
}

pub async fn data_arrives_unchanged(keeper: &dyn Keeper, nodes: &[Node]) {
    let (path, via) = ("/keephouse-contract/data", &nodes[0]);
    clean(keeper, via, path).await;
    assert!(keeper.create(via, path, "x").await.unwrap_or_else(|e| panic!("create: {e}")));
    for (version, data) in [
        r#"{"run":"1","step":"it's; rm '/x'"}"#,
        r"back\slash \n \' \\",
        "50% & $HOME `id` $(id) #é 日本",
        "two\nlines",
        "  spaces around  ",
    ]
    .into_iter()
    .enumerate()
    {
        let version = i64::try_from(version).unwrap_or_default();
        let set = keeper.set(via, path, data, version).await.unwrap_or_else(|e| panic!("set {data:?}: {e}"));
        assert!(set, "set {data:?} at version {version}");
        assert_eq!(at_version(keeper, via, path, version + 1).await.data, data);
    }
    clean(keeper, via, path).await;
}

/// Compare-and-set, which the lock depends on.
pub async fn a_key_changes_only_at_its_version(keeper: &dyn Keeper, nodes: &[Node]) {
    let (path, via) = ("/keephouse-contract/set", &nodes[0]);
    clean(keeper, via, path).await;
    let set = async |data: &str, version: i64| {
        keeper.set(via, path, data, version).await.unwrap_or_else(|e| panic!("set at version {version}: {e}"))
    };
    assert!(!set("nothing there", 0).await, "`set` must not create a key");
    assert_eq!(get(keeper, via, path).await, None);
    assert!(keeper.create(via, path, "zero").await.unwrap_or_else(|e| panic!("create: {e}")));
    assert!(set("one", 0).await);
    assert!(!set("late", 0).await, "version 0 is gone");
    assert!(!set("early", 7).await, "version 7 is not there yet");
    assert_eq!(get(keeper, via, path).await, Some(Versioned { data: "one".into(), version: 1 }));
    clean(keeper, via, path).await;
}

pub async fn a_key_goes_only_at_its_version(keeper: &dyn Keeper, nodes: &[Node]) {
    let (path, via) = ("/keephouse-contract/remove", &nodes[0]);
    clean(keeper, via, path).await;
    let remove = async |version: i64| {
        keeper.remove(via, path, version).await.unwrap_or_else(|e| panic!("remove at version {version}: {e}"))
    };
    assert!(!remove(0).await, "there is nothing to remove");
    assert!(keeper.create(via, path, "zero").await.unwrap_or_else(|e| panic!("create: {e}")));
    assert!(keeper.set(via, path, "one", 0).await.unwrap_or_else(|e| panic!("set: {e}")));
    assert!(!remove(0).await, "the version moved on");
    assert!(get(keeper, via, path).await.is_some(), "removed at the wrong version");
    assert!(remove(1).await);
    assert_eq!(get(keeper, via, path).await, None);
}

/// Remove a key that an earlier run may have left.
async fn clean(keeper: &dyn Keeper, via: &Node, path: &str) {
    if let Some(found) = get(keeper, via, path).await {
        let gone = keeper.remove(via, path, found.version).await.unwrap_or_else(|e| panic!("remove {path}: {e}"));
        assert!(gone, "{path} at version {}", found.version);
    }
}

/// "No answer" must never look like "no such key" or "somebody else was faster".
pub async fn a_node_that_does_not_answer_is_an_error(keeper: &dyn Keeper, nodes: &[Node]) {
    let (path, nobody) = ("/keephouse-contract/nobody", nobody(&nodes[0]));
    fails_soon("members through an unknown node", keeper.members(&nobody)).await;
    fails_soon("status of an unknown node", keeper.status(&nobody)).await;
    fails_soon("get through an unknown node", keeper.get(&nobody, path)).await;
    fails_soon("create through an unknown node", keeper.create(&nobody, path, "x")).await;
    fails_soon("set through an unknown node", keeper.set(&nobody, path, "x", 0)).await;
    fails_soon("remove through an unknown node", keeper.remove(&nobody, path, 0)).await;
    fails_soon("a removal through an unknown node", keeper.request_remove(&nobody, 1)).await;
}

pub async fn leadership_can_be_asked_for(keeper: &dyn Keeper, nodes: &[Node]) {
    let (_, follower) = leader_and_follower(keeper, nodes).await;
    keeper.request_leadership(follower).await.unwrap_or_else(|e| panic!("request_leadership: {e}"));
    eventually("the follower leads", async || {
        keeper.status(follower).await.is_ok_and(|status| status.role == MemberRole::Leader)
    })
    .await;
}

/// `keeper-client` exits with 0 when Keeper answers `Bad arguments`.
pub async fn a_request_that_makes_no_sense_is_an_error(keeper: &dyn Keeper, nodes: &[Node]) {
    let before = members(keeper, &nodes[0]).await;
    fails_soon("removing an unknown member", keeper.request_remove(&nodes[0], 9999)).await;
    fails_soon("adding a member that is there", keeper.request_add(&nodes[0], &before[0], &nodes[0])).await;
    assert_eq!(members(keeper, &nodes[0]).await, before);
}

/// Keeper answers `OK` to such a request and drops it later.
pub async fn a_machine_that_does_not_answer_cannot_join(keeper: &dyn Keeper, nodes: &[Node]) {
    let before = members(keeper, &nodes[0]).await;
    let joiner = Node { keeper_id: Some(9999), ..nobody(&nodes[0]) };
    let member = Member { id: 9999, host: joiner.host.clone(), ..before[0].clone() };
    fails_soon("adding an unknown machine", keeper.request_add(&nodes[0], &member, &joiner)).await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(members(keeper, &nodes[0]).await, before);
}

fn must_be_refused(what: &str, result: keephouse_core::Result<()>) {
    match result {
        Err(Error::Refused(_)) => {}
        other => panic!("{what} should be refused, not {other:?}"),
    }
}

/// `member` and the machine that it is said to run on do not belong together.
pub async fn a_joiner_under_another_id_or_name_is_refused(keeper: &dyn Keeper, nodes: &[Node], joiner: &Node) {
    let before = members(keeper, &nodes[0]).await;
    let member = Member { id: id_of(joiner), host: joiner.host.clone(), ..before[0].clone() };
    let other = Member { id: 9999, ..member.clone() };
    must_be_refused("a member with another id", keeper.request_add(&nodes[0], &other, joiner).await);
    let other = Member { host: "keephouse-no-such-node.invalid".into(), ..member };
    must_be_refused("a member with another host", keeper.request_add(&nodes[0], &other, joiner).await);
    if let Ok(status) = keeper.status(joiner).await {
        assert_eq!(status.role, MemberRole::Waiting, "a Keeper that nobody has added yet");
    }
    assert_eq!(members(keeper, &nodes[0]).await, before);
}

pub async fn a_joiner_becomes_a_member_and_catches_up(keeper: &dyn Keeper, nodes: &[Node], joiner: &Node) {
    let (leader, _) = leader_and_follower(keeper, nodes).await;
    let port = members(keeper, leader).await[0].raft_port;
    let member = Member { id: id_of(joiner), host: joiner.host.clone(), raft_port: port, votes: true };
    eventually("the joiner is a member", async || {
        // The first request is dropped when the joiner is not ready for it yet.
        let _ = keeper.request_add(leader, &member, joiner).await;
        tokio::time::sleep(Duration::from_secs(4)).await;
        ids(keeper, leader).await.contains(&member.id)
    })
    .await;
    // The order matters: the leader first, because it goes on writing.
    let goal = keeper.status(leader).await.unwrap_or_else(|e| panic!("status of the leader: {e}")).last_committed;
    eventually("the joiner has caught up", async || {
        keeper.status(joiner).await.is_ok_and(|status| status.last_committed >= goal)
    })
    .await;
    assert_eq!(members(keeper, joiner).await, members(keeper, leader).await, "the joiner answers clients too");
}

/// Returns the member that was removed.
pub async fn a_removed_member_is_gone_and_does_not_know_it<'a>(
    keeper: &dyn Keeper,
    nodes: &'a [Node],
    joiner: &Node,
) -> &'a Node {
    let (leader, follower) = leader_and_follower(keeper, nodes).await;
    keeper.request_remove(leader, id_of(follower)).await.unwrap_or_else(|e| panic!("request_remove: {e}"));
    eventually("the member is gone", async || !ids(keeper, leader).await.contains(&id_of(follower))).await;
    assert!(ids(keeper, leader).await.contains(&id_of(joiner)), "another member went");
    // It still answers, so its own word proves nothing. What needs the ensemble fails.
    if let Ok(status) = keeper.status(follower).await {
        assert_ne!(status.role, MemberRole::Leader);
    }
    fails_soon("reading through a removed member", keeper.get(follower, "/keephouse-contract")).await;
    follower
}

/// `nodes` are the members that are left. Keeper would accept it. With 26.3 the process aborts, and in every version it
/// keeps what it had.
pub async fn a_removed_member_cannot_come_back_with_its_data(keeper: &dyn Keeper, nodes: &[Node], removed: &Node) {
    let (leader, _) = leader_and_follower(keeper, nodes).await;
    let before = members(keeper, leader).await;
    let member = Member { id: id_of(removed), host: removed.host.clone(), ..before[0].clone() };
    must_be_refused("a removed member that still runs", keeper.request_add(leader, &member, removed).await);
    assert_eq!(members(keeper, leader).await, before);
}

/// Of the ensemble, `node` alone is left running, so nobody can lead. It says so, and nobody takes the missing answer
/// for a missing key.
pub async fn a_member_without_a_leader_waits(keeper: &dyn Keeper, node: &Node) {
    eventually("the member is without a leader", async || {
        let status = keeper.status(node).await.unwrap_or_else(|e| panic!("a member that runs has a status: {e}"));
        status.role == MemberRole::Waiting
    })
    .await;
    let path = "/keephouse-contract/without-a-leader";
    fails_soon("members without a leader", keeper.members(node)).await;
    fails_soon("get without a leader", keeper.get(node, path)).await;
    fails_soon("create without a leader", keeper.create(node, path, "x")).await;
    fails_soon("set without a leader", keeper.set(node, path, "x", 0)).await;
    fails_soon("remove without a leader", keeper.remove(node, path, 0)).await;
}
