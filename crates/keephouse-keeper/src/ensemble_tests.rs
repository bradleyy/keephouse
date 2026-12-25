use std::sync::Mutex;

use async_trait::async_trait;
use keephouse_core::NodeId;
use keephouse_core::keeper::Versioned;
use keephouse_testkit::SimCluster;

use super::*;

/// What one node says. `behind` goes down by one with every question, unless the node is ahead.
#[derive(Clone)]
struct Says {
    role: Option<MemberRole>,
    behind: i64,
    commits: bool,
    /// The id it runs with, when that is not the one in the node's tags.
    other_id: Option<u32>,
}

/// An ensemble whose nodes are named after their Keeper ids. Its leader is at log index 100.
struct Fake {
    members: Vec<Member>,
    nodes: Mutex<BTreeMap<u32, Says>>,
}

fn down(what: &str) -> Error {
    Error::Timeout { what: what.into(), after: Duration::from_secs(1) }
}

#[async_trait]
impl Keeper for Fake {
    async fn members(&self, via: &Node) -> Result<Vec<Member>> {
        let says = self.nodes.lock().unwrap().get(&via.keeper_id.unwrap()).cloned();
        if says.is_some_and(|s| s.commits) { Ok(self.members.clone()) } else { Err(down("commit")) }
    }
    async fn status(&self, node: &Node) -> Result<MemberStatus> {
        let mut nodes = self.nodes.lock().unwrap();
        let tagged = node.keeper_id.unwrap();
        let says = nodes.get_mut(&tagged).ok_or_else(|| down("answer"))?;
        let role = says.role.ok_or_else(|| down("answer"))?;
        let last_committed = u64::try_from(100 - says.behind).unwrap();
        says.behind -= i64::from(says.behind > 0);
        // Keeper does not say it without a leader.
        let server_id = (role != MemberRole::Waiting).then_some(says.other_id.unwrap_or(tagged));
        let version = "26.12.5.12".into();
        Ok(MemberStatus { server_id, role, last_committed, version, reconfiguration_enabled: Some(true) })
    }
    async fn request_add(&self, _: &Node, _: &Member, _: &Node) -> Result<()> {
        unreachable!()
    }
    async fn request_remove(&self, _: &Node, _: u32) -> Result<()> {
        unreachable!()
    }
    async fn request_leadership(&self, _: &Node) -> Result<()> {
        unreachable!()
    }
    async fn get(&self, _: &Node, _: &str) -> Result<Option<Versioned>> {
        unreachable!()
    }
    async fn create(&self, _: &Node, _: &str, _: &str) -> Result<bool> {
        unreachable!()
    }
    async fn set(&self, _: &Node, _: &str, _: &str, _: i64) -> Result<bool> {
        unreachable!()
    }
    async fn remove(&self, _: &Node, _: &str, _: i64) -> Result<bool> {
        unreachable!()
    }
}

fn nodes(ids: impl IntoIterator<Item = u32>) -> Vec<Node> {
    let any = SimCluster::shape(1, 1).build().node("s1r1");
    let node =
        |id| Node { id: NodeId::new(format!("i-{id}")), name: format!("k{id}"), keeper_id: Some(id), ..any.clone() };
    ids.into_iter().map(node).collect()
}

/// Voters 1 to `size`, all up. The first one leads.
fn fake(size: u32) -> Fake {
    let member = |id| Member { id, host: format!("k{id}"), raft_port: 9234, votes: true };
    let says = |id| {
        let role = if id == 1 { MemberRole::Leader } else { MemberRole::Follower };
        (id, Says { role: Some(role), behind: 0, commits: true, other_id: None })
    };
    Fake { members: (1..=size).map(member).collect(), nodes: Mutex::new((1..=size).map(says).collect()) }
}

impl Fake {
    fn with(self, id: u32, change: impl FnOnce(&mut Says)) -> Self {
        change(self.nodes.lock().unwrap().get_mut(&id).unwrap());
        self
    }
    fn dead(self, id: u32) -> Self {
        self.with(id, |s| (s.role, s.commits) = (None, false))
    }
    async fn seen(&self) -> Ensemble {
        observe(self, &nodes(self.members.iter().map(|m| m.id))).await.unwrap()
    }
    async fn refused(&self) -> Refusal {
        match observe(self, &nodes(self.members.iter().map(|m| m.id))).await {
            Err(Error::Refused(refusals)) => refusals[0].clone(),
            other => panic!("not refused: {other:?}"),
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_full_ensemble_can_lose_any_one_member() {
    let seen = fake(3).seen().await;
    assert_eq!((seen.leader, seen.up.len(), seen.down.len()), (1, 3, 0));
    for id in 1..=3 {
        seen.can_lose(id).unwrap();
        seen.can_remove(id).unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn with_one_member_down_only_that_one_can_go() {
    let seen = fake(3).dead(3).seen().await;
    seen.can_lose(3).unwrap();
    seen.can_remove(3).unwrap();
    for id in [1, 2] {
        assert!(seen.can_lose(id).unwrap_err().reason.contains("member 3 is down"));
        assert!(seen.can_remove(id).unwrap_err().reason.contains("member 3 is down"));
    }
    let seen = fake(5).dead(5).seen().await;
    seen.can_lose(2).unwrap();
}

#[tokio::test(start_paused = true)]
async fn the_only_member_cannot_go() {
    let seen = fake(1).with(1, |s| s.role = Some(MemberRole::Alone)).seen().await;
    seen.can_lose(1).unwrap_err();
    seen.can_remove(1).unwrap_err();
}

#[tokio::test(start_paused = true)]
async fn two_members_can_shrink_to_one_but_not_lose_one() {
    let seen = fake(2).seen().await;
    seen.can_remove(2).unwrap();
    seen.can_lose(2).unwrap_err();
}

#[tokio::test(start_paused = true)]
async fn a_learner_is_not_counted() {
    let mut keeper = fake(3);
    keeper.members[2].votes = false;
    let seen = keeper.seen().await;
    assert_eq!((seen.up.len(), seen.down.len()), (2, 0));
    seen.can_lose(3).unwrap();
    seen.can_lose(2).unwrap_err();
    let mut keeper = fake(2);
    keeper.members[1].votes = false;
    keeper.seen().await.can_remove(2).unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_member_counts_only_when_its_own_node_answers_and_has_the_data() {
    let seen = observe(&fake(3), &nodes([1, 2])).await.unwrap();
    assert!(seen.down[&3].contains("no running node"));
    let seen = fake(3).with(3, |s| s.behind = 90).seen().await;
    assert!(seen.down[&3].contains("behind"), "{seen:?}");
    let seen = fake(3).with(3, |s| s.behind = 5).seen().await;
    assert_eq!(seen.up.len(), 3, "it catches up in time");
    let seen = fake(3).with(3, |s| s.role = Some(MemberRole::Observer)).seen().await;
    assert!(seen.down[&3].contains("k3 follows without a vote"), "{seen:?}");
    let seen = fake(3).with(3, |s| (s.role, s.commits) = (Some(MemberRole::Waiting), false)).seen().await;
    assert!(seen.down[&3].contains("has no leader"), "{seen:?}");
}

#[tokio::test(start_paused = true)]
async fn without_one_working_leader_nothing_is_decided() {
    let mut none = fake(3);
    for id in 1..=3 {
        none = none.with(id, |s| (s.role, s.commits) = (Some(MemberRole::Follower), false));
    }
    let none = none.refused().await;
    assert!(none.reason.contains("no Keeper leader") && none.to_string().contains("majority"), "{none}");
    let mut waiting = fake(3).dead(1);
    for id in [2, 3] {
        waiting = waiting.with(id, |s| (s.role, s.commits) = (Some(MemberRole::Waiting), false));
    }
    let waiting = waiting.refused().await;
    assert!(waiting.reason.contains("k2 has no leader") && waiting.to_string().contains("majority"), "{waiting}");
    let stuck = fake(3).with(1, |s| s.commits = false).refused().await;
    assert!(stuck.reason.contains("k1 leads but does not commit"), "{stuck}");
    let two = fake(3).with(2, |s| s.role = Some(MemberRole::Alone)).refused().await;
    assert!(two.reason.contains("both k1 and k2"), "{two}");
    let mut stranger = fake(3);
    stranger.members.remove(0);
    match observe(&stranger, &nodes([1, 2, 3])).await {
        Err(Error::Refused(no)) => assert!(no[0].reason.contains("k1 leads a Keeper ensemble that does not list it")),
        other => panic!("not refused: {other:?}"),
    }
}

/// People paste a refusal into tickets, and an error of a server may repeat a value.
#[tokio::test(start_paused = true)]
async fn what_a_server_said_is_shown_without_its_values() {
    struct Talks(Fake);
    fn said() -> Error {
        Error::Sql { node: "k1".into(), code: Some(999), message: "Cannot log in with 'hunter2'".into() }
    }
    #[async_trait]
    impl Keeper for Talks {
        async fn members(&self, _: &Node) -> Result<Vec<Member>> {
            Err(said())
        }
        async fn status(&self, node: &Node) -> Result<MemberStatus> {
            if node.keeper_id == Some(1) { self.0.status(node).await } else { Err(said()) }
        }
        async fn request_add(&self, _: &Node, _: &Member, _: &Node) -> Result<()> {
            unreachable!()
        }
        async fn request_remove(&self, _: &Node, _: u32) -> Result<()> {
            unreachable!()
        }
        async fn request_leadership(&self, _: &Node) -> Result<()> {
            unreachable!()
        }
        async fn get(&self, _: &Node, _: &str) -> Result<Option<Versioned>> {
            unreachable!()
        }
        async fn create(&self, _: &Node, _: &str, _: &str) -> Result<bool> {
            unreachable!()
        }
        async fn set(&self, _: &Node, _: &str, _: &str, _: i64) -> Result<bool> {
            unreachable!()
        }
        async fn remove(&self, _: &Node, _: &str, _: i64) -> Result<bool> {
            unreachable!()
        }
    }
    let (keeper, short) = (Talks(fake(3)), Duration::from_secs(1));
    let texts = [
        observe(&keeper, &nodes([1, 2, 3])).await.unwrap_err(),
        wait_member(&keeper, &nodes([1]), 4, Presence::Present, short).await.unwrap_err(),
        wait_caught_up(&keeper, &nodes([2])[0], 100, short).await.unwrap_err(),
    ];
    for text in texts.map(|error| error.to_string()) {
        assert!(text.contains("Cannot log in with") && !text.contains("hunter2"), "{text}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_member_that_is_ahead_of_its_leader_is_none_of_this_ensemble() {
    let seen = fake(4).with(4, |s| s.behind = -200).seen().await;
    assert!(seen.down[&4].contains("at log index 300, and its leader only at 100"), "{seen:?}");
    // Three of four are needed, and these three are all there are.
    seen.can_lose(1).unwrap_err();
    seen.can_lose(4).unwrap();
}

/// Whoever has the wrong tag would be counted as another member, or that one's machine would be destroyed.
#[tokio::test(start_paused = true)]
async fn a_member_counts_only_under_its_own_id() {
    let seen = fake(3).with(3, |s| s.other_id = Some(2)).seen().await;
    assert!(seen.down[&3].contains("server_id 2") && !seen.up.contains(&3), "{seen:?}");
    seen.can_lose(2).unwrap_err();
    let leader = fake(3).with(1, |s| s.other_id = Some(7)).refused().await;
    assert!(leader.reason.contains("server_id 7") && leader.to_string().contains("tags"), "{leader}");
    caught_up(&fake(3).with(3, |s| s.other_id = Some(2)), &nodes([3])[0], 0).await.unwrap_err();
}

#[tokio::test(start_paused = true)]
async fn a_leader_that_cannot_be_asked_is_no_lost_quorum() {
    let refused = async |keeper: &Fake, ids: &[u32]| match observe(keeper, &nodes(ids.iter().copied())).await {
        Err(Error::Refused(refusals)) => refusals[0].clone(),
        other => panic!("not refused: {other:?}"),
    };
    let frozen = fake(3).dead(1);
    for no in [refused(&fake(3), &[2, 3]).await, refused(&frozen, &[1, 2, 3]).await] {
        assert!(no.reason.contains("commits changes, but its leader") && no.reason.contains("member 1 on k1"), "{no}");
        assert!(!no.to_string().contains("majority"), "{no}");
    }
    let moving = fake(3).with(1, |s| s.role = Some(MemberRole::Follower));
    assert!(refused(&moving, &[1, 2, 3]).await.reason.contains("changing its leader"));
}

#[tokio::test(start_paused = true)]
async fn waiting_for_a_member_ends_with_what_was_seen() {
    let keeper = fake(3).dead(1);
    let wait = async |id, want| wait_member(&keeper, &nodes([1, 2]), id, want, Duration::from_secs(5)).await;
    wait(3, Presence::Present).await.unwrap();
    wait(4, Presence::Absent).await.unwrap();
    for (id, want) in [(4, Presence::Present), (3, Presence::Absent)] {
        let error = wait(id, want).await.unwrap_err();
        assert!(matches!(&error, Error::Timeout { what, .. } if what.contains("the members are 1, 2, 3")), "{error}");
    }
    // Nobody who can be asked is no proof that the member left.
    let nobody = wait_member(&keeper, &nodes([1]), 4, Presence::Absent, Duration::from_secs(5)).await;
    assert!(matches!(nobody, Err(Error::Timeout { .. })));
    assert!(wait_member(&keeper, &[], 4, Presence::Absent, Duration::from_secs(5)).await.is_err());
}

#[tokio::test(start_paused = true)]
async fn a_joiner_has_caught_up_when_it_reaches_the_leaders_index() {
    let node = &nodes([2])[0];
    let keeper = fake(2).with(2, |s| s.behind = 1);
    assert!(!caught_up(&keeper, node, 100).await.unwrap());
    assert!(caught_up(&keeper, node, 100).await.unwrap());
    for role in [MemberRole::Alone, MemberRole::Waiting] {
        let own = fake(2).with(2, |s| s.role = Some(role));
        assert!(!caught_up(&own, node, 0).await.unwrap(), "{role:?} proves nothing about this ensemble");
    }
    caught_up(&fake(2).dead(2), node, 0).await.unwrap_err();

    let far = fake(2).with(2, |s| s.behind = 90);
    let error = wait_caught_up(&far, node, 100, Duration::from_secs(5)).await.unwrap_err();
    assert!(matches!(&error, Error::Timeout { what, .. } if what.contains("behind")), "{error}");
    wait_caught_up(&far, node, 100, Duration::from_secs(60)).await.unwrap();
}

/// Steps are `async_trait` methods, so they can call only what is `Send`.
#[async_trait]
trait Step {
    async fn run(&self, keeper: &dyn Keeper, nodes: &[Node]) -> Result<()>;
}

#[async_trait]
impl Step for Duration {
    async fn run(&self, keeper: &dyn Keeper, nodes: &[Node]) -> Result<()> {
        let seen = observe(keeper, nodes).await?;
        wait_member(keeper, nodes, seen.leader, Presence::Present, *self).await?;
        wait_caught_up(keeper, &nodes[1], 100, *self).await
    }
}

#[tokio::test(start_paused = true)]
async fn a_step_can_call_all_of_it() {
    Duration::from_secs(5).run(&fake(3), &nodes([1, 2, 3])).await.unwrap();
}
