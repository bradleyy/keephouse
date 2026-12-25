//! What operations ask about an ensemble, over any [`Keeper`].

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use futures_util::future::join_all;
use keephouse_core::Node;
use keephouse_core::error::{Error, Refusal, Result};
use keephouse_core::guard::{permit_keeper_change, permit_keeper_outage};
use keephouse_core::keeper::{Keeper, Member, MemberRole, MemberStatus};
use keephouse_core::text::brief;
use tokio::time::{Instant, sleep};

const POLL: Duration = Duration::from_millis(500);

/// How long a follower may take to reach the leader's index before it counts as down. On a healthy
/// ensemble it is there at once.
const CATCH_UP: Duration = Duration::from_secs(10);

/// The voting members, and which of them took part just now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ensemble {
    /// Everyone in the member list, also learners.
    pub members: Vec<Member>,
    pub leader: u32,
    /// Voters that answered, follow this leader and have its data.
    pub up: BTreeSet<u32>,
    /// The other voters, and why they do not count as up.
    pub down: BTreeMap<u32, String>,
}

impl Ensemble {
    /// Whether the ensemble keeps working while this member is away, for a restart for example.
    ///
    /// # Errors
    /// The refusal of [`permit_keeper_outage`], with the members that are down.
    pub fn can_lose(&self, id: u32) -> Result<(), Refusal> {
        if !self.votes(id) {
            return Ok(());
        }
        // The rule takes one member off those that are up. A member that is down already is no loss.
        permit_keeper_outage(self.voters(), self.others_up(id) + 1).map_err(|no| self.explain(no))
    }

    /// Whether this member can be removed from the ensemble for good.
    ///
    /// # Errors
    /// The refusal of [`permit_keeper_change`], with the members that are down.
    pub fn can_remove(&self, id: u32) -> Result<(), Refusal> {
        if !self.votes(id) {
            return Ok(());
        }
        permit_keeper_change(self.voters() - 1, self.others_up(id)).map_err(|no| self.explain(no))
    }

    fn votes(&self, id: u32) -> bool {
        self.members.iter().any(|m| m.votes && m.id == id)
    }

    fn voters(&self) -> usize {
        self.members.iter().filter(|m| m.votes).count()
    }

    fn others_up(&self, id: u32) -> usize {
        self.up.iter().filter(|up| **up != id).count()
    }

    fn explain(&self, mut refusal: Refusal) -> Refusal {
        for (id, why) in &self.down {
            refusal.reason.push_str(&format!("; member {id} is down: {why}"));
        }
        refusal
    }
}

/// What a node says as the member that its tag names. One with another id says nothing about that member.
async fn ask(keeper: &dyn Keeper, node: &Node) -> Result<MemberStatus> {
    let status = keeper.status(node).await?;
    match status.server_id {
        Some(id) if node.keeper_id != Some(id) => {
            let tag = node.keeper_id.map_or("none".into(), |id| id.to_string());
            let reason =
                format!("Keeper on {} runs with server_id {id}, and the id in the node's tags is {tag}", node.name);
            Err(Refusal::new("keeper-id", reason).with_fix("Correct the one that is wrong").into())
        }
        _ => Ok(status),
    }
}

fn in_words(role: MemberRole) -> &'static str {
    match role {
        MemberRole::Leader => "leads",
        MemberRole::Follower => "follows",
        MemberRole::Observer => "follows without a vote",
        MemberRole::Alone => "leads nobody",
        MemberRole::Waiting => "has no leader, or waits to be added",
    }
}

/// Look at an ensemble through all its nodes. A member counts as up only when its own node answers,
/// it follows the one leader that still commits, and it has reached that leader's index without having
/// been ahead of it. So a member without a node in `nodes` is down.
///
/// # Errors
/// [`Error::Refused`] when no leader commits, when more than one does, or when the leader's own node
/// cannot be asked.
pub async fn observe(keeper: &dyn Keeper, nodes: &[Node]) -> Result<Ensemble> {
    let answers = join_all(nodes.iter().map(|node| ask(keeper, node))).await;
    let mut leaders = Vec::new();
    let mut seen = Vec::new();
    for (node, answer) in nodes.iter().zip(&answers) {
        match answer {
            Ok(status) if matches!(status.role, MemberRole::Leader | MemberRole::Alone) => {
                // A leader without its quorum goes on calling itself leader. Reading the list needs a commit.
                match keeper.members(node).await {
                    Ok(members) => leaders.push((node, members)),
                    Err(error) => seen.push(format!("{} leads but does not commit: {}", node.name, brief(error))),
                }
            }
            Ok(status) => seen.push(format!("{} {}", node.name, in_words(status.role))),
            Err(error) => seen.push(format!("{}: {}", node.name, brief(error))),
        }
    }
    let no_leader = |reason: String, fix: &str| Error::from(Refusal::new("keeper-quorum", reason).with_fix(fix));
    if let [(one, _), (two, _), ..] = leaders.as_slice() {
        let reason = format!("both {} and {} lead a Keeper ensemble", one.name, two.name);
        return Err(no_leader(
            reason,
            "If leadership just moved, run the command again. Otherwise the ensemble is split",
        ));
    }
    let Some((node, members)) = leaders.pop() else {
        let (reason, fix) = without_leader(keeper, nodes, &answers).await;
        return Err(no_leader(format!("{reason}: {}", seen.join("; ")), fix));
    };
    let Some(leader) = node.keeper_id.filter(|id| members.iter().any(|m| m.id == *id)) else {
        let reason = format!("{} leads a Keeper ensemble that does not list it as a member", node.name);
        return Err(no_leader(reason, "Check the Keeper id in the node's tags"));
    };

    // Reading the list took a commit after every node had given its status. So whoever follows this
    // leader was behind this index when it answered.
    let index = ask(keeper, node).await?.last_committed;
    let others: Vec<u32> = members.iter().filter(|m| m.votes && m.id != leader).map(|m| m.id).collect();
    let checks = others.iter().map(|id| takes_part(keeper, nodes, &answers, *id, index));
    let results = join_all(checks).await;
    let mut ensemble = Ensemble { members, leader, up: BTreeSet::from([leader]), down: BTreeMap::new() };
    for (id, result) in others.into_iter().zip(results) {
        match result {
            Ok(()) => drop(ensemble.up.insert(id)),
            Err(why) => drop(ensemble.down.insert(id, why)),
        }
    }
    Ok(ensemble)
}

/// What to say when no node leads. A follower gives the member list only while the ensemble commits, so
/// then it is the leader's node that is missing, and not the quorum.
async fn without_leader(
    keeper: &dyn Keeper,
    nodes: &[Node],
    answers: &[Result<MemberStatus>],
) -> (String, &'static str) {
    let answering: Vec<&Node> = nodes.iter().zip(answers).filter(|(_, a)| a.is_ok()).map(|(node, _)| node).collect();
    let lists = join_all(answering.iter().map(|node| keeper.members(node))).await;
    let Some(members) = lists.into_iter().find_map(Result::ok) else {
        return ("no Keeper leader commits changes".into(), "Bring Keeper members back until a majority is up");
    };
    let silent = members.iter().filter(|m| answering.iter().all(|node| node.keeper_id != Some(m.id)));
    let silent: Vec<String> = silent.map(|m| format!("{} on {}", m.id, m.host)).collect();
    if silent.is_empty() {
        return ("Keeper is just changing its leader".into(), "Run the command again");
    }
    let who = silent.join(", ");
    (
        format!("Keeper commits changes, but its leader could not be asked. No answer came from member {who}"),
        "Make sure that this machine runs, takes commands and has its Keeper id in its tags",
    )
}

/// Whether a node with this member's id follows and reaches the leader's index.
async fn takes_part(
    keeper: &dyn Keeper,
    nodes: &[Node],
    answers: &[Result<MemberStatus>],
    id: u32,
    index: u64,
) -> Result<(), String> {
    let mut why = String::from("no running node has this Keeper id");
    for (node, answer) in nodes.iter().zip(answers).filter(|(node, _)| node.keeper_id == Some(id)) {
        match answer {
            Ok(status) if status.role != MemberRole::Follower => {
                why = format!("{} {}", node.name, in_words(status.role));
            }
            Ok(status) if status.last_committed > index => {
                why = format!(
                    "{} is at log index {}, and its leader only at {index}, so its data is not from this ensemble",
                    node.name, status.last_committed
                );
            }
            Ok(status) if status.last_committed == index => return Ok(()),
            Ok(_) => match wait_caught_up(keeper, node, index, CATCH_UP).await {
                Ok(()) => return Ok(()),
                Err(error) => why = brief(error),
            },
            Err(error) => why = brief(error),
        }
    }
    Err(why)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Presence {
    Present,
    Absent,
}

/// Wait until the ensemble's own member list has, or no longer has, this member. A reply to a change
/// is not proof, and neither is what the member says about itself. `via` are nodes to ask, in turn;
/// leave out the one that is being removed.
///
/// # Errors
/// [`Error::Timeout`] with what was seen last. Keeper can accept an add and drop it, so ask for it
/// again then.
pub async fn wait_member(keeper: &dyn Keeper, via: &[Node], id: u32, want: Presence, timeout: Duration) -> Result<()> {
    let what = match want {
        Presence::Present => format!("Keeper member {id} to join"),
        Presence::Absent => format!("Keeper member {id} to leave"),
    };
    poll(&what, timeout, || async move {
        let mut why = String::from("there is no node to ask");
        for node in via {
            match keeper.members(node).await {
                Ok(members) if members.iter().any(|m| m.id == id) == (want == Presence::Present) => return Ok(()),
                Ok(members) => {
                    let ids: Vec<String> = members.iter().map(|m| m.id.to_string()).collect();
                    return Err(format!("the members are {}", ids.join(", ")));
                }
                Err(error) => why = brief(error),
            }
        }
        Err(why)
    })
    .await
}

/// Whether a member has everything up to `leader_index`, which must be the leader's
/// `last_committed` read earlier. A joiner calls itself a follower, and the leader calls it synced,
/// long before that.
///
/// It says nothing about membership: a removed member goes on answering. Ask [`wait_member`] too.
///
/// # Errors
/// When the member does not answer, or runs with another id than the node's tag has.
pub async fn caught_up(keeper: &dyn Keeper, joiner: &Node, leader_index: u64) -> Result<bool> {
    let status = ask(keeper, joiner).await?;
    // On its own it can be at any index, with data that is not from this ensemble.
    let is_on_its_own = matches!(status.role, MemberRole::Alone | MemberRole::Waiting);
    Ok(!is_on_its_own && status.last_committed >= leader_index)
}

/// Wait for [`caught_up`].
///
/// # Errors
/// [`Error::Timeout`] with what was seen last.
pub async fn wait_caught_up(keeper: &dyn Keeper, joiner: &Node, leader_index: u64, timeout: Duration) -> Result<()> {
    let what = format!("Keeper on {} to reach the leader's log index {leader_index}", joiner.name);
    poll(&what, timeout, || async move {
        match caught_up(keeper, joiner, leader_index).await {
            Ok(true) => Ok(()),
            Ok(false) => Err("it is behind".into()),
            Err(error) => Err(brief(error)),
        }
    })
    .await
}

/// Call `check` until it is `Ok` or the time is up. Its error says what is still missing.
async fn poll<F>(what: &str, timeout: Duration, check: impl Fn() -> F) -> Result<()>
where
    F: Future<Output = Result<(), String>>,
{
    let deadline = Instant::now() + timeout;
    let mut last = String::from("no answer yet");
    loop {
        match tokio::time::timeout_at(deadline, check()).await {
            Ok(Ok(())) => return Ok(()),
            Ok(Err(why)) => last = why,
            Err(_) => {}
        }
        if Instant::now() + POLL >= deadline {
            return Err(Error::Timeout { what: format!("{what}; last seen: {last}"), after: timeout });
        }
        sleep(POLL).await;
    }
}

#[cfg(test)]
#[path = "ensemble_tests.rs"]
mod tests;
