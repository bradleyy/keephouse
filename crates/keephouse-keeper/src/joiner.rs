//! Whether a new Keeper may join. Only the new node itself can tell: from another one, a Keeper that
//! keeps the data of an old ensemble looks just like an empty one.

use std::collections::BTreeSet;

use keephouse_core::exec::NodeExec;
use keephouse_core::keeper::Member;
use keephouse_core::{Error, Node, Refusal, Result};

use crate::script::run;

const EMPTY_IT: &str = "If nobody needs its data: stop it, delete its logs, snapshots and state file, and start it \
                        again with the current members in its configuration";
const LIST_THEM: &str =
    "Write the current members and itself, and nobody else, into its raft_configuration and start it again";

fn cannot_join(host: &str, why: &str, fix: &str) -> Error {
    Refusal::new("keeper-joiner", format!("Keeper on {host} cannot join: {why}")).with_fix(fix).into()
}

/// A removed member goes on calling itself a follower until somebody starts it again. When 26.3 adds the
/// same process again, it aborts.
pub fn in_an_ensemble(host: &str, role: &str) -> Error {
    let why = format!(
        "it calls itself {role}, so it is part of an ensemble, or was removed from one and not started again since"
    );
    cannot_join(host, &why, EMPTY_IT)
}

/// Ask the new node whether its Keeper may become `member` next to the members `current`: it runs, has that id,
/// takes membership changes, knows the members, and was never in an ensemble.
pub async fn check(exec: &dyn NodeExec, joiner: &Node, member: &Member, current: &[Member]) -> Result<()> {
    let host = &joiner.name;
    if joiner.host != member.host || joiner.keeper_id != Some(member.id) {
        let id = joiner.keeper_id.map_or("none".into(), |id| id.to_string());
        let why = format!(
            "its tags say host {} and Keeper id {id}, and the new member is {} on {}",
            joiner.host, member.id, member.host
        );
        return Err(cannot_join(host, &why, "Correct the tags, or name the machine that the new member runs on"));
    }
    let actions = "word mntr \"$here\" mntr\nsetting keeper_server.server_id | say id\n\
                   list keeper_server.raft_configuration.server.id | say members\nobjections";
    let answers = run(exec, joiner, "check whether it can join", actions).await?;
    if let Some(role) = answers.reply("mntr")?.role().map_err(|why| answers.unreachable(why))? {
        return Err(in_an_ensemble(host, role));
    }
    if let Some(file) = answers.mentioned("earlier") {
        let why = format!("it was in an ensemble before and would keep the data of that one: see {file}");
        return Err(cannot_join(host, &why, EMPTY_IT));
    }
    if let Some(value) = answers.mentioned("fixed") {
        let why = format!(
            "enable_reconfiguration is {value} there, not true, so once it leads it would remove every member that its \
             own file does not list"
        );
        return Err(cannot_join(host, &why, "Set it to true in its configuration and start it again"));
    }
    let id = answers.text("id")?.trim();
    let id: u32 = id.parse().map_err(|_| answers.unreachable(format!("its server_id is `{id}`")))?;
    if id != member.id {
        let why = format!("its server_id is {id}, and its tag says {}", member.id);
        return Err(cannot_join(host, &why, "Correct the one that is wrong, and start it again"));
    }
    let listed: BTreeSet<u32> = answers.text("members")?.split_whitespace().filter_map(|id| id.parse().ok()).collect();
    if !listed.contains(&id) {
        return Err(cannot_join(host, "its raft_configuration does not list itself", LIST_THEM));
    }
    let current: BTreeSet<u32> = current.iter().map(|m| m.id).collect();
    let missing: Vec<u32> = current.difference(&listed).copied().collect();
    if !missing.is_empty() {
        let why = format!("its raft_configuration does not list the current members {missing:?}");
        return Err(cannot_join(host, &why, LIST_THEM));
    }
    let new: Vec<u32> = listed.difference(&current).copied().collect();
    if new.len() > listed.len() / 2 {
        let why = format!(
            "its raft_configuration lists {new:?}, who are no members. They are a majority there and could elect a \
             leader of their own"
        );
        return Err(cannot_join(host, &why, LIST_THEM));
    }
    Ok(())
}
