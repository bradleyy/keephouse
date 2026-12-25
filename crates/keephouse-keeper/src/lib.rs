//! ClickHouse Keeper membership and keys, through a node.
//!
//! [`KeeperClient`] implements [`Keeper`] by running a script on the node: four-letter commands for
//! what must work without a quorum, `clickhouse-keeper-client` for the rest. The script finds the
//! client port, TLS and identity in the configuration of the running Keeper. [`observe`],
//! [`wait_member`], [`caught_up`] and [`wait_caught_up`] work with any [`Keeper`].
//!
//! ## Replacing a member
//!
//! A dead member goes first, a live one last: a new member that fails before it has caught up would
//! otherwise cost the quorum.
//!
//! 1. [`observe`] the ensemble and ask [`Ensemble::can_remove`].
//! 2. [`Keeper::request_remove`], then [`wait_member`].
//! 3. Start the new node with a new id, an empty disk, `enable_reconfiguration`, and the current members
//!    and itself in its configuration. Add several new members one after the other: two that list each
//!    other can form an ensemble of their own.
//! 4. [`Keeper::request_add`] through the leader, then [`wait_member`]. The new node is asked first, and one
//!    that is not fit is refused. Keeper can accept an add and drop it, so ask again when the member does
//!    not appear. While an earlier add takes effect, the new node looks as if it were in another ensemble:
//!    look at the list once more before you give up on a refusal.
//! 5. Read the leader's index, then [`wait_caught_up`] with that index.
//!
//! A member that was removed can come back only with an empty disk and a new process: keephouse cannot tell
//! its data from that of another ensemble, and Keeper 26.3 aborts when it adds the same process again. A
//! Keeper that waits to be added keeps its client port closed for `startup_timeout` (3 minutes), and until
//! then it does not react to SIGTERM. Stop it with a short timeout and then SIGKILL; it has nothing to lose.
//!
//! ## `enable_reconfiguration`
//!
//! Without it Keeper refuses these changes, and its configuration file decides who is a member. A
//! Keeper that starts with it off and an old list in its file removes every member that was added
//! since. So before it is turned off, the file must list the members of today.
//!
//! ## Limits
//!
//! The configuration must be XML. Values may come from environment variables, but `from_zk` and `incl`
//! are an error for what keephouse needs to know.
//! `clickhouse-keeper-client` 26.3 takes a password or an identity only as a process argument, which
//! every user of the machine can read, so keephouse does not pass them there. Of the ways to set a
//! client password in Keeper, only the plain one gives keephouse what it needs.

mod ensemble;
mod error;
mod joiner;
mod parse;
mod script;

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use keephouse_core::exec::NodeExec;
use keephouse_core::keeper::{Keeper, Member, MemberStatus, Versioned};
use keephouse_core::{Node, Result};

pub use ensemble::{Ensemble, Presence, caught_up, observe, wait_caught_up, wait_member};
pub use error::KeeperError;
use script::{Answers, quoted, run, sh};

/// Reaches Keeper through commands on its nodes.
pub struct KeeperClient {
    exec: Arc<dyn NodeExec>,
}

impl KeeperClient {
    pub fn new(exec: Arc<dyn NodeExec>) -> Self {
        Self { exec }
    }

    /// Run one keeper-client query.
    async fn query(&self, via: &Node, doing: String, query: &str) -> Result<Answers> {
        run(&*self.exec, via, doing, &format!("client query {}", sh(query))).await
    }

    /// Run a query about one key.
    async fn query_key(&self, via: &Node, doing: String, path: &str, query: &str) -> Result<Answers> {
        let actions = format!("no_links {}\nclient query {}", sh(path), sh(query));
        run(&*self.exec, via, doing, &actions).await
    }

    /// Run a change. `true` when this call made it. Otherwise Keeper's own words decide: `false` when
    /// they are in `not_done`, else an error.
    async fn change(&self, via: &Node, doing: String, path: &str, command: &str, not_done: &[String]) -> Result<bool> {
        // keeper-client stops at the first command that fails, so the answer to `exists` proves that
        // the ones before it worked.
        let answers = self.query_key(via, doing, path, &format!("{command};exists '/'")).await?;
        let reply = answers.reply("query")?;
        if reply.status == 0 && reply.out == "1\n" {
            return Ok(true);
        }
        if reply.status == 0 && reply.out.is_empty() && not_done.iter().any(|text| reply.err.trim_end() == text) {
            return Ok(false);
        }
        Err(answers.failure(&reply))
    }

    /// Ask for a membership change. Keeper answers with the member list it means to have.
    async fn reconfigure(
        &self,
        via: &Node,
        doing: String,
        command: &str,
        wanted: impl Fn(&[Member]) -> bool,
    ) -> Result<()> {
        let answers = self.query(via, doing, command).await?;
        let reply = answers.reply("query")?;
        if reply.status != 0 || reply.out.is_empty() {
            return Err(answers.failure(&reply));
        }
        let planned = parse::members(reply.out).map_err(|why| answers.unknown(why))?;
        if wanted(&planned) { Ok(()) } else { Err(answers.unknown("its answer does not have the change")) }
    }
}

/// Keeper's message for a key, without the text that varies.
fn coordination_error(what: &str, path: &str) -> String {
    format!("Coordination error: {what}, path {path}")
}

/// keeper-client works out `.` and `..` itself, and would then change another key.
fn check_path(path: &str) -> Result<()> {
    let real = |part: &str| !["", ".", ".."].contains(&part);
    let fine = path.strip_prefix('/').is_some_and(|rest| rest.split('/').all(real));
    if fine { Ok(()) } else { Err(invalid(format!("`{path}` is not the full path of a Keeper key"))) }
}

fn check_data(data: &str) -> Result<()> {
    if data.is_empty() { Err(invalid("keeper-client cannot write an empty value".into())) } else { Ok(()) }
}

/// Keeper takes a negative version to mean "any", which would make a compare-and-set overwrite.
fn check_version(version: i64) -> Result<()> {
    if (0..=i64::from(i32::MAX)).contains(&version) {
        Ok(())
    } else {
        Err(invalid(format!("{version} is not a key version")))
    }
}

fn invalid(why: String) -> keephouse_core::Error {
    keephouse_core::Error::Config(why)
}

#[async_trait]
impl Keeper for KeeperClient {
    async fn members(&self, via: &Node) -> Result<Vec<Member>> {
        // A follower may be behind. `sync` goes through the log, so it also proves that the ensemble
        // still commits. Opening a session does that too, but Keeper does not promise it.
        let answers = self.query(via, "read the member list".into(), "sync '/';get '/keeper/config'").await?;
        let reply = answers.reply("query")?;
        match reply.out.strip_prefix("/\n") {
            Some(list) if reply.status == 0 && !list.is_empty() => {
                parse::members(list).map_err(|why| answers.unknown(why))
            }
            _ => Err(answers.failure(&reply)),
        }
    }

    async fn status(&self, node: &Node) -> Result<MemberStatus> {
        // One that hangs is asked no more: four silent words would take longer than the script may run.
        let words = ["mntr", "conf", "envi", "lgif"];
        let ask = words.map(|word| format!("word {word} \"$here\" {word}")).join(" &&\n");
        let actions = format!("{ask}\nreconfiguration \"$(started)\" | say reconfiguration");
        let answers = run(&*self.exec, node, "read its status", &actions).await?;
        let [mntr, conf, envi, lgif] = words.map(|word| answers.word(word));
        parse::status(mntr?, conf?, envi?, lgif?, answers.text("reconfiguration")?).map_err(|why| answers.unknown(why))
    }

    async fn remember_settings(&self, node: &Node) -> Result<()> {
        let mut left = 3;
        loop {
            left -= 1;
            match run(&*self.exec, node, "write down what it read when it started", "remember").await {
                Ok(_) => return Ok(()),
                Err(error) if matches!(KeeperError::of(&error), Some(KeeperError::Unreachable { .. })) => return Ok(()),
                Err(error) if left == 0 => return Err(error),
                Err(_) => tokio::time::sleep(Duration::from_secs(2)).await,
            }
        }
    }

    async fn request_add(&self, via: &Node, member: &Member, joiner: &Node) -> Result<()> {
        // The host goes into Keeper's member syntax and into a path that bash opens.
        if member.host.is_empty() || !member.host.chars().all(|c| c.is_ascii_alphanumeric() || ".-_".contains(c)) {
            return Err(invalid(format!("`{}` is not a host name", member.host)));
        }
        let address = format!("{}:{}", member.host, member.raft_port);
        let doing = format!("add member {} at {address}", member.id);
        let current = self.members(via).await?;
        if let Some(taken) = current.iter().find(|m| m.id == member.id || m.host == member.host) {
            let why = format!("member {} at {} is in the list already", taken.id, taken.host);
            return Err(KeeperError::Refused { node: via.name.clone(), doing, why }.into());
        }
        joiner::check(&*self.exec, joiner, member, &current).await?;
        let host = sh(&member.host);
        let probe = format!("reach raft {host} {}\nword mntr {host} mntr", member.raft_port);
        let answers = run(&*self.exec, via, format!("reach {address}"), &probe).await?;
        let raft = answers.reply("raft")?;
        // Keeper would say `OK` to the add and drop it. Its port may open and its name resolve in a moment, so this
        // is no refusal.
        if raft.status != 0 {
            let why = match raft.unknown_host() {
                Some(why) => format!("no address for this name: {why}. Make it resolve on every Keeper node"),
                None => format!("{}. Open this port between all Keeper nodes", raft.no_connection()),
            };
            return Err(answers.unreachable(why));
        }
        // The name can lead `via` to another machine than the one that was asked. A port that it cannot reach says
        // nothing.
        if let Ok(Some(role)) = answers.reply("mntr")?.role() {
            return Err(joiner::in_an_ensemble(&member.host, role));
        }
        let command = format!("reconfig add {}", quoted(&parse::member_spec(member)));
        self.reconfigure(via, doing, &command, |planned| planned.contains(member)).await
    }

    async fn request_remove(&self, via: &Node, id: u32) -> Result<()> {
        let doing = format!("remove member {id}");
        if self.members(via).await?.iter().all(|m| m.id != id) {
            let why = "the member list does not have it".into();
            return Err(KeeperError::Refused { node: via.name.clone(), doing, why }.into());
        }
        let command = format!("reconfig remove '{id}'");
        self.reconfigure(via, doing, &command, |planned| planned.iter().all(|m| m.id != id)).await
    }

    async fn request_leadership(&self, node: &Node) -> Result<()> {
        let answers = run(&*self.exec, node, "become leader", "word rqld \"$here\" rqld").await?;
        let said = answers.word("rqld")?.trim();
        if said.starts_with("Sent leadership request") { Ok(()) } else { Err(answers.refused(said)) }
    }

    async fn get(&self, via: &Node, path: &str) -> Result<Option<Versioned>> {
        check_path(path)?;
        let key = quoted(path);
        let query = format!("sync {key};get_stat {key};get {key};get_stat {key}");
        let gone = format!("Can't get data for node '{path}': node doesn't exist");
        let mut changed = 0;
        loop {
            let answers = self.query_key(via, format!("read {path}"), path, &query).await?;
            let reply = answers.reply("query")?;
            // The path is what `sync` prints.
            let text = reply.out.strip_prefix(path).and_then(|rest| rest.strip_prefix('\n'));
            match text {
                Some(_) if reply.status == 0 && reply.err.trim_end() == gone => return Ok(None),
                Some(text) if reply.status == 0 && reply.err.is_empty() => match parse::versioned(text) {
                    Some(found) => return Ok(Some(found)),
                    None if changed == 2 => return Err(answers.unknown("it changed each time it was read")),
                    None => changed += 1,
                },
                _ => return Err(answers.failure(&reply)),
            }
        }
    }

    async fn create(&self, via: &Node, path: &str, data: &str) -> Result<bool> {
        check_path(path)?;
        check_data(data)?;
        let mut command: String =
            path.match_indices('/').skip(1).map(|(at, _)| format!("touch {};", quoted(&path[..at]))).collect();
        command.push_str(&format!("create {} {}", quoted(path), quoted(data)));
        self.change(via, format!("create {path}"), path, &command, &[coordination_error("Node exists", path)]).await
    }

    async fn set(&self, via: &Node, path: &str, data: &str, version: i64) -> Result<bool> {
        check_path(path)?;
        check_data(data)?;
        check_version(version)?;
        let command = format!("set {} {} {version}", quoted(path), quoted(data));
        self.change(via, format!("change {path}"), path, &command, &moved_on(path)).await
    }

    async fn remove(&self, via: &Node, path: &str, version: i64) -> Result<bool> {
        check_path(path)?;
        check_version(version)?;
        let command = format!("rm {} {version}", quoted(path));
        self.change(via, format!("remove {path}"), path, &command, &moved_on(path)).await
    }
}

fn moved_on(path: &str) -> [String; 2] {
    [coordination_error("Bad version", path), coordination_error("No node", path)]
}

#[cfg(test)]
#[path = "client_tests.rs"]
mod tests;
