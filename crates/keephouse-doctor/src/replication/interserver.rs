//! Whether the servers of a shard can copy data from each other.
//!
//! Each server asks its peers for a part that does not exist, the way replication asks for one. Only that
//! shows that the address in Keeper, the port, the network and the credentials all work. `/ping` on the
//! same port answers "Ok." to anyone.

use std::collections::{BTreeMap, BTreeSet};

use keephouse_core::check::{Finding, Severity};
use keephouse_core::sql::Query;
use keephouse_core::{Error, Node};
use keephouse_server::system::Replica;
use serde::Deserialize;

use super::facts::Look;
use super::replicas::{note_cut_off, takes_inserts};
use super::{Seen, ago, finding};
use keephouse_core::text::brief;

/// A server that has just started may not listen yet.
const JUST_STARTED_SECS: u64 = 60;

/// What a peer made of the request for a part that does not exist.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Answer {
    NoSuchPart,
    WantsPassword,
    Unreachable(String),
}

pub(super) async fn unreachable(look: &Look<'_>) -> Seen {
    let ask = |node| async move { Ok((look.replicas(node).await?, look.basics(node).await?.uptime_secs)) };
    let (answers, mut gaps) = look.servers_say(ask).await;
    for (node, (replicas, _)) in &answers {
        note_cut_off(look, &mut gaps, node, replicas);
    }
    let mut probes = Vec::new();
    for (from, (theirs, _)) in &answers {
        for (to, (replicas, uptime)) in answers.iter().filter(|(to, _)| to.id != from.id) {
            // What cannot take part in replication now is for replication/readonly-replica to report.
            let shared = replicas.iter().filter(|r| takes_inserts(r)).filter_map(|r| {
                let peer = theirs.iter().filter(|t| takes_inserts(t)).find(|t| t.zookeeper_path == r.zookeeper_path);
                let peer = peer.filter(|t| t.replica_name != r.replica_name)?;
                Some((r, peer.replica_is_active.get(&r.replica_name) == Some(&true)))
            });
            // `true` is more than `false`.
            match shared.max_by_key(|(_, is_active)| *is_active) {
                Some((replica, true)) => {
                    probes.push(async move { (*from, *to, *uptime, replica, probe(look, from, replica).await) })
                }
                Some((replica, false)) => gaps.add(
                    &to.name,
                    format!(
                        "whether {} can copy from it: Keeper does not list its replica of `{}`.`{}` as active",
                        from.name, replica.database, replica.table
                    ),
                ),
                None => {}
            }
        }
    }
    let mut findings = Vec::new();
    let (mut open, mut locked, mut without) = (Vec::new(), Vec::new(), BTreeMap::new());
    for (from, to, uptime, replica, answer) in futures_util::future::join_all(probes).await {
        match answer {
            Ok((_, Answer::NoSuchPart)) => open.push(to),
            Ok((_, Answer::WantsPassword)) => {
                locked.push(to);
                without.insert(&from.id, from);
            }
            Ok((_, Answer::Unreachable(reason))) if uptime < JUST_STARTED_SECS => {
                gaps.add(
                    &to.name,
                    format!("it started {} ago, and {} cannot copy from it yet: {reason}", ago(uptime), from.name),
                );
            }
            Ok((address, Answer::Unreachable(reason))) => {
                findings.push(judge(from, to, replica, &address, &reason));
            }
            Err(error) => gaps.add(&from.name, error),
        }
    }
    let mismatch = judge_passwords(&open, &locked);
    if mismatch.is_none() {
        // The probe has no password, so whether the servers have the right one shows only in what they copied.
        let asked = without.into_values().map(|node| async move { (node, copies(look, node).await) });
        let mut refused = Vec::new();
        for (node, copies) in futures_util::future::join_all(asked).await {
            match copies {
                Ok(Copies { refused: Some(reason), .. }) => refused.push(format!("{}: {}", node.name, brief(reason))),
                Ok(copies) if copies.worked => {}
                Ok(_) => gaps.add(
                    &node.name,
                    "its peers want a password, and it has copied nothing from them in the last day, so nobody knows \
                     whether it has the right one",
                ),
                Err(error) => gaps.add(&node.name, format!("whether its interserver password is right: {error}")),
            }
        }
        findings.extend((!refused.is_empty()).then(|| {
            finding(
                Severity::Critical,
                "interserver_http_credentials",
                "servers refuse each other's password, so they cannot copy data from each other",
                refused,
                "Give every server the same interserver_http_credentials. While it changes, <old> in that section keeps the \
                 previous one valid",
            )
        }));
    }
    findings.extend(mismatch);
    (findings, gaps)
}

/// What a server's own tries to copy parts say about its password.
#[derive(Deserialize)]
struct Copies {
    /// The error of a part that waits because a peer refused the password.
    refused: Option<String>,
    worked: bool,
}

async fn copies(look: &Look<'_>, node: &Node) -> Result<Copies, Error> {
    let query = Query::new(
        "SELECT (
                SELECT max(last_exception) FROM system.replication_queue
                WHERE position(last_exception, 'HTTP status code: 401') > 0
            ) AS found, if(found = '', NULL, found) AS refused, (
                SELECT count() > 0 FROM system.part_log
                WHERE event_type = 'DownloadPart' AND error = 0 AND event_time > now() - INTERVAL 1 DAY
            ) = 1 AS did, toBool(did) AS worked",
    );
    look.rows(node, query).await?.pop().ok_or_else(|| Error::Other("the server said nothing".into()))
}

async fn probe(look: &Look<'_>, from: &Node, replica: &Replica) -> Result<(String, Answer), Error> {
    #[derive(Deserialize)]
    struct Row {
        value: String,
    }
    let path = format!("{}/replicas/{}", replica.zookeeper_path, replica.replica_name);
    let query = Query::new("SELECT value FROM system.zookeeper WHERE path = {path:String} AND name = 'host'");
    let host = look.rows::<Row>(from, query.param("path", &path)).await?.pop();
    let field = |name: &str| {
        let lines = host.iter().flat_map(|row| row.value.lines());
        lines.filter_map(|line| line.split_once(": ")).find(|(key, _)| *key == name).map(|(_, value)| value.to_owned())
    };
    let (Some(scheme), Some(host), Some(port)) = (field("scheme"), field("host"), field("port")) else {
        return Err(Error::Other(format!("Keeper has no address for replica {}", replica.replica_name).into()));
    };
    let address = format!("{scheme}://{host}:{port}");
    let endpoint: String = format!("DataPartsExchange:{path}")
        .bytes()
        .map(|b| if b.is_ascii_alphanumeric() { char::from(b).to_string() } else { format!("%{b:02X}") })
        .collect();
    let url = format!("{address}/?endpoint={endpoint}&part=doctor_0_0_0&compress=false");
    let query = Query::new("SELECT * FROM url({url:String}, 'LineAsString', 'line String')")
        .param("url", url)
        .setting("http_max_tries", 1)
        .setting("http_connection_timeout", 3)
        .setting("http_receive_timeout", 5)
        .setting("max_execution_time", 10);
    match look.cx.sql.query(from, &query).await {
        Ok(_) => Ok((address, Answer::Unreachable("something other than ClickHouse answers there".into()))),
        Err(Error::Sql { code: Some(code), message, node }) => {
            read(code, &message).map(|answer| (address, answer)).ok_or(Error::Sql { node, code: Some(code), message })
        }
        Err(error) => Err(error),
    }
}

/// `None` when the error says nothing about the peer, such as a missing grant for `url()`.
fn read(code: i32, message: &str) -> Option<Answer> {
    const FROM_REMOTE: i32 = 86;
    const NETWORK: [i32; 5] = [1000, 198, 209, 210, 159];
    match code {
        FROM_REMOTE if message.contains("NO_SUCH_DATA_PART") => Some(Answer::NoSuchPart),
        FROM_REMOTE if message.contains("HTTP status code: 401") => Some(Answer::WantsPassword),
        FROM_REMOTE => Some(Answer::Unreachable(brief(message))),
        _ if NETWORK.contains(&code) => Some(Answer::Unreachable(brief(message))),
        _ => None,
    }
}

fn judge(from: &Node, to: &Node, replica: &Replica, address: &str, reason: &str) -> Finding {
    finding(
        Severity::Critical,
        format!("{} from {}", to.name, from.name),
        "one server cannot copy data from another, although Keeper lists both as online",
        vec![format!("asked {address}, the address Keeper has for replica {}: {reason}", replica.replica_name)],
        "Let the servers reach each other on this port, 9009 or 9010 by default: check the security group and firewall, \
         and that interserver_http_host in the configuration of the server that was asked is a name its peers can resolve",
    )
}

/// The password itself is not known here. But when some servers want one and others do not, neither kind
/// can copy from the other.
fn judge_passwords(open: &[&Node], locked: &[&Node]) -> Option<Finding> {
    if open.is_empty() || locked.is_empty() {
        return None;
    }
    let list = |nodes: &[&Node]| {
        let names: BTreeSet<_> = nodes.iter().map(|n| n.name.as_str()).collect();
        names.into_iter().collect::<Vec<_>>().join(", ")
    };
    Some(finding(
        Severity::Critical,
        "interserver_http_credentials",
        "some servers ask their peers for a password and others do not, so they cannot copy data from each other",
        vec![format!("ask for one: {}", list(locked)), format!("do not: {}", list(open))],
        "Give every server the same interserver_http_credentials",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_error_is_an_answer_only_when_it_is_about_the_peer() {
        let refused = "Received error from remote server http://b:9009/?x. HTTP status code: 500 'Internal Server Error', \
                       body: 'Code: 232. DB::Exception: No part doctor_0_0_0 in table. (NO_SUCH_DATA_PART)'";
        assert_eq!(read(86, refused), Some(Answer::NoSuchPart));
        assert_eq!(read(86, "HTTP status code: 401 'Unauthorized'"), Some(Answer::WantsPassword));
        assert!(matches!(read(86, "HTTP status code: 404 'Not Found'"), Some(Answer::Unreachable(_))));
        assert!(matches!(read(198, "Not found address of host: b"), Some(Answer::Unreachable(_))));
        assert_eq!(read(497, "Not enough privileges. READ ON URL"), None);
    }
}
