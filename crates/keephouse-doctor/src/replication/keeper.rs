//! The Keeper ensemble: who is in it, who is up, and whether the configuration files agree.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use futures_util::future::join_all;
use keephouse_core::check::{Finding, Severity};
use keephouse_core::exec::Script;
use keephouse_core::keeper::{Member, MemberRole, MemberStatus};
use keephouse_core::sql::Query;
use keephouse_core::{Error, Node, NodeId, Phase, Result};

use super::facts::{CHANGES_MACHINES, Look, Place, Places, RESTARTS};
use super::{Seen, finding, names};
use crate::{Gaps, ask_each};
use keephouse_core::text::brief;

/// Keeper itself calls a follower synced up to this many entries behind (`stale_log_gap`).
const FAR_BEHIND: u64 = 10_000;

pub(super) struct Ensemble {
    /// The member list of every Keeper that gave one, by node. Needs a majority, except on a node that
    /// is alone in an ensemble of its own.
    pub lists: Vec<(NodeId, Vec<Member>)>,
    /// Why the others gave none.
    pub refusals: Vec<String>,
    /// What each Keeper process of the cluster says about itself.
    pub statuses: BTreeMap<NodeId, Result<MemberStatus, String>>,
    /// The machine that runs each member, by the member's id.
    machines: BTreeMap<u32, NodeId>,
    /// Why a member without a machine may still have one.
    doubts: Vec<String>,
}

impl Ensemble {
    pub async fn read(look: &Look<'_>) -> Self {
        let keeper = &look.cx.keeper;
        let asked = look.keepers().into_iter().map(|node| async move {
            let (status, members) = tokio::join!(keeper.status(node), keeper.members(node));
            (node, status, members)
        });
        let mut seen = Self {
            lists: Vec::new(),
            refusals: Vec::new(),
            statuses: BTreeMap::new(),
            machines: BTreeMap::new(),
            doubts: Vec::new(),
        };
        for (node, status, members) in join_all(asked).await {
            seen.statuses.insert(node.id.clone(), status.map_err(brief));
            match members {
                Ok(mut members) => {
                    members.sort_by_key(|m| m.id);
                    seen.lists.push((node.id.clone(), members));
                }
                Err(error) => seen.refusals.push(format!("{}: {}", node.name, brief(error))),
            }
        }
        seen.place(look).await;
        seen
    }

    /// Find the machine of each member: where the host in the list and the id on the tag agree, that one. Else
    /// the process has to say which member it is, because a machine can have several names and a wrong tag.
    async fn place(&mut self, look: &Look<'_>) {
        let members = self.members().to_vec();
        let (mut by_host, mut machines) = (BTreeMap::new(), BTreeMap::new());
        let (mut unclear, mut doubts) = (BTreeMap::new(), Vec::new());
        let places = look.places(members.iter().map(|m| (m.host.as_str(), ""))).await;
        for member in &members {
            match places.of(&member.host) {
                Place::Machine(node) => {
                    by_host.insert(node.id.clone(), member.id);
                    if node.keeper_id == Some(member.id) {
                        machines.insert(member.id, node.id.clone());
                    }
                }
                Place::Elsewhere => {}
                Place::Unclear(why) => drop(unclear.insert(member.id, why)),
            }
        }
        let is_placed = |machines: &BTreeMap<u32, NodeId>, node: &Node| machines.values().any(|id| *id == node.id);
        // A Keeper without a leader does not say its id.
        let own_id = |node: &Node| self.statuses.get(&node.id)?.as_ref().ok()?.server_id;
        for node in look.keepers() {
            if let Some(id) = own_id(node).filter(|id| members.iter().any(|m| m.id == *id))
                && !is_placed(&machines, node)
            {
                // Another process can have the same id when it runs on its own. The one in the list stays.
                machines.entry(id).or_insert_with(|| node.id.clone());
            }
        }
        for (node, id) in by_host {
            machines.entry(id).or_insert(node);
        }
        for node in look.keepers().into_iter().filter(|node| own_id(node).is_none()) {
            if is_placed(&machines, node) {
                continue;
            }
            match node.keeper_id.filter(|id| members.iter().any(|m| m.id == *id) && !machines.contains_key(id)) {
                Some(id) => drop(machines.insert(id, node.id.clone())),
                None => doubts.push(format!(
                    "Keeper on {} does not say which member it is, and no member is known to run there",
                    node.name
                )),
            }
        }
        // Where its host leads does not matter once the member has a machine.
        unclear.retain(|id, _| !machines.contains_key(id));
        doubts.extend(unclear.into_values());
        (self.machines, self.doubts) = (machines, doubts);
    }

    /// The list that most Keepers agree on. Empty when none of them gave one.
    pub fn members(&self) -> &[Member] {
        let votes = |list: &Vec<Member>| self.lists.iter().filter(|(_, other)| other == list).count();
        self.lists.iter().map(|(_, list)| list).max_by_key(|list| votes(list)).map_or(&[], Vec::as_slice)
    }

    /// The machine that runs a member.
    pub fn runs(&self, member: &Member) -> Option<&NodeId> {
        self.machines.get(&member.id)
    }

    /// A check that compares the Keepers has not seen those that gave no answer.
    pub fn note_silent(&self, look: &Look<'_>, gaps: &mut Gaps) {
        for node in look.keepers() {
            if let Some(Err(reason)) = self.statuses.get(&node.id) {
                gaps.add(&node.name, reason);
            }
        }
    }

    fn voters<'s>(&'s self, look: &Look<'s>) -> Vec<Voter<'s>> {
        let voter = |member: &'s Member| {
            let machine = self.runs(member).and_then(|id| look.cx.topology.live().find(|n| n.id == *id));
            Voter { member, machine, status: machine.and_then(|node| self.statuses.get(&node.id)) }
        };
        self.members().iter().filter(|m| m.votes).map(voter).collect()
    }
}

/// A voting member, and what its process says when a machine of the cluster runs it.
struct Voter<'s> {
    member: &'s Member,
    machine: Option<&'s Node>,
    status: Option<&'s Result<MemberStatus, String>>,
}

impl<'s> Voter<'s> {
    fn says(&self) -> Option<&'s MemberStatus> {
        self.status?.as_ref().ok()
    }

    /// It takes part. One that waits for a leader or to be added runs, but keeps nobody's majority.
    fn is_up(&self) -> bool {
        self.says().is_some_and(|status| status.role != MemberRole::Waiting)
    }

    fn name(&self) -> &str {
        self.machine.map_or(&self.member.host, |node| &node.name)
    }
}

fn leaders<'v, 's>(voters: &'v [Voter<'s>]) -> Vec<&'v Voter<'s>> {
    let leads = |s: &MemberStatus| matches!(s.role, MemberRole::Leader | MemberRole::Alone);
    voters.iter().filter(|v| v.says().is_some_and(leads)).collect()
}

const NO_KEEPER: &str = "no machine of this cluster is tagged as a Keeper node, so kh cannot look at Keeper";

pub(super) async fn quorum(look: &Look<'_>) -> Seen {
    let mut gaps = Gaps::default();
    if look.keepers().is_empty() {
        gaps.add("", NO_KEEPER);
        return (Vec::new(), gaps);
    }
    let ensemble = match look.ensemble().await {
        Ok(ensemble) => ensemble,
        Err(error) => {
            gaps.add("", error);
            return (Vec::new(), gaps);
        }
    };
    if ensemble.members().is_empty() {
        let mut findings = Vec::new();
        let (reached, unread) = servers_reach_keeper(look).await;
        match reached {
            Some(true) => {
                gaps.add("", format!("Keeper works, but no node lists its members: {}", ensemble.refusals.join("; ")));
                return (findings, gaps);
            }
            Some(false) => findings.push(judge_no_quorum(look, &ensemble)),
            None => gaps.add("", format!("no Keeper lists its members: {}", ensemble.refusals.join("; "))),
        }
        gaps.extend(unread);
        return (findings, gaps);
    }
    let Judged { mut findings, mut away, mut strangers } = judge_voters(&ensemble.voters(look), &ensemble.doubts);
    for node in look.keepers().into_iter().filter(|node| node.phase == Phase::Active) {
        let member = ensemble.members().iter().find(|m| ensemble.runs(m) == Some(&node.id));
        if let Some(Err(reason)) = ensemble.statuses.get(&node.id) {
            // A voter that is silent has a finding.
            if member.is_none_or(|member| !member.votes) {
                gaps.add(&node.name, reason);
            }
            continue;
        }
        if member.is_some() {
            continue;
        }
        if ensemble.doubts.is_empty() {
            strangers.push(finding(
                Severity::Warning,
                &node.name,
                "Keeper runs on this node but is not a member, so it does not help to keep a majority",
                vec![format!("members: {}", list(ensemble.members()))],
                "Add it to the ensemble, or stop Keeper on this node and take it out of the server configuration",
            ));
        } else {
            gaps.add(
                &node.name,
                format!("cannot tell whether its Keeper is a member of the ensemble: {}", ensemble.doubts.join("; ")),
            );
        }
    }
    look.allow_for(RESTARTS, &mut away).await;
    look.allow_for(CHANGES_MACHINES, &mut strangers).await;
    findings.extend(away.into_iter().chain(strangers));
    (findings, gaps)
}

/// Whether any server can read from Keeper. `None` when no server could say, and the reasons.
async fn servers_reach_keeper(look: &Look<'_>) -> (Option<bool>, Gaps) {
    const KEEPER_EXCEPTION: i32 = 999;
    const NO_ZOOKEEPER: i32 = 225;
    let ask = |node| async move {
        look.basics(node).await?;
        let query = Query::new("SELECT count() FROM system.zookeeper WHERE path = '/keeper'");
        match look.cx.sql.query(node, &query.with_timeout(Duration::from_secs(10))).await {
            Ok(_) => Ok(true),
            // Without a majority the read hangs or fails like this. Any other error, such as a missing right, is not
            // about Keeper.
            Err(Error::Timeout { .. } | Error::Sql { code: Some(KEEPER_EXCEPTION | NO_ZOOKEEPER), .. }) => Ok(false),
            Err(error) => Err(error),
        }
    };
    let (answers, unread) = look.servers_say(ask).await;
    let reached = answers.iter().any(|(_, reaches)| *reaches);
    ((!answers.is_empty()).then_some(reached), unread)
}

fn judge_no_quorum(look: &Look<'_>, ensemble: &Ensemble) -> Finding {
    let says = |node: &Node| match ensemble.statuses.get(&node.id) {
        Some(Ok(status)) => format!("{}: runs, role {:?}", node.name, status.role).to_lowercase(),
        Some(Err(reason)) => format!("{}: {reason}", node.name),
        None => format!("{}: not asked", node.name),
    };
    let mut evidence: Vec<_> = look.keepers().into_iter().map(says).collect();
    evidence.push("no ClickHouse server can read from Keeper".into());
    finding(
        Severity::Critical,
        "Keeper",
        "Keeper has no majority: every replicated table is read-only and every insert into one fails",
        evidence,
        "Start Keeper on the nodes where it is down, with their old disks. More than half of the members must run. Do not \
         wipe a disk, reuse a server_id or force a recovery while a member with its data can still come back",
    )
}

#[derive(Default)]
struct Judged {
    /// What is wrong with the ensemble itself.
    findings: Vec<Finding>,
    /// Members that do not answer, as happens while they restart.
    away: Vec<Finding>,
    /// Members that are no machine of the cluster, as happens while machines come and go.
    strangers: Vec<Finding>,
}

fn judge_voters(voters: &[Voter], doubts: &[String]) -> Judged {
    let (total, up) = (voters.len(), voters.iter().filter(|v| v.is_up()).count());
    let majority = total / 2 + 1;
    let spare = up.saturating_sub(majority);
    let count = format!("{up} of {total} voting members answer, {majority} are needed, so {spare} more may fail");
    let Judged { mut findings, mut away, mut strangers } = Judged::default();
    for voter in voters.iter().filter(|v| !v.is_up()) {
        let mut evidence = vec![count.clone()];
        if voter.machine.is_none() {
            evidence.push(format!("server.{} is {}:{}", voter.member.id, voter.member.host, voter.member.raft_port));
            if !doubts.is_empty() {
                evidence.extend_from_slice(doubts);
                away.push(finding(
                    Severity::Warning,
                    &voter.member.host,
                    "a Keeper member does not answer, and no tag says which machine it is",
                    evidence,
                    "Find out where this host is, and start Keeper there. Do not remove the member before that is known",
                ));
                continue;
            }
            strangers.push(finding(
                Severity::Warning,
                &voter.member.host,
                "Keeper counts a member that is not a machine of this cluster",
                evidence,
                format!(
                    "If its machine is gone for good and every other member is up, remove it: reconfig remove '{}' in \
                     clickhouse-keeper-client. If it is alive, tag it",
                    voter.member.id
                ),
            ));
            continue;
        }
        if voter.says().is_some() {
            away.push(finding(
                Severity::Warning,
                voter.name(),
                "a Keeper member runs but has no leader, so it helps nobody",
                evidence,
                "Check that it reaches the other members on their raft port, 9234 by default, and look in its log for \
                 failed elections. Do not restart another Keeper before it is back",
            ));
            continue;
        }
        evidence.push(match voter.status {
            Some(Err(reason)) => reason.clone(),
            _ => "the machine is not tagged as a Keeper node".into(),
        });
        away.push(finding(
            Severity::Warning,
            voter.name(),
            "a Keeper member does not answer",
            evidence,
            "Start Keeper on this node, or replace the node. Do not restart another Keeper before it is back",
        ));
    }
    if up == total && total == 2 {
        findings.push(finding(
            Severity::Warning,
            "Keeper",
            "Keeper has two members, which is less safe than one: it stops when either of them fails",
            vec![count],
            "Add a third member",
        ));
    } else if up == total && total == 1 {
        findings.push(finding(
            Severity::Info,
            "Keeper",
            "Keeper has one member: while it is down, every replicated table is read-only",
            vec![count],
            "Run three members to survive the loss of one",
        ));
    }
    Judged { findings, away, strangers }
}

pub(super) async fn leader(look: &Look<'_>) -> Seen {
    let mut gaps = Gaps::default();
    if look.keepers().is_empty() {
        gaps.add("", NO_KEEPER);
        return (Vec::new(), gaps);
    }
    let ensemble = match look.ensemble().await {
        Ok(ensemble) if !ensemble.members().is_empty() => ensemble,
        Ok(_) => {
            gaps.add("", "no Keeper lists its members, see keeper/quorum");
            return (Vec::new(), gaps);
        }
        Err(error) => {
            gaps.add("", error);
            return (Vec::new(), gaps);
        }
    };
    ensemble.note_silent(look, &mut gaps);
    let voters = ensemble.voters(look);
    let mut findings: Vec<_> = judge_split(look, &ensemble).into_iter().chain(judge_leader(&voters)).collect();
    if findings.is_empty() && leaders(&voters).is_empty() {
        gaps.add("", "none of the Keeper members that answer is the leader, and not all of them answer");
    }
    findings.extend(judge_followers(&voters));
    (findings, gaps)
}

/// Keepers that list different members are two ensembles, each with its own data.
fn judge_split(look: &Look<'_>, ensemble: &Ensemble) -> Option<Finding> {
    let mut lists: BTreeMap<String, Vec<&Node>> = BTreeMap::new();
    for (id, members) in &ensemble.lists {
        lists.entry(list(members)).or_default().extend(look.keepers().into_iter().filter(|n| n.id == *id));
    }
    (lists.len() > 1).then(|| {
        finding(
            Severity::Critical,
            "Keeper",
            "Keeper nodes list different members, so there may be two ensembles, each with data of its own",
            lists.into_iter().map(|(list, nodes)| format!("{} list {list}", names(nodes))).collect(),
            "Stop the nodes that the ClickHouse servers do not use, before both sides take writes",
        )
    })
}

fn judge_leader(voters: &[Voter]) -> Option<Finding> {
    let leaders = leaders(voters);
    let says = |v: &Voter| match v.says() {
        Some(s) => format!("{}: {:?}, at log entry {}", v.name(), s.role, s.last_committed).to_lowercase(),
        None => format!("{}: no answer", v.name()),
    };
    let evidence = voters.iter().map(says).collect();
    if leaders.is_empty() && voters.iter().all(|voter| voter.says().is_some()) {
        return Some(finding(
            Severity::Critical,
            "Keeper",
            "all Keeper members run, but none of them is the leader, so no write works",
            evidence,
            "Look in the Keeper logs for failed elections, and check that the members reach each other on their raft port, \
             9234 by default",
        ));
    }
    let alone = leaders.iter().any(|v| v.says().is_some_and(|s| s.role == MemberRole::Alone)) && voters.len() > 1;
    if leaders.len() > 1 || alone {
        return Some(finding(
            Severity::Critical,
            "Keeper",
            if alone {
                "a Keeper leads but no other member follows it, so no write works"
            } else {
                "more than one Keeper says that it is the leader"
            },
            evidence,
            "Check that the members reach each other on their raft port, 9234 by default. Do not remove or add a member \
             until there is one leader that the others follow",
        ));
    }
    None
}

fn judge_followers(voters: &[Voter<'_>]) -> Vec<Finding> {
    let [leader] = leaders(voters)[..] else { return Vec::new() };
    let Some(lead) = leader.says() else { return Vec::new() };
    let late = voters.iter().filter_map(|voter| {
        let behind = lead.last_committed.saturating_sub(voter.says()?.last_committed);
        (behind > FAR_BEHIND).then_some((voter, behind))
    });
    late.map(|(voter, behind)| {
        finding(
            Severity::Warning,
            voter.name(),
            "a Keeper member is far behind the leader, so it is no real spare",
            vec![format!("{behind} log entries behind {}", leader.name())],
            "If it does not catch up within a minute, look at the disk of this node, and at the network between it and the \
             leader",
        )
    })
    .collect()
}

pub(super) async fn reconfiguration(look: &Look<'_>) -> Seen {
    let mut gaps = Gaps::default();
    let ensemble = match look.ensemble().await {
        Ok(ensemble) if !look.keepers().is_empty() => ensemble,
        Ok(_) => {
            gaps.add("", NO_KEEPER);
            return (Vec::new(), gaps);
        }
        Err(error) => {
            gaps.add("", error);
            return (Vec::new(), gaps);
        }
    };
    let mut findings = Vec::new();
    for node in look.keepers() {
        match ensemble.statuses.get(&node.id) {
            Some(Ok(MemberStatus { reconfiguration_enabled: Some(true), .. })) => {}
            Some(Ok(MemberStatus { reconfiguration_enabled: Some(false), .. })) => findings.push(finding(
                Severity::Warning,
                &node.name,
                "Keeper does not allow members to be added or removed, so kh cannot replace a node that runs it",
                vec!["enable_reconfiguration is off".into()],
                "First make raft_configuration in the configuration file match the members Keeper lists: see \
                 keeper/config-files. Then set <enable_reconfiguration>true</enable_reconfiguration> in <keeper_server> on \
                 every Keeper node, and restart them one at a time",
            )),
            Some(Ok(_)) => gaps.add(
                &node.name,
                "nobody can tell whether enable_reconfiguration is on: the configuration of Keeper has changed since it \
                 started, or takes the value from elsewhere. In the first case a restart of Keeper settles it",
            ),
            Some(Err(reason)) => gaps.add(&node.name, reason),
            None => {}
        }
    }
    (findings, gaps)
}

/// The merged configuration that Keeper and ClickHouse write for themselves.
///
/// Keeper writes it into its storage folder when it starts and at every change after that, so that one counts. At the start
/// it also writes one next to its configuration, if it may write there. That one says where the storage is, but may be old.
/// Without it, only the main file can say so. Other files next to that one may name another folder, so the one that the
/// package uses, /var/lib/clickhouse/coordination, is tried as well.
///
/// The files hold passwords, so only the parts with member names leave the node. Comments go first, because the
/// packaged files have examples in them.
const READ_FILES: &str = r#"plain() {
  awk 'BEGIN { RS = "<!--" } NR == 1 { print; next } { print substr($0, index($0, "-->") + 3) }' "$1" | tr '\n' ' '
}
main=/etc/clickhouse-keeper/keeper_config.xml
started=$(ls -t /etc/clickhouse-keeper/*-preprocessed.xml 2>/dev/null | head -n 1)
storage= packaged=
[ -r "$started" ] || packaged=/var/lib/clickhouse/coordination
if [ -r "${started:-$main}" ]; then
  text=$(plain "${started:-$main}")
  value() { printf '%s' "$text" | grep -o "<$1>[^<]*" | head -n 1 | sed 's/^[^>]*> *//; s/ *$//; s/&amp;/\&/g'; }
  # The order in which Keeper itself looks.
  storage=$(value storage_path)
  for below in log_storage_path snapshot_storage_path; do
    [ -n "$storage" ] || { storage=$(value $below); storage=${storage%/*}; }
  done
fi
# A server can have its merged files in the same folder, and those say nothing about Keeper.
newest=$(ls -t "${storage:-/var/lib/clickhouse-keeper}"/preprocessed_configs/*.xml "$packaged"/preprocessed_configs/*.xml \
  2>/dev/null | while IFS= read -r file; do
    plain "$file" | grep -q '<keeper_server[ >]' && printf '%s' "$file" && break
  done)
for file in "$newest" /var/lib/clickhouse/preprocessed_configs/config.xml; do
  [ -r "$file" ] || continue
  text=$(plain "$file")
  printf 'file %s\n' "$file"
  printf '%s' "$text" | grep -o '<raft_configuration[ >].*</raft_configuration>' | sed 's/^/raft /'
  printf '%s' "$text" | grep -o '<zookeeper[ >].*</zookeeper>' | grep -o '<host>[^<]*</host>' | sed 's/^/client /'
done
true"#;

/// What one configuration file says about Keeper.
#[derive(Debug, Default, PartialEq, Eq)]
struct File {
    path: String,
    /// `raft_configuration`: id to host and port.
    raft: Option<BTreeMap<u32, (String, String)>>,
    /// The hosts in `<zookeeper>`, which ClickHouse connects to.
    client: BTreeSet<String>,
}

impl File {
    fn hosts(&self) -> Vec<&str> {
        let raft = self.raft.iter().flat_map(BTreeMap::values).map(|(host, _)| host);
        raft.chain(&self.client).map(String::as_str).collect()
    }
}

fn parse_files(text: &str) -> Vec<File> {
    let tag = |text: &str, name: &str| {
        let (_, rest) = text.split_once(&format!("<{name}>"))?;
        Some(rest.split_once(&format!("</{name}>"))?.0.trim().to_owned())
    };
    let mut files: Vec<File> = Vec::new();
    for line in text.lines() {
        match (line.split_once(' '), files.last_mut()) {
            (Some(("file", path)), _) => files.push(File { path: path.to_owned(), ..File::default() }),
            (Some(("raft", xml)), Some(file)) => {
                let servers = xml.split("<server>").skip(1);
                let server = |s: &str| Some((tag(s, "id")?.parse().ok()?, (tag(s, "hostname")?, tag(s, "port")?)));
                file.raft = Some(servers.filter_map(server).collect());
            }
            (Some(("client", xml)), Some(file)) => file.client.extend(tag(xml, "host")),
            _ => {}
        }
    }
    files
}

pub(super) async fn config_files(look: &Look<'_>) -> Seen {
    let ask = |node| async move {
        let output =
            look.cx.exec.run(node, &Script::new("read the Keeper members from the configuration", READ_FILES)).await?;
        if !output.success() || output.truncated {
            return Err(Error::Exec {
                node: node.name.clone(),
                status: output.status.to_string(),
                stderr: if output.truncated { "the output was cut short".into() } else { output.stderr },
            });
        }
        Ok(parse_files(&output.stdout))
    };
    let (files, mut gaps) = ask_each(look.cx.topology.live(), ask).await;
    let ensemble = match look.ensemble().await {
        Ok(ensemble) if !ensemble.members().is_empty() => ensemble,
        Ok(_) => {
            gaps.add("", "no Keeper lists its members, see keeper/quorum");
            return (Vec::new(), gaps);
        }
        Err(error) => {
            gaps.add("", error);
            return (Vec::new(), gaps);
        }
    };
    let members = ensemble.members();
    let named: BTreeSet<&str> = files.iter().flat_map(|(_, files)| files).flat_map(File::hosts).collect();
    let hosts = Hosts { ensemble: &ensemble, places: look.places(named.into_iter().map(|host| (host, ""))).await };
    let mut findings = Vec::new();
    for (node, files) in &files {
        let raft: Vec<_> = files.iter().filter_map(|f| Some((&f.path, f.raft.as_ref()?))).collect();
        let client: Vec<_> = files.iter().filter(|f| !f.client.is_empty()).collect();
        if raft.is_empty() && node.has_role(keephouse_core::Role::Keeper) {
            gaps.add(
                &node.name,
                "found no raft_configuration in the merged configuration that Keeper writes into preprocessed_configs in its \
                 storage folder",
            );
        }
        if client.is_empty() && node.has_role(keephouse_core::Role::Server) {
            gaps.add(&node.name, "found no <zookeeper> section in /var/lib/clickhouse/preprocessed_configs/config.xml");
        }
        if let Some(why) = files.iter().flat_map(File::hosts).find_map(|host| hosts.is_unclear(host, members)) {
            gaps.add(&node.name, why);
            continue;
        }
        findings.extend(raft.iter().filter_map(|(path, raft)| judge_raft_file(&hosts, node, path, raft, members)));
        findings.extend(client.iter().filter_map(|file| judge_client_file(&hosts, node, file, members)));
    }
    look.allow_for(CHANGES_MACHINES, &mut findings).await;
    (findings, gaps)
}

/// The machines behind the host names in configuration files.
struct Hosts<'a> {
    ensemble: &'a Ensemble,
    places: Places<'a>,
}

impl Hosts<'_> {
    /// Why nobody can tell whether a host in a file is a member.
    fn is_unclear(&self, host: &str, members: &[Member]) -> Option<String> {
        match self.places.of(host) {
            Place::Unclear(why) if !members.iter().any(|m| m.host == host) => Some(why),
            _ => None,
        }
    }

    /// Whether a host in a file is a member, under this name or under another one of its machine.
    fn is(&self, host: &str, member: &Member) -> bool {
        host == member.host
            || self.places.machine(host).is_some_and(|node| self.ensemble.runs(member) == Some(&node.id))
    }
}

fn list(members: &[Member]) -> String {
    members.iter().map(|m| format!("{}={}:{}", m.id, m.host, m.raft_port)).collect::<Vec<_>>().join(", ")
}

fn judge_raft_file(
    hosts: &Hosts<'_>,
    node: &Node,
    path: &str,
    file: &BTreeMap<u32, (String, String)>,
    members: &[Member],
) -> Option<Finding> {
    let matches = |m: &Member, (host, port): &(String, String)| hosts.is(host, m) && *port == m.raft_port.to_string();
    let not_in_file: Vec<_> =
        members.iter().filter(|m| !file.get(&m.id).is_some_and(|entry| matches(m, entry))).cloned().collect();
    let not_a_member: Vec<_> = file
        .iter()
        .filter(|(id, entry)| !members.iter().any(|m| m.id == **id && matches(m, entry)))
        .map(|(id, (host, port))| format!("{id}={host}:{port}"))
        .collect();
    if not_in_file.is_empty() && not_a_member.is_empty() {
        return None;
    }
    let mut evidence = vec![format!("file {path}")];
    if !not_in_file.is_empty() {
        evidence.push(format!("members the file lacks: {}", list(&not_in_file)));
    }
    if !not_a_member.is_empty() {
        evidence.push(format!("in the file but not a member: {}", not_a_member.join(", ")));
    }
    Some(finding(
        Severity::Warning,
        &node.name,
        "raft_configuration names other members than Keeper has: Keeper goes by the file when it starts on an empty disk or \
         with enable_reconfiguration off, and may then drop members",
        evidence,
        format!(
            "Write the members Keeper has into raft_configuration on this node: {}. No restart is needed",
            list(members)
        ),
    ))
}

fn judge_client_file(hosts: &Hosts<'_>, node: &Node, file: &File, members: &[Member]) -> Option<Finding> {
    let gone: Vec<_> = file.client.iter().filter(|host| !members.iter().any(|m| hosts.is(host, m))).cloned().collect();
    let unused: Vec<_> = members
        .iter()
        .filter(|m| m.votes && !file.client.iter().any(|host| hosts.is(host, m)))
        .map(|m| m.host.clone())
        .collect();
    if gone.is_empty() && unused.is_empty() {
        return None;
    }
    let mut evidence = vec![format!("file {}", file.path)];
    if !gone.is_empty() {
        evidence.push(format!("listed but not a member: {}", gone.join(", ")));
    }
    if !unused.is_empty() {
        evidence.push(format!("members it does not list: {}", unused.join(", ")));
    }
    let none_left = gone.len() == file.client.len();
    Some(finding(
        if none_left { Severity::Critical } else { Severity::Warning },
        &node.name,
        if none_left {
            "none of the hosts in <zookeeper> is a Keeper member: this server finds no Keeper the next time it connects"
        } else {
            "<zookeeper> lists other hosts than Keeper has members, so this server has fewer Keepers to turn to"
        },
        evidence,
        "Correct <zookeeper> in the server's configuration. ClickHouse reads the change without a restart",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn files_are_read_without_their_comments_and_secrets() {
        let text = "file /k.xml\nraft <raft_configuration replace=\"1\"> <server> <id>1</id> <hostname>a</hostname> \
                    <port>9234</port> </server> <server><id>4</id><hostname>d</hostname><port>9234</port></server> \
                    </raft_configuration>\nfile /c.xml\nclient <host>a</host>\nclient <host>b</host>\n";
        let files = parse_files(text);
        let entry = |host: &str| (host.to_owned(), "9234".to_owned());
        assert_eq!(files[0].raft, Some(BTreeMap::from([(1, entry("a")), (4, entry("d"))])));
        assert_eq!(files[1].raft, None);
        assert_eq!(files[1].client, BTreeSet::from(["a".to_owned(), "b".to_owned()]));
    }

    /// The ids in the file about Keeper that the script finds when these files exist, the newest last.
    fn ids_found(name: &str, files: &[(&str, &str)]) -> Vec<u32> {
        let root = std::env::temp_dir().join(format!("kh-keeper-files-{}-{name}", std::process::id()));
        std::fs::create_dir_all(&root).unwrap();
        for (seconds, (path, text)) in (1..).zip(files) {
            let path = root.join(path.trim_start_matches('/'));
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, text.replace("/var/lib", &format!("{}/var/lib", root.display()))).unwrap();
            let written = std::time::UNIX_EPOCH + Duration::from_secs(seconds);
            std::fs::File::options().write(true).open(&path).unwrap().set_modified(written).unwrap();
        }
        let here = |folder: &str| format!("{}{folder}", root.display());
        let script = READ_FILES
            .replace("/etc/clickhouse-keeper", &here("/etc/clickhouse-keeper"))
            .replace("/var/lib/clickhouse", &here("/var/lib/clickhouse"));
        let output = std::process::Command::new("bash").args(["-c", &script]).output().unwrap();
        std::fs::remove_dir_all(&root).unwrap();
        assert!(output.status.success(), "{output:?}");
        let files = parse_files(&String::from_utf8(output.stdout).unwrap());
        files.into_iter().filter_map(|file| file.raft).flat_map(BTreeMap::into_keys).collect()
    }

    #[test]
    fn the_file_that_keeper_uses_is_found() {
        const MAIN: &str = "/etc/clickhouse-keeper/keeper_config.xml";
        const STARTED: &str = "/etc/clickhouse-keeper/keeper_config-preprocessed.xml";
        const PACKAGED: &str = "/var/lib/clickhouse/coordination/preprocessed_configs/keeper_config.xml";
        const OTHER: &str = "/var/lib/a&b/preprocessed_configs/keeper_config.xml";
        let config = |id: u32, storage: &str| {
            format!(
                "<clickhouse>\n<!-- <storage_path>/wrong</storage_path> --><keeper_server>{storage}\n<raft_configuration><server>\
                 <id>{id}</id><hostname>a</hostname><port>9234</port></server></raft_configuration></keeper_server></clickhouse>"
            )
        };
        let other = "<storage_path>/var/lib/a&amp;b</storage_path>";
        let packaged = "<log_storage_path>/var/lib/clickhouse/coordination/log</log_storage_path>";
        let users = "/var/lib/clickhouse/coordination/preprocessed_configs/users.xml";
        for (name, files, ids) in [
            ("changed", vec![(STARTED, config(1, other)), (OTHER, config(2, other))], vec![2]),
            // What was merged at the start may be old.
            ("no-storage", vec![(PACKAGED, config(3, "")), (STARTED, config(1, other))], vec![]),
            // Keeper may not write into /etc.
            ("main-only", vec![(MAIN, config(1, packaged)), (PACKAGED, config(2, packaged))], vec![2]),
            ("main-names-it", vec![(MAIN, config(1, other)), (OTHER, config(2, other))], vec![2]),
            ("moved-by-another-file", vec![(MAIN, config(1, other)), (PACKAGED, config(2, packaged))], vec![2]),
            (
                "shared",
                vec![(STARTED, config(1, packaged)), (PACKAGED, config(2, "")), (users, "<users/>".into())],
                vec![2],
            ),
            ("nothing", vec![], vec![]),
        ] {
            let files: Vec<_> = files.iter().map(|(path, text)| (*path, text.as_str())).collect();
            assert_eq!(ids_found(name, &files), ids, "{name}");
        }
    }

    /// Findings about three voters that say this about themselves: role and last log entry.
    fn judged(says: [Option<(MemberRole, u64)>; 3]) -> Vec<String> {
        let sim = keephouse_testkit::SimCluster::shape(1, 3).build();
        let nodes = ["s1r1", "s1r2", "s1r3"].map(|name| sim.node(name));
        let members = [1, 2, 3].map(|id| Member { id, host: format!("k{id}"), raft_port: 9234, votes: true });
        let statuses = says.map(|says| {
            let status = |(role, last_committed)| MemberStatus {
                server_id: None,
                role,
                last_committed,
                version: "26.3.1.1".into(),
                reconfiguration_enabled: Some(true),
            };
            says.map(status).ok_or_else(|| "connection refused".to_owned())
        });
        let voters: Vec<_> = (0..3)
            .map(|i| Voter { member: &members[i], machine: Some(&nodes[i]), status: Some(&statuses[i]) })
            .collect();
        let found =
            judge_leader(&voters).into_iter().chain(judge_followers(&voters)).chain(judge_voters(&voters, &[]).away);
        found
            .map(|f| format!("{:?} {}: {}", f.severity, f.subject, f.message.split([':', ',']).next().unwrap()))
            .collect()
    }

    #[test]
    fn one_leader_with_followers_that_keep_up_is_healthy() {
        use MemberRole::{Alone, Follower, Leader, Waiting};
        assert_eq!(judged([Some((Follower, 5)), Some((Leader, 9000)), Some((Follower, 8999))]), Vec::<String>::new());
        assert_eq!(
            judged([Some((Follower, 5)), Some((Leader, 10_006)), Some((Follower, 10_006))]),
            ["Warning s1r1: a Keeper member is far behind the leader"]
        );
        assert_eq!(judged([Some((Follower, 5)); 3]), ["Critical Keeper: all Keeper members run"], "nobody leads");
        assert_eq!(
            judged([Some((Leader, 5)), Some((Follower, 5)), Some((Waiting, 5))]),
            ["Warning s1r3: a Keeper member runs but has no leader"]
        );
        assert_eq!(
            judged([Some((Leader, 5)), Some((Leader, 5)), Some((Follower, 5))]),
            ["Critical Keeper: more than one Keeper says that it is the leader"]
        );
        assert_eq!(
            judged([Some((Alone, 5)), None, Some((Follower, 5))]),
            [
                "Critical Keeper: a Keeper leads but no other member follows it",
                "Warning s1r2: a Keeper member does not answer"
            ]
        );
    }

    /// Nobody else would say so: it is no voter that is missed.
    #[tokio::test(start_paused = true)]
    async fn a_silent_keeper_that_is_no_member_is_not_passed_over() {
        use keephouse_testkit::{Fault, Kind, On, SimCluster};
        let sim = SimCluster::shape(2, 2).build();
        sim.with(|state| drop(state.keeper.members.remove(&3)));
        sim.inject(On::next(Kind::KeeperStatus).matching("s2r1").always(), Fault::Fails("no shell".into()));
        let (cx, shared) = (sim.check_cx(), super::super::facts::Shared::default());
        let (_, gaps) = quorum(&Look::new(&cx, &shared, None)).await;
        let gaps = gaps.finish(vec![]).gaps;
        assert!(gaps.iter().any(|gap| gap.place == "s2r1" && gap.reason.contains("no shell")), "{gaps:?}");
    }

    #[test]
    fn a_member_is_not_given_up_while_its_machine_may_only_be_silent() {
        let member = Member { id: 3, host: "k3".into(), raft_port: 9234, votes: true };
        let voter = [Voter { member: &member, machine: None, status: None }];
        let gone = judge_voters(&voter, &[]);
        assert!(gone.away.is_empty(), "a restart does not explain it");
        assert!(gone.strangers[0].fix.as_ref().unwrap().contains("reconfig remove '3'"));
        let silent = judge_voters(&voter, &["Keeper on s2r1 gives no answer".into()]);
        assert!(silent.strangers.is_empty());
        assert!(silent.away[0].fix.as_ref().unwrap().contains("Do not remove the member"));
    }
}
