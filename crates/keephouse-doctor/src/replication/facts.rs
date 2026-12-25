//! What several checks need to know, read once and shared.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use futures_util::future::join_all;
use keephouse_core::check::{CheckCx, Finding, Severity};
use keephouse_core::exec::Script;
use keephouse_core::lease::{FREE, Holder, LEASE_TTL, lock_path};
use keephouse_core::sql::{Query, literal};
use keephouse_core::{Error, Node, Result, Role};
use keephouse_schema::{Inventory, Secrets};
use keephouse_server::system::{self, ClusterMember, Replica};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use tokio::sync::OnceCell;

use super::keeper::Ensemble;
use super::replicas::takes_inserts;
use crate::gaps::shows_all_rows;
use crate::{Gaps, ask_each};

/// How long an answer is good for. Long enough for the checks of one run, which start together, and too
/// short for a later run to see it.
const FRESH: Duration = Duration::from_secs(10);

type Answer<T> = Arc<OnceCell<Result<Arc<T>, String>>>;

/// The last answers to one question, by node. On a cluster with thousands of tables `system.replicas`
/// costs Keeper a request per table, so eight checks must not each read it.
struct Recent<T>(Mutex<BTreeMap<String, (Instant, Answer<T>)>>);

impl<T> Default for Recent<T> {
    fn default() -> Self {
        Self(Mutex::default())
    }
}

impl<T> Recent<T> {
    async fn get(&self, key: &str, read: impl Future<Output = Result<T>>) -> Result<Arc<T>> {
        let answer = {
            let mut known = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            known.retain(|_, (asked, _)| asked.elapsed() < FRESH);
            known.entry(key.to_owned()).or_insert_with(|| (Instant::now(), Answer::default())).1.clone()
        };
        let answer = answer.get_or_init(|| async { read.await.map(Arc::new).map_err(|e| e.to_string()) }).await;
        answer.clone().map_err(|reason| Error::Other(reason.into()))
    }
}

#[derive(Default)]
pub(super) struct Shared {
    basics: Recent<Basics>,
    shows_tables: Recent<()>,
    replicas: Recent<Vec<Replica>>,
    hosts: Recent<Vec<ClusterMember>>,
    inventories: Recent<Inventory>,
    ensemble: Recent<Ensemble>,
    operation: Recent<Option<Operation>>,
    addresses: Recent<BTreeMap<String, BTreeSet<String>>>,
}

/// What a server says without looking at its tables or at Keeper, so that it answers in any state.
#[derive(Debug, Clone, Deserialize)]
pub(super) struct Basics {
    pub version: String,
    pub server_uuid: String,
    pub uptime_secs: u64,
    pub time_zone: String,
    pub utc_offset_secs: i64,
    pub macros: BTreeMap<String, String>,
}

/// A `kh` operation that holds the lock of this cluster.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Operation {
    /// `None` when another version of `kh` wrote a lock that this one cannot read.
    kind: Option<String>,
    about: String,
}

/// Operations that change which machines there are.
pub(super) const CHANGES_MACHINES: &[&str] = &["add", "remove", "replace"];
/// Operations that stop servers or Keepers for a while, some to start them in another version.
pub(super) const RESTARTS: &[&str] = &["restart", "upgrade", "finish-upgrade", "add", "remove", "replace"];

pub(super) const NO_ADDRESS: &str = "the machines find no address for it";

/// Where a host name leads.
pub(super) enum Place<'a> {
    Machine(&'a Node),
    /// To no machine of this cluster.
    Elsewhere,
    /// Nobody knows, for this reason. A name without an address is one of these: its record may be gone with its machine,
    /// or the name service may be away.
    Unclear(String),
}

pub(super) struct Places<'a> {
    machines: BTreeMap<String, &'a Node>,
    /// Why nobody knows where these lead.
    unclear: BTreeMap<String, String>,
}

impl<'a> Places<'a> {
    pub fn of(&self, host: &str) -> Place<'a> {
        match (self.machines.get(host), self.unclear.get(host)) {
            (Some(node), _) => Place::Machine(node),
            (None, Some(reason)) => Place::Unclear(format!("nobody could say where {host} leads: {reason}")),
            (None, None) => Place::Elsewhere,
        }
    }

    pub fn machine(&self, host: &str) -> Option<&'a Node> {
        self.machines.get(host).copied()
    }
}

/// One look at the cluster by one check.
pub(super) struct Look<'a> {
    pub cx: &'a CheckCx,
    shared: &'a Shared,
    /// The look a few seconds earlier.
    before: Option<&'a Look<'a>>,
    /// The tables that this look saw, by the ID of the node.
    seen: Mutex<BTreeMap<String, Arc<Vec<Replica>>>>,
}

impl<'a> Look<'a> {
    pub fn new(cx: &'a CheckCx, shared: &'a Shared, before: Option<&'a Look<'a>>) -> Self {
        Self { cx, shared, before, seen: Mutex::default() }
    }

    pub fn servers(&self) -> Vec<&'a Node> {
        self.cx.topology.with_role(Role::Server).collect()
    }

    pub fn keepers(&self) -> Vec<&'a Node> {
        self.cx.topology.with_role(Role::Keeper).collect()
    }

    /// Ask every server the same thing.
    pub async fn servers_say<T, Fut>(&self, ask: impl Fn(&'a Node) -> Fut) -> (Vec<(&'a Node, T)>, Gaps)
    where
        Fut: Future<Output = Result<T>>,
    {
        ask_each(self.servers(), ask).await
    }

    pub async fn rows<T: DeserializeOwned>(&self, node: &Node, query: Query) -> Result<Vec<T>> {
        self.cx.sql.query(node, &query).await?.decode()
    }

    pub async fn basics(&self, node: &Node) -> Result<Arc<Basics>> {
        let query = Query::new(
            "SELECT version() AS version, toString(serverUUID()) AS server_uuid, uptime() AS uptime_secs,
                timezone() AS time_zone, timeZoneOffset(now()) AS utc_offset_secs,
                (SELECT mapFromArrays(groupArray(macro), groupArray(substitution)) FROM system.macros) AS macros",
        );
        let read = async {
            self.rows(node, query)
                .await?
                .pop()
                .ok_or_else(|| Error::Other("the server said nothing about itself".into()))
        };
        self.shared.basics.get(node.id.as_str(), read).await
    }

    /// Whether what the node says about its tables can be believed. A server that is still loading them
    /// does not answer for minutes, and one whose user lacks a grant leaves tables out without a word.
    pub async fn shows_all_tables(&self, node: &Node) -> Result<()> {
        let sql = &*self.cx.sql;
        let read = async {
            let loading = system::loading(sql, node).await?;
            if loading.waiting > 0 {
                let started = super::ago(self.basics(node).await?.uptime_secs);
                let message = format!(
                    "the server started {started} ago and is still loading its tables: {} jobs to go",
                    loading.waiting
                );
                return Err(Error::Other(message.into()));
            }
            if !system::sees_every_table(sql, node).await? {
                let message = "the ClickHouse user that kh uses may not see every table; run GRANT SHOW ON *.* TO that user, and drop row \
                     policies on system tables that apply to it";
                return Err(Error::Other(message.into()));
            }
            Ok(())
        };
        self.shared.shows_tables.get(node.id.as_str(), read).await.map(|_| ())
    }

    pub async fn replicas(&self, node: &Node) -> Result<Arc<Vec<Replica>>> {
        self.shows_all_tables(node).await?;
        let replicas = self.shared.replicas.get(node.id.as_str(), system::replicas(&*self.cx.sql, node)).await?;
        self.seen.lock().unwrap_or_else(PoisonError::into_inner).insert(node.id.to_string(), replicas.clone());
        Ok(replicas)
    }

    /// Whether the look before saw that this table was well, or was not there. Not when it could not read the server.
    pub fn was_well(&self, node: &Node, replica: &Replica) -> bool {
        let Some(before) = self.before else { return false };
        let seen = before.seen.lock().unwrap_or_else(PoisonError::into_inner);
        let is_it = |r: &&Replica| (&r.database, &r.table) == (&replica.database, &replica.table);
        seen.get(node.id.as_str()).is_some_and(|all| all.iter().find(is_it).is_none_or(takes_inserts))
    }

    /// The lines of `remote_servers`. Clusters that a `Replicated` database defines are left out.
    pub async fn hosts(&self, node: &Node) -> Result<Arc<Vec<ClusterMember>>> {
        let read = async {
            shows_all_rows(&*self.cx.sql, node, &["clusters"]).await?;
            let mut hosts = system::clusters(&*self.cx.sql, node).await?;
            hosts.retain(|host| !host.of_database);
            Ok(hosts)
        };
        self.shared.hosts.get(node.id.as_str(), read).await
    }

    pub async fn inventory(&self, node: &Node) -> Result<Arc<Inventory>> {
        self.shows_all_tables(node).await?;
        self.shared.inventories.get(node.id.as_str(), Inventory::read(&*self.cx.sql, node, Secrets::Avoid)).await
    }

    pub async fn ensemble(&self) -> Result<Arc<Ensemble>> {
        self.shared.ensemble.get("", async { Ok(Ensemble::read(self).await) }).await
    }

    /// The servers of each shard: the shard a server says it is in, or the one on its tag when it does
    /// not answer.
    pub async fn shards(&self) -> BTreeMap<String, Vec<&'a Node>> {
        let (answers, _) = self.servers_say(|node| self.basics(node)).await;
        let mut shards: BTreeMap<String, Vec<&Node>> = BTreeMap::new();
        for node in self.servers() {
            let said = answers.iter().find(|(n, _)| n.id == node.id).and_then(|(_, b)| b.macros.get("shard").cloned());
            if let Some(shard) = said.or_else(|| node.shard.clone()) {
                shards.entry(shard).or_default().push(node);
            }
        }
        shards
    }

    /// The machine behind a host name or address from a configuration.
    pub fn machine(&self, host: &str, address: &str) -> Option<&'a Node> {
        let is = |node: &&Node| {
            node.host == host
                || node.name == host
                || node.address.as_deref().is_some_and(|a| a == host || (!address.is_empty() && a == address))
        };
        self.cx.topology.live().find(is)
    }

    /// Where hosts from a configuration lead. Each comes with its address where that is known, or with nothing.
    pub async fn places<'h>(&self, hosts: impl IntoIterator<Item = (&'h str, &'h str)>) -> Places<'a> {
        let mut places = Places { machines: BTreeMap::new(), unclear: BTreeMap::new() };
        let mut others = BTreeSet::new();
        for (host, address) in hosts {
            match self.machine(host, address) {
                Some(node) => drop(places.machines.insert(host.to_owned(), node)),
                None => drop(others.insert(host.to_owned())),
            }
        }
        others.retain(|host| !places.machines.contains_key(host));
        if others.is_empty() {
            return places;
        }
        // It may be another name of a machine than the one on its tag.
        let tagged = self.cx.topology.live().map(|node| node.host.clone());
        match self.addresses(others.iter().cloned().chain(tagged).collect()).await {
            Ok(addresses) => {
                let of = |host: &str| addresses.get(host).into_iter().flatten();
                for host in others {
                    let leads_to = |node: &&Node| {
                        of(&host).any(|a| node.address.as_ref() == Some(a) || of(&node.host).any(|b| a == b))
                    };
                    let is_unknown = |node: &&Node| node.address.is_none() && !addresses.contains_key(&node.host);
                    if let Some(node) = self.cx.topology.live().find(leads_to) {
                        places.machines.insert(host, node);
                    } else if !addresses.contains_key(&host) {
                        places.unclear.insert(host, NO_ADDRESS.into());
                    } else if let Some(node) = self.cx.topology.live().find(is_unknown) {
                        places.unclear.insert(host, format!("the address of {} is not known either", node.name));
                    }
                }
            }
            Err(error) => places.unclear = others.into_iter().map(|host| (host, error.to_string())).collect(),
        }
        places
    }

    /// The addresses that the machines of the cluster find for each of these names, without those that lead a machine to
    /// itself. A name that none of them finds is left out.
    ///
    /// # Errors
    /// When no machine could be asked.
    pub async fn addresses(&self, hosts: BTreeSet<String>) -> Result<Arc<BTreeMap<String, BTreeSet<String>>>> {
        // One may be down, and a machine often finds its own name at a loopback address.
        const ASKED: usize = 3;
        let words = hosts.iter().map(|host| shell(host)).collect::<Vec<_>>().join(" ");
        let read = async {
            let body = format!(
                "command -v getent >/dev/null || {{ echo 'getent is not installed' >&2; exit 127; }}
                for host in {words}; do
                    getent -- ahosts \"$host\" | while read -r address _; do printf '%s %s\\n' \"$host\" \"$address\"; done
                done
                true"
            );
            let script = Script::new("find the addresses of host names", body);
            let asked = self.cx.topology.live().take(ASKED).map(|node| self.cx.exec.run(node, &script));
            let mut last = Error::Other("there is no machine to ask where host names lead".into());
            let mut found: Option<BTreeMap<String, BTreeSet<String>>> = None;
            for answer in join_all(asked).await {
                match answer {
                    Ok(output) if output.success() && !output.truncated => {
                        let found = found.get_or_insert_default();
                        for line in output.stdout.lines() {
                            let mut words = line.split_whitespace();
                            if let (Some(host), Some(address)) = (words.next(), words.next()) {
                                let addresses = found.entry(host.to_owned()).or_default();
                                addresses.extend((!is_loopback(address)).then(|| address.to_owned()));
                            }
                        }
                    }
                    Ok(output) => last = Error::Other(format!("getent failed: {}", output.stderr).into()),
                    Err(error) => last = error,
                }
            }
            found.ok_or(last)
        };
        self.shared.addresses.get(&words, read).await
    }

    /// The `kh` operation that is running on this cluster, from the lock it holds.
    pub async fn operation(&self) -> Result<Option<Operation>> {
        #[derive(Deserialize)]
        struct Lock {
            value: String,
            age_secs: i64,
        }
        let read = async {
            let mut last = Error::Other("no server to ask for the lock of a running operation".into());
            for node in self.servers() {
                let clusters = match self.hosts(node).await {
                    Ok(hosts) => hosts.iter().map(|h| h.cluster.clone()).collect::<BTreeSet<_>>(),
                    Err(error) => {
                        last = error;
                        continue;
                    }
                };
                let folders = clusters.iter().map(|cluster| lock_path(cluster).trim_end_matches("/lock").to_owned());
                let query = Query::new(
                    "SELECT value, dateDiff('second', mtime, now()) AS age_secs FROM system.zookeeper
                    WHERE path IN {folders:Array(String)} AND name = 'lock' AND value != {free:String}",
                )
                .param("folders", array(folders))
                .param("free", FREE);
                match self.rows::<Lock>(node, query).await {
                    Ok(locks) => return Ok(running(locks.iter().map(|l| (l.value.as_str(), l.age_secs)))),
                    Err(error) => last = error,
                }
            }
            Err(last)
        };
        self.shared.operation.get("", read).await.map(|operation| (*operation).clone())
    }

    /// What an operation causes for a while is no problem while it runs. `kinds` are the operations that can
    /// cause these findings.
    pub async fn allow_for(&self, kinds: &[&str], findings: &mut [Finding]) {
        if findings.iter().any(|f| f.severity == Severity::Warning)
            && let Ok(Some(operation)) = self.operation().await
            && operation.kind.as_deref().is_some_and(|kind| kinds.contains(&kind))
        {
            for finding in findings.iter_mut().filter(|f| f.severity == Severity::Warning) {
                finding.severity = Severity::Info;
                finding.evidence.push(format!("this can be the work of {}", operation.about));
            }
        }
    }
}

/// The value of an `Array(String)` parameter.
pub(super) fn array(items: impl IntoIterator<Item = String>) -> String {
    format!("[{}]", items.into_iter().map(|item| literal(&item)).collect::<Vec<_>>().join(","))
}

/// Text as one word for the shell.
pub(super) fn shell(text: &str) -> String {
    format!("'{}'", text.replace('\'', r"'\''"))
}

pub(super) fn is_loopback(address: &str) -> bool {
    address.parse::<std::net::IpAddr>().is_ok_and(|address| address.is_loopback())
}

/// The holder of a lock that was renewed lately. A lock that a crashed run left behind does not count.
fn running<'a>(mut locks: impl Iterator<Item = (&'a str, i64)>) -> Option<Operation> {
    let (value, _) = locks.find(|(_, age)| *age <= LEASE_TTL.as_secs().cast_signed())?;
    Some(match serde_json::from_str::<Holder>(value) {
        Ok(h) => Operation {
            // An operation is named `kind:subject:number`.
            kind: h.operation.split_once(':').map(|(kind, _)| kind.to_owned()),
            about: format!("`{}` from {}, which is running and at step `{}`", h.operation, h.place, h.step),
        },
        Err(_) => Operation { kind: None, about: "an operation that is running".into() },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_lock_that_is_kept_alive_counts() {
        let lock = r#"{"run":"r","operation":"restart:s1r2:0193","place":"ops-1:77","step":"stop","beat":3}"#;
        let running = |age| running([(lock, age)].into_iter());
        let operation = running(20).unwrap();
        assert_eq!(operation.kind.as_deref(), Some("restart"));
        assert_eq!(operation.about, "`restart:s1r2:0193` from ops-1:77, which is running and at step `stop`");
        assert_eq!(running(61), None);
    }

    #[test]
    fn text_stays_one_word_in_the_shell() {
        assert_eq!(shell("it's $(here)"), r"'it'\''s $(here)'");
    }

    #[tokio::test(start_paused = true)]
    async fn one_answer_serves_everybody_who_asks_at_the_time() {
        let recent = Recent::<u32>::default();
        let asked = std::sync::atomic::AtomicU32::new(0);
        let read = |answer: Result<u32>| {
            let asked = &asked;
            async move {
                asked.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                answer
            }
        };
        assert_eq!(*recent.get("a", read(Ok(1))).await.unwrap(), 1);
        assert_eq!(*recent.get("a", read(Ok(2))).await.unwrap(), 1);
        assert_eq!(*recent.get("b", read(Ok(3))).await.unwrap(), 3);
        assert_eq!(asked.load(std::sync::atomic::Ordering::Relaxed), 2);
        // A failure is shared too, or eight checks would each wait for the same dead query.
        let failed = recent.get("c", read(Err(Error::NotFound("x".into())))).await;
        assert!(failed.is_err() && recent.get("c", read(Ok(4))).await.is_err());
    }

    #[tokio::test]
    async fn a_server_that_cannot_show_all_its_tables_is_not_believed() {
        use keephouse_core::sql::Rows;
        use serde_json::json;
        let answer = async |loading: u32, may_show: u32| {
            let sim = keephouse_testkit::SimCluster::shape(1, 1).build();
            sim.on_sql("SELECT version() AS version, ...", move |_, _| {
                let columns = ["version", "server_uuid", "uptime_secs", "time_zone", "utc_offset_secs", "macros"];
                let row = vec![json!("26.3"), json!("u"), json!(90), json!("UTC"), json!(0), json!({})];
                Ok(Rows { columns: columns.map(str::to_owned).to_vec(), rows: vec![row] })
            });
            sim.on_sql("SELECT ... FROM system.asynchronous_loader AS l", move |_, _| {
                let columns = ["waiting", "failed", "failures"].map(str::to_owned).to_vec();
                Ok(Rows { columns, rows: vec![vec![json!(loading), json!(0), json!([])]] })
            });
            sim.on_sql("CHECK GRANT ...", move |_, _| {
                Ok(Rows { columns: vec!["result".into()], rows: vec![vec![json!(may_show)]] })
            });
            let (cx, shared) = (sim.check_cx(), Shared::default());
            let shown = Look::new(&cx, &shared, None).shows_all_tables(&sim.node("s1r1")).await;
            shown.map_err(|error| error.to_string())
        };
        assert_eq!(answer(0, 1).await, Ok(()));
        assert!(answer(3, 1).await.unwrap_err().contains("still loading its tables: 3 jobs to go"));
        assert!(answer(0, 0).await.unwrap_err().contains("GRANT SHOW ON *.*"));
    }

    /// Where `alias` leads when the machines answer this, with this exit status.
    async fn place_of_alias(status: i32, answer: Option<&'static str>) -> String {
        use keephouse_core::exec::Output;
        let sim = keephouse_testkit::SimCluster::shape(1, 3).build();
        let cx = sim.check_cx();
        let host = cx.topology.nodes[1].host.clone();
        sim.on_script("find the addresses of host names", move |_, script| match answer {
            Some(text) => {
                assert!(script.body.contains("'alias'"), "{}", script.body);
                let stdout = text.replace("NODE", &host);
                Ok(Output { status, stdout, stderr: "no getent".into(), truncated: false })
            }
            None => Err(Error::NotFound("the machine".into())),
        });
        let shared = Shared::default();
        let places = Look::new(&cx, &shared, None).places([("alias", "")]).await;
        match places.of("alias") {
            Place::Machine(node) => node.name.clone(),
            Place::Elsewhere => "elsewhere".into(),
            Place::Unclear(why) => why,
        }
    }

    #[tokio::test]
    async fn a_host_has_other_names_than_the_one_on_its_tag() {
        assert_eq!(place_of_alias(0, Some("NODE 10.9.0.2\nalias 10.9.0.2\n")).await, "s1r2");
        assert_eq!(place_of_alias(0, Some("NODE 10.9.0.2\nalias 10.9.0.7\n")).await, "elsewhere");
        assert_eq!(place_of_alias(0, Some("NODE 127.0.0.1\nalias 127.0.0.1\n")).await, "elsewhere");
        // The name service is away, or it no longer has the name.
        for (status, answer, why) in [
            (0, Some("NODE 10.9.0.2\n"), NO_ADDRESS),
            (0, Some(""), NO_ADDRESS),
            (127, Some(""), "getent failed: no getent"),
            (1, Some("alias 10.9.0.7\n"), "getent failed: no getent"),
            (0, None, "the machine not found"),
        ] {
            let expected = format!("nobody could say where alias leads: {why}");
            assert_eq!(place_of_alias(status, answer).await, expected);
        }
    }
}
