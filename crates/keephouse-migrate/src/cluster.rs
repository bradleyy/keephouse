//! The servers a migration runs on, and how to look at every one of them.
//!
//! With a connection to each host, each host is asked itself. With a single connection, such as a
//! load balancer, the others are asked through `clusterAllReplicas`. Either way every host answers
//! for itself or counts as unknown.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures_util::future::join_all;
use keephouse_core::sql::{Query, Rows, Sql};
use keephouse_core::text::brief;
use keephouse_core::{Error, Moment, Node, Refusal, Result};
use serde::{Deserialize, Serialize};

use crate::route::label;

pub(crate) const UNKNOWN_TABLE: i32 = 60;
pub(crate) const UNKNOWN_DATABASE: i32 = 81;
pub(crate) const NOT_ENOUGH_PRIVILEGES: i32 = 497;

/// The oldest server that a migration may change.
pub const OLDEST: (u32, u32) = (26, 3);

/// What to connect to.
#[derive(Clone)]
pub struct Target {
    pub sql: Arc<dyn Sql>,
    /// Either every host by itself, or one address that leads to the server or to any of them.
    pub nodes: Vec<Node>,
    /// The cluster's name in `remote_servers`. Not needed for a single server, nor when the
    /// connection's database has the engine `Replicated`.
    pub cluster: Option<String>,
}

/// One server, as `system.clusters` lists it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Host {
    pub name: String,
    pub port: u16,
    /// Counted from 1.
    pub shard: u32,
    pub replica: u32,
    /// There is a connection to this very host.
    pub direct: bool,
    /// The operator accepts that this host is down and misses the migration.
    pub left_behind: bool,
    #[serde(skip)]
    node: Option<usize>,
}

/// The servers, as found at the start of a run.
pub struct Cluster {
    sql: Arc<dyn Sql>,
    nodes: Vec<Node>,
    /// The node that answered last. Statements for "any server" go there.
    current: AtomicUsize,
    pub(crate) name: Option<String>,
    pub(crate) hosts: Vec<Host>,
    pub(crate) database: String,
    /// The servers have a Keeper, so `system.zookeeper` and the task queue can be read.
    pub(crate) keeper: bool,
}

/// A question for every host: SELECTs that each return `kind`, `name` and `value` as text.
#[derive(Debug, Clone, Default)]
pub(crate) struct Look {
    selects: Vec<String>,
    params: BTreeMap<String, String>,
    /// How long each host may take. `None` for a time that suits any question.
    timeout: Option<Duration>,
}

/// What one host answered.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Sight {
    pub version: String,
    rows: Vec<Seen>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
struct Seen {
    kind: String,
    name: String,
    value: String,
}

#[cfg(test)]
impl Sight {
    pub(crate) fn fake<'a>(rows: impl Iterator<Item = (&'a str, String, String)>) -> Self {
        let rows = rows.map(|(kind, name, value)| Seen { kind: kind.into(), name, value });
        Self { version: String::new(), rows: rows.collect() }
    }
}

#[cfg(test)]
impl Host {
    pub(crate) fn fake(name: &str, shard: u32, replica: u32) -> Self {
        Self { name: name.into(), port: 9000, shard, replica, direct: true, left_behind: false, node: None }
    }
}

/// What became of a host's part of a statement with ON CLUSTER.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Task {
    Waiting,
    Finished,
    Failed(Option<i32>, String),
}

impl Task {
    /// From the node that the host leaves in Keeper: its error code, and the message on the next line.
    fn read(text: &str) -> Self {
        let (code, message) = text.split_once('\n').unwrap_or((text, ""));
        match code.trim().parse() {
            Ok(0) => Self::Finished,
            code => Self::Failed(code.ok(), message.trim().to_owned()),
        }
    }
}

impl Look {
    pub fn select(mut self, select: impl Into<String>) -> Self {
        self.selects.push(select.into());
        self
    }

    pub fn param(mut self, name: &str, value: impl ToString) -> Self {
        self.params.insert(name.into(), value.to_string());
        self
    }

    pub fn within(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// The first row proves that the host answered at all.
    fn body(&self) -> String {
        let here = "SELECT 'here' AS kind, hostName() AS name, version() AS value".to_owned();
        std::iter::once(here).chain(self.selects.iter().cloned()).collect::<Vec<_>>().join(" UNION ALL ")
    }

    fn query(&self, sql: String) -> Query {
        let mut query = Query::new(sql).with_timeout(self.timeout.unwrap_or(Duration::from_secs(20)));
        query.params = self.params.clone();
        query
    }
}

impl Sight {
    fn new(rows: Vec<Seen>) -> Option<Self> {
        let version = rows.iter().find(|r| r.kind == "here")?.value.clone();
        Some(Self { version, rows })
    }

    pub fn of<'a>(&'a self, kind: &'a str) -> impl Iterator<Item = (&'a str, &'a str)> {
        self.rows.iter().filter(move |r| r.kind == kind).map(|r| (r.name.as_str(), r.value.as_str()))
    }

    /// The JSON that the rows of one kind hold, with their names.
    pub fn json<T: serde::de::DeserializeOwned>(&self, kind: &str) -> Result<Vec<(String, T)>> {
        self.of(kind)
            .map(|(name, value)| match serde_json::from_str(value) {
                Ok(value) => Ok((name.to_owned(), value)),
                Err(e) => {
                    Err(Error::Other(format!("cannot read what the server says about its {kind}: {}", brief(e)).into()))
                }
            })
            .collect()
    }
}

impl Cluster {
    /// Find out which servers there are.
    ///
    /// # Errors
    /// When no server answers, or the connections and the cluster's name do not fit together.
    pub async fn connect(target: Target, left_behind: &[String]) -> Result<Self> {
        let Target { sql, nodes, cluster } = target;
        let mut this = Self {
            sql,
            nodes,
            current: AtomicUsize::new(0),
            name: cluster,
            hosts: Vec::new(),
            database: String::new(),
            keeper: false,
        };
        #[derive(Deserialize)]
        struct Hello {
            host: String,
            port: u16,
            database: String,
            engine: String,
        }
        let hello = Query::new(
            "SELECT hostName() AS host, tcpPort() AS port, currentDatabase() AS database, \
             (SELECT any(engine) FROM system.databases WHERE name = currentDatabase()) AS engine",
        )
        .with_timeout(Duration::from_secs(20));
        let answers = join_all(this.nodes.iter().map(|node| this.sql.query(node, &hello))).await;
        let mut hellos = Vec::new();
        let mut silent = None;
        for (index, answer) in answers.into_iter().enumerate() {
            match answer.and_then(Rows::decode::<Hello>) {
                Ok(rows) => hellos.extend(rows.into_iter().map(|row| (index, row))),
                Err(error) => silent = Some(error),
            }
        }
        let Some((first, hello)) = hellos.first() else {
            return Err(silent.unwrap_or_else(|| Error::Config("there is no ClickHouse server to connect to".into())));
        };
        this.current.store(*first, Ordering::Relaxed);
        this.database.clone_from(&hello.database);
        // Asked of the table itself: a user who may not read it does not see it in `system.tables`.
        let keeper = this.ask(&Query::new("SELECT count() FROM system.zookeeper WHERE path = '/'")).await;
        this.keeper = !matches!(keeper, Err(Error::Sql { code: Some(UNKNOWN_TABLE), .. }));
        if let Some((_, other)) = hellos.iter().find(|(_, h)| h.database != this.database) {
            return Err(Error::Config(format!(
                "the connections use different databases: `{}` on {} and `{}` on {}",
                this.database, hello.host, other.database, other.host
            )));
        }
        // ClickHouse makes a cluster of every Replicated database, with the same name.
        if this.name.is_none() && hello.engine == "Replicated" {
            this.name = Some(this.database.clone());
        }
        let Some(name) = this.name.clone() else {
            if this.nodes.len() > 1 {
                return Err(Error::Config("name the cluster that these hosts belong to".into()));
            }
            this.hosts = vec![Host {
                name: hello.host.clone(),
                port: hello.port,
                shard: 1,
                replica: 1,
                direct: true,
                left_behind: false,
                node: Some(0),
            }];
            return Ok(this);
        };
        this.hosts = this.members(&name).await?;
        this.connections(&name).await?;
        for wanted in left_behind {
            let mut found = this.hosts.iter_mut().filter(|h| h.name == *wanted).peekable();
            if found.peek().is_none() {
                return Err(Error::Config(format!("the cluster `{name}` has no host `{wanted}`")));
            }
            found.for_each(|h| h.left_behind = true);
        }
        if !left_behind.is_empty() {
            let usable = this.usable();
            let first = usable.first().ok_or_else(|| Error::Config("every host is left behind".into()))?;
            if !usable.contains(&this.current.load(Ordering::Relaxed)) {
                this.current.store(*first, Ordering::Relaxed);
            }
        }
        this.check_order(&name).await?;
        Ok(this)
    }

    async fn members(&self, name: &str) -> Result<Vec<Host>> {
        #[derive(Deserialize)]
        struct Row {
            host_name: String,
            port: u16,
            shard_num: u32,
            replica_num: u32,
        }
        // `clusterAllReplicas` numbers the hosts in this order.
        let query = Query::new(
            "SELECT host_name, port, shard_num, replica_num FROM system.clusters WHERE cluster = {cluster:String} \
             ORDER BY shard_num, replica_num",
        )
        .param("cluster", name);
        let rows: Vec<Row> = self.ask(&query).await?.decode()?;
        if rows.is_empty() {
            #[derive(Deserialize)]
            struct Known {
                cluster: String,
            }
            let known: Vec<Known> = self
                .ask(&Query::new("SELECT DISTINCT cluster FROM system.clusters ORDER BY cluster"))
                .await?
                .decode()?;
            let known: Vec<String> = known.into_iter().map(|k| k.cluster).collect();
            return Err(Error::Config(format!(
                "ClickHouse knows no cluster `{name}`. It knows: {}",
                if known.is_empty() { "none".into() } else { known.join(", ") }
            )));
        }
        Ok(rows
            .into_iter()
            .map(|r| Host {
                name: r.host_name,
                port: r.port,
                shard: r.shard_num,
                replica: r.replica_num,
                direct: false,
                left_behind: false,
                node: None,
            })
            .collect())
    }

    /// Find out which connection leads to which host.
    async fn connections(&mut self, name: &str) -> Result<()> {
        if self.nodes.len() == 1 && self.hosts.len() > 1 {
            // It may be a load balancer, which leads somewhere else each time.
            return Ok(());
        }
        #[derive(Deserialize)]
        struct Place {
            shard_num: u32,
            replica_num: u32,
        }
        let query = Query::new(
            "SELECT shard_num, replica_num FROM system.clusters WHERE cluster = {cluster:String} AND is_local",
        )
        .param("cluster", name)
        .with_timeout(Duration::from_secs(20));
        let answers = join_all(self.nodes.iter().map(|node| self.sql.query(node, &query))).await;
        for (index, answer) in answers.into_iter().enumerate() {
            let node = &self.nodes[index];
            let host = match answer.and_then(Rows::decode::<Place>) {
                Ok(rows) => {
                    let Some(place) = rows.first() else {
                        return Err(Error::Config(format!(
                            "{} does not find itself in the cluster `{name}`, so ON CLUSTER would pass it by. Check \
                             `remote_servers` on that host",
                            node.name
                        )));
                    };
                    self.hosts.iter_mut().find(|h| (h.shard, h.replica) == (place.shard_num, place.replica_num))
                }
                // It is down. Its name may still say which one it is.
                Err(_) => self.hosts.iter_mut().find(|h| h.name == node.host && h.node.is_none()),
            };
            let Some(host) = host else { continue };
            if let Some(other) = host.node.replace(index) {
                return Err(Error::Config(format!(
                    "{} and {} lead to the same server, {}",
                    self.nodes[other].name, node.name, host.name
                )));
            }
            host.direct = true;
        }
        Ok(())
    }

    /// Make sure that the numbers in an answer mean the hosts we think they mean.
    async fn check_order(&self, name: &str) -> Result<()> {
        let look = Look::default()
            .select(
                "SELECT 'self', '', concat(toString(shard_num), '/', toString(replica_num)) FROM system.clusters \
                 WHERE cluster = {cluster:String} AND is_local",
            )
            .param("cluster", name);
        for (host, sight) in self.hosts.iter().zip(self.everywhere(&look).await) {
            let expected = format!("{}/{}", host.shard, host.replica);
            if let Ok(sight) = sight
                && !sight.of("self").any(|(_, place)| place == expected)
            {
                return Err(Error::Config(format!(
                    "the host that answers as {} says it is not replica {} of shard {} in the cluster `{name}`. \
                     `remote_servers` differs between the hosts",
                    host.name, host.replica, host.shard
                )));
            }
        }
        Ok(())
    }

    /// The servers of the cluster, one for a single server.
    #[must_use]
    pub fn hosts(&self) -> &[Host] {
        &self.hosts
    }

    /// `None` for a single server.
    #[must_use]
    pub fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    /// The database that names without one belong to.
    #[must_use]
    pub fn database(&self) -> &str {
        &self.database
    }

    /// The nodes for statements to "any server": a host that is left behind gets nothing.
    fn usable(&self) -> Vec<usize> {
        let left = |node: &usize| self.hosts.iter().any(|h| h.left_behind && h.node == Some(*node));
        (0..self.nodes.len()).filter(|node| !left(node)).collect()
    }

    /// The host that the next statement for "any server" goes to. `None` when nobody can tell.
    pub(crate) fn next(&self) -> Option<usize> {
        let node = self.current.load(Ordering::Relaxed);
        self.hosts.iter().position(|h| h.node == Some(node)).filter(|_| self.is_direct())
    }

    /// What this is connected to, for a second look with other questions.
    pub(crate) fn target(&self) -> Target {
        Target { sql: self.sql.clone(), nodes: self.nodes.clone(), cluster: self.name.clone() }
    }

    /// Whether there is a connection to every host that has to answer.
    pub(crate) fn is_direct(&self) -> bool {
        self.hosts.iter().all(|h| h.direct || h.left_behind)
    }

    /// Ask any server, and the next one if that does not answer.
    pub(crate) async fn ask(&self, query: &Query) -> Result<Rows> {
        let start = self.current.load(Ordering::Relaxed);
        let mut last = Error::Config("there is no ClickHouse server to connect to".into());
        let usable = self.usable();
        let first = usable.iter().position(|node| *node == start).unwrap_or(0);
        for index in usable.iter().cycle().skip(first).take(usable.len()) {
            match self.look(&self.nodes[*index], query).await {
                Err(error) if no_answer(&error) => last = error,
                answer => {
                    self.current.store(*index, Ordering::Relaxed);
                    return answer;
                }
            }
        }
        Err(last)
    }

    /// Ask one server. After its time a question is not cancelled, because a server that hangs takes as long again to
    /// answer that. It ends by itself a few seconds later.
    ///
    /// A program that was stopped for a while, or whose computer slept, finds that its question has expired. That says
    /// nothing about the server, so it asks once more.
    async fn look(&self, node: &Node, query: &Query) -> Result<Rows> {
        let ask = async || {
            tokio::time::timeout(query.timeout, self.sql.query(node, query)).await.unwrap_or_else(|_| {
                Err(Error::Timeout { what: format!("an answer from {}", node.name), after: query.timeout })
            })
        };
        let begun = Moment::now();
        let answer = ask().await;
        let was_stopped = begun.elapsed() > query.timeout * 5 / 4;
        if was_stopped && answer.as_ref().is_err_and(no_answer) { ask().await } else { answer }
    }

    /// Give a statement to the server that answered last. It is sent once. If the server does not
    /// answer, the next statement goes to another one.
    pub(crate) async fn tell(&self, query: &Query) -> Result<()> {
        self.tell_within(query, Duration::MAX).await
    }

    /// The same, but wait only so long for the answer. The server may go on with the statement.
    pub(crate) async fn tell_within(&self, query: &Query, limit: Duration) -> Result<()> {
        let index = self.current.load(Ordering::Relaxed);
        let node = &self.nodes[index];
        let told = tokio::time::timeout(limit, self.sql.execute(node, query))
            .await
            .unwrap_or_else(|_| Err(Error::Timeout { what: format!("an answer from {}", node.name), after: limit }));
        if told.as_ref().is_err_and(no_answer) {
            let usable = self.usable();
            let next = usable.iter().find(|node| **node > index).or(usable.first());
            self.current.store(*next.unwrap_or(&index), Ordering::Relaxed);
        }
        told
    }

    /// Whether the servers keep functions in Keeper, for all of them at once. No system table says so.
    /// But then they refuse ON CLUSTER, even before they notice that there is no such cluster. So this
    /// changes nothing, whatever the answer is.
    pub(crate) async fn shares_functions(&self) -> bool {
        const REFUSED: i32 = 80;
        let query = Query::new("DROP FUNCTION IF EXISTS keephouse_asks ON CLUSTER keephouse_asks");
        matches!(self.ask(&query).await, Err(Error::Sql { code: Some(REFUSED), .. }))
    }

    /// Give a statement to one host.
    ///
    /// # Errors
    /// Also when there is no connection to that host.
    pub(crate) async fn tell_host(&self, host: usize, query: &Query) -> Result<()> {
        match self.hosts[host].node {
            Some(node) => self.sql.execute(&self.nodes[node], query).await,
            None => Err(Error::Config(format!("there is no connection to {} itself", self.hosts[host].name))),
        }
    }

    /// Ask one host.
    pub(crate) async fn ask_host(&self, host: usize, query: &Query) -> Result<Rows> {
        match self.hosts[host].node {
            Some(node) => self.look(&self.nodes[node], query).await,
            None => Err(Error::Config(format!("there is no connection to {} itself", self.hosts[host].name))),
        }
    }

    /// Ask every host the same. The answers are in the order of [`Self::hosts`]; an error says why a
    /// host did not answer. A host that is left behind is not asked.
    pub(crate) async fn everywhere(&self, look: &Look) -> Vec<Result<Sight, String>> {
        let body = look.body();
        let direct = async {
            let asked = self.hosts.iter().map(async |host| {
                let node = &self.nodes[host.node.filter(|_| !host.left_behind)?];
                let answer = self.look(node, &look.query(body.clone())).await;
                Some(
                    answer
                        .and_then(Rows::decode)
                        .map_err(brief)
                        .and_then(|rows| Sight::new(rows).ok_or_else(|| "the answer is not complete".to_owned())),
                )
            });
            join_all(asked).await
        };
        let through = async {
            if self.hosts.iter().all(|h| h.node.is_some() || h.left_behind) {
                return Ok(BTreeMap::new());
            }
            self.through(look, &body).await
        };
        let (direct, through) = tokio::join!(direct, through);
        let answers = self.hosts.iter().zip(direct).enumerate().map(|(index, (host, direct))| {
            if host.left_behind {
                return Err("it was left behind on request".to_owned());
            }
            direct.unwrap_or_else(|| match &through {
                Ok(sights) => sights
                    .get(&index)
                    .cloned()
                    .ok_or_else(|| "the other hosts cannot reach it, or it refused to answer".to_owned()),
                Err(error) => Err(error.clone()),
            })
        });
        answers.collect()
    }

    /// Ask the hosts through one of them. A host that does not answer is missing in the result.
    async fn through(&self, look: &Look, body: &str) -> Result<BTreeMap<usize, Sight>, String> {
        #[derive(Deserialize)]
        struct Row {
            place: usize,
            #[serde(flatten)]
            seen: Seen,
        }
        let sql = format!("SELECT _shard_num AS place, * FROM clusterAllReplicas({{kh_cluster:String}}, view({body}))");
        let query = look
            .query(sql)
            .param("kh_cluster", self.name.as_deref().unwrap_or_default())
            .setting("skip_unavailable_shards", 1)
            .setting("connections_with_failover_max_tries", 1);
        let rows: Vec<Row> = self.ask(&query).await.and_then(Rows::decode).map_err(brief)?;
        let mut sights: BTreeMap<usize, Vec<Seen>> = BTreeMap::new();
        for Row { place, seen } in rows {
            sights.entry(place.saturating_sub(1)).or_default().push(seen);
        }
        Ok(sights.into_iter().filter_map(|(place, rows)| Some((place, Sight::new(rows)?))).collect())
    }

    /// What became of the statement with this mark in the queue of ON CLUSTER, by `host:port`. Empty
    /// if it is not there.
    ///
    /// `system.distributed_ddl_queue` has the same, but takes seconds once there are hundreds of
    /// statements in the queue. `entry` keeps the place between two calls.
    pub(crate) async fn tasks(&self, tag: &str, entry: &mut Option<String>) -> Result<BTreeMap<String, Task>> {
        const QUEUE: &str = "FROM system.server_settings WHERE name = 'distributed_ddl.path'";
        if entry.is_none() {
            let query = Query::new(format!(
                "SELECT name FROM system.zookeeper WHERE path IN (SELECT value {QUEUE}) \
                 AND position(value, {{tag:String}}) > 0"
            ));
            let names: Vec<Name> = self.ask(&query.param("tag", tag)).await?.decode()?;
            *entry = names.into_iter().next().map(|n| n.name);
        }
        let Some(entry) = entry else { return Ok(BTreeMap::new()) };
        #[derive(Deserialize)]
        struct Name {
            name: String,
        }
        #[derive(Deserialize)]
        struct End {
            host: String,
            value: String,
        }
        let query = Query::new(format!(
            "SELECT decodeURLComponent(name) AS host, value FROM system.zookeeper \
             WHERE path IN (SELECT concat(value, '/', {{entry:String}}, '/finished') {QUEUE})"
        ));
        let ends: Vec<End> = self.ask(&query.param("entry", entry)).await?.decode()?;
        let mut tasks: BTreeMap<String, Task> = self.hosts.iter().map(|h| (label(h), Task::Waiting)).collect();
        tasks.extend(ends.into_iter().map(|end| (end.host, Task::read(&end.value))));
        Ok(tasks)
    }

    /// What stops a change on these hosts, whatever the change is.
    ///
    /// # Errors
    /// When the hosts cannot be asked at all.
    pub(crate) async fn obstacles(&self) -> Result<Vec<Refusal>> {
        let mut look = Look::default().select(
            "SELECT 'shared', '', toString(count()) FROM system.replicas WHERE total_replicas > 1 \
             AND database != 'keephouse'",
        );
        if self.keeper {
            // Without the right to read this, nobody sees the lock of an operation on the nodes.
            look = look.select("SELECT 'keeper', '', '' FROM system.zookeeper WHERE path = '/' LIMIT 1");
        }
        let mut found = Vec::new();
        for (host, sight) in self.hosts.iter().zip(self.everywhere(&look).await) {
            let sight = match sight {
                Ok(sight) => sight,
                Err(_) if host.left_behind => continue,
                Err(why) => {
                    found.push(unseen(&label(host), &why));
                    continue;
                }
            };
            if !supported(&sight.version) {
                let (major, minor) = OLDEST;
                let reason = format!("{} runs ClickHouse {}", host.name, sight.version);
                found.push(
                    Refusal::new("old-server", reason)
                        .with_fix(format!("keephouse changes schemas on {major}.{minor} and newer")),
                );
            }
            if self.name.is_none() && sight.of("shared").any(|(_, count)| count != "0") {
                let reason = format!("{} shares replicated tables with other servers", host.name);
                found.push(
                    Refusal::new("cluster-not-named", reason)
                        .with_fix("Give the name of the cluster, so that the migration reaches all of them"),
                );
            }
        }
        Ok(found)
    }
}

/// Why a host cannot be looked at. One that refuses is not down.
pub(crate) fn unseen(host: &str, why: &str) -> Refusal {
    match code_in(why) {
        None => Refusal::new("host-down", format!("{host} does not answer: {why}"))
            .with_fix("Bring it back, or name it as a host to leave behind and bring it up to date later"),
        Some(NOT_ENOUGH_PRIVILEGES) => Refusal::new("missing-right", format!("on {host}, {why}"))
            .with_fix("Give the user the grants in docs/migrations.md"),
        Some(_) => Refusal::new("cannot-look", format!("{host} does not say what it has: {why}")),
    }
}

/// ClickHouse's code, which keephouse-server puts at the end of a server's error.
fn code_in(why: &str) -> Option<i32> {
    let (_, end) = why.rsplit_once("[code ")?;
    end.split([',', ']']).next()?.trim().parse().ok()
}

/// Whether it is certain that the statement did not leave this machine.
pub(crate) fn never_left(error: &Error) -> bool {
    matches!(error, Error::NotSent { .. } | Error::Config(_))
}

/// The statement may not have reached a server at all.
pub(crate) fn no_answer(error: &Error) -> bool {
    matches!(error, Error::NotSent { .. } | Error::Sql { code: None, .. } | Error::Timeout { .. } | Error::Exec { .. })
}

fn supported(version: &str) -> bool {
    let mut parts = version.split('.').map(|p| p.parse::<u32>().unwrap_or(0));
    (parts.next().unwrap_or(0), parts.next().unwrap_or(0)) >= OLDEST
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_task_ends_with_a_code() {
        assert_eq!(Task::read("0\n"), Task::Finished);
        assert_eq!(Task::read("60\nCode: 60. no"), Task::Failed(Some(60), "Code: 60. no".into()));
        assert_eq!(Task::read(""), Task::Failed(None, String::new()));
    }

    #[test]
    fn a_host_that_refuses_is_not_down() {
        let error = |code: Option<i32>, message: &str| {
            Error::Sql { node: "ch1".into(), code, message: message.into() }.to_string()
        };
        for (why, rule) in [
            (error(None, "cannot connect: refused"), "host-down"),
            (error(Some(497), "Not enough privileges (ACCESS_DENIED) [code 497, query 0af]"), "missing-right"),
            (error(Some(241), "memory limit exceeded [code 241, query 0af]"), "cannot-look"),
            ("the answer is not complete".into(), "host-down"),
        ] {
            assert_eq!(unseen("ch1:9000", &why).rule, rule, "{why}");
        }
    }

    /// A server that is well, while the program that asks it may be stopped for a while.
    #[derive(Default)]
    struct Stopping {
        asked: AtomicUsize,
        /// How long the next question takes, which gets no answer.
        next: std::sync::Mutex<Option<Duration>>,
    }

    #[async_trait::async_trait]
    impl Sql for Stopping {
        async fn query(&self, _: &Node, _: &Query) -> Result<Rows> {
            self.asked.fetch_add(1, Ordering::Relaxed);
            let stopped = self.next.lock().unwrap().take();
            if let Some(time) = stopped {
                tokio::time::advance(time).await;
                std::future::pending::<()>().await;
            }
            let columns = ["host", "port", "database", "engine"].map(String::from).into();
            Ok(Rows { columns, rows: vec![vec!["a".into(), 9000.into(), "shop".into(), "Atomic".into()]] })
        }

        async fn execute(&self, _: &Node, _: &Query) -> Result<()> {
            unreachable!()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_question_that_expired_while_the_program_was_stopped_is_asked_again() {
        let sql = Arc::new(Stopping::default());
        let nodes = vec![crate::connect::node("n", "127.0.0.1".into())];
        let cluster = Cluster::connect(Target { sql: sql.clone(), nodes, cluster: None }, &[]).await.unwrap();
        let query = Query::new("SELECT 1").with_timeout(Duration::from_secs(20));
        for (time, questions, is_answered) in [(30, 2, true), (20, 1, false)] {
            sql.asked.store(0, Ordering::Relaxed);
            *sql.next.lock().unwrap() = Some(Duration::from_secs(time));
            let answer = cluster.ask(&query).await;
            assert_eq!((sql.asked.load(Ordering::Relaxed), answer.is_ok()), (questions, is_answered), "{answer:?}");
        }
    }

    /// The texts are those of keephouse-server, so ask it.
    #[tokio::test]
    async fn a_statement_that_never_left_is_known() {
        use keephouse_server::{Credentials, DirectSql};
        // Nobody listens there. A port that was free a moment ago can have been taken by another test.
        let closed = 1;
        let node = crate::connect::node("n", "127.0.0.1".into());
        let sql = DirectSql::plain(closed, Credentials::new("default", None).unwrap()).unwrap();
        for query in ["SYSTEM FLUSH LOGS", "SELECT 1; SELECT 2"] {
            let error = sql.execute(&node, &Query::new(query)).await.unwrap_err();
            assert!(never_left(&error), "{error:?}");
        }
        // This one takes the statement and says nothing.
        let mute = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let sql = DirectSql::plain(mute.local_addr().unwrap().port(), Credentials::new("default", None).unwrap());
        let hang_up = async {
            loop {
                let (mut stream, _) = mute.accept().await.unwrap();
                let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut [0; 100]).await;
            }
        };
        let sql = sql.unwrap();
        let query = Query::new("SYSTEM FLUSH LOGS");
        let error = tokio::select! {
            answer = sql.execute(&node, &query) => answer.unwrap_err(),
            () = hang_up => unreachable!(),
        };
        assert!(!never_left(&error) && no_answer(&error), "{error:?}");
    }

    #[test]
    fn old_and_unreadable_versions_are_not_supported() {
        for (version, expected) in
            [("26.3.84.3", true), ("26.12.5.12", true), ("27.1.1.1", true), ("26.2.9.9", false), ("", false)]
        {
            assert_eq!(supported(version), expected, "{version}");
        }
    }
}
