//! What each host has now. Asking changes nothing.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use futures_util::future::join_all;
use jiff::Timestamp;
use keephouse_core::sql::{Query, Rows, Sql, literal};
use keephouse_core::text::brief;
use keephouse_core::{Error, Node, Refusal, Result};
use keephouse_schema::{Inventory, Object, Secrets};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use tokio::time::Instant;

use super::book::Item;
use super::examine::ledger;
use crate::action::{Name, Part};
use crate::cluster::Cluster;
use crate::facts::Parts;
use crate::history::Entry;
use crate::route::label;

const TIMEOUT: Duration = Duration::from_secs(30);

/// How long a replica may take to read what its log in Keeper has at the moment. Rows that arrive all
/// the time keep every log growing, so nobody waits for its end.
const LOG: Duration = Duration::from_secs(5);

pub(super) const UNKNOWN_DATABASE: i32 = 81;

/// One host of the cluster.
#[derive(Debug, Clone)]
pub(super) struct View {
    /// `host:port`.
    pub label: String,
    pub name: String,
    pub shard: u32,
    pub node: Option<Node>,
    /// Or why nobody can say what it has.
    pub seen: Result<Live, String>,
    /// It is starting.
    pub starts: bool,
}

/// What a host showed.
#[derive(Debug, Clone)]
pub(super) struct Live {
    pub inventory: Inventory,
    pub items: BTreeMap<Item, Vec<Object>>,
    /// The hash of its CREATE statement, as the ledger has it.
    pub hashes: BTreeMap<Item, String>,
    /// When its copy of the ledger was made, in milliseconds since 1970. `None` without one.
    pub born: Option<i64>,
    /// Not even the database of the connection is there, so the host refuses to answer anything.
    pub no_database: bool,
    /// What it is still doing on its own. Until that is over, comparing it means nothing.
    pub busy: Option<String>,
    /// The same for single tables.
    pub waits: BTreeMap<Item, String>,
    /// Mutations that are not over.
    pub mutations: Vec<Pending>,
    /// The columns, indexes and projections of each table.
    pub parts: BTreeMap<Item, Parts>,
    /// When a definition last changed, in milliseconds since 1970. Not known of every object.
    pub changed: BTreeMap<Item, i64>,
    /// The names under which it may have registered its replicas.
    pub names: BTreeSet<String>,
    /// Tables that were dropped a moment ago. ClickHouse still has their rows and their place in Keeper.
    pub dropped: Vec<Dropped>,
    /// Of the ledger, until they are put together with those of the other hosts.
    records: Vec<Entry>,
}

/// A mutation that a host still has to finish.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Pending {
    pub item: Item,
    /// In milliseconds since 1970.
    pub at: i64,
    pub why: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Dropped {
    pub item: Item,
    pub uuid: String,
    /// When ClickHouse removes it for good, in milliseconds since 1970.
    pub until: i64,
}

/// Why nobody can say what a host has.
#[derive(Debug, Clone, Default)]
struct Silence {
    why: String,
    starts: bool,
    /// When it did answer, and with this.
    refusals: Option<Vec<Refusal>>,
}

impl Silence {
    fn of(why: impl Into<String>) -> Self {
        Self { why: why.into(), ..Self::default() }
    }
}

/// A replica as Keeper knows it.
#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Registered {
    pub replica: String,
    pub host: String,
    pub port: String,
    pub active: bool,
}

/// A change that did not come from keephouse.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Hand {
    pub user: String,
    /// In milliseconds since 1970.
    pub at: i64,
    /// `false` for a CREATE IF NOT EXISTS, which may have done nothing.
    pub sure: bool,
}

/// What helps to explain a difference. It is read only when there is one.
#[derive(Debug, Clone, Default)]
pub(super) struct Evidence {
    /// By host.
    pub hands: BTreeMap<(usize, Item), Hand>,
    /// How far back each host's query log goes, in milliseconds since 1970.
    pub reach: BTreeMap<usize, i64>,
    /// By path in Keeper.
    pub replicas: BTreeMap<String, Vec<Registered>>,
}

pub(super) struct Hosts<'a> {
    pub sql: &'a dyn Sql,
    pub cluster: &'a Cluster,
    /// As in [`Crew`](super::crew::Crew).
    pub nodes: &'a [Result<Node, String>],
}

type Fact = (String, String, String);

const OURS: &str = "database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema')";

impl Hosts<'_> {
    /// Look at every host, in the order of the cluster. The records of the ledger are those of all
    /// hosts.
    pub async fn look(&self) -> Result<(Vec<View>, Vec<Entry>)> {
        let hosts = &self.cluster.hosts;
        // Before the hosts. The other way round, one that ends its last statement in between would show what it
        // had before and nothing to wait for.
        let queue = self.queue().await?;
        let mut seen: Vec<Result<Option<Live>, Silence>> = join_all(self.nodes.iter().map(async |node| match node {
            Ok(node) => self.live(node).await,
            Err(why) => Err(Silence::of(why)),
        }))
        .await;
        let mut records = Vec::new();
        for live in seen.iter_mut().flatten().flatten() {
            records.append(&mut live.records);
        }
        let full = |shard: Option<u32>| {
            let here = hosts.iter().zip(&seen).filter(move |(host, _)| shard.is_none_or(|shard| host.shard == shard));
            here.filter_map(|(_, seen)| seen.as_ref().ok()?.as_ref()).next()
        };
        let Some(any) = full(None) else {
            let silences: Vec<&Silence> = seen.iter().filter_map(|seen| seen.as_ref().err()).collect();
            // They answer, and there is something that the user can do.
            if let Some(refusals) = silences.iter().find_map(|silence| silence.refusals.clone()) {
                return Err(Error::Refused(refusals));
            }
            let why = silences.first().map(|silence| silence.why.clone());
            let why = why.unwrap_or_else(|| format!("no host has the database `{}`", self.cluster.database));
            return Err(Error::NotFound(format!("a server that says what it has ({why})")));
        };
        let views = hosts.iter().zip(self.nodes).zip(&seen).map(|((host, node), seen)| {
            let label = label(host);
            let starts = seen.as_ref().is_err_and(|silence| silence.starts);
            let seen = seen.clone().map_err(|silence| silence.why).map(|live| {
                let mut live =
                    live.unwrap_or_else(|| Live::without_database(full(Some(host.shard)).unwrap_or(any), &label));
                if let Some(waiting) = queue.get(&label) {
                    live.busy = Some(format!("the ON CLUSTER queue holds {waiting} that this host has not run yet"));
                }
                live
            });
            View { label, name: host.name.clone(), shard: host.shard, node: node.clone().ok(), seen, starts }
        });
        Ok((views.collect(), records))
    }

    /// `None` when the host lacks the database of the connection and so refuses to answer anything.
    ///
    /// The order matters. Once a replica has read its log up to some point, every ALTER before that is in its
    /// queue or done. So with none in the queue, the definitions that are read after that have them all.
    async fn live(&self, node: &Node) -> Result<Option<Live>, Silence> {
        let silent = |error: Error| Silence::of(brief(error));
        let logs = match self.logs(node).await {
            Err(Error::Sql { code: Some(UNKNOWN_DATABASE), .. }) => return Ok(None),
            logs => logs.map_err(silent)?,
        };
        let facts = self.facts(node).await.map_err(silent)?;
        let inventory = Inventory::read(self.sql, node, Secrets::Avoid);
        let (inventory, shapes) = tokio::join!(inventory, self.shapes(node));
        let inventory = match inventory {
            Ok(inventory) => inventory,
            Err(Error::Sql { code: Some(UNKNOWN_DATABASE), .. }) => return Ok(None),
            Err(Error::Refused(refusals)) => {
                let starts = refusals.iter().any(|refusal| refusal.rule == "still-loading");
                let why = refusals.iter().map(ToString::to_string).collect::<Vec<_>>().join("; ");
                return Err(Silence { why, starts, refusals: Some(refusals) });
            }
            Err(error) => return Err(Silence::of(brief(error))),
        };
        let mut live = Live::of(inventory);
        live.add(&facts, &shapes.map_err(silent)?).map_err(Silence::of)?;
        for (item, why) in logs {
            live.waits.entry(item).or_insert(why);
        }
        if live.get(&ledger()).is_some() {
            live.records = self.records(node).await.map_err(silent)?;
        }
        Ok(Some(live))
    }

    /// The tables whose log is further than they are, as far as it went when this began.
    ///
    /// These numbers come from Keeper, and asking for them may hang there. So they have a question of their
    /// own.
    async fn logs(&self, node: &Node) -> Result<Vec<(Item, String)>> {
        if !self.cluster.keeper {
            return Ok(Vec::new());
        }
        let ask = async |names: Option<&BTreeMap<String, u64>>| -> Result<Vec<(String, u64, u64)>> {
            let query = match names {
                // An empty log looks like one with a single entry that was not read yet.
                None => Query::new(format!(
                    "SELECT toJSONString((r.database, r.table)), log_max_index, log_pointer FROM \
                     (SELECT database, table, zookeeper_path, log_max_index, log_pointer FROM system.replicas \
                     WHERE {OURS} AND log_pointer <= log_max_index) AS r \
                     INNER JOIN (SELECT path, numChildren FROM system.zookeeper WHERE name = 'log' AND path IN \
                     (SELECT zookeeper_path FROM system.replicas UNION ALL SELECT '/')) AS z \
                     ON z.path = r.zookeeper_path WHERE numChildren > 0"
                )),
                Some(names) => {
                    let list: Vec<String> = names.keys().map(|name| literal(name)).collect();
                    Query::new(
                        "SELECT toJSONString((database, table)) AS name, log_max_index, log_pointer \
                         FROM system.replicas WHERE has({names:Array(String)}, toJSONString((database, table)))",
                    )
                    .param("names", format!("[{}]", list.join(", ")))
                }
            };
            tuples(self.sql.query(node, &query.with_timeout(TIMEOUT)).await?)
        };
        let mut behind: BTreeMap<String, u64> =
            ask(None).await?.into_iter().map(|(name, end, _)| (name, end)).collect();
        let start = Instant::now();
        while !behind.is_empty() && start.elapsed() < LOG {
            tokio::time::sleep(Duration::from_millis(100)).await;
            for (name, _, next) in ask(Some(&behind)).await? {
                if behind.get(&name).is_some_and(|end| next > *end) {
                    behind.remove(&name);
                }
            }
        }
        let named = |(name, _): (&String, _)| {
            let table = item(name).map_err(|why| Error::Other(why.into()))?;
            let why = format!("{table} has not read all of its log in Keeper");
            Ok((table, why))
        };
        behind.iter().map(named).collect()
    }

    /// What its copy of the ledger has.
    async fn records(&self, node: &Node) -> Result<Vec<Entry>> {
        let query = Query::new(
            "SELECT seq, epoch, toUnixTimestamp64Milli(at) AS at, run, detail FROM keephouse.migrations \
             WHERE scope = {scope:String} AND event != 'beat' ORDER BY seq",
        )
        .param("scope", &self.cluster.database)
        .with_timeout(TIMEOUT);
        let rows: Vec<(u64, u64, i64, String, String)> = tuples(self.sql.query(node, &query).await?)?;
        let entry = |(seq, epoch, at, run, detail)| Entry { seq, epoch, at, run, detail };
        Ok(rows.into_iter().map(entry).collect())
    }

    /// What tables are, apart from their definitions.
    async fn shapes(&self, node: &Node) -> Result<Vec<Fact>> {
        let named = |kind: &str, table: &str| {
            format!(
                "SELECT '{kind}', toJSONString((database, table)), toJSONString(groupArray(name)) FROM system.{table} \
                 WHERE {OURS} GROUP BY database, table"
            )
        };
        let selects = [
            format!(
                "SELECT 'hash', toJSONString((database, name)), lower(hex(sipHash128(create_table_query))) \
                 FROM system.tables WHERE {OURS}"
            ),
            format!(
                "SELECT 'changed', toJSONString((database, name)), \
                 toString(toUnixTimestamp(metadata_modification_time)) FROM system.tables WHERE {OURS}"
            ),
            named("column", "columns"),
            named("index", "data_skipping_indices"),
            named("projection", "projections"),
        ];
        let query = Query::new(selects.join(" UNION ALL ")).with_timeout(TIMEOUT);
        tuples(self.sql.query(node, &query).await?)
    }

    async fn facts(&self, node: &Node) -> Result<Vec<Fact>> {
        let mut selects = vec![
            "SELECT 'name', hostName(), ''".to_owned(),
            "SELECT 'name', fqdn(), ''".to_owned(),
            "SELECT 'dropped', toJSONString((database, table)), \
             toJSONString((toString(uuid), toUnixTimestamp(table_dropped_time))) FROM system.dropped_tables"
                .to_owned(),
            format!(
                "SELECT 'mutation', toJSONString((database, table)), toJSONString((mutation_id, is_done OR is_killed, \
                 toUnixTimestamp(create_time), latest_fail_reason)) FROM system.mutations WHERE {OURS}"
            ),
        ];
        if self.cluster.keeper {
            // Without any path, 26.3 refuses to read from Keeper. So there is always `/`, which has none of
            // these names in it.
            let own = "FROM system.replicas WHERE database = 'keephouse' AND table = 'migrations'";
            selects.extend([
                format!(
                    "SELECT 'replica', toJSONString((database, table)), toJSONString((zookeeper_path, is_readonly)) \
                     FROM system.replicas WHERE {OURS}"
                ),
                format!(
                    "SELECT 'altering', toJSONString((database, table)), '' FROM system.replication_queue \
                     WHERE type = 'ALTER_METADATA' AND {OURS}"
                ),
                "SELECT 'known', path, toJSONString((name, toUnixTimestamp(ctime))) FROM system.zookeeper WHERE path IN \
                 (SELECT concat(zookeeper_path, '/mutations') FROM system.replicas UNION ALL SELECT '/')"
                    .to_owned(),
                format!(
                    "SELECT 'born', '', toString(toUnixTimestamp(ctime)) FROM system.zookeeper \
                     WHERE path IN (SELECT concat(zookeeper_path, '/replicas') {own} UNION ALL SELECT '/') \
                     AND name IN (SELECT replica_name {own})"
                ),
                "SELECT 'database', database, '' FROM system.database_replicas WHERE log_ptr < max_log_ptr".to_owned(),
            ]);
        }
        let query = Query::new(selects.join(" UNION ALL ")).with_timeout(TIMEOUT);
        tuples(self.sql.query(node, &query).await?)
    }

    /// How many statements of the ON CLUSTER queue each host still has to run.
    async fn queue(&self) -> Result<BTreeMap<String, usize>> {
        let mut waiting = BTreeMap::new();
        if !self.cluster.keeper || self.cluster.name.is_none() {
            return Ok(waiting);
        }
        const QUEUE: &str = "(SELECT value FROM system.server_settings WHERE name = 'distributed_ddl.path')";
        let query = Query::new(format!(
            "SELECT name, decodeURLComponent(value), '' FROM system.zookeeper WHERE path IN {QUEUE} \
             AND startsWith(name, 'query-') \
             UNION ALL SELECT '', path, decodeURLComponent(name) FROM system.zookeeper WHERE path IN \
             (SELECT concat(path, '/', name, '/finished') FROM system.zookeeper WHERE path IN {QUEUE} \
             AND startsWith(name, 'query-') UNION ALL SELECT '/')"
        ))
        .with_timeout(TIMEOUT);
        let rows: Vec<Fact> = tuples(self.cluster.ask(&query).await?)?;
        let ended: BTreeSet<(&str, &str)> = rows
            .iter()
            .filter(|(entry, ..)| entry.is_empty())
            .filter_map(|(_, path, host)| Some((path.strip_suffix("/finished")?.rsplit('/').next()?, host.as_str())))
            .collect();
        for (entry, text, _) in rows.iter().filter(|(entry, ..)| !entry.is_empty()) {
            let hosts = text.lines().find_map(|line| line.strip_prefix("hosts: ")).unwrap_or_default();
            for host in self.cluster.hosts.iter().map(label) {
                if hosts.contains(&format!("'{host}'")) && !ended.contains(&(entry.as_str(), host.as_str())) {
                    *waiting.entry(host).or_default() += 1;
                }
            }
        }
        Ok(waiting)
    }

    /// Who changed these objects by hand, and which replicas Keeper has at these paths.
    pub async fn evidence(&self, views: &[View], items: &BTreeSet<Item>, paths: &BTreeSet<String>) -> Result<Evidence> {
        let logs = join_all(views.iter().map(async |view| match (&view.seen, &view.node) {
            (Ok(live), Some(node)) if !live.no_database && !items.is_empty() => {
                let hands = async {
                    let reach = self.reach(node).await?;
                    Ok((reach, self.hands(node, items).await?))
                };
                hands.await.unwrap_or_else(|error: Error| {
                    // Then nobody can say.
                    tracing::debug!(host = view.label, error = brief(&error), "the query log cannot be asked");
                    (None, Vec::new())
                })
            }
            _ => (None, Vec::new()),
        }))
        .await;
        let mut evidence = Evidence { replicas: self.registered(paths).await?, ..Evidence::default() };
        for (host, (reach, hands)) in logs.into_iter().enumerate() {
            evidence.reach.extend(reach.map(|reach| (host, reach)));
            evidence.hands.extend(hands.into_iter().map(|(item, hand)| ((host, item), hand)));
        }
        Ok(evidence)
    }

    /// When the first statement ran that the query log still has.
    async fn reach(&self, node: &Node) -> Result<Option<i64>> {
        let query = Query::new(
            "SELECT count(), toInt64(toUnixTimestamp(min(event_time))) * 1000 FROM system.query_log \
             WHERE event_date = (SELECT min(event_date) FROM system.query_log WHERE event_date >= today() - 90)",
        )
        .with_timeout(TIMEOUT);
        let rows: Vec<(u64, i64)> = tuples(self.sql.query(node, &query).await?)?;
        Ok(rows.first().filter(|(count, _)| *count > 0).map(|(_, first)| *first))
    }

    async fn hands(&self, node: &Node, items: &BTreeSet<Item>) -> Result<Vec<(Item, Hand)>> {
        // What changes rows or brings a table back as it was explains no definition.
        const ROWS_ONLY: &str = r"(?is)^\s*(TRUNCATE\b|DETACH\b|ATTACH\b|ALTER\s+TABLE\s+(`[^`]*`|\S)+(\s+ON\s+CLUSTER\s+\S+)?\s*\(?\s*(UPDATE|DELETE|MATERIALIZE|CLEAR|FREEZE|UNFREEZE|ATTACH|DETACH|DROP\s+PART|DROP\s+PARTITION|DROP\s+DETACHED|MOVE|REPLACE\s+PART|REPLACE\s+PARTITION|FETCH|APPLY)\b)";
        // The log has names with quotes where they need them, and a statement has them as somebody typed them.
        const BARE: &str = "replaceRegexpAll({}, '[`\"\\\\\\\\]', '')";
        let bare = |text: &str| BARE.replace("{}", text);
        let names: Vec<String> = items.iter().map(|item| literal(&item.to_string())).collect();
        let query = Query::new(format!(
            "WITH replaceRegexpOne(query, '^\\\\s*/\\\\*.*?\\\\*/', '') AS text, {text} AS plain, \
             arrayMap(t -> {t}, tables) AS known \
             SELECT arrayJoin(arrayFilter(n -> has(known, {n}) OR (empty(tables) AND match(plain, \
             concat('(^|[^A-Za-z0-9_])', regexpQuoteMeta({n}), '($|[^A-Za-z0-9_])'))), \
             {{names:Array(String)}})) AS object, argMax(user, event_time_microseconds), \
             toString(toInt64(toUnixTimestamp(max(event_time))) * 1000), \
             toUInt8(NOT match(text, '(?is)^\\\\s*CREATE\\\\b.{{0,60}}\\\\bIF\\\\s+NOT\\\\s+EXISTS\\\\b')) AS sure \
             FROM system.query_log WHERE type = 'QueryFinish' AND event_date >= today() - 90 \
             AND query_kind IN ('Create', 'Alter', 'Drop', 'Rename', 'Undrop') \
             AND NOT startsWith(log_comment, 'keephouse:') AND NOT match(text, {{rows:String}}) \
             GROUP BY object, sure ORDER BY sure",
            text = bare("text"),
            t = bare("t"),
            n = bare("n"),
        ))
        .param("names", format!("[{}]", names.join(", ")))
        .param("rows", ROWS_ONLY)
        .with_timeout(TIMEOUT);
        let rows: Vec<(String, String, String, u8)> = tuples(self.sql.query(node, &query).await?)?;
        let hand = |(object, user, at, sure): (String, String, String, u8)| {
            let item = items.iter().find(|item| item.to_string() == object)?;
            Some((item.clone(), Hand { user, at: at.parse().ok()?, sure: sure == 1 }))
        };
        // Of the two for one object, the sure one is the last and stays.
        Ok(rows.into_iter().filter_map(hand).collect())
    }

    async fn registered(&self, paths: &BTreeSet<String>) -> Result<BTreeMap<String, Vec<Registered>>> {
        let mut found: BTreeMap<String, Vec<Registered>> = BTreeMap::new();
        if paths.is_empty() || !self.cluster.keeper {
            return Ok(found);
        }
        let list: Vec<String> = paths.iter().map(|path| literal(&format!("{path}/replicas"))).collect();
        let query = Query::new(
            "SELECT path, name, value FROM system.zookeeper WHERE name IN ('host', 'is_active') AND path IN \
             (SELECT concat(path, '/', name) FROM system.zookeeper WHERE path IN {paths:Array(String)} \
             UNION ALL SELECT '/')",
        )
        .param("paths", format!("[{}]", list.join(", ")))
        .with_timeout(TIMEOUT);
        let rows: Vec<Fact> = tuples(self.cluster.ask(&query).await?)?;
        for (path, name, value) in rows {
            let Some((table, replica)) = path.rsplit_once("/replicas/") else { continue };
            let all = found.entry(table.to_owned()).or_default();
            let place = all.iter().position(|r| r.replica == replica).unwrap_or_else(|| {
                all.push(Registered { replica: replica.to_owned(), ..Registered::default() });
                all.len() - 1
            });
            if name == "is_active" {
                all[place].active = true;
            } else {
                let of = |name| value.lines().find_map(|line| line.strip_prefix(name)).unwrap_or_default().trim();
                of("host: ").clone_into(&mut all[place].host);
                of("tcp_port: ").clone_into(&mut all[place].port);
            }
        }
        Ok(found)
    }
}

impl Live {
    pub fn of(inventory: Inventory) -> Self {
        let mut items: BTreeMap<Item, Vec<Object>> = BTreeMap::new();
        for object in &inventory.objects {
            if let Some(item) = Item::of(&object.key) {
                items.entry(item).or_default().push(object.clone());
            }
        }
        Self {
            inventory,
            items,
            hashes: BTreeMap::new(),
            born: None,
            no_database: false,
            busy: None,
            waits: BTreeMap::new(),
            mutations: Vec::new(),
            parts: BTreeMap::new(),
            changed: BTreeMap::new(),
            names: BTreeSet::new(),
            dropped: Vec::new(),
            records: Vec::new(),
        }
    }

    /// A host that cannot be asked before it has the database. What it should be, `peer` is.
    fn without_database(peer: &Self, label: &str) -> Self {
        let mut inventory = peer.inventory.clone();
        label.clone_into(&mut inventory.node);
        inventory.replica = None;
        inventory.objects.clear();
        inventory.detached.clear();
        Self { no_database: true, ..Self::of(inventory) }
    }

    /// The table or view of this name. An inner table comes after its view.
    pub fn get(&self, item: &Item) -> Option<&Object> {
        self.items.get(item).and_then(|objects| objects.first())
    }

    fn add(&mut self, facts: &[Fact], shapes: &[Fact]) -> Result<(), String> {
        #[derive(Deserialize)]
        struct Replica(String, u8);
        #[derive(Deserialize)]
        struct Mutation(String, u8, i64, String);
        let all = || facts.iter().chain(shapes);
        let of = |kind: &'static str| all().filter(move |(k, ..)| k == kind).map(|(_, name, value)| (name, value));
        let seconds = |text: &String| text.parse::<i64>().ok().filter(|s| *s > 0).map(|s| s * 1000);
        self.names.extend(of("name").map(|(name, _)| name.clone()));
        self.born = of("born").find_map(|(_, at)| seconds(at));
        for (name, value) in of("dropped") {
            let (uuid, until): (String, i64) = read(value)?;
            self.dropped.push(Dropped { item: item(name)?, uuid, until: until * 1000 });
        }
        for (name, hash) in of("hash") {
            self.hashes.insert(item(name)?, hash.clone());
        }
        for (name, at) in of("changed") {
            self.changed.extend(seconds(at).map(|at| Ok::<_, String>((item(name)?, at))).transpose()?);
        }
        for (kind, part) in [("column", Part::Column), ("index", Part::Index), ("projection", Part::Projection)] {
            for (table, names) in of(kind) {
                let parts = self.parts.entry(item(table)?).or_default();
                read::<Vec<String>>(names)?.iter().for_each(|name| parts.add(part, name));
            }
        }
        let mut known: BTreeSet<(Item, String)> = BTreeSet::new();
        for (name, value) in of("mutation") {
            let (table, Mutation(id, ended, at, error)) = (item(name)?, read(value)?);
            if ended == 0 {
                let why = if error.is_empty() { "" } else { " and fails: see system.mutations" };
                let why = format!("mutation {id} of {table} is still at work{why}");
                self.mutations.push(Pending { item: table.clone(), at: at * 1000, why });
            }
            known.insert((table, id));
        }
        for (name, value) in of("replica") {
            let (table, Replica(path, readonly)) = (item(name)?, read(value)?);
            for (_, mutation) in of("known").filter(|(p, _)| p.strip_suffix("/mutations") == Some(path.as_str())) {
                let (id, at): (String, i64) = read(mutation)?;
                if !known.contains(&(table.clone(), id.clone())) {
                    let why = format!("it does not know mutation {id} of {table} yet");
                    self.mutations.push(Pending { item: table.clone(), at: at * 1000, why });
                }
            }
            if readonly == 1 {
                let why = format!("{table} is read-only: it has no session with Keeper, or no place there");
                self.waits.insert(table, why);
            }
        }
        for (name, _) in of("altering") {
            let table = item(name)?;
            let why = format!("an ALTER of {table} is still on its way");
            self.waits.insert(table, why);
        }
        if let Some((database, _)) = of("database").next() {
            self.busy = Some(format!("the database {database} has not run all statements of its log"));
        }
        Ok(())
    }
}

fn read<'a, T: Deserialize<'a>>(text: &'a str) -> Result<T, String> {
    serde_json::from_str(text).map_err(|e| format!("cannot read what it says about its tables: {}", brief(e)))
}

/// The table that the JSON of its database and name stands for.
fn item(text: &str) -> Result<Item, String> {
    let (database, name) = read::<(String, String)>(text)?;
    Ok(Item::table(&Name { database: Some(database), name }))
}

/// The rows by the order of their columns.
pub(super) fn tuples<T: DeserializeOwned>(rows: Rows) -> Result<Vec<T>> {
    let rows = rows.rows.into_iter().map(|row| serde_json::from_value(Value::Array(row)));
    rows.collect::<Result<_, _>>().map_err(|e| Error::Other(Box::new(e)))
}

pub(super) fn time(milliseconds: i64) -> Timestamp {
    Timestamp::from_millisecond(milliseconds).unwrap_or(Timestamp::UNIX_EPOCH)
}
