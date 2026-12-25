//! A bucket in memory, and servers that can `BACKUP` into it and `RESTORE` from it.
//!
//! It answers the statements of this module by what they are for and does not run them, so it proves
//! nothing about the SQL. The tests against real servers do.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use jiff::{SignedDuration, Timestamp};
use keephouse_core::exec::Output;
use keephouse_core::sql::{Query, Rows};
use keephouse_core::{Result, Role};
use keephouse_testkit::state::{Login, Replica, State, Table};
use keephouse_testkit::{Ask, SimCluster};
use serde_json::{Value, json};
use tokio::time::Instant;
use uuid::Uuid;

use super::super::create::{CLOCK, DATABASES, GONE, MAY_READ_COLLECTIONS, PATCHES, SPECIAL};
use super::super::flush::{PASS_ON, WAITING};
use super::super::job::JOBS;
use super::super::machine::{CHECK_LABEL, DELETE_LABEL};
use super::super::missing::{DETACHED_PARTS, STUCK};
use super::super::place::{OWN_OBJECTS, parse_name};
use super::super::restore::{BEFORE_LABEL, DETACHED, ELSEWHERE, REFRESHED};
use super::super::store::{
    ATTEMPTS, CHECK, CONTENTS, ENTRIES, FOLDERS, NEEDS_PERMISSION, PERMISSION, READ, STRANGE_BASES, WRITE,
};
use crate::steps::LOST_INSERTS;
use crate::testing::{get, set, teach};

const URL: &str = "https://bucket.s3.eu-west-1.amazonaws.com/x/sim/";
const PATH: &str = "bucket/x/sim/";
/// How long a `BACKUP` or a `RESTORE` takes.
pub const JOB: Duration = Duration::from_secs(40);

pub struct World {
    /// Text of each object, by its key below the place.
    pub objects: BTreeMap<String, String>,
    /// What ClickHouse finds in a folder.
    pub saved: BTreeMap<String, Saved>,
    pub jobs: Vec<Job>,
    /// The next job ends with this error.
    pub fail: Option<String>,
    /// Every row is so old that its table deletes it as soon as it is there.
    pub too_old: bool,
    /// The next backup leaves out one object and does not notice.
    pub forget: bool,
    /// What the machine says about a table in a backup, in place of "all is well".
    pub unsound: BTreeMap<String, String>,
    /// Rows that clients have sent and no table has yet.
    pub held: Vec<Held>,
    /// The next check of a folder with this in its name fails with the code.
    pub uncheckable: Option<(String, i32)>,
    /// When a server was restarted.
    restarted: BTreeMap<String, Instant>,
    /// See [`World::end_after`].
    ends_after: Option<usize>,
    began: (Instant, Timestamp),
}

/// Rows on their way.
pub struct Held {
    /// The servers and the queues or tables that they still have to pass: `async`, or the name of a
    /// `Buffer` or `Distributed` table. The last one is the table that they are for.
    pub way: VecDeque<(String, String)>,
    pub rows: u64,
}

impl Held {
    pub fn new(way: &[(&str, &str)], rows: u64) -> Self {
        Self { way: way.iter().map(|(node, at)| ((*node).to_owned(), (*at).to_owned())).collect(), rows }
    }
}

#[derive(Debug, Clone, Default)]
pub struct Saved {
    pub uuid: String,
    base: Option<String>,
    /// Where the base was when this was made, when that is not where it is now.
    pub old_base: Option<String>,
    pub base_uuid: String,
    pub tables: BTreeMap<String, Table>,
    /// The objects that it wrote itself.
    objects: Vec<String>,
}

pub struct Job {
    pub id: String,
    pub node: String,
    pub statement: String,
    pub status: String,
    error: String,
    ends: Instant,
    /// Tables of the server when it began.
    tables: BTreeMap<String, Table>,
}

thread_local! {
    static WORLDS: RefCell<Vec<Arc<Mutex<World>>>> = const { RefCell::new(Vec::new()) };
}

/// The bucket of this cluster.
pub fn world<T>(sim: &SimCluster, f: impl FnOnce(&mut World) -> T) -> T {
    let number: usize = get(sim, "s1r1", "world").unwrap().parse().unwrap();
    let world = WORLDS.with_borrow(|worlds| worlds[number].clone());
    f(&mut world.lock().unwrap())
}

/// Wait until such a job runs.
pub async fn until_runs(sim: &SimCluster, wanted: impl Fn(&Job) -> bool) {
    for _ in 0..1000 {
        if world(sim, |world| world.jobs.iter().any(|job| job.runs() && wanted(job))) {
            return;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    panic!("it never ran");
}

/// Every job that runs on a server ends when the server does.
pub fn restart(sim: &SimCluster, node: &str) {
    world(sim, |world| {
        for job in world.jobs.iter_mut().filter(|job| job.node == node && job.runs()) {
            job.status = "DIED".into();
        }
        world.restarted.insert(node.into(), Instant::now());
    });
}

fn rows(columns: &[&str], rows: Vec<Vec<Value>>) -> Rows {
    Rows { columns: columns.iter().map(ToString::to_string).collect(), rows }
}

fn between<'a>(text: &'a str, start: &str, end: &str) -> Option<&'a str> {
    let rest = &text[text.find(start)? + start.len()..];
    Some(&rest[..rest.find(end)?])
}

/// `a.b` for each `` `a`.`b` `` in a statement.
fn quoted(sql: &str) -> Vec<String> {
    let names: Vec<_> = sql.split('`').skip(1).step_by(2).collect();
    names.chunks(2).filter(|pair| pair.len() == 2).map(|pair| pair.join(".")).collect()
}

fn param<'a>(query: &'a Query, name: &str) -> &'a str {
    &query.params[name]
}

impl Job {
    pub fn runs(&self) -> bool {
        ["CREATING_BACKUP", "RESTORING"].contains(&self.status.as_str())
    }

    fn folder(&self, setting: &str) -> Option<String> {
        between(&self.statement, &format!("{setting} S3('{URL}"), "'").map(ToOwned::to_owned)
    }
}

impl World {
    /// Give every job that is over its result.
    fn settle(&mut self, state: &mut State) {
        let mut jobs = std::mem::take(&mut self.jobs);
        for job in jobs.iter_mut().filter(|job| job.runs() && job.ends <= Instant::now()) {
            let backs_up = job.status == "CREATING_BACKUP";
            let result = match self.fail.take() {
                Some(error) => Err(error),
                None if backs_up => self.save(job),
                None => self.put_back(state, job),
            };
            job.status = match (&result, backs_up) {
                (Ok(()), true) => "BACKUP_CREATED",
                (Ok(()), false) => "RESTORED",
                (Err(_), true) => "BACKUP_FAILED",
                (Err(_), false) => "RESTORE_FAILED",
            }
            .into();
            job.error = result.err().unwrap_or_default();
        }
        self.jobs = jobs;
    }

    /// Every job goes on until so many more questions about jobs and attempts have been answered.
    pub fn end_after(&mut self, questions: usize) {
        self.jobs.iter_mut().for_each(|job| job.ends += 1000 * JOB);
        self.ends_after = Some(questions);
    }

    fn asked(&mut self) {
        self.ends_after = match self.ends_after {
            Some(0) => {
                self.jobs.iter_mut().for_each(|job| job.ends = Instant::now());
                None
            }
            left => left.map(|left| left - 1),
        };
    }

    fn save(&mut self, job: &Job) -> std::result::Result<(), String> {
        let folder = job.folder("TO").unwrap();
        let mut saved = Saved { uuid: Uuid::new_v4().to_string(), tables: job.tables.clone(), ..Saved::default() };
        let mut in_base = BTreeSet::new();
        if let Some(base) = job.folder("base_backup =") {
            let below = self.saved.get(&base).ok_or("the base is not there")?;
            saved.base_uuid.clone_from(&below.uuid);
            in_base.extend(below.objects.iter().map(|key| key[base.len()..].to_owned()));
            saved.base = Some(base);
        }
        for (name, table) in &saved.tables {
            for part in &table.parts {
                let key = format!("/data/{}/{}/count.txt", name.replace('.', "/"), part.name);
                if !in_base.contains(&key) {
                    saved.objects.push(format!("{folder}{key}"));
                }
            }
        }
        saved.objects.push(format!("{folder}/metadata/app.sql"));
        self.objects.extend(saved.objects.iter().map(|key| (key.clone(), "data".into())));
        if std::mem::take(&mut self.forget) {
            self.objects.remove(&saved.objects[0]);
        }
        self.objects.insert(format!("{folder}/.backup"), "list".into());
        self.objects.remove(&format!("{folder}/.lock"));
        self.saved.insert(folder, saved);
        Ok(())
    }

    fn put_back(&mut self, state: &mut State, job: &Job) -> std::result::Result<(), String> {
        let folder = job.folder("FROM").unwrap();
        let saved = self.saved.get(&folder).ok_or("no such backup")?.clone();
        if job.folder("base_backup =") != saved.base {
            return Err("the statement names another base than the backup has".into());
        }
        let list = &job.statement[..job.statement.find(" FROM ").unwrap()];
        let named: BTreeSet<_> = quoted(list).into_iter().collect();
        let is_wanted = |name: &str| list.contains("ALL") != named.contains(name);
        if list.contains("ALL") || list.contains("TABLE `system`.`users`") {
            let users =
                keephouse_testkit::state::File { contents: "yes".into(), mode: 0o644, owner: "root:root".into() };
            state.machine_mut(&job.node).files.insert("/sim/users".into(), users);
        }
        for (name, table) in saved.tables.iter().filter(|(name, _)| is_wanted(name)) {
            if state.machine(&job.node).table(name).is_none() {
                if state.machine(&job.node).files.contains_key("/sim/left-detached") {
                    return Err(format!("the table {name} is detached"));
                }
                create(state, &job.node, name, table);
                if table.engine == "S3" {
                    let closed = keephouse_testkit::state::File {
                        contents: name.clone().into(),
                        mode: 0o644,
                        owner: "root:root".into(),
                    };
                    state.machine_mut(&job.node).files.insert("/sim/closed".into(), closed);
                }
            }
            if job.statement.contains("structure_only = 1") {
                continue;
            }
            // Parts that it still has to fetch count too.
            let there = state.machine(&job.node).table(name).unwrap();
            let waits = there.replica.as_ref().is_some_and(|replica| replica.queue_size() > 0);
            let is_empty = there.parts.is_empty() && !waits;
            if !is_empty && !job.statement.contains("allow_non_empty_tables = 1") {
                return Err(format!("Cannot restore the table {name} because it already contains some data"));
            }
            for part in table.parts.iter().filter(|_| !self.too_old) {
                state.insert(&job.node, name, part.rows);
            }
        }
        Ok(())
    }

    /// Pass on what waits there. Whatever reaches its table is a part of it from then on.
    fn pass_on(&mut self, state: &mut State, node: &str, at: &str) {
        for mut held in std::mem::take(&mut self.held) {
            if held.way.front().is_some_and(|(n, a)| n == node && a == at) {
                held.way.pop_front();
            }
            match (held.way.len(), &held.way[0]) {
                (1, (node, table)) => state.insert(node, table, held.rows),
                _ => self.held.push(held),
            }
        }
    }

    /// A backup that keephouse did not make, on top of another one.
    pub fn stranger(&mut self, folder: &str, base_uuid: &str) {
        self.objects.insert(format!("{folder}/.backup"), "list".into());
        self.saved.insert(folder.into(), Saved { base_uuid: base_uuid.into(), ..Saved::default() });
    }

    fn begin(&mut self, ask: &Ask, query: &Query) -> Result<Rows> {
        let statement = query.sql.clone();
        let id = between(&statement, "SETTINGS id = '", "'").unwrap().to_owned();
        let node = ask.machine().name().to_owned();
        if self.jobs.iter().any(|job| job.id == id && job.node == node) {
            return Err(ask.sql_error(36, format!("there is another backup with the same ID {id}")));
        }
        if self.jobs.iter().any(|job| job.node == node && job.runs()) {
            return Err(ask.sql_error(587, "Concurrent backups are not allowed"));
        }
        assert_eq!(query.settings["max_execution_time"], "0", "a profile may end it");
        let backs_up = statement.starts_with("BACKUP");
        let tables = ask.machine().clickhouse.tables();
        let tables = tables.map(|(database, name, table)| (format!("{database}.{name}"), table.clone())).collect();
        let status = if backs_up { "CREATING_BACKUP" } else { "RESTORING" }.to_owned();
        let job = Job { id, node, statement, status, error: String::new(), ends: Instant::now() + JOB, tables };
        if backs_up {
            let folder = job.folder("TO").unwrap();
            if self.objects.keys().any(|key| key.starts_with(&format!("{folder}/"))) {
                return Err(ask.sql_error(598, "the destination is not empty"));
            }
            self.objects.insert(format!("{folder}/.lock"), String::new());
        }
        self.jobs.push(job);
        Ok(Rows::default())
    }

    /// Objects in the folder of a query, without the folder.
    fn below(&self, query: &Query) -> Vec<(String, &String)> {
        let folder = param(query, "url").strip_prefix(URL).unwrap().trim_end_matches("**");
        assert_eq!(param(query, "from").parse::<usize>().unwrap(), PATH.len() + folder.len() + 1, "{}", query.sql);
        let inside = self.objects.iter().filter_map(|(key, text)| Some((key.strip_prefix(folder)?.to_owned(), text)));
        inside.collect()
    }
}

/// `CREATE TABLE` on one server, which also makes it known to Keeper.
fn create(state: &mut State, node: &str, name: &str, like: &Table) {
    let uuid = Uuid::new_v4().to_string();
    let macros = state.machine(node).clickhouse.macros.clone();
    let mut table = Table { parts: vec![], ..like.clone() };
    table.create_query = table.create_query.replace(&table.uuid, &uuid);
    table.uuid = uuid;
    if let Some(replica) = &like.replica {
        let own = macros["replica"].clone();
        state.keeper.replicas.entry(replica.path.clone()).or_default().insert(own.clone());
        table.replica = Some(Replica { name: own, backlog: None, ..replica.clone() });
    }
    let (database, name) = name.split_once('.').unwrap();
    state.machine_mut(node).clickhouse.database(database).tables.insert(name.into(), table);
}

/// The replicated table `app.events` of three parts, and a place for backups.
pub fn with_bucket(shards: u32, replicas: u32) -> SimCluster {
    let sim = teach(SimCluster::shape(shards, replicas));
    // Tables of ClickHouse itself are never in a backup.
    sim.with(|state| state.machines.iter_mut().for_each(|m| m.clickhouse.databases.clear()));
    add_table(&sim, "app.events", "/tables/{shard}/events", 3);
    let world = World {
        objects: BTreeMap::new(),
        saved: BTreeMap::new(),
        jobs: vec![],
        fail: None,
        too_old: false,
        forget: false,
        unsound: BTreeMap::new(),
        held: vec![],
        uncheckable: None,
        restarted: BTreeMap::new(),
        ends_after: None,
        began: (Instant::now(), Timestamp::from_second(Timestamp::now().as_second()).unwrap()),
    };
    let world = Arc::new(Mutex::new(world));
    let number = WORLDS.with_borrow_mut(|worlds| {
        worlds.push(world.clone());
        worlds.len() - 1
    });
    set(&sim, "s1r1", "world", &number.to_string());
    teach_sql(&sim, &world);
    teach_closed_tables(&sim);
    teach_scripts(&sim, &world);
    sim
}

pub fn servers(state: &State) -> Vec<String> {
    state.machines.iter().filter(|m| m.has_role(Role::Server)).map(|m| m.name().to_owned()).collect()
}

/// A replicated table on every server. A path without `{shard}` makes all shards share the rows.
pub fn add_table(sim: &SimCluster, name: &str, path: &str, parts: u64) {
    sim.with(|state| {
        let uuid = Uuid::new_v4().to_string();
        let servers: Vec<_> = servers(state);
        for server in &servers {
            let shard = state.machine(server).clickhouse.macros["shard"].clone();
            let like = Table {
                engine: "ReplicatedMergeTree".into(),
                uuid: uuid.clone(),
                create_query: format!(
                    "CREATE TABLE {name} UUID '{uuid}' (`id` UInt64) ENGINE = ReplicatedMergeTree('{path}', '{{replica}}') \
                     ORDER BY id"
                ),
                parts: vec![],
                replica: Some(Replica {
                    path: path.replace("{shard}", &shard),
                    name: String::new(),
                    readonly: false,
                    backlog: None,
                }),
            };
            create(state, server, name, &like);
            // All servers have been told the same UUID.
            let table = state.machine_mut(server).clickhouse.table_mut(name).unwrap();
            table.create_query = like.create_query;
            table.uuid.clone_from(&uuid);
            table.parts = (0..parts).map(keephouse_testkit::state::Part::numbered).collect();
        }
    });
}

/// What the tests call when a statement uses the bucket.
type Reply = fn(&mut World, &mut Ask, &Query) -> Result<Rows>;

fn teach_sql(sim: &SimCluster, world: &Arc<Mutex<World>>) {
    let with_bucket = |pattern: &str, reply: Reply| {
        let world = world.clone();
        sim.on_sql(pattern, move |ask, query| {
            if query.settings.get("s3_allow_server_credentials_in_user_queries").is_none_or(|value| value != "1") {
                return Err(ask.sql_error(497, "S3 access from user queries is not allowed"));
            }
            let mut world = world.lock().unwrap();
            world.settle(ask.state);
            reply(&mut world, ask, query)
        });
    };
    with_bucket("BACKUP ... TO S3(...) SETTINGS id = ... ASYNC", |world, ask, query| world.begin(ask, query));
    with_bucket("RESTORE ... FROM S3(...) SETTINGS id = ... ASYNC", |world, ask, query| world.begin(ask, query));
    with_bucket(ENTRIES, |world, _, query| {
        let after = param(query, "after");
        let entries = world.objects.iter().filter_map(|(key, text)| Some((key.strip_prefix("catalogue/")?, text)));
        let page = entries.filter(|(name, _)| *name > after).take(2);
        Ok(rows(&["name", "entry"], page.map(|(name, entry)| vec![json!(name), json!(entry)]).collect()))
    });
    with_bucket(WRITE, |world, _, query| {
        let key = param(query, "url").strip_prefix(URL).unwrap();
        world.objects.insert(key.into(), param(query, "text").into());
        Ok(Rows::default())
    });
    with_bucket(READ, |world, _, query| {
        let text = world.objects.get(param(query, "url").strip_prefix(URL).unwrap());
        Ok(rows(&["text"], text.into_iter().map(|text| vec![json!(text)]).collect()))
    });
    with_bucket(ATTEMPTS, |world, _, query| {
        let mut attempts = BTreeMap::new();
        for (key, _) in world.below(query) {
            // The note about how it began lies next to the folder.
            let Some((number, rest)) = key.split_once('/') else { continue };
            *attempts.entry(number.parse::<u32>().unwrap()).or_insert(false) |= rest == ".backup";
        }
        world.asked();
        Ok(rows(&["number", "complete"], attempts.into_iter().map(|(n, c)| vec![json!(n), json!(c)]).collect()))
    });
    with_bucket(CHECK, |world, ask, query| {
        let folder = between(param(query, "manifest"), URL, "/.backup").unwrap().to_owned();
        if !world.objects.contains_key(&format!("{folder}/.backup")) {
            return Err(ask.sql_error(499, "The specified key does not exist"));
        }
        if let Some((_, code)) = world.uncheckable.as_ref().filter(|(name, _)| folder.contains(name)) {
            return Err(ask.sql_error(*code, "it takes too much"));
        }
        let saved = &world.saved[&folder];
        let of = |fits: fn(Option<&String>) -> bool| -> Vec<_> {
            saved.objects.iter().filter(|key| fits(world.objects.get(*key))).collect()
        };
        let missing = of(|text| text.is_none());
        let wrong = of(|text| text.is_some_and(|text| text != "data"));
        let columns = [
            "uuid",
            "base_uuid",
            "base",
            "files",
            "total_bytes",
            "stored_bytes",
            "missing",
            "wrong_size",
            "missing_examples",
            "wrong_examples",
        ];
        let base = saved.old_base.clone().or(saved.base.as_ref().map(|base| format!("S3('{URL}{base}')")));
        let row = vec![
            json!(saved.uuid),
            json!(saved.base_uuid),
            json!(base.unwrap_or_default()),
            json!(saved.objects.len()),
            json!(saved.tables.values().map(Table::bytes).sum::<u64>()),
            json!(saved.objects.len() * 4),
            json!(missing.len()),
            json!(wrong.len()),
            json!(missing.iter().take(3).collect::<Vec<_>>()),
            json!(wrong.iter().take(3).collect::<Vec<_>>()),
        ];
        Ok(rows(&columns, vec![row]))
    });
    with_bucket(CONTENTS, |world, _, query| {
        let folder = between(param(query, "manifest"), URL, "/.backup").unwrap();
        let saved = world.saved[folder].tables.iter().map(|(name, table)| {
            let (database, name) = name.split_once('.').unwrap();
            (database.to_owned(), name.to_owned(), table.parts.len())
        });
        let mut items: Vec<_> = saved.chain([("system".into(), "users".into(), 0)]).collect();
        items.sort();
        let after = (param(query, "database"), param(query, "name"));
        let page = items.iter().filter(|(database, name, _)| (database.as_str(), name.as_str()) > after).take(2);
        let page = page.map(|(database, name, parts)| {
            vec![json!(database), json!(name), json!(parts), json!(*parts > 0 || database == "system")]
        });
        Ok(rows(&["database", "name", "parts", "has_data"], page.collect()))
    });
    with_bucket(FOLDERS, |world, _, query| {
        assert_eq!(param(query, "own"), OWN_OBJECTS);
        let mut folders: BTreeMap<String, (u64, Vec<String>)> = BTreeMap::new();
        for (key, _) in world.below(query) {
            let name = key.split('/').next().unwrap();
            if name != param(query, "catalogue") && name > param(query, "after") {
                let folder = folders.entry(name.into()).or_default();
                folder.0 += 1;
                let is_own = parse_name(name).is_some()
                    && [".backup", ".lock", "/data/", "/metadata/", ".json"].iter().any(|k| key.contains(k));
                folder.1.extend((!is_own).then_some(key));
            }
        }
        let page = folders.into_iter().take(2).map(|(name, (objects, strange))| {
            let example = strange.first().cloned().unwrap_or_default();
            vec![json!(name), json!(objects), json!(objects * 4), json!(strange.len()), json!(example)]
        });
        Ok(rows(&["name", "objects", "bytes", "strange", "example"], page.collect()))
    });
    with_bucket(STRANGE_BASES, |world, _, _| {
        let strange = world.saved.iter().filter(|(folder, _)| parse_name(folder.split('/').next().unwrap()).is_none());
        let bases = strange.filter(|(folder, _)| world.objects.contains_key(&format!("{folder}/.backup")));
        Ok(rows(&["uuid"], bases.map(|(_, saved)| vec![json!(saved.base_uuid)]).collect()))
    });

    let jobs = world.clone();
    sim.on_sql(JOBS, move |ask, query| {
        let mut world = jobs.lock().unwrap();
        world.settle(ask.state);
        let node = ask.machine().name();
        let jobs = world.jobs.iter().filter(|job| job.node == node);
        let prefix = param(query, "prefix");
        let jobs = jobs.filter(|job| job.runs() || (!prefix.is_empty() && job.id.starts_with(prefix)));
        let in_memory = |job: &Job| !world.restarted.get(node).is_some_and(|at| job.ends - JOB < *at);
        let jobs = jobs.map(|job| {
            vec![json!(job.id), json!(job.status), json!(job.error), json!(1_000_000), json!(in_memory(job))]
        });
        let jobs = jobs.collect();
        world.asked();
        Ok(rows(&["id", "status", "error", "bytes", "in_memory"], jobs))
    });
    let clock = world.clone();
    sim.on_sql(CLOCK, move |_, _| {
        let (since, began) = clock.lock().unwrap().began;
        let now = began + SignedDuration::try_from(since.elapsed()).unwrap();
        Ok(rows(&["now"], vec![vec![json!(now.as_second())]]))
    });
    teach_ways(sim, world);
    teach_plain_sql(sim);
}

/// The ways that rows take before they are in a table.
fn teach_ways(sim: &SimCluster, world: &Arc<Mutex<World>>) {
    let passes_on = |world: &Arc<Mutex<World>>, statement: &'static str| {
        let world = world.clone();
        sim.on_sql(&format!("{statement}..."), move |ask, query| {
            let at = quoted(&query.sql).pop().unwrap_or("async".into());
            let node = ask.machine().name().to_owned();
            world.lock().unwrap().pass_on(ask.state, &node, &at);
            // The fact `refused-inserts` is how many asynchronous ones cannot be written, which nobody hears.
            let refused = ask.machine_mut().files.remove("/sim/refused-inserts").filter(|_| at == "async");
            ask.machine_mut().files.extend(refused.map(|file| ("/sim/lost-inserts".into(), file)));
            Ok(Rows::default())
        });
    };
    passes_on(world, "SYSTEM FLUSH ASYNC INSERT QUEUE");
    passes_on(world, "OPTIMIZE TABLE ");
    passes_on(world, "SYSTEM FLUSH DISTRIBUTED ");
    let waits = |world: &Arc<Mutex<World>>, node: &str, name: &str| {
        let world = world.lock().unwrap();
        world.held.iter().any(|held| held.way[0] == (node.to_owned(), name.to_owned()))
    };
    let held = world.clone();
    sim.on_sql(PASS_ON, move |ask, _| {
        let node = ask.machine().name();
        let row = |(database, name, table): (&str, &str, &Table)| {
            let is_buffer = table.engine == "Buffer";
            let has_rows = waits(&held, node, &format!("{database}.{name}"));
            let has_target = is_buffer && !table.create_query.contains("''");
            vec![json!(database), json!(name), json!(is_buffer), json!(has_rows), json!(has_target)]
        };
        let tables = ask.machine().clickhouse.tables();
        let tables = tables.filter(|(_, _, table)| ["Buffer", "Distributed"].contains(&table.engine.as_str()));
        Ok(rows(&["database", "name", "is_buffer", "has_rows", "has_target"], tables.map(row).collect()))
    });
    let held = world.clone();
    sim.on_sql(WAITING, move |ask, _| {
        let tables = ask.machine().clickhouse.tables().filter(|(_, _, table)| table.engine == "Distributed");
        let waiting = tables.filter(|(d, t, _)| waits(&held, ask.machine().name(), &format!("{d}.{t}")));
        Ok(rows(&["database", "name"], waiting.map(|(d, t, _)| vec![json!(d), json!(t)]).collect()))
    });
    // The fact `lost-inserts` is how many could not be written so far.
    sim.on_sql(LOST_INSERTS, |ask, _| {
        let lost =
            ask.machine().files.get("/sim/lost-inserts").map(|file| String::from_utf8_lossy(&file.contents).parse());
        Ok(rows(&["n"], vec![vec![json!(lost.map_or(0u64, |lost| lost.unwrap()))]]))
    });
}

/// A table that keeps nothing by itself, on every server.
pub fn add_proxy(sim: &SimCluster, name: &str, engine: &str, arguments: &str) {
    sim.with(|state| {
        let uuid = Uuid::new_v4().to_string();
        let table = Table {
            engine: engine.into(),
            uuid: uuid.clone(),
            create_query: format!("CREATE TABLE {name} UUID '{uuid}' (`id` UInt64) ENGINE = {engine}({arguments})"),
            parts: vec![],
            replica: None,
        };
        for server in servers(state) {
            create(state, &server, name, &table);
            state.machine_mut(&server).clickhouse.table_mut(name).unwrap().uuid.clone_from(&uuid);
            let query = &mut state.machine_mut(&server).clickhouse.table_mut(name).unwrap().create_query;
            query.clone_from(&table.create_query);
        }
    });
}

/// Statements that have nothing to do with the bucket.
fn teach_plain_sql(sim: &SimCluster) {
    let is =
        |column: &'static str, value: u64| move |_: &mut Ask, _: &Query| Ok(rows(&[column], vec![vec![json!(value)]]));
    sim.on_sql(NEEDS_PERMISSION, is("n", 1));
    sim.on_sql(MAY_READ_COLLECTIONS, is("result", 0));
    sim.on_sql("SYSTEM RELOAD USERS", |_, _| Ok(Rows::default()));
    sim.on_sql("SYSTEM FLUSH LOGS backup_log", |_, _| Ok(Rows::default()));
    sim.on_sql(SPECIAL, |_, _| {
        let names = ["functions", "named_collections", "users"];
        Ok(rows(&["name"], names.iter().map(|name| vec![json!(name)]).collect()))
    });
    sim.on_sql("SELECT name, create_query AS definition, (SELECT ... FROM system.named_collections ...", |ask, _| {
        let named = ask
            .machine()
            .files
            .contains_key("/sim/collection")
            .then(|| vec![json!("keys"), json!("CREATE NAMED COLLECTION keys AS key = '[HIDDEN]'"), json!(false)]);
        Ok(rows(&["name", "definition", "in_keeper"], named.into_iter().collect()))
    });
    // Users that were made with SQL.
    let has_users = |ask: &Ask| ask.machine().clickhouse.users.iter().any(|(_, login)| *login != Login::Configured);
    sim.on_sql("SELECT name, type FROM system.user_directories ...", move |ask, _| {
        let directory = vec![json!("local_directory"), json!("local_directory")];
        Ok(rows(&["name", "type"], if has_users(ask) { vec![directory] } else { vec![] }))
    });
    sim.on_sql("SELECT 'user' AS kind, ...", |ask, _| {
        let users = ask.machine().clickhouse.users.iter().filter(|(_, login)| **login != Login::Configured);
        let users = users.map(|(name, _)| vec![json!("user"), Value::Null, json!(name), json!("local_directory")]);
        Ok(rows(&["kind", "database", "name", "storage"], users.collect()))
    });
    sim.on_sql(DATABASES, |ask, _| {
        let databases = &ask.machine().clickhouse.databases;
        Ok(rows(&["name", "engine"], databases.iter().map(|(name, d)| vec![json!(name), json!(d.engine)]).collect()))
    });
    // The fact `mutation` is why the only mutation does not end.
    sim.on_sql("SELECT ... FROM system.mutations AS m WHERE NOT is_done ORDER BY ...", |ask, _| {
        let columns = [
            "database",
            "table",
            "mutation_id",
            "command",
            "age_secs",
            "parts_to_do",
            "latest_failed_part",
            "latest_fail_reason",
        ];
        let why =
            ask.machine().files.get("/sim/mutation").map(|file| String::from_utf8(file.contents.clone()).unwrap());
        let row =
            |why| ["app", "events", "0000000001", "DELETE WHERE f(id)", "", "", "", why].map(Value::from).to_vec();
        let mut rows = rows(&columns, why.iter().map(|why| row(why)).collect());
        rows.rows.iter_mut().for_each(|row| (row[4], row[5]) = (json!(5), json!(1)));
        Ok(rows)
    });
    // Each of these facts is the name of a table.
    for (statement, fact) in [
        (STUCK, "/sim/stuck"),
        (PATCHES, "/sim/patched"),
        (GONE, "/sim/gone"),
        (DETACHED_PARTS, "/sim/detached-parts"),
        (REFRESHED, "/sim/refreshed"),
    ] {
        sim.on_sql(statement, move |ask, _| {
            let tables = ask.machine().files.get(fact).map(|file| String::from_utf8(file.contents.clone()).unwrap());
            let tables = tables.iter().filter_map(|name| name.split_once('.'));
            let columns = ["database", if statement == REFRESHED { "name" } else { "table" }];
            Ok(rows(&columns, tables.map(|(d, t)| vec![json!(d), json!(t)]).collect()))
        });
    }
    sim.on_sql(DETACHED, |ask, _| {
        let name =
            ask.machine().files.get("/sim/left-detached").map(|f| String::from_utf8(f.contents.clone()).unwrap());
        // The fact `stays-detached` is that somebody did it for good.
        let stays = ask.machine().files.contains_key("/sim/stays-detached");
        let row = |name: &String| name.split_once('.').map(|(d, t)| vec![json!(d), json!(t), json!(stays)]);
        Ok(rows(&["database", "table", "stays"], name.iter().filter_map(row).collect()))
    });
    sim.on_sql(ELSEWHERE, |ask, query| {
        let mut found = Vec::new();
        for (database, name, table) in ask.machine().clickhouse.tables() {
            let Some(own) = &table.replica else { continue };
            let is_there = |part: &str| table.parts.iter().any(|here| here.name == part);
            let others = ask.state.machines.iter().flat_map(|m| m.clickhouse.tables());
            for (_, _, other) in others {
                let Some(replica) = other.replica.as_ref().filter(|r| r.path == own.path && r.name != own.name) else {
                    continue;
                };
                let folder = format!("'{}/replicas/{}/parts'", replica.path, replica.name);
                let is_asked = param(query, "folders").contains(&folder) && param(query, "tables").contains(&folder);
                if is_asked && other.parts.iter().any(|part| !is_there(&part.name)) {
                    found.push(vec![json!(database), json!(name)]);
                }
            }
        }
        found.dedup();
        Ok(rows(&["database", "table"], found))
    });
    sim.on_sql("SYSTEM REFRESH VIEW ...", |_, _| Ok(Rows::default()));
    sim.on_sql("ALTER TABLE ... APPLY PATCHES", |ask, _| {
        ask.machine_mut().files.remove("/sim/patched");
        Ok(Rows::default())
    });
}

/// Since 26.12 a table in S3 that was made with the right to use the role of the machine is closed to
/// everybody else. The fact `closed` is the name of one.
fn teach_closed_tables(sim: &SimCluster) {
    let fact = |ask: &Ask, fact: &str| {
        ask.machine().files.get(fact).map(|file| String::from_utf8(file.contents.clone()).unwrap())
    };
    sim.on_sql("DESCRIBE TABLE ...", move |ask, query| {
        if fact(ask, "/sim/closed") == quoted(&query.sql).pop() {
            return Err(ask.sql_error(497, format!("This S3 storage was created with `{PERMISSION}` enabled")));
        }
        Ok(rows(&["name", "type"], vec![vec![json!("id"), json!("UInt64")]]))
    });
    // The table goes from one fact to the other.
    let detached: Arc<Mutex<BTreeMap<String, Table>>> = Arc::default();
    let put = detached.clone();
    sim.on_sql("DETACH TABLE ... SYNC", move |ask, query| {
        let machine = ask.machine_mut();
        let closed = machine.files.remove("/sim/closed").unwrap();
        let name = String::from_utf8(closed.contents.clone()).unwrap();
        assert_eq!(Some(&name), quoted(&query.sql).first());
        machine.files.insert("/sim/left-detached".into(), closed);
        let (database, table) = name.split_once('.').unwrap();
        let table = machine.clickhouse.database(database).tables.remove(table).unwrap();
        put.lock().unwrap().insert(machine.name().to_owned(), table);
        Ok(Rows::default())
    });
    sim.on_sql("ATTACH TABLE ...", move |ask, _| {
        let machine = ask.machine_mut();
        let name = String::from_utf8(machine.files.remove("/sim/left-detached").unwrap().contents).unwrap();
        let table = detached.lock().unwrap().remove(machine.name()).unwrap();
        let (database, name) = name.split_once('.').unwrap();
        machine.clickhouse.database(database).tables.insert(name.to_owned(), table);
        Ok(Rows::default())
    });
}

fn teach_scripts(sim: &SimCluster, world: &Arc<Mutex<World>>) {
    let says = |stdout: String| Output { status: 0, stdout, stderr: String::new(), truncated: false };
    let bucket = world.clone();
    sim.on_script(DELETE_LABEL, move |_, script| {
        let mut world = bucket.lock().unwrap();
        assert!(script.body.contains(&format!("<endpoint>{URL}</endpoint>")), "{}", script.body);
        let commands = between(&script.body, "--query '", "'").unwrap();
        let (entry, folder) = commands.split_once("; ").unwrap();
        world.objects.remove(entry.strip_prefix("remove ").unwrap());
        let folder = format!("{}/", folder.strip_prefix("remove --recursive ").unwrap());
        // It takes more than one call to delete a large backup.
        let some: Vec<_> = world.objects.keys().filter(|key| key.starts_with(&folder)).take(4).cloned().collect();
        world.objects.retain(|key, _| !some.contains(key));
        Ok(says(String::new()))
    });
    sim.on_script(BEFORE_LABEL, move |ask, script| {
        let name = between(&script.body, "cat ", "\n").unwrap();
        let file = ask.machine().files.get(name);
        Ok(says(file.map(|file| String::from_utf8(file.contents.clone()).unwrap()).unwrap_or_default()))
    });
    let bucket = world.clone();
    sim.on_script(CHECK_LABEL, move |_, script| {
        let world = bucket.lock().unwrap();
        let folder = between(&script.body, &format!("S3('{URL}"), "'").unwrap();
        let database = between(&script.body, "Backup('", "'").unwrap();
        let table = between(&script.body, "CHECK TABLE backup.`", "`").unwrap();
        let name = format!("{database}.{table}");
        let sound = world.saved[folder].tables[&name].parts.len();
        // For one folder, or for all.
        let unsound = world.unsound.get(&format!("{folder} {name}")).or(world.unsound.get(&name));
        Ok(says(unsound.cloned().unwrap_or(format!("sound {sound}\nend 0\n"))))
    });
}
