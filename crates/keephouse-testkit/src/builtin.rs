//! The statements the simulator understands on its own.
//!
//! Reads: `SELECT` from the system tables in [`system_table`], the queries in [`typed`], and
//! `SHOW ACCESS`, which here has users and roles only. Changes: create and drop a database, a table,
//! a user or a role; `SYSTEM DROP REPLICA`; `SYSTEM SYNC REPLICA`. A statement with a clause that is
//! not known here is not answered at all. What stands inside brackets, such as the columns of a new
//! table, is stored and not checked. Error codes are the ones ClickHouse 26.8 gives;
//! `tests/docker.rs` compares both. Without `SYNC`, a dropped table keeps its UUID and its place in Keeper
//! for eight minutes: see [`DroppedTable`].

use std::time::Duration;

use keephouse_core::error::{Error, Result};
use keephouse_core::keeper::Versioned;
use keephouse_core::sql::{Query, Rows, ident, literal};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::time::Instant;

use crate::respond::{Ask, matches};
use crate::select::{Expr, Select, Unsupported, unquote};
use crate::sim::POLL;
use crate::state::{DROP_DELAY, Database, DroppedTable, Login, Machine, Replica, State, Table};
use crate::typed;

/// How long a server tries before it says that `system.zookeeper` cannot be read.
const LOST_KEEPER: Duration = Duration::from_secs(140);

/// `Err(Unsupported)` inside the `Ok` means that the simulator does not know the statement.
type Answer = Result<Result<Rows, Unsupported>>;

/// Tables that the test registered: name, state and node to rows.
type Extra<'a> = &'a dyn Fn(&str, &State, &Machine) -> Option<Rows>;

pub(crate) fn answer(ask: &mut Ask, sql: &str, query: &Query, extra: Extra) -> Answer {
    if let Some(table) = typed::table_of(sql) {
        if extra(table, ask.state, ask.machine()).is_some() {
            return Ok(Err(format!("this query over a {table} that the test gave with `on_table`")));
        }
        return typed::answer(ask, table, sql).map(Ok);
    }
    let mut words = Words(sql);
    if words.takes("SELEC") {
        return Err(ask.sql_error(62, format!("Syntax error: failed at position 1 (SELEC): {sql}")));
    }
    if words.takes("SELECT") {
        return select(ask, sql, query, extra);
    }
    if words.takes("SHOW ACCESS") && words.done() {
        return Ok(Ok(show_access(ask.machine(), query)));
    }
    let known = if words.takes("CREATE DATABASE") {
        create_database(ask, words)?
    } else if words.takes("DROP DATABASE") {
        drop_database(ask, words)?
    } else if words.takes("CREATE TABLE") {
        create_table(ask, sql, words)?
    } else if words.takes("DROP TABLE") {
        drop_table(ask, words)?
    } else if words.takes("CREATE USER") {
        create_user(ask, words)?
    } else if words.takes("CREATE ROLE") {
        create_role(ask, words)?
    } else if words.takes("DROP USER") {
        drop_user(ask, words)?
    } else if words.takes("DROP ROLE") {
        drop_role(ask, words)?
    } else if words.takes("SYSTEM DROP REPLICA") {
        drop_replica(ask, words)?
    } else if words.takes("SYSTEM SYNC REPLICA") {
        sync_replica(ask, words, query)?
    } else {
        None
    };
    Ok(known.map(|()| Rows::default()).ok_or_else(|| "this statement".into()))
}

fn select(ask: &mut Ask, sql: &str, query: &Query, extra: Extra) -> Answer {
    if matches("SELECT number, throwIf(number = ...) FROM system.numbers LIMIT ...", sql) {
        return Err(ask.sql_error(395, "Value passed to 'throwIf' function is non-zero"));
    }
    let select = match Select::parse(sql) {
        Ok(select) => select,
        Err(why) => return Ok(Err(why)),
    };
    if select.from.as_deref() == Some("system.zookeeper") {
        if !select.pins("path") {
            return Err(
                ask.sql_error(36, "SELECT from system.zookeeper table must contain condition like path = 'path'")
            );
        }
        if !ask.state.has_quorum() {
            ask.takes = LOST_KEEPER;
            return Err(ask.sql_error(999, "Coordination::Exception: Connection loss"));
        }
    }
    let table = match select.from.as_deref() {
        None => Rows { columns: vec![], rows: vec![vec![]] },
        Some("system.numbers") => {
            let Some(limit) = select.limit else { return Ok(Err("system.numbers without LIMIT".into())) };
            Rows { columns: vec!["number".into()], rows: (0..limit).map(|n| vec![json!(n)]).collect() }
        }
        Some(name) => match name.strip_prefix("system.") {
            Some(system) => {
                match extra(name, ask.state, ask.machine())
                    .or_else(|| system_table(ask.state, ask.machine(), system, query, ask.now))
                {
                    Some(rows) => rows,
                    None => return Ok(Err(format!("the table {name}"))),
                }
            }
            None => {
                return match missing_table(ask, name) {
                    Ok(()) => Ok(Err(format!("reading rows of {name}"))),
                    // A server repeats the statement, with every value in it.
                    Err(Error::Sql { node, code, message }) => {
                        Err(Error::Sql { node, code, message: format!("{message} in scope {sql}") })
                    }
                    Err(error) => Err(error),
                };
            }
        },
    };
    for item in select.without_table() {
        let Expr::Call(name, args) = item else { continue };
        match (name.as_str(), args.as_slice()) {
            ("sleep", [Expr::Literal(seconds)]) => {
                ask.takes = Duration::from_secs_f64(seconds.as_f64().unwrap_or_default());
            }
            ("toUInt8", [text]) => {
                if let Some(text) = constant(text).filter(|text| text.parse::<u8>().is_err()) {
                    return Err(ask.sql_error(6, format!("Cannot parse string '{text}' as UInt8")));
                }
            }
            _ => {}
        }
    }
    let machine = ask.machine();
    let call = |name: &str, args: &[Expr]| match (name, args) {
        ("version", []) => Some(json!(machine.clickhouse.version)),
        ("hostName", []) => Some(json!(machine.name())),
        ("sleep", [Expr::Literal(_)]) => Some(json!(0)),
        ("getSetting", [Expr::Literal(Value::String(name))]) => {
            let value = query.settings.get(name)?;
            Some(value.parse::<u64>().map_or_else(|_| json!(value), |n| json!(n)))
        }
        _ => None,
    };
    Ok(select.run(table, &call))
}

/// A text that the server knows before it reads any row.
fn constant(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Literal(Value::String(text)) => Some(text.clone()),
        Expr::Call(name, args) if name == "reverse" => match args.as_slice() {
            [text] => constant(text).map(|text| text.chars().rev().collect()),
            _ => None,
        },
        _ => None,
    }
}

/// An error when the table does not exist, as ClickHouse tells the two cases apart.
fn missing_table(ask: &Ask, name: &str) -> Result<()> {
    let (database, table) = crate::state::split_name(name);
    match ask.machine().clickhouse.databases.get(database) {
        None => Err(ask.sql_error(81, format!("Database {database} does not exist"))),
        Some(db) if !db.tables.contains_key(table) => {
            Err(ask.sql_error(60, format!("Unknown table expression identifier '{name}'")))
        }
        Some(_) => Ok(()),
    }
}

/// One system table as this node shows it. Only columns that the state really decides are here.
fn system_table(state: &State, machine: &Machine, name: &str, query: &Query, now: Instant) -> Option<Rows> {
    let clickhouse = &machine.clickhouse;
    let (columns, rows): (&[&str], Vec<Vec<Value>>) = match name {
        "macros" => (
            &["macro", "substitution"],
            clickhouse.macros.iter().map(|(name, value)| vec![json!(name), json!(value)]).collect(),
        ),
        "databases" => (
            &["name", "engine", "uuid"],
            clickhouse
                .databases
                .iter()
                .map(|(name, db)| vec![json!(name), json!(db.engine), json!(db.uuid)])
                .chain(
                    ["INFORMATION_SCHEMA", "information_schema"]
                        .map(|name| vec![json!(name), json!("Memory"), json!("00000000-0000-0000-0000-000000000000")]),
                )
                .collect(),
        ),
        "tables" => {
            let with_uuid = query
                .settings
                .get("show_table_uuid_in_table_create_query_if_not_nil")
                .is_some_and(|v| v == "1" || v == "true");
            let row = |(database, name, t): (&str, &str, &Table)| {
                let hidden = format!(" UUID '{}'", t.uuid);
                let create = if with_uuid { t.create_query.clone() } else { t.create_query.replacen(&hidden, "", 1) };
                vec![
                    json!(database),
                    json!(name),
                    json!(t.uuid),
                    json!(t.engine),
                    json!(0),
                    json!(create),
                    if t.has_own_data() { json!(t.rows()) } else { Value::Null },
                    if t.has_own_data() { json!(t.bytes()) } else { Value::Null },
                ]
            };
            (
                &[
                    "database",
                    "name",
                    "uuid",
                    "engine",
                    "is_temporary",
                    "create_table_query",
                    "total_rows",
                    "total_bytes",
                ],
                clickhouse.tables().map(row).collect(),
            )
        }
        "dropped_tables" => {
            let row =
                |d: &DroppedTable| vec![json!(d.database), json!(d.name), json!(d.table.uuid), json!(d.table.engine)];
            (&["database", "table", "uuid", "engine"], clickhouse.dropped.iter().map(row).collect())
        }
        "parts" => {
            let of_table = |(database, table, t): (&str, &str, &Table)| {
                let row = |p: &crate::state::Part| {
                    vec![
                        json!(database),
                        json!(table),
                        json!(t.engine),
                        json!(p.name),
                        json!(p.partition()),
                        json!(1),
                        json!(p.rows),
                        json!(p.bytes),
                    ]
                };
                t.parts.iter().map(row).collect::<Vec<_>>()
            };
            (
                &["database", "table", "engine", "name", "partition_id", "active", "rows", "bytes_on_disk"],
                clickhouse.tables().flat_map(of_table).collect(),
            )
        }
        "replicas" => (
            &[
                "database",
                "table",
                "engine",
                "is_readonly",
                "is_session_expired",
                "zookeeper_path",
                "replica_name",
                "replica_path",
                "queue_size",
                "inserts_in_queue",
                "absolute_delay",
                "total_replicas",
                "active_replicas",
                "replica_is_active",
                "zookeeper_exception",
            ],
            replicated(machine).map(|replica| replica_row(state, machine, replica, now)).collect(),
        ),
        "replication_queue" => {
            let of_table = |(database, table, _, r): (&str, &str, &Table, &Replica)| {
                let waiting = r.backlog.iter().flat_map(|b| &b.parts);
                let row = |p: &crate::state::Part| {
                    vec![json!(database), json!(table), json!(r.name), json!("GET_PART"), json!(p.name)]
                };
                waiting.map(row).collect::<Vec<_>>()
            };
            (
                &["database", "table", "replica_name", "type", "new_part_name"],
                replicated(machine).flat_map(of_table).collect(),
            )
        }
        "zookeeper" => {
            let row = |(at, key): (&String, &Versioned)| {
                let (path, name) = at.rsplit_once('/')?;
                let path = if path.is_empty() { "/" } else { path };
                Some(vec![json!(path), json!(name), json!(key.data), json!(key.version)])
            };
            (&["path", "name", "value", "version"], state.keeper.keys.iter().filter_map(row).collect())
        }
        "users" => (&["name"], clickhouse.users.keys().map(|name| vec![json!(name)]).collect()),
        "roles" => (&["name"], clickhouse.roles.iter().map(|name| vec![json!(name)]).collect()),
        "clusters" => (
            &["cluster", "shard_num", "replica_num", "host_name", "port", "is_local", "internal_replication"],
            cluster_members(state, machine)
                .map(|(shard, replica, host, local)| {
                    vec![
                        json!(state.cluster.as_str()),
                        json!(shard),
                        json!(replica),
                        json!(host),
                        json!(9000),
                        json!(u8::from(local)),
                        json!(1),
                    ]
                })
                .collect(),
        ),
        _ => return None,
    };
    Some(Rows { columns: columns.iter().map(ToString::to_string).collect(), rows })
}

/// Shard number, replica number, host and "is this node" for each line of `remote_servers`.
pub(crate) fn cluster_members<'a>(
    state: &'a State,
    machine: &'a Machine,
) -> impl Iterator<Item = (usize, usize, &'a str, bool)> {
    let local = |host: &str| state.resolve(host).is_some_and(|m| m.id == machine.id);
    let shards = machine.clickhouse.remote_servers.iter().enumerate();
    shards.flat_map(move |(shard, hosts)| {
        let hosts = hosts.iter().enumerate();
        hosts.map(move |(replica, host)| (shard + 1, replica + 1, host.as_str(), local(host)))
    })
}

pub(crate) fn replicated(machine: &Machine) -> impl Iterator<Item = (&str, &str, &Table, &Replica)> {
    machine.clickhouse.tables().filter_map(|(d, n, t)| t.replica.as_ref().map(|r| (d, n, t, r)))
}

/// The replicas that a server knows of. Without Keeper or without the keys of its table it knows none.
pub(crate) fn replicas_seen(state: &State, r: &Replica) -> std::collections::BTreeMap<String, bool> {
    let sees = state.has_quorum() && state.keeper.knows(r);
    if sees { state.replicas_of(&r.path) } else { std::collections::BTreeMap::new() }
}

fn replica_row(
    state: &State,
    machine: &Machine,
    (database, table, t, r): (&str, &str, &Table, &Replica),
    now: Instant,
) -> Vec<Value> {
    let replicas = replicas_seen(state, r);
    let delay = machine.delay_secs(r, now).unwrap_or_else(|| state.calendar(now).as_second().unsigned_abs());
    let active: std::collections::BTreeMap<_, _> =
        replicas.iter().map(|(name, up)| (name.clone(), u8::from(*up))).collect();
    vec![
        json!(database),
        json!(table),
        json!(t.engine),
        json!(u8::from(machine.is_readonly(r))),
        json!(u8::from(machine.session_expired())),
        json!(r.path),
        json!(r.name),
        json!(format!("{}/replicas/{}", r.path, r.name)),
        json!(r.queue_size()),
        json!(r.queue_size()),
        json!(delay),
        json!(replicas.len()),
        json!(replicas.values().filter(|up| **up).count()),
        json!(active),
        json!(machine.keeper_exception(r)),
    ]
}

/// `None` when the rest of the statement is beyond the simulator.
type Known = Result<Option<()>>;

fn create_database(ask: &mut Ask, mut words: Words) -> Known {
    let lenient = words.takes("IF NOT EXISTS");
    let Some(name) = words.name() else { return Ok(None) };
    let Some(uuid) = words.text_after("UUID") else { return Ok(None) };
    if words.takes("ENGINE") && !(words.symbol('=') && words.takes("Atomic")) || !words.done() {
        return Ok(None);
    }
    if ask.machine().clickhouse.databases.contains_key(&name) {
        return if lenient { Ok(Some(())) } else { Err(ask.sql_error(82, format!("Database {name} already exists"))) };
    }
    let database: &mut Database = ask.machine_mut().clickhouse.database(&name);
    if let Some(uuid) = uuid {
        database.uuid = uuid;
    }
    Ok(Some(()))
}

fn drop_database(ask: &mut Ask, mut words: Words) -> Known {
    let lenient = words.takes("IF EXISTS");
    let Some(name) = words.name() else { return Ok(None) };
    let sync = words.takes("SYNC");
    if !words.done() {
        return Ok(None);
    }
    if ask.is_first_look() {
        let Some(database) = ask.machine_mut().clickhouse.databases.remove(&name) else {
            let missing = || ask.sql_error(81, format!("Database {name} does not exist"));
            return if lenient { Ok(Some(())) } else { Err(missing()) };
        };
        database.tables.into_iter().for_each(|(table, gone)| set_aside(ask, &name, table, gone, sync));
    }
    if sync {
        wait_until_deleted(ask, &|d| d.database == name);
    }
    Ok(Some(()))
}

/// No query finds the table any more. The rest follows when its time has come, also while Keeper is away now.
fn set_aside(ask: &mut Ask, database: &str, name: String, table: Table, sync: bool) {
    if let Some(replica) = table.replica.as_ref().filter(|_| ask.state.has_quorum()) {
        ask.state.keeper.sessions.remove(&replica.key());
    }
    let goes_at = if sync { ask.now } else { ask.now + DROP_DELAY };
    let gone = DroppedTable { database: database.to_owned(), name, table, goes_at };
    ask.machine_mut().clickhouse.dropped.push(gone);
}

/// `SYNC` answers when the tables are deleted for good. Without Keeper that takes until it is back.
fn wait_until_deleted(ask: &mut Ask, which: &dyn Fn(&DroppedTable) -> bool) {
    ask.state.delete_dropped(ask.now);
    if ask.machine().clickhouse.dropped.iter().any(|d| d.goes_at <= ask.now && which(d)) {
        (ask.takes, ask.again) = (POLL, true);
    }
}

fn create_table(ask: &mut Ask, sql: &str, mut words: Words) -> Known {
    let lenient = words.takes("IF NOT EXISTS");
    let Some((database, table)) = words.table() else { return Ok(None) };
    let Some(uuid) = words.text_after("UUID") else { return Ok(None) };
    // The column list and the engine. Without both, it copies another table or runs on a cluster.
    let Some(mut rest) = words.0.starts_with('(').then(|| after_brackets(words.0)).flatten() else {
        return Ok(None);
    };
    if !(rest.takes("ENGINE") && rest.symbol('=')) {
        return Ok(None);
    }
    let Some(engine) = rest.name().filter(|name| is_merge_tree(name)) else { return Ok(None) };
    let mut arguments = Words("");
    if rest.0.starts_with('(') {
        let Some(after) = after_brackets(rest.0) else { return Ok(None) };
        (arguments, rest) = (Words(rest.0[1..].trim_start()), after);
    }
    if !only_known_clauses(rest) {
        return Ok(None);
    }

    let name = format!("{database}.{table}");
    let Some(db) = ask.machine().clickhouse.databases.get(&database) else {
        return Err(ask.sql_error(81, format!("Database {database} does not exist")));
    };
    if db.tables.contains_key(&table) {
        return if lenient { Ok(Some(())) } else { Err(ask.sql_error(57, format!("Table {name} already exists"))) };
    }
    if let Some((_, other, _)) = ask.machine().clickhouse.tables().find(|(_, _, t)| Some(&t.uuid) == uuid.as_ref()) {
        return Err(ask.sql_error(57, format!("Table {name} has the UUID of {other}")));
    }
    if ask.machine().clickhouse.dropped.iter().any(|d| Some(&d.table.uuid) == uuid.as_ref()) {
        return Err(ask.sql_error(57, "Directory for table data already exists"));
    }
    let given = uuid.is_some();
    let uuid = uuid.unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let create_query = if given {
        sql.to_owned()
    } else {
        // Keep the UUID in the stored statement; `system.tables` hides it unless asked.
        let head = sql.len() - words.0.len();
        format!("{} UUID '{uuid}' {}", sql[..head].trim_end(), words.0)
    };
    let create_query = create_query.replacen("IF NOT EXISTS ", "", 1);
    let replica = if engine.starts_with("Replicated") {
        let (path, replica) = match (arguments.text(), arguments.symbol(','), arguments.text()) {
            (Some(path), true, Some(replica)) => (path, replica),
            (Some(_), _, _) => return Err(ask.sql_error(36, "Expected zookeeper_path and replica_name")),
            _ => ("/clickhouse/tables/{uuid}/{shard}".into(), "{replica}".into()),
        };
        if !given && path.contains("{uuid}") {
            let message = "Macro 'uuid' in engine arguments is only supported when the UUID is explicitly specified";
            return Err(ask.sql_error(36, message));
        }
        let path = fill_macros(ask, &path, &database, &table, &uuid)?;
        let replica = fill_macros(ask, &replica, &database, &table, &uuid)?;
        Some(join_replicas(ask, path, replica)?)
    } else {
        None
    };
    let new = Table { engine, uuid, create_query, parts: vec![], replica };
    ask.machine_mut().clickhouse.database(&database).tables.insert(table, new);
    Ok(Some(()))
}

fn is_merge_tree(engine: &str) -> bool {
    let kind = engine.strip_prefix("Replicated").unwrap_or(engine).strip_suffix("MergeTree");
    let kinds = ["", "Replacing", "Summing", "Aggregating", "Collapsing", "VersionedCollapsing"];
    kind.is_some_and(|kind| kinds.contains(&kind))
}

/// Whether what follows the engine is made of clauses that change nothing the simulator models.
/// `AS SELECT`, which fills the table, is not one.
fn only_known_clauses(mut words: Words) -> bool {
    let mut seen = Vec::new();
    while !words.done() {
        let clauses = ["ORDER BY", "PARTITION BY", "PRIMARY KEY", "SETTINGS", "COMMENT"];
        let Some(clause) = clauses.into_iter().find(|clause| words.takes(clause)) else { return false };
        let read = match clause {
            "SETTINGS" => words.settings(),
            "COMMENT" => words.text().is_some(),
            _ => words.key(),
        };
        if !read || seen.contains(&clause) {
            return false;
        }
        seen.push(clause);
    }
    true
}

/// Keeper does not answer. The server waits for it until its own session is over, and does nothing
/// afterwards, also when Keeper is back in time. A real one goes on in that case, and since 26.8 it
/// lets a `CREATE TABLE` wait for many minutes longer.
fn no_keeper(ask: &mut Ask) -> Error {
    ask.takes = ask.machine().session_left(ask.now);
    ask.sql_error(999, "Coordination error: Connection loss")
}

/// Register a new replica. It starts empty, and fetches what the replicas of the path hold.
fn join_replicas(ask: &mut Ask, path: String, name: String) -> Result<Replica> {
    if !ask.state.has_quorum() {
        return Err(no_keeper(ask));
    }
    if ask.state.keeper.replicas.get(&path).is_some_and(|names| names.contains(&name)) {
        return Err(ask.sql_error(253, format!("Replica {path}/replicas/{name} already exists")));
    }
    let mut parts = std::collections::BTreeMap::new();
    for (_, _, table) in ask.state.machines.iter().flat_map(|m| m.clickhouse.tables()) {
        if table.replica.as_ref().is_some_and(|r| r.path == path) {
            parts.extend(table.known_parts().map(|p| (p.max_block(), p.clone())));
        }
    }
    ask.state.keeper.replicas.entry(path.clone()).or_default().insert(name.clone());
    let parts: Vec<_> = parts.into_values().collect();
    let fetch = ask.state.timing.fetch;
    let backlog = (!parts.is_empty()).then(|| crate::state::Backlog::new(ask.now, fetch, Some(fetch), parts));
    Ok(Replica { path, name, readonly: false, backlog })
}

fn fill_macros(ask: &Ask, text: &str, database: &str, table: &str, uuid: &str) -> Result<String> {
    let mut out = text.replace("{database}", database).replace("{table}", table).replace("{uuid}", uuid);
    for (name, value) in &ask.machine().clickhouse.macros {
        out = out.replace(&format!("{{{name}}}"), value);
    }
    if out.contains('{') {
        return Err(ask.sql_error(139, format!("No macro in config for '{out}'")));
    }
    Ok(out)
}

fn drop_table(ask: &mut Ask, mut words: Words) -> Known {
    let lenient = words.takes("IF EXISTS");
    let Some((database, table)) = words.table() else { return Ok(None) };
    let sync = words.takes("SYNC");
    if !words.done() {
        return Ok(None);
    }
    if ask.is_first_look() {
        let tables = ask.machine_mut().clickhouse.databases.get_mut(&database).map(|db| &mut db.tables);
        let Some(gone) = tables.and_then(|tables| tables.remove(&table)) else {
            return if lenient { Ok(Some(())) } else { missing_table(ask, &format!("{database}.{table}")).map(Some) };
        };
        set_aside(ask, &database, table.clone(), gone, sync);
    }
    if sync {
        wait_until_deleted(ask, &|d| d.database == database && d.name == table);
    }
    Ok(Some(()))
}

fn show_access(machine: &Machine, query: &Query) -> Rows {
    let asked =
        query.settings.get("format_display_secrets_in_show_and_select").is_some_and(|v| v == "1" || v == "true");
    let secrets = asked && machine.clickhouse.display_secrets;
    let login = |login: &Login| match login {
        Login::NoPassword => "no_password".to_owned(),
        Login::Configured if secrets => "plaintext_password BY '' SETTINGS PROFILE `default`".into(),
        Login::Configured => "plaintext_password SETTINGS PROFILE `default`".into(),
        Login::Sha256 { hash, salt: Some(salt) } if secrets => {
            format!("sha256_hash BY '{hash}' SALT {}", literal(salt))
        }
        Login::Sha256 { hash, salt: None } if secrets => format!("sha256_hash BY '{hash}'"),
        // The hash is left out without a word, so a user copied from here loses the password.
        Login::Sha256 { .. } => "sha256_password".into(),
    };
    let plain = |name: &str| {
        let word = |c: char| c.is_ascii_alphanumeric() || c == '_';
        if name.chars().all(word) && !name.starts_with(|c: char| c.is_ascii_digit()) {
            name.to_owned()
        } else {
            ident(name)
        }
    };
    let clickhouse = &machine.clickhouse;
    let users = clickhouse.users.iter().map(|(n, l)| format!("CREATE USER {} IDENTIFIED WITH {}", plain(n), login(l)));
    let roles = clickhouse.roles.iter().map(|name| format!("CREATE ROLE {}", plain(name)));
    Rows { columns: vec!["ACCESS".into()], rows: users.chain(roles).map(|line| vec![json!(line)]).collect() }
}

fn create_user(ask: &mut Ask, mut words: Words) -> Known {
    let lenient = words.takes("IF NOT EXISTS");
    let Some(name) = words.name() else { return Ok(None) };
    let login = if words.done() || words.takes("NOT IDENTIFIED") || words.takes("IDENTIFIED WITH no_password") {
        Login::NoPassword
    } else if words.takes("IDENTIFIED BY") {
        let Some(password) = words.text() else { return Ok(None) };
        Login::Sha256 { hash: sha256(&password), salt: None }
    } else if words.takes("IDENTIFIED WITH sha256_password BY") {
        let Some(password) = words.text() else { return Ok(None) };
        let salt = uuid::Uuid::new_v4().simple().to_string();
        Login::Sha256 { hash: sha256(&format!("{password}{salt}")), salt: Some(salt) }
    } else if words.takes("IDENTIFIED WITH sha256_hash BY") {
        let Some(hash) = words.text() else { return Ok(None) };
        let Some(salt) = words.text_after("SALT") else { return Ok(None) };
        if hash.len() != 64 || !hash.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(ask.sql_error(36, "Cannot read password hash in hex"));
        }
        Login::Sha256 { hash: hash.to_uppercase(), salt }
    } else {
        return Ok(None);
    };
    if !words.done() {
        return Ok(None);
    }
    let users = &mut ask.machine_mut().clickhouse.users;
    match users.get(&name) {
        Some(Login::Configured) => return Err(configured(ask, &name)),
        Some(_) if lenient => {}
        Some(_) => return Err(ask.sql_error(493, format!("user `{name}`: cannot insert because it already exists"))),
        None => drop(users.insert(name, login)),
    }
    Ok(Some(()))
}

fn sha256(text: &str) -> String {
    hex::encode_upper(Sha256::digest(text))
}

fn configured(ask: &Ask, name: &str) -> Error {
    ask.sql_error(495, format!("Cannot change user `{name}` in users_xml because this storage is readonly"))
}

fn drop_user(ask: &mut Ask, mut words: Words) -> Known {
    let lenient = words.takes("IF EXISTS");
    let Some(name) = words.name().filter(|_| words.done()) else { return Ok(None) };
    let users = &mut ask.machine_mut().clickhouse.users;
    match users.get(&name) {
        Some(Login::Configured) => return Err(configured(ask, &name)),
        None if !lenient => return Err(ask.sql_error(192, format!("There is no user `{name}`"))),
        _ => drop(users.remove(&name)),
    }
    Ok(Some(()))
}

fn create_role(ask: &mut Ask, mut words: Words) -> Known {
    let lenient = words.takes("IF NOT EXISTS");
    let Some(name) = words.name().filter(|_| words.done()) else { return Ok(None) };
    if ask.machine_mut().clickhouse.roles.insert(name.clone()) || lenient {
        return Ok(Some(()));
    }
    Err(ask.sql_error(493, format!("role `{name}`: cannot insert because it already exists")))
}

fn drop_role(ask: &mut Ask, mut words: Words) -> Known {
    let lenient = words.takes("IF EXISTS");
    let Some(name) = words.name().filter(|_| words.done()) else { return Ok(None) };
    if ask.machine_mut().clickhouse.roles.remove(&name) || lenient {
        return Ok(Some(()));
    }
    Err(ask.sql_error(511, format!("There is no role `{name}`")))
}

fn drop_replica(ask: &mut Ask, mut words: Words) -> Known {
    let Some(name) = words.text() else { return Ok(None) };
    let local = |wanted: &dyn Fn(&str, &str) -> bool| -> Vec<String> {
        replicated(ask.machine()).filter(|(d, t, _, _)| wanted(d, t)).map(|(_, _, _, r)| r.path.clone()).collect()
    };
    let paths = if words.takes("FROM ZKPATH") {
        let Some(path) = words.text() else { return Ok(None) };
        vec![path]
    } else if words.takes("FROM TABLE") {
        let Some((database, table)) = words.table() else { return Ok(None) };
        missing_table(ask, &format!("{database}.{table}"))?;
        local(&|d, t| d == database && t == table)
    } else if words.takes("FROM DATABASE") {
        let Some(database) = words.name() else { return Ok(None) };
        if !ask.machine().clickhouse.databases.contains_key(&database) {
            return Err(ask.sql_error(81, format!("Database {database} does not exist")));
        }
        local(&|d, _| d == database)
    } else {
        local(&|_, _| true)
    };
    if !words.done() {
        return Ok(None);
    }
    if !ask.state.has_quorum() {
        return Err(no_keeper(ask));
    }
    if paths.iter().any(|path| ask.state.replicas_of(path).get(&name) == Some(&true)) {
        return Err(ask.sql_error(305, format!("Can't drop replica: {name}, because it's active")));
    }
    for path in paths {
        ask.state.keeper.unregister(&path, &name);
    }
    Ok(Some(()))
}

fn sync_replica(ask: &mut Ask, mut words: Words, query: &Query) -> Known {
    let Some((database, table)) = words.table() else { return Ok(None) };
    // It only copies the list of what to fetch, and does not wait for the parts.
    let pull = words.takes("PULL");
    let _ = words.takes("STRICT") || words.takes("LIGHTWEIGHT");
    if !words.done() {
        return Ok(None);
    }
    let limit = match query.settings.get("receive_timeout").map(|seconds| seconds.parse()) {
        None => Duration::from_secs(300),
        Some(Ok(seconds)) => Duration::from_secs(seconds),
        Some(Err(_)) => return Ok(None),
    };
    let name = format!("{database}.{table}");
    missing_table(ask, &name)?;
    let Some(replica) = ask.machine().table(&name).and_then(|t| t.replica.clone()) else {
        return Err(ask.sql_error(36, format!("Table {name} is not replicated")));
    };
    let waited = ask.now - ask.began;
    if ask.machine().is_readonly(&replica) {
        // Losing Keeper half way ends the wait with another error than starting without it.
        return Err(if waited.is_zero() {
            ask.sql_error(242, format!("Table {name} is in readonly mode"))
        } else {
            ask.sql_error(236, "Shutdown is called for table")
        });
    }
    // It begins with a look into Keeper.
    if waited.is_zero() && !ask.state.has_quorum() {
        return Err(no_keeper(ask));
    }
    if waited.is_zero() && !ask.state.keeper.knows(&replica) {
        return Err(ask.sql_error(999, "Coordination error: No node"));
    }
    if let Some(backlog) = replica.backlog.filter(|_| !pull) {
        if waited >= limit {
            let message = format!("SYNC REPLICA {name}: command timed out. See the 'receive_timeout' setting");
            return Err(ask.sql_error(159, message));
        }
        // Look often: Keeper or the last peer with the parts may go away while this waits. When the
        // time has come and the parts did not, no peer has them now, but one may come back.
        let left = backlog.time_left(ask.now).filter(|left| !left.is_zero()).unwrap_or(POLL);
        (ask.takes, ask.again) = (left.min(POLL), true);
    }
    Ok(Some(()))
}

/// Reads a statement from the left.
struct Words<'a>(&'a str);

impl<'a> Words<'a> {
    /// Take these words, in any case.
    fn takes(&mut self, phrase: &str) -> bool {
        let Some((head, rest)) = self.0.split_at_checked(phrase.len()) else { return false };
        let ends = !rest.starts_with(|c: char| c.is_alphanumeric() || c == '_');
        let hit = head.eq_ignore_ascii_case(phrase) && ends;
        if hit {
            self.0 = rest.trim_start();
        }
        hit
    }

    fn symbol(&mut self, symbol: char) -> bool {
        let rest = self.0.strip_prefix(symbol);
        self.0 = rest.map_or(self.0, str::trim_start);
        rest.is_some()
    }

    fn quoted(&mut self, quote: char) -> Option<String> {
        let mut chars = self.0.strip_prefix(quote)?.chars().peekable();
        let text = unquote(&mut chars, quote).ok()?;
        let left: usize = chars.map(char::len_utf8).sum();
        self.0 = self.0[self.0.len() - left..].trim_start();
        Some(text)
    }

    fn text(&mut self) -> Option<String> {
        self.quoted('\'')
    }

    /// The text after this word. The inner `None` means that the word is not there.
    fn text_after(&mut self, word: &str) -> Option<Option<String>> {
        if self.takes(word) { self.text().map(Some) } else { Some(None) }
    }

    fn name(&mut self) -> Option<String> {
        if self.0.starts_with('`') {
            return self.quoted('`');
        }
        if self.0.starts_with(|c: char| c.is_ascii_digit()) { None } else { self.word() }
    }

    /// Letters, digits and `_`: a name or a number.
    fn word(&mut self) -> Option<String> {
        let end = self.0.find(|c: char| !(c.is_alphanumeric() || c == '_')).unwrap_or(self.0.len());
        let (name, rest) = self.0.split_at(end);
        self.0 = rest.trim_start();
        (!name.is_empty()).then(|| name.to_owned())
    }

    fn table(&mut self) -> Option<(String, String)> {
        let first = self.name()?;
        Some(if self.symbol('.') { (first, self.name()?) } else { ("default".into(), first) })
    }

    /// A sorting or partition key: a name, a call or a list in brackets.
    fn key(&mut self) -> bool {
        let named = self.name().is_some();
        if !self.0.starts_with('(') {
            return named;
        }
        let rest = after_brackets(self.0);
        self.0 = rest.as_ref().map_or(self.0, |rest| rest.0);
        rest.is_some()
    }

    /// `name = value, ...`
    fn settings(&mut self) -> bool {
        loop {
            if self.name().is_none() || !self.symbol('=') || (self.text().is_none() && self.word().is_none()) {
                return false;
            }
            if !self.symbol(',') {
                return true;
            }
        }
    }

    fn done(&self) -> bool {
        self.0.is_empty()
    }
}

/// What follows a leading bracketed list.
fn after_brackets(text: &str) -> Option<Words<'_>> {
    let mut depth = 0;
    let mut chars = text.char_indices();
    while let Some((i, c)) = chars.next() {
        match c {
            '\'' | '`' | '"' => loop {
                match chars.next()? {
                    (_, '\\') => drop(chars.next()),
                    (_, end) if end == c => break,
                    _ => {}
                }
            },
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if depth == 0 {
                    return Some(Words(text[i + 1..].trim_start()));
                }
            }
            _ => {}
        }
    }
    None
}
