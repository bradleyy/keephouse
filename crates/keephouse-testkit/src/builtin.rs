//! The changes that the simulator makes on its own: create a database or a table, `SYSTEM DROP REPLICA` and
//! `SYSTEM SYNC REPLICA`, each in the one form that keephouse sends. Error codes are those of ClickHouse 26.8;
//! `tests/docker.rs` compares them.

use std::collections::BTreeMap;
use std::time::Duration;

use keephouse_core::error::{Error, Result};
use keephouse_core::sql::{Query, Rows};

use crate::reads;
use crate::respond::Ask;
use crate::sim::POLL;
use crate::state::{Backlog, Replica, Table, split_name};

/// `None` when the simulator does not know the statement.
pub(crate) fn answer(ask: &mut Ask, sql: &str, query: &Query) -> Result<Option<Rows>> {
    if let Some(rows) = reads::answer(ask, sql) {
        return rows.map(Some);
    }
    let mut words = Words(sql);
    let known = if words.takes("CREATE DATABASE") {
        create_database(ask, words)?
    } else if words.takes("CREATE TABLE") {
        create_table(ask, sql, words)?
    } else if words.takes("SYSTEM DROP REPLICA") {
        drop_replica(ask, words)?
    } else if words.takes("SYSTEM SYNC REPLICA") {
        sync_replica(ask, words, query)?
    } else {
        None
    };
    Ok(known.map(|()| Rows::default()))
}

/// `None` when the rest of the statement is beyond the simulator.
type Known = Result<Option<()>>;

/// An error when the table does not exist, as ClickHouse tells the two cases apart.
fn missing_table(ask: &Ask, name: &str) -> Result<()> {
    let (database, table) = split_name(name);
    match ask.machine().clickhouse.databases.get(database) {
        None => Err(ask.sql_error(81, format!("Database {database} does not exist"))),
        Some(db) if !db.tables.contains_key(table) => {
            Err(ask.sql_error(60, format!("Unknown table expression identifier '{name}'")))
        }
        Some(_) => Ok(()),
    }
}

/// `CREATE DATABASE [IF NOT EXISTS] name UUID '...' ENGINE = Atomic`
fn create_database(ask: &mut Ask, mut words: Words) -> Known {
    let if_absent = words.takes("IF NOT EXISTS");
    let (Some(name), Some(uuid)) = (words.name(), words.uuid()) else { return Ok(None) };
    if words.0 != "ENGINE = Atomic" {
        return Ok(None);
    }
    if ask.machine().clickhouse.databases.contains_key(&name) {
        if if_absent {
            return Ok(Some(()));
        }
        return Err(ask.sql_error(82, format!("Database {name} already exists")));
    }
    ask.machine_mut().clickhouse.database(&name).uuid = uuid;
    Ok(Some(()))
}

/// `CREATE TABLE name UUID '...' (...) ENGINE = MergeTree ORDER BY id`, or `ReplicatedMergeTree('path', 'replica')`.
/// The columns are stored and not checked.
fn create_table(ask: &mut Ask, sql: &str, mut words: Words) -> Known {
    let (Some((database, table)), Some(uuid)) = (words.table(), words.uuid()) else { return Ok(None) };
    let Some((_, engine)) = words.0.split_once(") ENGINE = ").filter(|_| words.0.starts_with('(')) else {
        return Ok(None);
    };
    words = Words(engine);
    let engine = words.name().unwrap_or_default();
    let place = match engine.as_str() {
        "MergeTree" => None,
        "ReplicatedMergeTree" if words.symbol('(') => match (words.text(), words.symbol(','), words.text()) {
            (Some(path), true, Some(replica)) if words.symbol(')') => Some((path, replica)),
            _ => return Ok(None),
        },
        _ => return Ok(None),
    };
    if words.0 != "ORDER BY id" {
        return Ok(None);
    }

    let name = format!("{database}.{table}");
    let clickhouse = &ask.machine().clickhouse;
    let Some(db) = clickhouse.databases.get(&database) else {
        return Err(ask.sql_error(81, format!("Database {database} does not exist")));
    };
    if db.tables.contains_key(&table) {
        return Err(ask.sql_error(57, format!("Table {name} already exists")));
    }
    if let Some((_, other, _)) = clickhouse.tables().find(|(_, _, t)| t.uuid == uuid) {
        return Err(ask.sql_error(57, format!("Table {name} has the UUID of {other}")));
    }
    let replica = match place {
        Some((path, replica)) => {
            let path = fill_macros(ask, &path, &database, &table, &uuid)?;
            let replica = fill_macros(ask, &replica, &database, &table, &uuid)?;
            Some(join_replicas(ask, path, replica)?)
        }
        None => None,
    };
    let new = Table { engine, uuid, create_query: sql.to_owned(), parts: vec![], replica };
    ask.machine_mut().clickhouse.database(&database).tables.insert(table, new);
    Ok(Some(()))
}

/// Keeper does not answer. The server waits for it until its own session is over, and does nothing
/// afterwards, also when Keeper is back in time. A real one goes on in that case.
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
    let mut parts = BTreeMap::new();
    for (_, _, table) in ask.state.machines.iter().flat_map(|m| m.clickhouse.tables()) {
        if table.replica.as_ref().is_some_and(|r| r.path == path) {
            parts.extend(table.known_parts().map(|p| (p.max_block(), p.clone())));
        }
    }
    ask.state.keeper.replicas.entry(path.clone()).or_default().insert(name.clone());
    let parts: Vec<_> = parts.into_values().collect();
    let fetch = ask.state.timing.fetch;
    let backlog = (!parts.is_empty()).then(|| Backlog::new(ask.now, fetch, Some(fetch), parts));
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

/// `SYSTEM DROP REPLICA 'name' FROM TABLE table`
fn drop_replica(ask: &mut Ask, mut words: Words) -> Known {
    let Some(name) = words.text() else { return Ok(None) };
    if !words.takes("FROM TABLE") {
        return Ok(None);
    }
    let Some((database, table)) = words.table().filter(|_| words.done()) else { return Ok(None) };
    let table = format!("{database}.{table}");
    missing_table(ask, &table)?;
    if !ask.state.has_quorum() {
        return Err(no_keeper(ask));
    }
    let Some(own) = ask.machine().table(&table).and_then(|t| t.replica.clone()) else { return Ok(Some(())) };
    if ask.state.replicas_of(&own.path).get(&name) == Some(&true) {
        return Err(ask.sql_error(305, format!("Can't drop replica: {name}, because it's active")));
    }
    ask.state.keeper.unregister(&own.path, &name);
    Ok(Some(()))
}

/// `SYSTEM SYNC REPLICA table LIGHTWEIGHT`
fn sync_replica(ask: &mut Ask, mut words: Words, query: &Query) -> Known {
    let Some((database, table)) = words.table() else { return Ok(None) };
    if !(words.takes("LIGHTWEIGHT") && words.done()) {
        return Ok(None);
    }
    let Ok(limit) = query.settings.get("receive_timeout").map_or(Ok(300), |seconds| seconds.parse()) else {
        return Ok(None);
    };
    let limit = Duration::from_secs(limit);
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
    if let Some(backlog) = replica.backlog {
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

impl Words<'_> {
    fn takes(&mut self, phrase: &str) -> bool {
        let rest = self.0.strip_prefix(phrase).filter(|rest| rest.is_empty() || rest.starts_with(' '));
        self.0 = rest.map_or(self.0, str::trim_start);
        rest.is_some()
    }

    fn symbol(&mut self, symbol: char) -> bool {
        let rest = self.0.strip_prefix(symbol);
        self.0 = rest.map_or(self.0, str::trim_start);
        rest.is_some()
    }

    /// Undoes `keephouse_core::sql::literal` and `ident`.
    fn quoted(&mut self, quote: char) -> Option<String> {
        let mut chars = self.0.strip_prefix(quote)?.chars();
        let mut text = String::new();
        loop {
            match chars.next()? {
                c if c == quote => break,
                '\\' => text.push(match chars.next()? {
                    'n' => '\n',
                    'r' => '\r',
                    't' => '\t',
                    '0' => '\0',
                    c => c,
                }),
                c => text.push(c),
            }
        }
        self.0 = chars.as_str().trim_start();
        Some(text)
    }

    fn text(&mut self) -> Option<String> {
        self.quoted('\'')
    }

    fn uuid(&mut self) -> Option<String> {
        if self.takes("UUID") { self.text() } else { None }
    }

    fn name(&mut self) -> Option<String> {
        if self.0.starts_with('`') {
            return self.quoted('`');
        }
        let end = self.0.find(|c: char| !(c.is_alphanumeric() || c == '_')).unwrap_or(self.0.len());
        let (name, rest) = self.0.split_at(end);
        self.0 = rest.trim_start();
        (!name.is_empty()).then(|| name.to_owned())
    }

    fn table(&mut self) -> Option<(String, String)> {
        let database = self.name()?;
        if self.symbol('.') { Some((database, self.name()?)) } else { None }
    }

    fn done(&self) -> bool {
        self.0.is_empty()
    }
}
