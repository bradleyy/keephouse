//! What the servers show about an action and its statement. Asking changes nothing.

use std::collections::{BTreeMap, BTreeSet};

use keephouse_core::Result;
use keephouse_core::sql::literal;
use keephouse_core::text::brief;
use serde::{Deserialize, Serialize};

use crate::action::{Action, Change, Name, Part, Reach, Thing};
use crate::changes::is_inside;
use crate::cluster::{Cluster, Look, Sight};
use crate::cost::{Conversion, rows_problem};
use crate::report::Problem;

/// What one host knew before a statement was sent. The two places are for the two names that a
/// RENAME or an EXCHANGE has.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Before {
    pub host: String,
    pub objects: [Option<Object>; 2],
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub mutations: Vec<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Object {
    /// The UUID. Empty for a function.
    pub id: String,
    pub engine: String,
    /// A hash of its CREATE statement.
    pub definition: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Mutation {
    pub command: String,
    pub done: bool,
    /// The last error, with its part, reason and code.
    pub failure: Option<(String, String, String)>,
}

/// What a host's query log says about a statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Trace {
    /// It never got to work.
    NotStarted,
    /// The log cannot tell.
    Unknown,
    /// It began, and failed or was cut off.
    Stopped,
    Finished,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Facts {
    pub objects: [Option<Object>; 2],
    /// Path in Keeper, by place.
    pub paths: [Option<String>; 2],
    pub readonly: bool,
    /// The engine of the first object's database.
    pub database: Option<String>,
    pub parts: Parts,
    /// The types of the table's columns.
    pub types: BTreeMap<String, String>,
    /// Columns of parts that the table does not have like this any more. Asked only on request.
    pub stale: Vec<String>,
    /// Each host has rows of its own in this table.
    pub keeps_rows: bool,
    /// What a materialized view without `TO` stores, which goes with the view.
    pub has_inner: bool,
    /// Whoever asks may not see how the object is defined.
    pub hidden: bool,
    /// New roles, policies and the like go to Keeper, for all hosts at once.
    pub access_in_keeper: bool,
    pub mutations: BTreeMap<String, Mutation>,
    /// Mutations that Keeper has, whether this host knows them yet or not.
    pub known: BTreeSet<String>,
    /// It has not carried out everything yet that the table's or the database's log tells it to.
    pub behind: bool,
    /// A statement with the tag is at work.
    pub running: bool,
    /// What the probe says, or why it could not be asked. `None` without a probe.
    pub probe: Option<Result<bool, String>>,
    /// `None` until the query log was asked.
    pub trace: Option<Trace>,
}

/// The columns, indexes and projections of a table.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Parts(BTreeSet<(Part, String)>);

impl Parts {
    /// A Nested column has no row of its own in the system tables: `n` stands for `n.a` and `n.b`.
    pub fn has(&self, part: Part, name: &str) -> bool {
        self.0.iter().any(|(p, n)| *p == part && (n == name || (part == Part::Column && is_inside(n, name))))
    }

    pub fn add(&mut self, part: Part, name: &str) {
        self.0.insert((part, name.to_owned()));
    }

    pub fn remove(&mut self, part: Part, name: &str) {
        self.0.retain(|(p, n)| *p != part || (n != name && (part != Part::Column || !is_inside(n, name))));
    }
}

pub(crate) fn part_name(part: Part, name: &str) -> String {
    match part {
        Part::Column => format!("column {name}"),
        Part::Index => format!("index {name}"),
        Part::Projection => format!("projection {name}"),
    }
}

/// The names in their two places.
fn places(action: &Action) -> Vec<(Thing, &Name)> {
    match action {
        Action::Create { thing, name, .. } | Action::Replace { thing, name, .. } | Action::Drop { thing, name, .. } => {
            vec![(*thing, name)]
        }
        Action::Rename { thing, from, to } => vec![(*thing, from), (*thing, to)],
        Action::Exchange { first, second } => vec![(Thing::Table, first), (Thing::Table, second)],
        _ => action.object().map(|name| (Thing::Table, name)).into_iter().collect(),
    }
}

/// The question that shows what an action did or will find. `tag` is the mark of its statement on
/// the servers. With `parts`, the answer also says which columns of parts are not like the table.
pub(crate) fn look(action: &Action, tag: Option<&str>, cluster: &Cluster, parts: bool) -> Look {
    let mut look = Look::default();
    for (place, (thing, name)) in places(action).into_iter().enumerate() {
        let database = name.database.as_deref().unwrap_or(&name.name);
        look = look.param(&format!("d{place}"), database).param(&format!("n{place}"), &name.name);
        let hash = |text: &str| format!("lower(hex(sipHash128({text})))");
        look = look.select(match thing {
            Thing::Table => format!(
                "SELECT 'object', '{place}', toJSONString((toString(uuid), engine, \
                 if(create_table_query = '', '', {}))) FROM system.tables \
                 WHERE database = {{d{place}:String}} AND name = {{n{place}:String}}",
                hash("create_table_query")
            ),
            Thing::Database => format!(
                "SELECT 'object', '{place}', toJSONString((toString(uuid), engine, {})) FROM system.databases \
                 WHERE name = {{n{place}:String}}",
                hash("engine_full")
            ),
            Thing::Function => format!(
                "SELECT 'object', '{place}', toJSONString(('', '', {})) FROM system.functions \
                 WHERE name = {{n{place}:String}} AND origin = 'SQLUserDefined'",
                hash("create_query")
            ),
        });
        if thing != Thing::Table {
            continue;
        }
        look = look.select(format!(
            "SELECT 'path', '{place}', toJSONString((zookeeper_path, is_readonly)) FROM system.replicas \
             WHERE database = {{d{place}:String}} AND table = {{n{place}:String}}"
        ));
        if place == 0 {
            look = look
                .select("SELECT 'database', '', engine FROM system.databases WHERE name = {d0:String}")
                .select(
                    // A Distributed table has files too, but only of rows that are on their way.
                    "SELECT 'own-rows', '', '' FROM system.tables WHERE database = {d0:String} AND name = {n0:String} \
                     AND (engine = 'Memory' OR (has_own_data AND engine != 'Distributed'))",
                )
                .select(
                    "SELECT 'inner', name, '' FROM system.tables WHERE database = {d0:String} AND name IN \
                     (SELECT arrayJoin([concat('.inner_id.', toString(uuid)), concat('.inner.', name)]) \
                     FROM system.tables WHERE database = {d0:String} AND name = {n0:String})",
                );
            if cluster.keeper {
                look = look.select(
                    "SELECT 'behind', '', '' FROM system.database_replicas WHERE database = {d0:String} \
                     AND log_ptr < max_log_ptr",
                );
            }
        }
    }
    if matches!(action, Action::Run { reach: Reach::Host, .. }) {
        // New roles and policies go to the first place that takes any.
        look = look.select(
            "SELECT 'kept', '', '' FROM (SELECT argMin(type, precedence) AS first FROM system.user_directories \
             WHERE type IN ('replicated', 'local_directory', 'memory')) WHERE first = 'replicated'",
        );
    }
    if matches!(action, Action::Alter { .. }) {
        let of = "database = {d0:String} AND table = {n0:String}";
        look = look
            .select(format!("SELECT 'column', name, type FROM system.columns WHERE {of}"))
            .select(format!("SELECT 'index', name, '' FROM system.data_skipping_indices WHERE {of}"))
            .select(format!("SELECT 'projection', name, '' FROM system.projections WHERE {of}"));
        if parts {
            // Columns that begin with `_` are ClickHouse's own, such as the mark of a deleted row.
            look = look.select(format!(
                "SELECT DISTINCT 'stale', column, type FROM system.parts_columns WHERE active AND {of} \
                 AND NOT startsWith(column, '_') AND (column, type) NOT IN \
                 (SELECT name, type FROM system.columns WHERE {of})"
            ));
        }
    }
    if changes_table(action) {
        look = look
            .select(
                "SELECT 'mutation', mutation_id, toJSONString((command, is_done, latest_failed_part, \
                 latest_fail_reason, latest_fail_error_code_name)) FROM system.mutations \
                 WHERE database = {d0:String} AND table = {n0:String} AND NOT is_killed",
            )
            .select(
                "SELECT 'behind', '', '' FROM system.replication_queue WHERE database = {d0:String} \
                     AND table = {n0:String} AND type = 'ALTER_METADATA'",
            );
        if cluster.keeper {
            let replica = "FROM system.replicas WHERE database = {d0:String} AND table = {n0:String}";
            look = look
                .select(format!("SELECT 'log', '', toJSONString((log_max_index, log_pointer)) {replica}"))
                .select(format!(
                    "SELECT 'log-size', '', toString(numChildren) FROM system.zookeeper \
                     WHERE path IN (SELECT zookeeper_path {replica}) AND name = 'log'"
                ))
                .select(format!(
                    "SELECT 'known', name, '' FROM system.zookeeper \
                     WHERE path IN (SELECT concat(zookeeper_path, '/mutations') {replica})"
                ));
        }
    }
    if let Some(tag) = tag {
        look = look.param("tag", tag).select(
            "SELECT 'running', query_id, '' FROM system.processes WHERE Settings['log_comment'] = {tag:String}",
        );
    }
    look
}

/// Whether the user's probe says yes. It may use `{database:Identifier}` for the database of the
/// connection, which the other hosts do not know when they are asked through one of them.
pub(crate) fn look_at_probe(probe: &str, cluster: &Cluster) -> Look {
    Look::default()
        .param("database", cluster.database())
        .select(format!("SELECT 'probe', '', toJSONString(tuple(*)) FROM ({probe}\n) LIMIT 2"))
}

pub(crate) fn probed(sight: &Sight) -> bool {
    // Several rows, or none, cannot be a yes.
    matches!(sight.of("probe").collect::<Vec<_>>().as_slice(), [(_, row)] if is_true(row))
}

/// What the query log has about a statement that was sent at `since`, in milliseconds, or later.
pub(crate) fn look_at_log(tag: &str, since: i64) -> Look {
    Look::default()
        .param("tag", tag)
        .param("since", since)
        .select(
            "SELECT 'trace', toString(type), toString(exception_code) FROM system.query_log \
             WHERE event_date >= toDate(toDateTime(intDiv({since:Int64}, 1000))) - 1 AND log_comment = {tag:String}",
        )
        // What was in the log's buffer is lost when the server dies.
        .select(
            "SELECT 'whole', '', '' FROM system.one \
             WHERE (toUnixTimestamp64Milli(now64(3)) - toInt64(uptime()) * 1000) < {since:Int64}",
        )
}

pub(crate) fn trace(sight: &Sight, action: &Action) -> Trace {
    // An ALTER or a TRUNCATE is over before the log counts it as started.
    let starts_first = matches!(action, Action::Insert { .. } | Action::Mutate { .. });
    let mut started = false;
    let end = sight
        .of("trace")
        .filter_map(|(kind, code)| match kind {
            "QueryStart" => {
                started = true;
                None
            }
            "QueryFinish" => Some(Trace::Finished),
            "ExceptionBeforeStart" if starts_first || code.parse().is_ok_and(|c| NEVER_STARTED.contains(&c)) => {
                Some(Trace::NotStarted)
            }
            _ => Some(Trace::Stopped),
        })
        .max();
    end.unwrap_or(match (started, sight.of("whole").next().is_some()) {
        (true, _) => Trace::Stopped,
        (false, true) => Trace::NotStarted,
        (false, false) => Trace::Unknown,
    })
}

/// The statement goes through the table's log or its mutations.
fn changes_table(action: &Action) -> bool {
    matches!(action, Action::Alter { .. } | Action::Mutate { .. } | Action::Rework { .. })
}

/// ClickHouse's codes for a statement that is wrong before it is carried out: unknown identifier,
/// table or database, syntax, read-only and missing grants.
const NEVER_STARTED: [i32; 6] = [47, 60, 62, 81, 164, 497];

impl Facts {
    /// # Errors
    /// When the host's answer cannot be understood.
    pub fn read(sight: &Sight) -> Result<Self> {
        let mut facts = Self::default();
        let place = |name: &str| usize::from(name == "1");
        for (name, (id, engine, definition)) in sight.json("object")? {
            facts.objects[place(&name)] = Some(Object { id, engine, definition });
        }
        for (name, (path, readonly)) in sight.json::<(String, u8)>("path")? {
            facts.paths[place(&name)] = Some(path);
            facts.readonly |= readonly == 1;
        }
        facts.database = sight.of("database").next().map(|(_, engine)| engine.to_owned());
        for (kind, part) in [("column", Part::Column), ("index", Part::Index), ("projection", Part::Projection)] {
            sight.of(kind).for_each(|(name, _)| facts.parts.add(part, name));
        }
        facts.types = sight.of("column").map(|(name, value)| (name.to_owned(), value.to_owned())).collect();
        let stale = sight.of("stale").filter(|(column, old)| {
            // Some changes of a type leave the data as it is, and then no part is written again.
            facts.types.get(*column).is_none_or(|new| {
                let (column, old, new) = ((*column).to_owned(), (*old).to_owned(), new.clone());
                !Conversion { column, old, new, default: false }.only_definition()
            })
        });
        facts.stale = stale.map(|(column, _)| column.to_owned()).collect();
        facts.keeps_rows = facts.paths[0].is_none() && sight.of("own-rows").next().is_some();
        facts.has_inner = sight.of("inner").next().is_some();
        facts.hidden = facts.objects.iter().flatten().any(|object| object.definition.is_empty());
        facts.access_in_keeper = sight.of("kept").next().is_some();
        facts.known = sight.of("known").map(|(name, _)| name.to_owned()).collect();
        facts.running = sight.of("running").next().is_some();
        for (id, (command, done, part, reason, code)) in
            sight.json::<(String, u8, String, String, String)>("mutation")?
        {
            let failure = (done == 0 && !reason.is_empty()).then_some((part, reason, code));
            facts.mutations.insert(id, Mutation { command, done: done == 1, failure });
        }
        // An empty log looks like one with a single entry that was not read yet.
        let entries = sight.of("log-size").filter_map(|(_, n)| n.parse::<u64>().ok()).max().unwrap_or(0);
        facts.behind = sight.of("behind").next().is_some()
            || sight.json::<(u64, u64)>("log")?.iter().any(|(_, (last, next))| next <= last && entries > 0);
        Ok(facts)
    }

    pub fn before(&self, host: &str) -> Before {
        let mutations = self.mutations.keys().chain(&self.known).cloned().collect::<BTreeSet<_>>();
        Before { host: host.to_owned(), objects: self.objects.clone(), mutations: mutations.into_iter().collect() }
    }

    pub fn is_replicated(&self) -> bool {
        self.paths[0].is_some()
    }

    pub fn in_replicated_database(&self) -> bool {
        self.database.as_deref() == Some("Replicated")
    }
}

/// The one value of a probe, as `[1]`, `["1"]` or `[true]`.
fn is_true(row: &str) -> bool {
    matches!(serde_json::from_str::<Vec<serde_json::Value>>(row).as_deref(), Ok([value])
        if value.as_bool().or(value.as_f64().map(|n| n != 0.0)).unwrap_or(matches!(value.as_str(), Some("1" | "true"))))
}

pub(crate) fn is_so(change: &Change, now: &Facts) -> bool {
    match change {
        Change::Add { part, name, .. } => now.parts.has(*part, name),
        Change::Remove { part, name, .. } => !now.parts.has(*part, name),
        Change::Rename { from, to } => now.parts.has(Part::Column, to) && !now.parts.has(Part::Column, from),
        Change::Redefine => true,
    }
}

pub(crate) fn failing(table: &Name, id: &str, mutation: &Mutation) -> Option<Problem> {
    let (part, reason, code) = mutation.failure.as_ref()?;
    let database = table.database.as_deref().unwrap_or_default();
    let mut reason = rows_problem(None, reason).message;
    if !reason.contains(code) {
        reason += &format!(" ({code})");
    }
    Some(
        Problem::new(
            "mutation-failing",
            format!(
                "mutation {id} of {table} fails on the part {part}: {reason}. Until it ends, no later \
                     change of this table's parts can finish"
            ),
        )
        .with_fix(format!(
            "If the rows are at fault, repair them and run this again. Otherwise stop it with KILL MUTATION WHERE \
             database = {} AND table = {} AND mutation_id = {}, change the step, and tell `kh migrate settle` that it \
             did not run",
            literal(database),
            literal(&table.name),
            literal(id)
        )),
    )
}

/// A server's error without the `Code: 60. DB::Exception: ` that it begins with.
fn without_start(message: &str) -> &str {
    message.find("DB::Exception: ").filter(|at| *at < 40).map_or(message, |at| &message[at + 15..])
}

/// A server's error on one line, without the text of the statement and the values of rows.
pub(crate) fn server_problem(code: Option<i32>, message: &str) -> Problem {
    let mut problem = Problem::new("statement-failed", brief(without_start(message)));
    problem.clickhouse_code = code;
    problem
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_servers_error_does_not_repeat_the_statement() {
        for (message, expected) in [
            (
                "Code: 62. DB::Exception: Syntax error: failed at position 44 ('hunter2') (line 1, col 44): 'hunter2') SETTINGS",
                "Syntax error: failed at position 44",
            ),
            (
                "Unknown identifier `x`. In scope SELECT 'hunter2'. (UNKNOWN_IDENTIFIER)",
                "Unknown identifier `x`. (UNKNOWN_IDENTIFIER)",
            ),
            ("Cannot parse 'a': while executing 'FUNCTION x('hunter2')'", "Cannot parse ?"),
        ] {
            assert_eq!(server_problem(None, message).message, expected);
        }
    }

    #[test]
    fn a_failing_mutation_names_its_error_once() {
        let said = |reason: &str| {
            let failure = Some(("all_0_0_0".into(), reason.into(), "CANNOT_PARSE_TEXT".into()));
            let table = Name { database: Some("shop".into()), name: "t".into() };
            failing(&table, "0000000000", &Mutation { command: String::new(), done: false, failure }).unwrap().message
        };
        let expected = "mutation 0000000000 of shop.t fails on the part all_0_0_0: the server fails on a \
                        value with error 6 (CANNOT_PARSE_TEXT). Its log says more, and may show the value. Until it ends, no later change of this table's parts can finish";
        assert_eq!(said("Code: 6. DB::Exception: Cannot parse 'twelve' as UInt64 (CANNOT_PARSE_TEXT)"), expected);
        let without_code = said("Cannot parse 'twelve' as UInt64");
        assert!(without_code.contains("(CANNOT_PARSE_TEXT)") && !without_code.contains("twelve"), "{without_code}");
    }

    #[test]
    fn a_probe_is_yes_only_for_one_true_value() {
        for (row, expected) in [
            ("[1]", true),
            ("[true]", true),
            ("[\"1\"]", true),
            ("[0]", false),
            ("[null]", false),
            ("[1,1]", false),
            ("[\"no\"]", false),
        ] {
            assert_eq!(is_true(row), expected, "{row}");
        }
    }
}
