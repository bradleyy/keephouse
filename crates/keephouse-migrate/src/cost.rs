//! What a step takes from the servers: which data is written again, how much room that needs, what it
//! waits for, and whether it fails on the rows that are there.
//!
//! The classes were measured on 26.3, 26.8 and 26.12, and a test does it again. A wide part has a file
//! for each column, so a change of one column writes only that file. A compact part has all columns in
//! one file, and every change writes it whole.
//!
//! Rows, sizes and free space are what the servers say now. `bytes` and `needs_free` are estimates: they
//! take the size that the data has today, and a new type may need more or less. ClickHouse also leaves
//! out parts without a row to change, or that have the index already, and then writes less. `seconds`
//! is an estimate from the speed of recent merges, so it is `None` on a server that merged little.

mod convert;
mod live;
mod scan;

use std::time::Duration;

use keephouse_core::sql::{Query, Rows, ident, literal};
use keephouse_core::text::brief;
use keephouse_core::{Error, Refusal};
use keephouse_sql::{
    AlterCommand, AlterKind, Column, ColumnDefault, DefaultKind, Description, Kind, Name as Word, split,
};

pub(crate) use convert::Conversion;
pub(crate) use live::Table;
pub(crate) use scan::Scan;

use crate::action::{Action, Name, Part, Rewrites, Thing};
use crate::cluster::{Cluster, Look};
use crate::facts::server_problem;
use crate::files::Step;
use crate::rebuild;
use crate::report::{Cost, Problem};

/// How long the rows may be searched for values that do not fit.
const SEARCH: Duration = Duration::from_secs(60);

/// Errors whose text says nothing about the values in the rows. They are about the server (too many
/// queries, timeout, memory, read-only table, disk space, killed query, Keeper), or about the statement:
/// types, names, missing grants, and what `throwIf` was told to say.
const WITHOUT_VALUES: [i32; 13] = [43, 47, 53, 60, 159, 202, 241, 242, 243, 394, 395, 497, 999];

/// What is known about a step before it runs.
#[derive(Debug, Default)]
pub(crate) struct Estimate {
    pub cost: Cost,
    /// After a look at the table and the types, so it may be less than what the statement alone says.
    pub rewrites: Option<Rewrites>,
    /// One sentence each.
    pub notes: Vec<String>,
    /// The step would fail, or change values without a word.
    pub refusals: Vec<Refusal>,
    /// Some values become others for good, or nobody could look at all of them.
    pub loses_values: bool,
}

/// `None` when it cannot be known. Changes nothing.
pub(crate) async fn estimate(cluster: &Cluster, step: &Step) -> Option<Cost> {
    examine(cluster, step, false, |_| false).await.map(|estimate| estimate.cost)
}

/// `None` when the step works on no table with parts, or a host does not answer. With `search`, this
/// reads the columns that get another type and looks for values that do not fit. `changed`: a view will be another one
/// by then, or gone.
pub(crate) async fn examine(
    cluster: &Cluster,
    step: &Step,
    search: bool,
    changed: impl Fn(&str) -> bool,
) -> Option<Estimate> {
    let action = step.action.clone().within(cluster.database());
    let name = match &action {
        Action::Create { .. } | Action::Replace { .. } | Action::Insert { .. } => return None,
        Action::Drop { thing, .. } | Action::Rename { thing, .. } if *thing != Thing::Table => return None,
        Action::Run { known: false, .. } => return None,
        action => action.object()?,
    };
    let table = Table::read(cluster, name).await?;
    let mut work = work(&action, step, &table);
    let mut estimate = Estimate { cost: Cost { rows: Some(table.rows), ..Cost::default() }, ..Estimate::default() };

    if stated(step).is_none() {
        estimate.loses_values = true;
        estimate.notes.push(
            "keephouse cannot make out all columns of this statement, so nobody knows whether every value fits".into(),
        );
    }
    let conversions = conversions(cluster, &action, step, &table).await;
    if let Action::Alter { .. } = &action {
        for conversion in &conversions {
            work = work.with(if conversion.only_definition() {
                Work::Nothing
            } else {
                Work::Columns(vec![conversion.column.clone()])
            });
        }
        keys_and_views(step, name, &table, &conversions, changed, &mut estimate);
    }
    let rebuilds = matches!(action, Action::Rebuild { .. });
    if search {
        values(cluster, name, &table, &conversions, rebuilds, &mut estimate).await;
    }
    let about_values = estimate.notes.len();
    let bytes = match work {
        Work::Partition => partition(cluster, name, step).await,
        _ => work.bytes(&table),
    };
    room(name, &table, &work, bytes, live::speed(cluster).await, &mut estimate);
    if rebuilds {
        let other = recomputed(cluster, name, step, &table).await;
        if !other.is_empty() {
            estimate.refusals.push(keeps_computed(name, &other));
        }
        // It writes other parts, and the old ones stay.
        let needs = rebuild::needs(table.bytes);
        estimate.cost.needs_free = Some(needs);
        estimate.refusals.retain(|refusal| refusal.rule != "disk-space");
        estimate.notes.truncate(about_values);
        estimate.notes.push(format!(
            "Reads and writes go on meanwhile. The old table stays until somebody drops it, and the new one needs {}",
            size(needs)
        ));
        estimate.notes.push(
            "An INSERT that fails when the tables change places and is sent again may be stored twice, because the new \
             table does not know what the old one got"
                .into(),
        );
        estimate.notes.push(
            "Do not truncate it or drop partitions before this is done. Some rows may arrive after that, and then a \
             person has to look at them"
                .into(),
        );
        if !table.views.is_empty() {
            estimate.notes.push(format!(
                "While the tables change places, for a second or so, inserts into {name} fail with TOO_MANY_PARTS. \
                 ClickHouse could store them without showing them to its materialized views. If a host hangs at that \
                 moment, they fail there until this has run again, and if this program is killed then, on every host"
            ));
        }
        let engine = described(step).and_then(|found| found.engine);
        if engine.is_some_and(|engine| engine.ends_with("ReplacingMergeTree")) {
            estimate
                .notes
                .push("Of rows with the same key and the same version, it may keep another one than before".into());
        }
    }
    if let Action::Drop { .. } = action {
        dropped(name, &table, step, &mut estimate);
    }
    estimate.rewrites = Some(work.class());
    Some(estimate)
}

/// What is written again.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Work {
    Nothing,
    /// Files are dropped or renamed.
    Files,
    /// These columns.
    Columns(Vec<String>),
    /// A column that not every part has yet. Nobody can say how well it will compress.
    New,
    /// The parts of a partition, or one part, go to another disk.
    Partition,
    /// It comes from elsewhere, or goes there.
    Unknown,
    Everything,
}

impl Work {
    fn with(self, other: Self) -> Self {
        match (self, other) {
            (Self::Everything, _) | (_, Self::Everything) => Self::Everything,
            (one, Self::Nothing) | (Self::Nothing, one) => one,
            (Self::Unknown | Self::Partition, _) | (_, Self::Unknown | Self::Partition) => Self::Unknown,
            (Self::New, _) | (_, Self::New) => Self::New,
            (Self::Columns(mut all), Self::Columns(more)) => {
                all.extend(more);
                all.sort();
                all.dedup();
                Self::Columns(all)
            }
            (Self::Columns(all), Self::Files) | (Self::Files, Self::Columns(all)) => Self::Columns(all),
            (Self::Files, Self::Files) => Self::Files,
        }
    }

    fn class(&self) -> Rewrites {
        match self {
            Self::Nothing => Rewrites::Nothing,
            Self::Files => Rewrites::Little,
            Self::Columns(_) | Self::New => Rewrites::Columns,
            Self::Partition | Self::Everything => Rewrites::Table,
            Self::Unknown => Rewrites::Unknown,
        }
    }

    /// Compressed bytes that one replica writes again.
    fn bytes(&self, table: &Table) -> Option<u64> {
        let compact = table.compact_bytes;
        Some(match self {
            Self::Nothing => 0,
            Self::Files => compact,
            Self::Columns(names) => {
                compact + table.columns.iter().filter(|c| names.contains(&c.name)).map(|c| c.bytes).sum::<u64>()
            }
            Self::Partition | Self::Unknown => return None,
            Self::New if compact < table.bytes => return None,
            Self::New | Self::Everything => table.bytes,
        })
    }
}

fn described(step: &Step) -> Option<Description> {
    Some(split(&step.sql).ok()?.first()?.describe())
}

/// What the statement writes again, apart from changes of a column's type.
fn work(action: &Action, step: &Step, table: &Table) -> Work {
    let Some(found) = described(step) else { return Work::Everything };
    match (action, found.kind) {
        (Action::Rebuild { .. }, _) | (_, Kind::Optimize) => Work::Everything,
        // It marks the rows in a small file of its own.
        (_, Kind::Delete) => Work::Files,
        _ => {
            let scan = Scan::new(&step.sql);
            found.commands.iter().map(|command| of_command(command, &scan, table)).fold(Work::Nothing, Work::with)
        }
    }
}

fn of_command(command: &AlterCommand, scan: &Scan<'_>, table: &Table) -> Work {
    use AlterKind as A;
    let named = &command.name.as_ref().and_then(word).unwrap_or_default();
    let read_by = |expression: Option<&String>| match expression {
        Some(text) => {
            let scan = Scan::new(text);
            Work::Columns(table.columns.iter().map(|c| c.name.clone()).filter(|c| scan.mentions(c)).collect())
        }
        // An earlier command of the same file may add it.
        None => Work::Everything,
    };
    match command.kind {
        A::DropColumn
        | A::RenameColumn
        | A::DropIndex
        | A::DropProjection
        | A::DropStatistics
        | A::ClearIndex
        | A::ClearProjection
        | A::ClearStatistics => Work::Files,
        A::MaterializeColumn => Work::New,
        A::ClearColumn | A::MaterializeStatistics => Work::Columns(vec![named.to_owned()]),
        A::ModifyColumn if command.column.as_ref().is_some_and(|column| column.ttl.is_none()) => Work::Nothing,
        A::ModifyColumn => Work::Columns(vec![named.to_owned()]),
        A::MaterializeIndex => read_by(table.indexes.get(named)),
        A::MaterializeProjection => read_by(table.projections.get(named)),
        A::Update => {
            let Some(set) = &command.updates else { return Work::Everything };
            let set: Vec<String> = set.iter().filter_map(word).collect();
            // What is computed from these columns is written again with them.
            let more = table.indexes.values().chain(table.projections.values()).filter(|expression| {
                let expression = Scan::new(expression);
                set.iter().any(|column| expression.mentions(column))
            });
            more.map(|expression| read_by(Some(expression))).fold(Work::Columns(set.clone()), Work::with)
        }
        // To another table of the same server it only gets other names.
        A::MovePartition if command.table.is_some() => Work::Nothing,
        A::MovePartition if scan.has("TO SHARD") => Work::Unknown,
        A::MovePartition => Work::Partition,
        A::FetchPartition => Work::Unknown,
        A::ModifyTtl | A::RemoveTtl
            if scan.settings().iter().any(|(name, value)| {
                name == "materialize_ttl_after_modify" && ["0", "false"].contains(&value.as_str())
            }) =>
        {
            Work::Nothing
        }
        A::ModifyTtl
        | A::RemoveTtl
        | A::MaterializeTtl
        | A::Delete
        | A::ApplyDeletedMask
        | A::ApplyPatches
        | A::RewriteParts
        | A::Execute => Work::Everything,
        _ => Work::Nothing,
    }
}

fn word(name: &Word) -> Option<String> {
    match name {
        Word::Plain(name) => Some(name.clone()),
        Word::Parameter(_) => None,
    }
}

/// The columns that an ALTER modifies or a CREATE TABLE lists. `None` when keephouse cannot make them out.
fn stated(step: &Step) -> Option<Vec<Column>> {
    let found = described(step)?;
    if let Kind::Create(_) = found.kind {
        return found.columns;
    }
    let modified = found.commands.into_iter().filter(|command| command.kind == AlterKind::ModifyColumn);
    modified.map(|command| command.column).collect()
}

fn stated_type(column: &Column) -> Option<String> {
    let name = column.type_name.as_ref()?;
    Some(if column.null == Some(true) { format!("Nullable({name})") } else { name.clone() })
}

/// The column as the table has it now.
fn live<'a>(table: &'a Table, stated: &Column) -> Option<&'a live::Column> {
    let name = word(&stated.name)?;
    table.columns.iter().find(|column| column.name == name)
}

/// The columns that get another type.
async fn conversions(cluster: &Cluster, action: &Action, step: &Step, table: &Table) -> Vec<Conversion> {
    if !matches!(action, Action::Alter { .. } | Action::Rebuild { .. }) {
        return Vec::new();
    }
    let mut found = Vec::new();
    for column in stated(step).unwrap_or_default() {
        let (Some(new), Some(live)) = (stated_type(&column), live(table, &column)) else { continue };
        // The server knows its own names for types: INT is Int32.
        let query = Query::new("SELECT toTypeName(defaultValueOfTypeName({type:String})) AS name").param("type", &new);
        let printed =
            cluster.ask(&query).await.ok().and_then(|rows| Some(rows.rows.first()?.first()?.as_str()?.to_owned()));
        let new = printed.unwrap_or(new);
        if Scan::new(&new).words() != Scan::new(&live.type_name).words() {
            let default = column.default.is_some_and(|default| default.kind == DefaultKind::Default);
            found.push(Conversion { column: live.name.clone(), old: live.type_name.clone(), new, default });
        }
    }
    found
}

/// What the server refuses, and what breaks without a word.
fn keys_and_views(
    step: &Step,
    name: &Name,
    table: &Table,
    conversions: &[Conversion],
    changed: impl Fn(&str) -> bool,
    estimate: &mut Estimate,
) {
    let Action::Alter { changes, .. } = &step.action else { return };
    let retyped =
        conversions.iter().filter(|c| !c.only_definition()).map(|c| (c.column.as_str(), "changes the type of"));
    let gone = changes.iter().filter_map(|change| match change {
        crate::action::Change::Remove { part: Part::Column, name, .. } => Some((name.as_str(), "drops")),
        crate::action::Change::Rename { from, .. } => Some((from.as_str(), "renames")),
        _ => None,
    });
    let gone: Vec<(&str, &str)> = gone.collect();
    for (column, does) in retyped.chain(gone.iter().copied()) {
        if table.columns.iter().any(|c| c.name == column && c.in_key) {
            let reason =
                format!("this {does} the column {column}, which is in a key of {name}, and ClickHouse refuses that");
            estimate.refusals.push(Refusal::new("key-column", reason).with_fix(
                "Write the whole table as it should be in a CREATE TABLE, with `-- rebuild` on the line above",
            ));
        }
    }
    for (column, _) in gone {
        for (view, query) in table.views.iter().filter(|(view, _)| !changed(view)) {
            if query.is_empty() {
                estimate.notes.push(format!(
                    "The user may not see how the view {view} is defined. If it reads the column {column}, every INSERT \
                     into {name} fails after this step until the view is changed"
                ));
            } else if Scan::new(query).mentions(column) {
                estimate.notes.push(format!(
                    "The view {view} seems to read the column {column}. If ClickHouse allows this step, every INSERT into \
                     {name} fails until the view is changed"
                ));
            }
        }
    }
}

/// Look for rows whose values do not survive a change of type.
async fn values(
    cluster: &Cluster,
    name: &Name,
    table: &Table,
    conversions: &[Conversion],
    rebuilds: bool,
    estimate: &mut Estimate,
) {
    for conversion in conversions.iter().filter(|c| !c.only_definition()) {
        let Conversion { column, new, .. } = conversion;
        if conversion.loses_null() && !conversion.default {
            let reason = format!("{column} of {name} may hold NULL, and {new} cannot. ClickHouse asks for a DEFAULT");
            estimate.refusals.push(
                Refusal::new("needs-default", reason)
                    .with_fix("Write DEFAULT and the value for the rows with NULL behind the type"),
            );
            continue;
        }
        // An ALTER stores other values where a rebuild stops.
        let bad = if rebuilds { Some(conversion.wrong()) } else { conversion.unfit() };
        let answer = match unfit(cluster, name, table, conversion, bad.as_deref()).await {
            Ok(answer) => answer,
            Err(why) => {
                estimate.loses_values = true;
                estimate.notes.push(format!(
                    "Nobody knows whether all values of {column} can become {new}. The search for others failed: {why}"
                ));
                continue;
            }
        };
        let Values { rows, checked, unfit, differ } = answer;
        estimate.loses_values |= unfit > 0 || differ > 0 || checked < rows;
        let among = if checked < rows {
            format!(" among the {checked} of {rows} rows that were checked")
        } else {
            String::new()
        };
        if unfit > 0 {
            let then = if rebuilds {
                "The copy would stop at the first"
            } else {
                "ClickHouse would fail on it again and again, or store another value"
            };
            let reason =
                format!("{unfit} rows of {name}{among} have a value in {column} that {new} cannot hold. {then}");
            estimate.refusals.push(Refusal::new("values-do-not-fit", reason).with_fix(format!(
                "Correct them first. This finds them: SELECT * FROM {} WHERE {}",
                ident_of(name),
                conversion.wrong()
            )));
        } else if checked < rows {
            estimate
                .notes
                .push(format!("Only {checked} of {rows} rows were checked for values that {new} cannot hold"));
        }
        if differ > 0 {
            estimate.notes.push(format!(
                "{differ} values of {column}{among} lose something as {new}, and going back does not restore it"
            ));
        }
    }
}

struct Values {
    /// Without those that a lightweight DELETE hides.
    rows: u64,
    checked: u64,
    unfit: u64,
    differ: u64,
}

/// `bad` is true for a row whose value the new type cannot hold. Without it, a value that does not come
/// back is all there is to see.
async fn unfit(
    cluster: &Cluster,
    name: &Name,
    table: &Table,
    conversion: &Conversion,
    bad: Option<&str>,
) -> Result<Values, String> {
    let from = match cluster.name() {
        // One replica of each shard, or every host when each has rows of its own.
        Some(cluster) => {
            let function = if table.replicated { "cluster" } else { "clusterAllReplicas" };
            let database = name.database.as_deref().unwrap_or_default();
            format!("{function}({}, {}, {})", literal(cluster), ident(database), ident(&name.name))
        }
        None => ident_of(name),
    };
    let ask = async |sql: String, late: &str| {
        let query = Query::new(sql)
            .setting("max_execution_time", SEARCH.as_secs())
            .setting("timeout_overflow_mode", late)
            .with_timeout(SEARCH + Duration::from_secs(20));
        cluster.ask(&query).await.map_err(|error| match error {
            Error::Sql { code, message, .. } => rows_problem(code, &message).message,
            error => brief(error),
        })
    };
    let numbers = |rows: Rows| -> Vec<u64> {
        rows.rows.first().into_iter().flatten().filter_map(serde_json::Value::as_u64).collect()
    };
    // The parts also count the rows that a lightweight DELETE hides.
    let there = ask(format!("SELECT count() FROM {from}"), "throw").await.map(numbers).unwrap_or_default();
    let rows = there.first().map_or(table.rows, |there| table.rows.min(*there));

    let (bad, differs) = (bad.unwrap_or("0"), conversion.differs());
    let search = format!("SELECT count(), countIf({bad}), countIf(NOT ({bad}) AND {differs}) FROM {from}");
    match numbers(ask(search, "break").await?)[..] {
        [checked, unfit, differ] => Ok(Values { rows, checked, unfit, differ }),
        _ => Err("the server's answer is not complete".into()),
    }
}

/// A server's error to a statement that reads rows. Most of these quote the value that was wrong, which
/// is nobody's business.
pub(crate) fn rows_problem(code: Option<i32>, message: &str) -> Problem {
    const BROKEN_CONSTRAINT: i32 = 469;
    let code = code.or_else(|| message.strip_prefix("Code: ")?.split_once('.')?.0.parse().ok());
    let mut problem = server_problem(code, message);
    if code.is_some_and(|code| WITHOUT_VALUES.contains(&code)) {
        return problem;
    }
    let constraint = || Some(message.split_once("Constraint ")?.1.split_once(" for table")?.0);
    problem.message = if code == Some(BROKEN_CONSTRAINT)
        && let Some(constraint) = constraint()
    {
        format!("a row breaks the constraint {constraint}")
    } else {
        // The server puts the name of the error last.
        let message = message.rfind(" (version ").map_or(message, |at| &message[..at]);
        let name = message.trim_end().strip_suffix(')').and_then(|m| Some(m.rsplit_once('(')?.1));
        let name = name.filter(|name| name.chars().all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_'));
        let code = code.map_or_else(|| "unknown".into(), |code| code.to_string());
        let name = name.map(|name| format!(" ({name})")).unwrap_or_default();
        format!("the server fails on a value with error {code}{name}. Its log says more, and may show the value")
    };
    problem
}

/// Columns that are computed in another way from now on, so that a stored value may be wrong. The server
/// compares the expressions, because it knows other names for its functions. When it cannot, the rebuild
/// does so once it has the new table.
async fn recomputed(cluster: &Cluster, name: &Name, step: &Step, table: &Table) -> Vec<String> {
    let mut found = Vec::new();
    for column in stated(step).unwrap_or_default() {
        let Some(live) = live(table, &column) else { continue };
        let Some(ColumnDefault { kind: DefaultKind::Materialized, expression: Some(new) }) = column.default else {
            continue;
        };
        if let Some(old) = &live.computed {
            let explained = |expression: &str| {
                format!(
                    "(SELECT groupArray(explain) FROM (EXPLAIN SYNTAX run_query_tree_passes = 1 \
                     SELECT ({expression}\n) AS x FROM {}))",
                    ident_of(name)
                )
            };
            let query = Query::new(format!("SELECT {} != {}", explained(&new), explained(old)));
            let differs = cluster.ask(&query).await.ok().and_then(|rows| rows.rows.first()?.first()?.as_u64());
            if differs != Some(1) {
                continue;
            }
        }
        found.push(live.name.clone());
    }
    found
}

/// Why a table with these MATERIALIZED columns cannot have a rebuild.
pub(crate) fn keeps_computed(name: &Name, columns: &[String]) -> Refusal {
    let reason = format!(
        "a rebuild keeps the values that are stored, and the new {name} computes them in another way: {}",
        columns.join(", ")
    );
    Refusal::new("materialized-differs", reason).with_fix(
        "Change the expression with ALTER TABLE ... MODIFY COLUMN in a migration before this. If rows that are there \
         should get the new values, add ALTER TABLE ... MATERIALIZE COLUMN",
    )
}

/// Compressed bytes of the partition or the part that the statement names, on the host that has most.
async fn partition(cluster: &Cluster, name: &Name, step: &Step) -> Option<u64> {
    let (word, value) = Scan::new(&step.sql).moved()?;
    let named = match word {
        "PARTITION" => format!("partition = toString({value})"),
        "PARTITION ID" => format!("partition_id = {value}"),
        _ => format!("name = {value}"),
    };
    let look = Look::default()
        .param("d", name.database.as_deref().unwrap_or(cluster.database()))
        .param("t", &name.name)
        .select(format!(
            "SELECT 'moved', '', toString(sum(bytes_on_disk)) FROM system.parts \
             WHERE active AND database = {{d:String}} AND table = {{t:String}} AND {named} HAVING count() > 0"
        ));
    let sights = cluster.everywhere(&look).await;
    sights.iter().flatten().flat_map(|sight| sight.of("moved")).filter_map(|(_, bytes)| bytes.parse().ok()).max()
}

/// How much is written, the room for it and what it waits for. `speed` is in bytes per second.
fn room(name: &Name, table: &Table, work: &Work, bytes: Option<u64>, speed: Option<u64>, estimate: &mut Estimate) {
    let cost = &mut estimate.cost;
    cost.bytes = bytes;
    cost.free = table.free;
    if *work == Work::Nothing || table.parts == 0 {
        cost.needs_free = Some(0);
        cost.seconds = Some(0);
        return;
    }
    if matches!(work, Work::Partition | Work::Unknown) {
        // The room is needed on another disk or another host.
        cost.free = None;
        cost.needs_free = bytes;
        estimate.notes.push(match bytes {
            Some(bytes) => format!("The disk that it moves to needs {} of free space", size(bytes)),
            None => "Nobody knows how much it moves, or whether there is room for it".into(),
        });
        return;
    }
    // The server sets aside 1.1 times the size of a part before it writes the part again, even if it
    // then writes one column. Old files stay for 8 minutes, so in the worst case both are there.
    let reserved = table.largest_part + table.largest_part / 10;
    let needs = bytes.unwrap_or(0).max(reserved);
    cost.needs_free = Some(needs);
    cost.seconds = bytes.zip(speed).map(|(bytes, speed)| bytes / speed.max(1));
    if let Some(free) = table.free {
        if free < reserved {
            let reason = format!(
                "{name} has a part of {}, and ClickHouse sets aside {} to write it again. A host has {} free",
                size(table.largest_part),
                size(reserved),
                size(free)
            );
            estimate.refusals.push(Refusal::new("disk-space", reason).with_fix("Make room first, or add a disk"));
        } else if free < needs {
            estimate.notes.push(format!("It may need up to {}, and a host has {} free", size(needs), size(free)));
        }
    }
    if table.merging > 0 {
        estimate.notes.push(format!("It waits for merges of {} that are running", size(table.merging)));
    }
    if table.unfinished > 0 {
        let count = table.unfinished;
        estimate.notes.push(format!("It waits for {count} earlier changes of the table's rows that are not finished"));
    }
    estimate.notes.push("Reads and writes go on meanwhile. Later changes of this table wait until it is done".into());
}

fn dropped(name: &Name, table: &Table, step: &Step, estimate: &mut Estimate) {
    estimate.notes.push(format!("{name} has {} rows, {}", table.rows, size(table.bytes)));
    let limit = table.drop_limit;
    if limit > 0 && table.bytes > limit && !Scan::new(&step.sql).has("max_table_size_to_drop") {
        let reason = format!("{name} has {}, and the server drops no table above {}", size(table.bytes), size(limit));
        estimate.refusals.push(
            Refusal::new("too-large-to-drop", reason).with_fix(
                "If it really should go, write SETTINGS max_table_size_to_drop = 0 at the end of the statement",
            ),
        );
    }
}

/// `database.table`, quoted.
pub(crate) fn ident_of(name: &Name) -> String {
    match &name.database {
        Some(database) => format!("{}.{}", ident(database), ident(&name.name)),
        None => ident(&name.name),
    }
}

/// `1.5 GiB`
pub(crate) fn size(bytes: u64) -> String {
    let mut value = bytes;
    let mut rest = 0;
    let mut units = ["bytes", "KiB", "MiB", "GiB", "TiB"].into_iter().peekable();
    while value >= 1024 && units.len() > 1 {
        rest = value % 1024 * 10 / 1024;
        value /= 1024;
        units.next();
    }
    let unit = units.next().unwrap_or("TiB");
    if rest == 0 { format!("{value} {unit}") } else { format!("{value}.{rest} {unit}") }
}

#[cfg(test)]
mod tests;
