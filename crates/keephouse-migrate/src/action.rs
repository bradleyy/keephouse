//! What a statement does, as far as the engine needs to know: where it runs, whether it can be seen
//! afterwards, and whether running it twice does harm.
//!
//! An [`Action`] is kept in the ledger with every attempt. A later run can then tell whether the
//! statement took effect, even if the file has changed since. So it holds names, never values.

use std::fmt;

use keephouse_core::sql::literal;
use keephouse_sql::{
    AlterCommand, AlterKind, CreateAs, DefaultKind, Description, Kind, Object, ObjectName, Statement, Tokens, TtlKind,
};
use serde::{Deserialize, Serialize};

/// The database that holds the ledger.
pub(crate) const OWN_DATABASE: &str = "keephouse";

/// The name of a table or another object.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Name {
    /// `None` stands for the database of the connection, and for what lives in no database.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub database: Option<String>,
    pub name: String,
}

impl fmt::Display for Name {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.database {
            Some(database) => write!(f, "{database}.{}", self.name),
            None => f.write_str(&self.name),
        }
    }
}

/// The kinds of objects the engine can look for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Thing {
    /// A table, view, materialized view or dictionary: they share one set of names.
    Table,
    Database,
    Function,
}

impl Thing {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Table => "table",
            Self::Database => "database",
            Self::Function => "function",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Part {
    Column,
    Index,
    Projection,
}

/// One command of an ALTER, and what shows that it took effect.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "change", rename_all = "kebab-case")]
pub enum Change {
    /// `if_needed` stands for IF NOT EXISTS and IF EXISTS: it is fine if this is so already.
    Add {
        part: Part,
        name: String,
        if_needed: bool,
    },
    Remove {
        part: Part,
        name: String,
        if_needed: bool,
    },
    Rename {
        from: String,
        to: String,
    },
    /// Shows only as a definition that differs from the one before.
    Redefine,
}

/// How many servers have to be given a statement whose effect cannot be seen.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Reach {
    /// One server.
    Once,
    /// One replica of each shard if the table replicates, else every host. A `Replicated` database
    /// does that by itself.
    Table,
    /// The same, but a `Replicated` database leaves it to whoever sends the statement.
    Parts,
    Host,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "kebab-case")]
pub enum Action {
    Create {
        thing: Thing,
        name: Name,
        #[serde(skip_serializing_if = "Option::is_none", default)]
        engine: Option<String>,
        /// `IF NOT EXISTS`
        if_absent: bool,
    },
    /// `CREATE OR REPLACE`
    Replace {
        thing: Thing,
        name: Name,
        holds_data: bool,
    },
    Drop {
        thing: Thing,
        name: Name,
        /// `IF EXISTS`
        if_present: bool,
    },
    Rename {
        thing: Thing,
        from: Name,
        to: Name,
    },
    Exchange {
        first: Name,
        second: Name,
    },
    /// An ALTER that changes what a table is. The server does all of it or nothing.
    Alter {
        table: Name,
        changes: Vec<Change>,
        /// Settings and comments of a table do not replicate.
        every_host: bool,
    },
    /// Rows change in the background: `ALTER ... UPDATE`, `ALTER ... DELETE` and `DELETE FROM`.
    Mutate {
        table: Name,
    },
    /// Parts are written again and the rows stay the same: `MATERIALIZE`, `CLEAR` and the like.
    Rework {
        table: Name,
        /// How the server words it, such as `MATERIALIZE INDEX`.
        command: String,
    },
    Insert {
        /// `None` for a table function.
        #[serde(skip_serializing_if = "Option::is_none", default)]
        table: Option<Name>,
    },
    /// Anything else. Its effect cannot be seen from here.
    Run {
        #[serde(skip_serializing_if = "Option::is_none", default)]
        table: Option<Name>,
        reach: Reach,
        /// Running it twice does no harm.
        harmless: bool,
        /// `false` for a statement keephouse does not know, so that nobody can say where it runs.
        known: bool,
    },
    /// Give a table the shape of this CREATE TABLE and keep its rows.
    Rebuild {
        table: Name,
    },
}

/// The most that a step may write again.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Rewrites {
    Nothing,
    /// Files are dropped or renamed. Only small parts, which keep all columns in one file, are written
    /// again.
    Little,
    /// The columns it names.
    Columns,
    /// Every column.
    Table,
    Unknown,
}

impl Action {
    /// The table, view or other object it works on.
    #[must_use]
    pub fn object(&self) -> Option<&Name> {
        match self {
            Self::Create { name, .. } | Self::Replace { name, .. } | Self::Drop { name, .. } => Some(name),
            Self::Rename { from, .. } => Some(from),
            Self::Exchange { first, .. } => Some(first),
            Self::Alter { table, .. }
            | Self::Mutate { table }
            | Self::Rework { table, .. }
            | Self::Rebuild { table } => Some(table),
            Self::Insert { table } | Self::Run { table, .. } => table.as_ref(),
        }
    }

    /// The same action with every name in a database.
    #[must_use]
    pub(crate) fn within(mut self, database: &str) -> Self {
        let mut names: Vec<(&mut Name, Thing)> = match &mut self {
            Self::Create { thing, name, .. } | Self::Replace { thing, name, .. } | Self::Drop { thing, name, .. } => {
                vec![(name, *thing)]
            }
            Self::Rename { thing, from, to } => vec![(from, *thing), (to, *thing)],
            Self::Exchange { first, second } => vec![(first, Thing::Table), (second, Thing::Table)],
            Self::Alter { table, .. }
            | Self::Mutate { table }
            | Self::Rework { table, .. }
            | Self::Rebuild { table } => vec![(table, Thing::Table)],
            Self::Insert { table } | Self::Run { table, .. } => table.iter_mut().map(|t| (t, Thing::Table)).collect(),
        };
        for (name, thing) in &mut names {
            if *thing == Thing::Table && name.database.is_none() {
                name.database = Some(database.to_owned());
            }
        }
        self
    }

    /// Running it twice leaves the same as running it once, or the second run fails and changes
    /// nothing.
    pub(crate) fn harmless(&self) -> bool {
        match self {
            Self::Create { .. }
            | Self::Drop { .. }
            | Self::Rename { .. }
            | Self::Alter { .. }
            | Self::Rework { .. } => true,
            Self::Replace { holds_data, .. } => !holds_data,
            Self::Run { harmless, .. } => *harmless,
            Self::Exchange { .. } | Self::Mutate { .. } | Self::Insert { .. } | Self::Rebuild { .. } => false,
        }
    }

    /// What a mark on this statement gets wrong.
    pub(crate) fn wrong_mark(&self, idempotent: bool, probe: bool) -> Option<&'static str> {
        const OWN: &str = "keephouse can see for itself whether this statement took effect. Remove the mark above it";
        const TWICE: &str = "this statement may be run twice as it is. Remove `-- idempotent`";
        let sees = !matches!(self, Self::Insert { .. } | Self::Run { .. });
        if probe && sees {
            Some(OWN)
        } else if idempotent && (self.harmless() || matches!(self, Self::Exchange { .. } | Self::Rebuild { .. })) {
            Some(if sees { OWN } else { TWICE })
        } else {
            None
        }
    }
}

/// What a statement means to the engine.
pub(crate) struct Meaning {
    pub action: Action,
    pub rewrites: Rewrites,
    /// Data is gone afterwards, whatever a `down` part says.
    pub destroys: bool,
}

/// # Errors
/// When the statement cannot be run safely by a migration. The text says why and what to do.
pub(crate) fn read(statement: &Statement<'_>, rebuild: bool) -> Result<Meaning, String> {
    let found = statement.describe();
    if found.on_cluster.is_some() {
        return Err("leave out ON CLUSTER: keephouse adds it where it belongs".into());
    }
    if let Some((name, _)) = statement.parameters().first() {
        return Err(format!("nothing gives the parameter `{name}` a value; write the value itself"));
    }
    if found.temporary {
        return Err("a temporary table is gone when the statement ends".into());
    }
    let targets: Vec<Name> = found.targets.iter().filter_map(plain).collect();
    for target in &targets {
        let database = target.database.as_deref().unwrap_or(&target.name);
        if [OWN_DATABASE, "system", "information_schema"].iter().any(|d| database.eq_ignore_ascii_case(d))
            && (target.database.is_some() || works_on_a_database(found.kind))
        {
            return Err(format!("the database `{database}` is not for migrations to change"));
        }
    }
    // Settings of a new table are another matter.
    if !matches!(found.kind, Kind::Create(_))
        && let Some(setting) = own_setting(statement)
    {
        return Err(format!(
            "leave out the setting `{setting}`: keephouse sets it itself, or it could not tell later what the \
             statement did"
        ));
    }
    if rebuild {
        let (Kind::Create(Object::Table), [table], false) = (found.kind, targets.as_slice(), found.or_replace) else {
            return Err("`-- rebuild` goes above a CREATE TABLE that says what the table should look like".into());
        };
        if is_filled(&found) {
            return Err("a rebuild keeps the rows of the table; remove AS SELECT".into());
        }
        return Ok(Meaning {
            action: Action::Rebuild { table: table.clone() },
            rewrites: Rewrites::Table,
            destroys: false,
        });
    }
    let single = |targets: &[Name], what: &str| match targets {
        [one] => Ok(one.clone()),
        _ => {
            Err(format!("{what} one object in each statement: if the second one failed, the first would stay changed"))
        }
    };
    let quiet = |action| Ok(Meaning { action, rewrites: Rewrites::Nothing, destroys: false });
    let run = |table: Option<Name>, reach, harmless| Action::Run { table, reach, harmless, known: true };

    match found.kind {
        Kind::Create(object) => create(object, &found, &targets),
        Kind::Drop(object) => {
            let Some(thing) = thing(object) else {
                return quiet(run(None, Reach::Host, true));
            };
            let name = single(&targets, "drop")?;
            Ok(Meaning {
                action: Action::Drop { thing, name, if_present: found.if_exists },
                rewrites: Rewrites::Nothing,
                destroys: matches!(object, Object::Table | Object::Database),
            })
        }
        Kind::Rename(object) => {
            let from = single(&targets, "rename")?;
            let to = found.new_names.iter().find_map(plain).ok_or("the new name is not a plain name")?;
            let thing = if object == Object::Database { Thing::Database } else { Thing::Table };
            quiet(Action::Rename { thing, from, to })
        }
        Kind::Exchange(_) => {
            let first = single(&targets, "exchange")?;
            let second = found.new_names.iter().find_map(plain).ok_or("the second name is not a plain name")?;
            quiet(Action::Exchange { first, second })
        }
        Kind::Alter(Object::Table) => {
            let table = single(&targets, "alter")?;
            alter(statement, table, &found.commands)
        }
        Kind::Alter(Object::User | Object::NamedCollection) => Err(NO_SECRETS.into()),
        Kind::Alter(_) | Kind::Grant | Kind::Revoke | Kind::SetDefaultRole | Kind::Move(_) | Kind::Undrop => {
            quiet(run(None, Reach::Host, true))
        }
        Kind::Insert => quiet(Action::Insert { table: targets.into_iter().next() }),
        Kind::Delete => Ok(Meaning {
            action: mutate(statement, single(&targets, "delete from")?)?,
            rewrites: Rewrites::Little,
            destroys: true,
        }),
        Kind::Update => Ok(Meaning {
            action: run(targets.into_iter().next(), Reach::Table, false),
            rewrites: Rewrites::Nothing,
            destroys: true,
        }),
        Kind::Truncate(Object::Database) => Err("empty one table in each statement".into()),
        Kind::Truncate(_) => Ok(Meaning {
            action: run(targets.into_iter().next(), Reach::Table, false),
            rewrites: Rewrites::Nothing,
            destroys: true,
        }),
        Kind::Optimize => Ok(Meaning {
            action: run(targets.into_iter().next(), Reach::Parts, true),
            rewrites: Rewrites::Table,
            destroys: found.deduplicate,
        }),
        Kind::System => quiet(run(None, Reach::Host, true)),
        Kind::Attach(_) | Kind::Detach(_) => {
            Err("a detached table disappears from the system tables, so nobody could check this step. Use CREATE, \
                 DROP or RENAME"
                .into())
        }
        Kind::Kill => Err("KILL is for a person who looks at what is running, not for a migration".into()),
        Kind::Backup | Kind::Restore => Err("a migration is no place for backups; see `kh backup`".into()),
        Kind::Set => {
            Err("each statement has a session of its own, so SET would have no effect. Write SETTINGS at the \
                          end of the statement that needs it"
                .into())
        }
        Kind::Use => {
            Err("each statement has a session of its own, so USE would have no effect. Write the database before the \
                 name of the table"
                .into())
        }
        Kind::Select => Err("a SELECT changes nothing. To check a step, write it as `-- probe: SELECT ...`".into()),
        Kind::Other => Ok(Meaning {
            action: Action::Run { table: None, reach: Reach::Once, harmless: false, known: false },
            rewrites: Rewrites::Unknown,
            destroys: false,
        }),
    }
}

const NO_SECRETS: &str = "statements about users and named collections hold passwords, which do not belong in migration \
                          files. Create them another way";

/// `AS SELECT` that also inserts, and `CLONE AS`.
fn is_filled(found: &Description) -> bool {
    matches!(found.create_as, Some(CreateAs::Query | CreateAs::Clone(_)))
}

fn create(object: Object, found: &Description, targets: &[Name]) -> Result<Meaning, String> {
    if matches!(object, Object::User | Object::NamedCollection) {
        return Err(NO_SECRETS.into());
    }
    if object == Object::Table && is_filled(found) {
        return Err("CREATE TABLE ... AS SELECT can stop half way and leave some of the rows. Create the table, then \
                    fill it with an INSERT in a statement of its own"
            .into());
    }
    if object == Object::MaterializedView && found.populate {
        return Err(
            "POPULATE misses rows that arrive meanwhile and can stop half way. Create the view, then fill its \
                    table with an INSERT in a statement of its own"
                .into(),
        );
    }
    let Some(thing) = thing(object) else {
        let action = Action::Run { table: None, reach: Reach::Host, harmless: true, known: true };
        return Ok(Meaning { action, rewrites: Rewrites::Nothing, destroys: false });
    };
    let [name] = targets else { return Err("the name of the new object is not a plain name".into()) };
    let name = name.clone();
    let holds_data = object == Object::Table;
    let (action, destroys) = if found.or_replace {
        (Action::Replace { thing, name, holds_data }, holds_data)
    } else {
        (Action::Create { thing, name, engine: found.engine.clone(), if_absent: found.if_not_exists }, false)
    };
    Ok(Meaning { action, rewrites: Rewrites::Nothing, destroys })
}

fn thing(object: Object) -> Option<Thing> {
    match object {
        Object::Table | Object::View | Object::MaterializedView | Object::Dictionary => Some(Thing::Table),
        Object::Database => Some(Thing::Database),
        Object::Function => Some(Thing::Function),
        _ => None,
    }
}

fn works_on_a_database(kind: Kind) -> bool {
    matches!(
        kind,
        Kind::Create(Object::Database)
            | Kind::Drop(Object::Database)
            | Kind::Rename(Object::Database)
            | Kind::Alter(Object::Database)
            | Kind::Truncate(Object::Database)
    )
}

/// `None` for a name that is a bound parameter. Those are refused before.
pub(crate) fn plain(object: &ObjectName) -> Option<Name> {
    use keephouse_sql::Name::Plain;
    let database = match &object.database {
        None => None,
        Some(Plain(database)) => Some(database.clone()),
        Some(_) => return None,
    };
    match &object.name {
        Plain(name) => Some(Name { database, name: name.clone() }),
        _ => None,
    }
}

/// Commands that must not share a statement, because the server treats them differently.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Class {
    /// Applied together, by one entry in the table's log.
    Definition,
    /// Applied on each host for itself.
    EveryHost,
    Mutation,
    Rework,
    Partition,
}

fn class(kind: AlterKind) -> Class {
    use AlterKind as A;
    match kind {
        A::ModifySetting | A::ResetSetting | A::ModifyComment => Class::EveryHost,
        A::Update | A::Delete => Class::Mutation,
        A::ClearColumn
        | A::ClearIndex
        | A::ClearProjection
        | A::ClearStatistics
        | A::MaterializeColumn
        | A::MaterializeIndex
        | A::MaterializeProjection
        | A::MaterializeStatistics
        | A::MaterializeTtl
        | A::ApplyDeletedMask
        | A::ApplyPatches
        | A::RewriteParts => Class::Rework,
        A::DropPartition
        | A::DropDetachedPartition
        | A::DetachPartition
        | A::AttachPartition
        | A::AttachPartitionFrom
        | A::ReplacePartition
        | A::MovePartition
        | A::FetchPartition
        | A::ForgetPartition
        | A::Freeze
        | A::Unfreeze
        | A::UnlockSnapshot
        | A::Execute => Class::Partition,
        _ => Class::Definition,
    }
}

fn alter(statement: &Statement<'_>, table: Name, commands: &[AlterCommand]) -> Result<Meaning, String> {
    let classes: Vec<Class> = commands.iter().map(|c| class(c.kind)).collect();
    let Some(&class) = classes.first() else { return Err("this ALTER has no command".into()) };
    if classes.iter().any(|c| *c != class) {
        return Err("ClickHouse runs these commands one after the other and keeps the first when the second fails. \
                    Write a statement for each"
            .into());
    }
    if commands.len() > 1 && !matches!(class, Class::Definition | Class::EveryHost) {
        return Err("write a statement for each of these commands, so that each can be checked".into());
    }
    let kinds = || commands.iter().map(|c| c.kind);
    let rewrites = kinds().map(rewrites).max().unwrap_or(Rewrites::Unknown);
    let destroys = commands.iter().any(destroys);
    let action = match class {
        Class::Definition | Class::EveryHost => {
            let changes = commands.iter().map(change).collect::<Result<_, _>>()?;
            Action::Alter { table, changes, every_host: class == Class::EveryHost }
        }
        Class::Mutation => mutate(statement, table)?,
        Class::Rework => Action::Rework { table, command: kinds().map(words).collect::<String>().to_ascii_uppercase() },
        Class::Partition => Action::Run { table: Some(table), reach: Reach::Parts, harmless: false, known: true },
    };
    Ok(Meaning { action, rewrites, destroys })
}

/// Whether rows or values are gone afterwards. What nobody can make out may delete some.
fn destroys(command: &AlterCommand) -> bool {
    use AlterKind as A;
    match command.kind {
        A::DropColumn
        | A::ClearColumn
        | A::Update
        | A::Delete
        | A::DropPartition
        | A::DropDetachedPartition
        | A::ReplacePartition
        | A::MaterializeTtl
        | A::Execute => true,
        // Other rules take rows to another disk or pack them better.
        A::ModifyTtl => {
            let deletes = |kind| matches!(kind, TtlKind::Delete | TtlKind::GroupBy);
            command.ttl.as_ref().is_none_or(|rules| rules.iter().any(|rule| deletes(rule.kind)))
        }
        A::ModifyColumn => command.column.as_ref().is_none_or(|column| column.ttl.is_some()),
        _ => false,
    }
}

/// Settings that decide whether keephouse finds a statement again, and whether all its rows arrive.
const OWN_SETTINGS: [(&str, &str); 12] = [
    ("async_insert", "0"),
    ("deduplicate_insert", "'enable'"),
    ("distributed_foreground_insert", "1"),
    ("insert_deduplicate", "1"),
    ("insert_deduplication_token", ""),
    // The old name of `distributed_foreground_insert`.
    ("insert_distributed_sync", "1"),
    ("lightweight_delete_mode", "'alter_update'"),
    ("log_comment", ""),
    ("log_queries", "1"),
    ("log_queries_min_query_duration_ms", "0"),
    ("log_queries_min_type", "'QUERY_START'"),
    ("log_queries_probability", "1"),
];

/// The first setting of a statement that would undo one of keephouse's own.
fn own_setting(statement: &Statement<'_>) -> Option<&'static str> {
    let rows = statement.inline_data.as_ref().map_or(statement.text.len(), |rows| rows.start);
    let tokens = Tokens::of(&statement.text[..rows]);
    let mut start = 0;
    while start < tokens.len() {
        start = tokens.find(start, |at| tokens.at(at, "SETTINGS")) + 1;
        for part in tokens.list(start..tokens.len()) {
            let (Some(name), true) = (tokens.name(part.start), part.len() > 2) else { break };
            let own = OWN_SETTINGS.iter().find(|(own, _)| name == *own);
            if let Some((own, _)) = own.filter(|(_, ours)| !tokens.text(part.start + 2).eq_ignore_ascii_case(ours)) {
                return Some(own);
            }
        }
    }
    None
}

/// Whether the statement is about roles, policies, quotas, profiles or grants. The servers may keep
/// those in Keeper.
pub(crate) fn is_access(sql: &str) -> bool {
    use Object as O;
    let Ok(statements) = keephouse_sql::split(sql) else { return false };
    statements.first().is_some_and(|statement| match statement.describe().kind {
        Kind::Create(object) | Kind::Drop(object) | Kind::Alter(object) => {
            matches!(object, O::User | O::Role | O::RowPolicy | O::MaskingPolicy | O::Quota | O::SettingsProfile)
        }
        kind => matches!(kind, Kind::Grant | Kind::Revoke | Kind::SetDefaultRole | Kind::Move(_)),
    })
}

/// How functions begin that give another value each time, or on each server.
const UNSTEADY: [&str; 13] = [
    "current_timestamp",
    "currentuser",
    "fqdn",
    "fuzz",
    "generate",
    "getmacro",
    "hostname",
    "now",
    "rand",
    "serveruuid",
    "today",
    "utctimestamp",
    "yesterday",
];

/// Whether the expression is another one at each look.
pub(crate) fn is_unsteady(expression: &str) -> bool {
    let tokens = Tokens::of(expression);
    (0..tokens.len()).any(|at| {
        // Without brackets it is a column of that name.
        let is_call = tokens.text(at + 1) == "(" || tokens.at(at, "CURRENT_TIMESTAMP");
        let name = tokens.name(at).filter(|_| is_call).unwrap_or_default().to_ascii_lowercase();
        UNSTEADY.iter().any(|start| name.starts_with(start))
    })
}

/// The columns that an ALTER adds with a default that is another one at each look.
pub(crate) fn unsteady_columns(sql: &str) -> Vec<String> {
    let added = commands(sql).into_iter().filter(|command| command.kind == AlterKind::AddColumn);
    let unsteady = added.filter(|command| {
        let default = command.column.as_ref().and_then(|column| column.default.as_ref());
        default.is_some_and(|default| {
            matches!(default.kind, DefaultKind::Default | DefaultKind::Materialized)
                && default.expression.as_deref().is_some_and(is_unsteady)
        })
    });
    unsteady.filter_map(plain_name).collect()
}

fn commands(sql: &str) -> Vec<AlterCommand> {
    let statements = keephouse_sql::split(sql).unwrap_or_default();
    statements.first().map(|statement| statement.describe().commands).unwrap_or_default()
}

fn plain_name(command: AlterCommand) -> Option<String> {
    match command.name? {
        keephouse_sql::Name::Plain(name) => Some(name),
        keephouse_sql::Name::Parameter(_) => None,
    }
}

/// The column that an ALTER writes into all parts.
pub(crate) fn materialized_column(sql: &str) -> Option<String> {
    commands(sql).into_iter().find(|command| command.kind == AlterKind::MaterializeColumn).and_then(plain_name)
}

fn mutate(statement: &Statement<'_>, table: Name) -> Result<Action, String> {
    if tagged(statement.text, "x").is_none() {
        return Err("this statement needs a WHERE at its end; write WHERE 1 for every row".into());
    }
    Ok(Action::Mutate { table })
}

fn change(command: &AlterCommand) -> Result<Change, String> {
    use AlterKind as A;
    let plain = |name: &Option<keephouse_sql::Name>| match name {
        Some(keephouse_sql::Name::Plain(name)) => Ok(name.clone()),
        _ => Err("this command does not name what it changes".to_owned()),
    };
    let add =
        |part| Ok::<_, String>(Change::Add { part, name: plain(&command.name)?, if_needed: command.if_not_exists });
    let remove =
        |part| Ok::<_, String>(Change::Remove { part, name: plain(&command.name)?, if_needed: command.if_exists });
    Ok(match command.kind {
        A::AddColumn => add(Part::Column)?,
        A::AddIndex => add(Part::Index)?,
        A::AddProjection => add(Part::Projection)?,
        A::DropColumn => remove(Part::Column)?,
        A::DropIndex => remove(Part::Index)?,
        A::DropProjection => remove(Part::Projection)?,
        A::RenameColumn => Change::Rename { from: plain(&command.name)?, to: plain(&command.new_name)? },
        _ => Change::Redefine,
    })
}

/// Measured on ClickHouse 26.8: how much of a table each command reads and writes again.
fn rewrites(kind: AlterKind) -> Rewrites {
    use AlterKind as A;
    match kind {
        A::DropColumn
        | A::RenameColumn
        | A::ClearColumn
        | A::DropIndex
        | A::ClearIndex
        | A::DropProjection
        | A::ClearProjection
        | A::ClearStatistics => Rewrites::Little,
        A::ModifyColumn
        | A::Update
        | A::MaterializeColumn
        | A::MaterializeIndex
        | A::MaterializeProjection
        | A::MaterializeStatistics => Rewrites::Columns,
        A::ModifyTtl
        | A::RemoveTtl
        | A::MaterializeTtl
        | A::Delete
        | A::ApplyDeletedMask
        | A::ApplyPatches
        | A::RewriteParts => Rewrites::Table,
        A::Execute => Rewrites::Unknown,
        _ => Rewrites::Nothing,
    }
}

/// `AddColumn` as `add column`.
fn words(name: impl fmt::Debug) -> String {
    let mut out = String::new();
    for c in format!("{name:?}").chars() {
        if c.is_ascii_uppercase() && !out.is_empty() {
            out.push(' ');
        }
        out.push(c.to_ascii_lowercase());
    }
    out
}

/// What the statement does, in a few words, without any value from it.
pub(crate) fn title(found: &Description, rebuild: bool) -> String {
    let named =
        |names: &[ObjectName]| names.iter().filter_map(plain).map(|n| n.to_string()).collect::<Vec<_>>().join(", ");
    let targets = named(&found.targets);
    let title = match found.kind {
        Kind::Create(object) if rebuild => format!("rebuild {} {targets}", words(object)),
        Kind::Create(object) if found.or_replace => format!("create or replace {} {targets}", words(object)),
        Kind::Create(object) => format!("create {} {targets}", words(object)),
        Kind::Drop(object) => format!("drop {} {targets}", words(object)),
        Kind::Truncate(object) => format!("truncate {} {targets}", words(object)),
        Kind::Rename(object) => format!("rename {} {targets} to {}", words(object), named(&found.new_names)),
        Kind::Exchange(object) => format!("exchange {} {targets} and {}", words(object), named(&found.new_names)),
        Kind::Alter(object) => {
            let commands = found.commands.iter().map(|command| match &command.name {
                Some(keephouse_sql::Name::Plain(name)) => format!("{} {name}", words(command.kind)),
                _ => words(command.kind),
            });
            format!("alter {} {targets}: {}", words(object), commands.collect::<Vec<_>>().join(", "))
        }
        Kind::Insert => format!("insert into {targets}"),
        Kind::Delete => format!("delete from {targets}"),
        Kind::Other => "a statement keephouse does not know".into(),
        kind => format!("{} {targets}", words(kind)),
    };
    title.trim_end().trim_end_matches(':').to_owned()
}

/// The statement with a harmless extra condition, so that the mutation it starts can be found by its
/// text in `system.mutations`.
///
/// `None` when the statement has no plain `WHERE`.
pub(crate) fn tagged(sql: &str, tag: &str) -> Option<String> {
    let mark = format!("{} != ''", literal(tag));
    let sql = keephouse_sql::split(sql).ok()?.first()?.with_condition(&mark).ok()?;
    // The brackets around the mark say nothing.
    Some(sql.replace(&format!("({mark})"), &mark))
}

#[cfg(test)]
mod tests {
    use keephouse_sql::split;

    use super::*;

    fn meaning(sql: &str) -> Result<Meaning, String> {
        read(&split(sql).unwrap()[0], false)
    }

    #[test]
    fn what_cannot_run_safely_is_refused() {
        for (sql, reason) in [
            ("CREATE TABLE t ON CLUSTER c (a UInt8) ENGINE = Memory", "ON CLUSTER"),
            ("CREATE TABLE t ENGINE = Memory AS SELECT 1", "half way"),
            ("CREATE TABLE t ENGINE = Memory AS WITH 1 AS x SELECT x", "half way"),
            ("CREATE TABLE t ENGINE = Memory AS (SELECT 1)", "half way"),
            ("CREATE TABLE t CLONE AS u", "half way"),
            ("CREATE MATERIALIZED VIEW v ENGINE = Memory POPULATE AS SELECT 1", "POPULATE"),
            ("CREATE TEMPORARY TABLE t (a UInt8)", "temporary"),
            ("CREATE USER u IDENTIFIED BY 'x'", "passwords"),
            ("ALTER USER u IDENTIFIED BY 'x'", "passwords"),
            ("CREATE NAMED COLLECTION c AS a = 'x'", "passwords"),
            ("DROP TABLE a, b", "one object"),
            ("RENAME TABLE a TO b, c TO d", "one object"),
            ("EXCHANGE TABLES a AND b, c AND d", "one object"),
            ("ALTER TABLE t ADD COLUMN b UInt8, UPDATE a = 1 WHERE 1", "statement for each"),
            ("ALTER TABLE t ADD COLUMN b UInt8, MODIFY COMMENT 'x'", "statement for each"),
            ("ALTER TABLE t UPDATE a = 1 WHERE 1, DELETE WHERE 1", "statement for each"),
            ("ALTER TABLE t MATERIALIZE INDEX a, MATERIALIZE INDEX b", "statement for each"),
            ("SET max_threads = 1", "no effect"),
            ("USE db", "no effect"),
            ("SELECT 1", "changes nothing"),
            ("KILL MUTATION WHERE 1", "person"),
            ("DETACH TABLE t", "disappears"),
            ("INSERT INTO t VALUES ({a:UInt8})", "parameter `a`"),
            ("DROP TABLE keephouse.migrations", "not for migrations"),
            ("DROP DATABASE keephouse", "not for migrations"),
            ("TRUNCATE ALL TABLES FROM db", "one table"),
            ("INSERT INTO t SELECT 1 SETTINGS max_threads = 1, distributed_foreground_insert = 0", "keephouse sets it"),
            ("INSERT INTO t SETTINGS insert_deduplication_token = 'x' SELECT 1", "keephouse sets it"),
            ("DELETE FROM t WHERE a = 1 SETTINGS lightweight_delete_mode = 'lightweight_update'", "keephouse sets it"),
            ("ALTER TABLE t DROP COLUMN a SETTINGS log_queries = 0", "keephouse sets it"),
            ("INSERT INTO t SELECT 1 SETTINGS `log_queries` = 0", "keephouse sets it"),
            ("INSERT INTO t SELECT 1 SETTINGS max_threads = 1, \"log_queries\" = 0", "keephouse sets it"),
            ("CREATE TABLE t ENGINE = MergeTree ORDER BY empty AS SELECT 1 AS empty", "half way"),
        ] {
            let refused = meaning(sql).map(|m| m.action);
            assert!(refused.as_ref().is_err_and(|e| e.contains(reason)), "{sql}: {refused:?}");
        }
    }

    #[test]
    fn settings_that_do_no_harm_may_stay() {
        for sql in [
            "INSERT INTO t SELECT 1 SETTINGS distributed_foreground_insert = 1, max_threads = 1",
            "INSERT INTO t SELECT a FROM (SELECT 1 AS a SETTINGS log_comment = 'x')",
            "ALTER TABLE t MODIFY SETTING async_insert = 1",
            "CREATE TABLE t (a UInt8) ENGINE = MergeTree ORDER BY a SETTINGS async_insert = 1",
            "INSERT INTO t FORMAT TSV\nx SETTINGS log_queries = 0\n\n",
        ] {
            assert!(meaning(sql).is_ok(), "{sql}: {:?}", meaning(sql).err());
        }
    }

    #[test]
    fn names_that_look_like_clauses_are_names() {
        for sql in [
            "CREATE TABLE t AS from.t",
            "CREATE TABLE t ENGINE = MergeTree ORDER BY clone AS u",
            "CREATE VIEW populate AS SELECT 1",
            "CREATE MATERIALIZED VIEW v TO populate AS SELECT 1 AS populate",
        ] {
            assert!(meaning(sql).is_ok(), "{sql}: {:?}", meaning(sql).err());
        }
    }

    #[test]
    fn what_takes_data_away_for_good_is_known() {
        for (sql, destroys) in [
            ("ALTER TABLE t MODIFY TTL d + INTERVAL 1 DAY", true),
            ("ALTER TABLE t MODIFY TTL d + INTERVAL 1 DAY TO DISK 'cold', d + INTERVAL 1 YEAR", true),
            ("ALTER TABLE t MODIFY TTL d GROUP BY a SET b = sum(b)", true),
            (
                "ALTER TABLE t MODIFY TTL d + INTERVAL 1 DAY TO VOLUME 'cold', d + INTERVAL 1 WEEK RECOMPRESS CODEC(ZSTD(9))",
                false,
            ),
            ("ALTER TABLE t REMOVE TTL", false),
            ("ALTER TABLE t MATERIALIZE TTL", true),
            ("ALTER TABLE t MODIFY COLUMN a String TTL d + INTERVAL 1 DAY", true),
            ("ALTER TABLE t MODIFY COLUMN a String", false),
            ("ALTER TABLE t REPLACE PARTITION 1 FROM u", true),
            ("ALTER TABLE t ATTACH PARTITION 1 FROM u", false),
            ("OPTIMIZE TABLE t FINAL", false),
            ("OPTIMIZE TABLE t FINAL DEDUPLICATE BY a", true),
            ("OPTIMIZE TABLE deduplicate FINAL", false),
            // A column may have the name of a clause, and brackets may stand around a command.
            ("ALTER TABLE t MODIFY TTL recompress + INTERVAL 1 DAY", true),
            ("ALTER TABLE t (MODIFY TTL d + INTERVAL 1 DAY TO DISK 'cold')", false),
            ("ALTER TABLE t (MODIFY TTL d + INTERVAL 1 DAY)", true),
            ("ALTER TABLE t (MODIFY COLUMN a String TTL d + INTERVAL 1 DAY)", true),
            ("ALTER TABLE t MODIFY COLUMN a String DEFAULT ttl", false),
            ("ALTER TABLE t MODIFY COLUMN a String AFTER ttl", false),
            ("ALTER TABLE t MODIFY COLUMN a REMOVE TTL", false),
            ("ALTER TABLE t MODIFY COLUMN a MODIFY SETTING min_compress_block_size = 1", false),
        ] {
            assert_eq!(meaning(sql).unwrap().destroys, destroys, "{sql}");
        }
    }

    #[test]
    fn defaults_that_change_at_each_look_are_found() {
        for (sql, columns) in [
            ("ALTER TABLE t ADD COLUMN u UUID DEFAULT generateUUIDv4()", vec!["u"]),
            (
                "ALTER TABLE t ADD COLUMN a String DEFAULT 'now', ADD COLUMN IF NOT EXISTS `b c` DateTime DEFAULT now() - 1",
                vec!["b c"],
            ),
            ("ALTER TABLE t ADD COLUMN d Date MATERIALIZED toDate(now64(3)), DROP COLUMN x", vec!["d"]),
            ("ALTER TABLE t ADD COLUMN now UInt8 DEFAULT 1, ADD COLUMN r UInt64 DEFAULT cityHash64(id)", vec![]),
            (
                "ALTER TABLE t ADD COLUMN r Date DEFAULT today, ADD COLUMN s DateTime DEFAULT CURRENT_TIMESTAMP",
                vec!["s"],
            ),
            ("ALTER TABLE t ADD COLUMN e DateTime ALIAS now()", vec![]),
            ("ALTER TABLE t MODIFY COLUMN d DateTime DEFAULT now()", vec![]),
            (
                "ALTER TABLE t (ADD COLUMN u UUID DEFAULT generateUUIDv4()), (ADD COLUMN d DateTime64(6) DEFAULT `now64`(6))",
                { vec!["u", "d"] },
            ),
            ("ALTER TABLE t ADD COLUMN s String DEFAULT 'x' TTL now() + INTERVAL 1 DAY", vec![]),
        ] {
            assert_eq!(unsteady_columns(sql), columns, "{sql}");
        }
        assert_eq!(materialized_column("ALTER TABLE t MATERIALIZE COLUMN `b c`").as_deref(), Some("b c"));
    }

    #[test]
    fn what_can_be_seen_afterwards_is_known() {
        let t = || Name { database: None, name: "t".into() };
        let column = |name: &str| Change::Add { part: Part::Column, name: name.into(), if_needed: false };
        for (sql, action) in [
            (
                "CREATE TABLE IF NOT EXISTS t (a UInt8) ENGINE = MergeTree ORDER BY a",
                Action::Create { thing: Thing::Table, name: t(), engine: Some("MergeTree".into()), if_absent: true },
            ),
            (
                "CREATE TABLE t EMPTY AS SELECT 1",
                Action::Create { thing: Thing::Table, name: t(), engine: None, if_absent: false },
            ),
            ("CREATE TABLE t AS u", Action::Create { thing: Thing::Table, name: t(), engine: None, if_absent: false }),
            (
                "CREATE OR REPLACE VIEW t AS SELECT 1",
                Action::Replace { thing: Thing::Table, name: t(), holds_data: false },
            ),
            (
                "ALTER TABLE t ADD COLUMN b UInt8, DROP COLUMN IF EXISTS c, RENAME COLUMN d TO e, MODIFY TTL a + INTERVAL 1 DAY",
                Action::Alter {
                    table: t(),
                    changes: vec![
                        column("b"),
                        Change::Remove { part: Part::Column, name: "c".into(), if_needed: true },
                        Change::Rename { from: "d".into(), to: "e".into() },
                        Change::Redefine,
                    ],
                    every_host: false,
                },
            ),
            (
                "ALTER TABLE t MODIFY COMMENT 'x'",
                Action::Alter { table: t(), changes: vec![Change::Redefine], every_host: true },
            ),
            ("ALTER TABLE t MATERIALIZE INDEX i", Action::Rework { table: t(), command: "MATERIALIZE INDEX".into() }),
            ("DELETE FROM t WHERE a = 1", Action::Mutate { table: t() }),
        ] {
            assert_eq!(meaning(sql).unwrap().action, action, "{sql}");
        }
    }

    #[test]
    fn a_tag_never_changes_the_condition() {
        for (sql, expected) in [
            ("ALTER TABLE t UPDATE a = 1 WHERE b OR c", "ALTER TABLE t UPDATE a = 1 WHERE (b OR c) AND 'x' != ''"),
            (
                "ALTER TABLE t (DELETE WHERE b IN (SELECT c FROM d WHERE e))",
                "ALTER TABLE t (DELETE WHERE (b IN (SELECT c FROM d WHERE e)) AND 'x' != '')",
            ),
            (
                "DELETE FROM t WHERE a = 1 -- one\nSETTINGS mutations_sync = 1",
                "DELETE FROM t WHERE (a = 1) AND 'x' != '' -- one\nSETTINGS mutations_sync = 1",
            ),
            (
                "ALTER TABLE t UPDATE a = (SELECT max(b) FROM u WHERE c) WHERE d",
                "ALTER TABLE t UPDATE a = (SELECT max(b) FROM u WHERE c) WHERE (d) AND 'x' != ''",
            ),
            (
                "DELETE FROM t WHERE settings = 1 AND `where` = 2",
                "DELETE FROM t WHERE (settings = 1 AND `where` = 2) AND 'x' != ''",
            ),
            ("ALTER TABLE t UPDATE a = where WHERE where = 1", {
                "ALTER TABLE t UPDATE a = where WHERE (where = 1) AND 'x' != ''"
            }),
        ] {
            assert_eq!(tagged(sql, "x").as_deref(), Some(expected));
        }
        assert_eq!(tagged("ALTER TABLE t DROP COLUMN a", "x"), None);
    }

    #[test]
    fn a_title_holds_no_values() {
        for (sql, expected) in [
            ("CREATE TABLE a.t (k UInt8) ENGINE = S3('u', 'key', 'secret')", "create table a.t"),
            (
                "ALTER TABLE t ADD COLUMN b String DEFAULT 'secret', MODIFY TTL a",
                "alter table t: add column b, modify ttl",
            ),
            ("ALTER TABLE t UPDATE a = 'secret' WHERE 1", "alter table t: update"),
            ("INSERT INTO t VALUES ('secret')", "insert into t"),
            ("EXCHANGE TABLES a AND b", "exchange table a and b"),
            ("OPTIMIZE TABLE t FINAL", "optimize t"),
        ] {
            assert_eq!(title(&split(sql).unwrap()[0].describe(), false), expected);
        }
    }
}
