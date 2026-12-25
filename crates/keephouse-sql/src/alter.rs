//! The commands of an `ALTER TABLE` or `ALTER DATABASE`.

use crate::column::{self, Column, TtlRule};
use crate::cursor::Cursor;
use crate::name::{Name, ObjectName};
use crate::reads::{Scope, Until, Walker, is_query};

/// Only the parts that belong to its kind are set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterCommand {
    pub kind: AlterKind,
    /// The column, index, projection or constraint. The parts of a nested column are joined by dots.
    pub name: Option<Name>,
    /// Only for [`AlterKind::RenameColumn`].
    pub new_name: Option<Name>,
    pub if_exists: bool,
    pub if_not_exists: bool,
    /// What ADD COLUMN and MODIFY COLUMN state. `None` for these two if keephouse cannot make it out.
    pub column: Option<Column>,
    /// The rules of MODIFY TTL. `None` for it if keephouse cannot make them out.
    pub ttl: Option<Vec<TtlRule>>,
    /// The columns that UPDATE sets. `None` for it if keephouse cannot make them out.
    pub updates: Option<Vec<Name>>,
    /// The other table: `u` in `REPLACE PARTITION 1 FROM u` and in `MOVE PARTITION 1 TO TABLE u`.
    pub table: Option<ObjectName>,
}

impl AlterCommand {
    pub(crate) fn new(kind: AlterKind) -> Self {
        Self {
            kind,
            name: None,
            new_name: None,
            if_exists: false,
            if_not_exists: false,
            column: None,
            ttl: None,
            updates: None,
            table: None,
        }
    }
}

/// `PART` counts as `PARTITION`, and `ALTER COLUMN` as `MODIFY COLUMN`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AlterKind {
    AddColumn,
    DropColumn,
    /// Empties the column in some partitions but keeps it in the table.
    ClearColumn,
    ModifyColumn,
    RenameColumn,
    CommentColumn,
    MaterializeColumn,
    AddIndex,
    DropIndex,
    ClearIndex,
    MaterializeIndex,
    AddProjection,
    DropProjection,
    ClearProjection,
    ModifyProjection,
    MaterializeProjection,
    AddConstraint,
    DropConstraint,
    ModifyConstraint,
    AddStatistics,
    DropStatistics,
    ClearStatistics,
    ModifyStatistics,
    MaterializeStatistics,
    ModifyOrderBy,
    ModifySampleBy,
    RemoveSampleBy,
    ModifyTtl,
    RemoveTtl,
    MaterializeTtl,
    ModifySetting,
    ResetSetting,
    ModifyComment,
    ModifyQuery,
    ModifyRefresh,
    /// `MODIFY SQL SECURITY` or `MODIFY DEFINER`.
    ModifySqlSecurity,
    DropPartition,
    DropDetachedPartition,
    DetachPartition,
    AttachPartition,
    /// `ATTACH PARTITION … FROM table`: copies the partition of another table.
    AttachPartitionFrom,
    ReplacePartition,
    MovePartition,
    FetchPartition,
    ForgetPartition,
    /// One partition, or the whole table.
    Freeze,
    Unfreeze,
    UnlockSnapshot,
    Update,
    Delete,
    ApplyDeletedMask,
    ApplyPatches,
    RewriteParts,
    Execute,
}

use AlterKind as A;

/// Commands that act on one named thing.
const NAMED: [(&str, AlterKind); 20] = [
    ("ADD COLUMN", A::AddColumn),
    ("DROP COLUMN", A::DropColumn),
    ("CLEAR COLUMN", A::ClearColumn),
    ("MODIFY COLUMN", A::ModifyColumn),
    ("ALTER COLUMN", A::ModifyColumn),
    ("RENAME COLUMN", A::RenameColumn),
    ("COMMENT COLUMN", A::CommentColumn),
    ("MATERIALIZE COLUMN", A::MaterializeColumn),
    ("ADD INDEX", A::AddIndex),
    ("DROP INDEX", A::DropIndex),
    ("CLEAR INDEX", A::ClearIndex),
    ("MATERIALIZE INDEX", A::MaterializeIndex),
    ("ADD PROJECTION", A::AddProjection),
    ("DROP PROJECTION", A::DropProjection),
    ("CLEAR PROJECTION", A::ClearProjection),
    ("MODIFY PROJECTION", A::ModifyProjection),
    ("MATERIALIZE PROJECTION", A::MaterializeProjection),
    ("ADD CONSTRAINT", A::AddConstraint),
    ("DROP CONSTRAINT", A::DropConstraint),
    ("MODIFY CONSTRAINT", A::ModifyConstraint),
];

const UNNAMED: [(&str, AlterKind); 41] = [
    ("ADD STATISTICS", A::AddStatistics),
    ("DROP STATISTICS", A::DropStatistics),
    ("CLEAR STATISTICS", A::ClearStatistics),
    ("MODIFY STATISTICS", A::ModifyStatistics),
    ("MATERIALIZE STATISTICS", A::MaterializeStatistics),
    ("MODIFY ORDER BY", A::ModifyOrderBy),
    ("MODIFY SAMPLE BY", A::ModifySampleBy),
    ("REMOVE SAMPLE BY", A::RemoveSampleBy),
    ("MODIFY TTL", A::ModifyTtl),
    ("REMOVE TTL", A::RemoveTtl),
    ("MATERIALIZE TTL", A::MaterializeTtl),
    ("MODIFY SETTING", A::ModifySetting),
    ("RESET SETTING", A::ResetSetting),
    ("MODIFY COMMENT", A::ModifyComment),
    ("MODIFY QUERY", A::ModifyQuery),
    ("MODIFY REFRESH", A::ModifyRefresh),
    ("MODIFY SQL SECURITY", A::ModifySqlSecurity),
    ("MODIFY DEFINER", A::ModifySqlSecurity),
    ("DROP PARTITION", A::DropPartition),
    ("DROP PART", A::DropPartition),
    ("DROP DETACHED PARTITION", A::DropDetachedPartition),
    ("DROP DETACHED PART", A::DropDetachedPartition),
    ("DETACH PARTITION", A::DetachPartition),
    ("DETACH PART", A::DetachPartition),
    ("ATTACH PARTITION", A::AttachPartition),
    ("ATTACH PART", A::AttachPartition),
    ("REPLACE PARTITION", A::ReplacePartition),
    ("MOVE PARTITION", A::MovePartition),
    ("MOVE PART", A::MovePartition),
    ("FETCH PARTITION", A::FetchPartition),
    ("FETCH PART", A::FetchPartition),
    ("FORGET PARTITION", A::ForgetPartition),
    ("FREEZE", A::Freeze),
    ("UNFREEZE", A::Unfreeze),
    ("UNLOCK SNAPSHOT", A::UnlockSnapshot),
    ("UPDATE", A::Update),
    ("DELETE", A::Delete),
    ("APPLY DELETED MASK", A::ApplyDeletedMask),
    ("APPLY PATCHES", A::ApplyPatches),
    ("REWRITE PARTS", A::RewriteParts),
    ("EXECUTE", A::Execute),
];

fn phrase(cursor: &mut Cursor<'_>) -> Option<(AlterKind, bool)> {
    let mut find = |list: &[(&str, AlterKind)]| list.iter().find(|(words, _)| cursor.keywords(words)).map(|(_, k)| *k);
    find(&NAMED).map(|kind| (kind, true)).or_else(|| find(&UNNAMED).map(|kind| (kind, false)))
}

/// Reads the whole list. `None` if any part of it is not understood.
pub(crate) fn commands(cursor: &mut Cursor<'_>, reads: &mut Walker) -> Option<Vec<AlterCommand>> {
    let mut commands = Vec::new();
    loop {
        if cursor.at_sign("(") {
            let mut inside = cursor.group();
            commands.push(command(&mut inside, reads)?);
            if inside.peek().is_some() {
                return None;
            }
            cursor.skip();
        } else {
            commands.push(command(cursor, reads)?);
        }
        if !cursor.sign(",") {
            return cursor.at_end_clauses().then_some(commands);
        }
    }
}

fn command(cursor: &mut Cursor<'_>, reads: &mut Walker) -> Option<AlterCommand> {
    let (kind, named) = phrase(cursor)?;
    let mut found = AlterCommand::new(kind);
    found.if_exists = cursor.keywords("IF EXISTS");
    found.if_not_exists = cursor.keywords("IF NOT EXISTS");
    let start = *cursor;
    if named {
        found.name = Some(cursor.column_name()?);
    }
    if kind == A::RenameColumn && cursor.keywords("TO") {
        found.new_name = Some(cursor.column_name()?);
    }
    let body = *cursor;

    // ClickHouse reads a comma after these as part of the command, even if a new command follows.
    // It then rejects the statement, unless the commands are in brackets.
    let mut takes_commas = matches!(
        kind,
        A::ModifyQuery
            | A::ModifyRefresh
            | A::ModifyTtl
            | A::ModifySetting
            | A::ResetSetting
            | A::AddStatistics
            | A::DropStatistics
            | A::ClearStatistics
            | A::ModifyStatistics
            | A::MaterializeStatistics
    );
    let mut before_where = matches!(kind, A::Update | A::Delete);
    while !cursor.at_end_clauses() && !cursor.at_sign(")") {
        if cursor.at_sign(",") {
            let mut next = *cursor;
            next.bump();
            next.sign("(");
            if takes_commas && phrase(&mut next).is_some() {
                return None;
            }
            if !takes_commas && !before_where {
                break;
            }
        }
        before_where &= !cursor.at_keywords("WHERE");
        takes_commas |=
            kind == A::ModifyColumn && (cursor.at_keywords("MODIFY SETTING") || cursor.at_keywords("RESET SETTING"));
        // `ATTACH PART 'x' FROM 'path'` names no table.
        let takes_table = (matches!(kind, A::AttachPartition | A::ReplacePartition) && cursor.keywords("FROM"))
            || (kind == A::MovePartition && cursor.keywords("TO TABLE"));
        if takes_table && cursor.string().is_none() {
            let name = *cursor;
            let table = cursor.object_name()?;
            if kind != A::MovePartition {
                reads.table(table.clone(), cursor.since(&name), &Scope::default(), true);
            }
            if kind == A::AttachPartition {
                found.kind = A::AttachPartitionFrom;
            }
            found.table = Some(table);
        } else {
            cursor.skip();
        }
    }

    let mut body = body.up_to(cursor);
    match kind {
        A::AddColumn | A::ModifyColumn => {
            let mut definition = start.up_to(cursor);
            found.column = column::column(&mut definition).filter(|_| definition.peek().is_none());
        }
        A::ModifyTtl => {
            let mut rules = body;
            found.ttl = column::ttl(&mut rules).filter(|_| rules.peek().is_none());
        }
        A::Update => found.updates = column::assignments(&mut { body }),
        _ => {}
    }
    if kind == A::ModifyQuery && is_query(&body) {
        reads.query(body, &Scope::default());
    } else {
        reads.expressions(&mut body, &Scope::default(), Until::End);
    }
    Some(found)
}
