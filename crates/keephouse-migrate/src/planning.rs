//! Which migrations a request means, and what forbids running them.

use std::collections::BTreeSet;

use keephouse_core::{Error, Refusal, Result};

use crate::files::{Direction, Migration, Set};
use crate::history::{Attempt, History};
use crate::report::Wait;

/// What a run is for.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Request {
    pub goal: Goal,
    /// What has happened outside ClickHouse, such as `cot:shop:m_0002_order_sku`. A migration that
    /// requires something else is refused.
    pub satisfied: BTreeSet<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum Goal {
    /// Apply everything.
    #[default]
    Latest,
    /// Apply this migration and what it requires.
    Through(String),
    /// Revert this migration, and before it all that require it.
    Revert(String),
}

#[derive(Debug, Default)]
pub(crate) struct Selection<'a> {
    pub migrations: Vec<&'a Migration>,
    pub refusals: Vec<Refusal>,
    pub waits: Vec<Wait>,
    pub warnings: Vec<String>,
}

impl Goal {
    #[must_use]
    pub fn direction(&self) -> Direction {
        match self {
            Self::Latest | Self::Through(_) => Direction::Up,
            Self::Revert(_) => Direction::Down,
        }
    }
}

/// # Errors
/// When the request names a migration that does not exist.
pub(crate) fn select<'a>(set: &'a Set, history: &History, request: &Request) -> Result<Selection<'a>> {
    let find = |id: &str| set.find(id).ok_or_else(|| Error::NotFound(format!("the migration {id}")));
    let half_down = |id: &str| history.migrations.get(id).and_then(|p| p.half_way()) == Some(Direction::Down);
    let mut chosen: Vec<&Migration> = match &request.goal {
        Goal::Latest => set.migrations.iter().collect(),
        Goal::Through(id) => {
            let mut wanted = BTreeSet::new();
            let mut open = vec![find(id)?];
            while let Some(migration) = open.pop() {
                if wanted.insert(&migration.id) {
                    open.extend(set.before(migration));
                }
            }
            set.migrations.iter().filter(|m| wanted.contains(&m.id)).collect()
        }
        Goal::Revert(id) => {
            let mut wanted = BTreeSet::from([&find(id)?.id]);
            // The set is in order, so whatever requires a migration comes after it.
            for migration in &set.migrations {
                if set.before(migration).iter().any(|m| wanted.contains(&m.id)) {
                    wanted.insert(&migration.id);
                }
            }
            set.migrations.iter().rev().filter(|m| wanted.contains(&m.id)).collect()
        }
    };
    let direction = request.goal.direction();
    chosen.retain(|m| match direction {
        Direction::Up => !history.is_applied(&m.id) || half_down(&m.id),
        Direction::Down => history.migrations.contains_key(&m.id),
    });

    let mut selection = Selection { migrations: chosen, ..Selection::default() };
    check_applied(set, history, &mut selection);
    for migration in selection.migrations.clone() {
        let found = check(set, history, request, migration);
        selection.refusals.extend(found);
        if direction == Direction::Up {
            let waits = migration.waits_for.iter().filter(|token| !request.satisfied.contains(*token));
            selection
                .waits
                .extend(waits.map(|token| Wait { migration: migration.id.clone(), requires: token.clone() }));
        }
    }
    Ok(selection)
}

/// The files of what is applied have to be the ones that were applied.
fn check_applied(set: &Set, history: &History, selection: &mut Selection<'_>) {
    for (id, past) in &history.migrations {
        let Some(migration) = set.find(id) else {
            selection.warnings.push(format!("{id} is in the ledger, but there is no such file"));
            continue;
        };
        if let Some(applied) = &past.applied
            && has_changed(migration, &applied.fingerprints)
        {
            selection.refusals.push(
                Refusal::new("changed-file", format!("{} was changed after it was applied", migration.file.display()))
                    .with_fix(format!(
                        "Restore the file and put the change into a new one. If the servers are right as they are, \
                         `kh migrate settle` accepts the file for {id}"
                    )),
            );
        }
    }
}

pub(crate) fn has_changed(migration: &Migration, applied: &[String]) -> bool {
    !migration.up.iter().map(|step| &step.fingerprint).eq(applied)
}

fn check(set: &Set, history: &History, request: &Request, migration: &Migration) -> Vec<Refusal> {
    let mut found = Vec::new();
    let id = &migration.id;
    let direction = request.goal.direction();
    let past = history.migrations.get(id);
    let half_way = past.and_then(|p| p.half_way());
    if let Some(other) = half_way.filter(|half| *half != direction) {
        let doing = if other == Direction::Up { "applied" } else { "reverted" };
        found.push(
            Refusal::new("half-way", format!("{id} is only partly {doing}"))
                .with_fix("Finish that first, or settle it with `kh migrate settle`"),
        );
    }
    let steps = migration.steps(direction);
    for (step, attempt) in past.iter().flat_map(|p| &p.open).filter(|(s, _)| s.direction == direction) {
        if let Attempt::Done { fingerprint } = attempt
            && step.part.is_none()
            && steps.get(step.step - 1).is_none_or(|s| s.fingerprint != *fingerprint)
        {
            found.push(
                Refusal::new("changed-step", format!("{step} is done, and the file says something else now"))
                    .with_fix("Restore that step. Steps that did not run yet may change"),
            );
        }
    }
    if direction == Direction::Down {
        if migration.down.is_empty() {
            found.push(
                Refusal::new("no-down", format!("{} has no `-- down` part", migration.file.display()))
                    .with_fix("Write one, or a new migration that undoes it"),
            );
        }
        return found;
    }

    let newer = set.migrations.iter().filter(|m| m.scope == migration.scope && m.number > migration.number);
    if let Some(newer) = newer.into_iter().find(|m| history.is_applied(&m.id)) {
        found.push(
            Refusal::new("out-of-order", format!("{id} comes before {}, which is applied already", newer.id))
                .with_fix("Give it the next free number"),
        );
    }
    for required in &migration.requires {
        if set.find(required).is_none() && !history.is_applied(required) {
            found.push(
                Refusal::new("missing-requirement", format!("{id} requires {required}, which does not exist"))
                    .with_fix("Correct the name in its `-- requires:` line"),
            );
        }
    }
    for token in migration.waits_for.iter().filter(|t| !request.satisfied.contains(*t)) {
        found.push(
            Refusal::new("waits-for-outside", format!("{id} requires {token}, and nobody has said that it is applied"))
                .with_fix("Apply that first, and run this from the application, which knows its own migrations"),
        );
    }
    found
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::files::Source;
    use crate::history::{Applied, Past};

    /// The ids, refusals and waits. Files go by scope, and each creates a table. `applied` has ids.
    fn select_from(files: &[(&str, &str)], applied: &[&str], goal: Goal) -> (Vec<String>, Vec<String>, Vec<String>) {
        let root = tempfile::tempdir().unwrap();
        let mut sources = Vec::new();
        for (name, head) in files {
            let (scope, file) = name.split_once('/').unwrap();
            let folder = root.path().join(scope);
            std::fs::create_dir_all(&folder).unwrap();
            let text = format!("{head}\nCREATE TABLE t (a UInt8) ENGINE = Memory;\n-- down\nDROP TABLE t;");
            std::fs::write(folder.join(format!("{file}.sql")), text).unwrap();
            let source = Source { scope: Some(scope.into()), folder };
            if !sources.contains(&source) {
                sources.push(source);
            }
        }
        let set = Set::read(&sources).unwrap();
        let mut history = History::default();
        for id in applied {
            let steps = set.find(id).map(|m| m.up.iter().map(|s| s.fingerprint.clone()).collect());
            let applied = Some(Applied { at: 0, fingerprints: steps.unwrap_or_default(), by_word: false });
            history.migrations.insert((*id).to_owned(), Past { applied, ..Past::default() });
        }
        let request = Request { goal, satisfied: ["cot:x:1".to_owned()].into() };
        let selection = select(&set, &history, &request).unwrap();
        (
            selection.migrations.iter().map(|m| m.id.clone()).collect(),
            selection.refusals.into_iter().map(|r| r.rule).collect(),
            selection.waits.into_iter().map(|w| format!("{} {}", w.migration, w.requires)).collect(),
        )
    }

    const FILES: [(&str, &str); 5] =
        [("a/1_x", ""), ("a/2_x", ""), ("a/3_x", ""), ("b/1_y", "-- requires: a/2_x, cot:x:1"), ("b/2_y", "")];

    #[test]
    fn a_goal_takes_what_it_needs_and_no_more() {
        let through = |id: &str| Goal::Through(id.into());
        let revert = |id: &str| Goal::Revert(id.into());
        for (applied, goal, expected) in [
            (vec![], Goal::Latest, vec!["a/1_x", "a/2_x", "a/3_x", "b/1_y", "b/2_y"]),
            (vec!["a/1_x"], through("b/1_y"), vec!["a/2_x", "b/1_y"]),
            (vec!["a/1_x", "a/2_x", "b/1_y"], revert("a/2_x"), vec!["b/1_y", "a/2_x"]),
            (vec!["a/1_x", "a/2_x", "a/3_x", "b/1_y"], revert("b/1_y"), vec!["b/1_y"]),
            (vec!["a/1_x"], revert("a/2_x"), vec![]),
        ] {
            let (ids, refusals, _) = select_from(&FILES, &applied, goal.clone());
            assert_eq!((ids, refusals), (expected.iter().map(ToString::to_string).collect(), vec![]), "{goal:?}");
        }
    }

    #[test]
    fn what_does_not_fit_the_ledger_is_refused() {
        let refusals = |files: &[(&str, &str)], applied: &[&str]| select_from(files, applied, Goal::Latest).1;
        assert_eq!(refusals(&FILES[..3], &["a/1_x", "a/3_x"]), ["out-of-order"]);
        assert_eq!(refusals(&[("a/1_x", "-- requires: b/1_z")], &[]), ["missing-requirement"]);
        assert_eq!(refusals(&[("a/1_x", "-- requires: b/1_z")], &["b/1_z"]), [""; 0]);
        assert_eq!(refusals(&[("a/1_x", "-- requires: cot:x:2")], &[]), ["waits-for-outside"]);
        assert_eq!(refusals(&[("a/1_x", "-- requires: cot:x:2")], &["a/1_x"]), [""; 0]);
        let waits = select_from(&[("a/1_x", "-- requires: cot:x:2, cot:x:1")], &[], Goal::Latest).2;
        assert_eq!(waits, ["a/1_x cot:x:2"]);
    }
}
