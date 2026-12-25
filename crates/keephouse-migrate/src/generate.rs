#![doc = include_str!("generate/schema.md")]

mod change;
mod schema;
mod scratch;
mod secrets;
mod shape;
mod text;
mod way;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::{Path, PathBuf};

use keephouse_core::text::brief;
use keephouse_core::{Error, Refusal, Result};
use serde::Serialize;

pub use schema::{Column, FORMAT, Index, MaterializedView, Projection, Schema, Table};

use crate::engine::Engine;
use crate::files::{self, Set, Step};
use scratch::{Kept, Object, Origin, Scratch, State, Workshop, hidden, refused};
use way::{Done, Finder, Renames};

/// The first line of every file that `make` writes. Objects of such files are dropped when they are
/// no longer declared; those of other files are left alone.
const HEADER: &str = "-- Written by kh migrate make.";

/// What only the user knows about names that are gone. `events` is a table or a materialized view,
/// `events.sku` a column of the table, always under the table's old name.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Answers {
    /// The old name, and the new one without the table: `events.sku` to `code`.
    pub renamed: BTreeMap<String, String>,
    /// These are really gone, and nothing has taken their place.
    pub dropped: BTreeSet<String>,
}

/// A migration that is not written yet. Its SQL holds the keys that the schema holds, so `Debug` and the
/// JSON form leave it out: both end up in logs.
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct Draft {
    pub format: u32,
    /// A name for the file, without its number.
    pub name: String,
    /// Empty if the files already lead to the declared schema.
    pub steps: Vec<DraftStep>,
    /// As long as there are any, there are no steps.
    pub questions: Vec<Question>,
    pub notes: Vec<String>,
    /// The whole file.
    #[serde(skip_serializing)]
    pub contents: String,
}

#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct DraftStep {
    pub title: String,
    #[serde(skip_serializing)]
    pub sql: String,
    /// The table is copied, because no ALTER can do it.
    pub rebuild: bool,
    /// Data is gone afterwards, whatever the `down` part says.
    pub destroys: bool,
    pub notes: Vec<String>,
}

/// Something is gone and something new is there. Is it the same thing?
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Question {
    /// `events` or `events.sku`, as in [`Answers`].
    pub gone: String,
    /// The new names it may have.
    pub candidates: Vec<String>,
}

impl fmt::Debug for Draft {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut f = f.debug_struct("Draft");
        f.field("name", &self.name).field("steps", &self.steps);
        f.field("questions", &self.questions).field("notes", &self.notes).finish_non_exhaustive()
    }
}

impl fmt::Debug for DraftStep {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut f = f.debug_struct("DraftStep");
        f.field("title", &self.title).field("rebuild", &self.rebuild);
        f.field("destroys", &self.destroys).field("notes", &self.notes).finish_non_exhaustive()
    }
}

impl Engine {
    /// Compare the end of the migration files with a declared schema, and draft the migration that is
    /// missing.
    ///
    /// Works in databases of its own on one server, whose names start with `keephouse_make_`, and
    /// removes them. It never looks at the live tables, so it does not matter which migrations have
    /// been applied.
    ///
    /// `scope` is that of the [`Source`](crate::Source) whose tables the schema declares.
    ///
    /// # Errors
    /// When the server is out of reach or too old. [`Error::Refused`] when the files, the schema or the
    /// answers do not work, or need a change that has to be written by hand.
    pub async fn make(&self, set: &Set, scope: Option<&str>, schema: &Schema, answers: &Answers) -> Result<Draft> {
        schema.check()?;
        let shop = Workshop::open(&self.cluster).await?;
        let origin = Origin { scope: scope.map(str::to_owned), generated: true, migration: String::new() };
        let finder = Finder { shop: &shop, live: self.cluster.database(), origin };
        let draft = make(&finder, set, schema, answers).await;
        if let Err(error) = shop.close().await {
            tracing::warn!(error = brief(&error), "cannot remove the throwaway databases; the next run will");
        }
        draft
    }
}

impl Draft {
    /// For CI: fail if a migration is missing.
    ///
    /// # Errors
    /// [`Error::Refused`] with the rule `missing-files`.
    pub fn check(&self) -> Result<()> {
        let missing: Vec<String> = if self.questions.is_empty() {
            self.steps.iter().map(|s| s.title.clone()).collect()
        } else {
            self.questions.iter().map(|q| format!("{} is gone", q.gone)).collect()
        };
        if missing.is_empty() {
            return Ok(());
        }
        let reason = format!("the migrations do not lead to the declared schema: {}", missing.join("; "));
        Err(Refusal::new("missing-files", reason).with_fix("Run `kh migrate make` and commit the new file").into())
    }

    /// Write the file, with the next free number, and return its path. `None` if nothing is missing.
    ///
    /// # Errors
    /// [`Error::Refused`] with the open questions, or when the file cannot be written.
    pub fn write(&self, folder: &Path, name: Option<&str>) -> Result<Option<PathBuf>> {
        if !self.questions.is_empty() {
            return Err(Error::Refused(self.questions.iter().map(Question::refusal).collect()));
        }
        if self.steps.is_empty() {
            return Ok(None);
        }
        files::create(folder, name.unwrap_or(&self.name), &self.contents).map(Some)
    }
}

impl Question {
    fn refusal(&self) -> Refusal {
        let candidates = self.candidates.iter().map(|c| format!("`{c}`")).collect::<Vec<_>>().join(", ");
        Refusal::new("question", format!("`{}` is gone and there is something new: {candidates}", self.gone))
            .with_fix(format!("Say whether {0} is renamed ({0}={1}) or dropped", self.gone, self.candidates[0]))
    }
}

async fn make(finder: &Finder<'_>, set: &Set, schema: &Schema, answers: &Answers) -> Result<Draft> {
    let before = replay(finder.shop, set).await?;
    let mine = |object: &Object| object.origin.scope == finder.origin.scope;
    let declared = |name: &str| {
        schema.tables.iter().any(|t| t.name == name) || schema.materialized_views.iter().any(|v| v.name == name)
    };
    conflicts(schema, &before, finder.origin.scope.as_deref())?;

    let mut goal = State::default();
    let mut left_alone = Vec::new();
    for (name, object) in before.0.iter().filter(|(name, _)| !declared(name)) {
        let is_gone = object.origin.generated || answers.dropped.contains(name) || answers.renamed.contains_key(name);
        if !(mine(object) && is_gone) {
            goal.0.insert(name.clone(), object.clone());
            left_alone.extend(mine(object).then_some(name.as_str()));
        }
    }
    let goal = declare(finder, schema, &goal).await?;

    let mut draft = Draft {
        format: FORMAT,
        name: String::new(),
        steps: Vec::new(),
        questions: Vec::new(),
        notes: Vec::new(),
        contents: String::new(),
    };
    if !left_alone.is_empty() {
        let names = left_alone.join(", ");
        draft.notes.push(format!("Not in the schema, and left alone because the files were written by hand: {names}"));
    }
    let renames = match renames(finder, &before, &goal, answers)? {
        Ok(renames) => renames,
        Err(questions) => return Ok(Draft { questions, ..draft }),
    };
    if finder.missing(&before, &goal)?.is_none() {
        return Ok(draft);
    }
    let (up, after) = finder.way(&before, &renames, &goal).await?;
    let down = match finder.way(&after, &renames.back(), &before).await {
        Ok((down, _)) => Ok(down),
        Err(Error::Refused(refusals)) => Err(refusals.iter().map(|r| r.reason.clone()).collect::<Vec<_>>().join("; ")),
        Err(error) => return Err(error),
    };
    if let Err(reason) = &down {
        draft.notes.push(format!("The file has no way back: {reason}"));
    }
    draft.name = name(&up);
    draft.contents = contents(&requires(&up, &after, finder), &up, down.as_deref());
    draft.steps = up.into_iter().map(DraftStep::from).collect();
    Ok(draft)
}

/// Run every file in a throwaway database.
async fn replay(shop: &Workshop<'_>, set: &Set) -> Result<State> {
    let mut scratch = shop.database().await?;
    for migration in &set.migrations {
        let file = migration.file.display();
        let text =
            std::fs::read_to_string(&migration.file).map_err(|e| Error::Config(format!("cannot read {file}: {e}")))?;
        let origin = Origin {
            scope: migration.scope.clone(),
            generated: text.starts_with(HEADER),
            migration: migration.id.clone(),
        };
        for step in &migration.up {
            scratch.run(step, &origin).await.map_err(|error| {
                let reason = match (&error, refused(&error)) {
                    (_, Some((_, message))) => scratch.plain(message),
                    (Error::Refused(refusals), _) if refusals.len() == 1 => refusals[0].reason.clone(),
                    _ => return error,
                };
                Refusal::new("replay", format!("{file}, line {}, does not run in an empty database: {reason}", step.line))
                    .with_fix("If your servers ran it, this one lacks something they have, such as a function or a storage policy")
                    .into()
            })?;
        }
    }
    // Not every dictionary finds its table: some project may have dropped it long ago.
    while let Some((name, _)) = scratch.starved().await? {
        scratch.give_up(&name);
    }
    scratch.state().await
}

/// What stands in the way of the declared schema, whatever it looks like.
fn conflicts(schema: &Schema, before: &State, scope: Option<&str>) -> Result<()> {
    let mut problems = Vec::new();
    let tables = schema.tables.iter().map(|t| (&t.name, true));
    for (name, is_table) in tables.chain(schema.materialized_views.iter().map(|v| (&v.name, false))) {
        let Some(object) = before.0.get(name) else { continue };
        if object.origin.scope.as_deref() != scope {
            let owner = object.origin.scope.as_deref().unwrap_or("another folder");
            let reason = format!("`{name}` belongs to the migrations of {owner}");
            problems.push(Refusal::new("schema", reason).with_fix("Declare it there, or give this one another name"));
        } else if is_table != object.is_table() || object.kept.outside {
            let what = match &object.kept.foreign {
                Some(engine) => format!("a table with the engine {engine}"),
                None if object.kept.outside => "a view that works with another database".to_owned(),
                None => "another kind of object".to_owned(),
            };
            let reason = format!("`{name}` is {what} in the files, and keephouse cannot compare it");
            problems.push(
                Refusal::new("schema", reason).with_fix("Leave it out of the schema and write its changes by hand"),
            );
        }
    }
    if problems.is_empty() { Ok(()) } else { Err(Error::Refused(problems)) }
}

/// Create the declared objects among those that stay, and read how the server spells them.
async fn declare(finder: &Finder<'_>, schema: &Schema, stays: &State) -> Result<State> {
    let mut scratch = finder.shop.database().await?;
    let tables: Vec<_> = schema.tables.iter().map(|table| (&table.name, table.create())).collect();
    let views: Vec<_> = schema.materialized_views.iter().map(|view| (&view.name, view.create())).collect();
    for (mut mine, are_views) in [(tables.clone(), false), (views.clone(), true)] {
        // Each may need any other one, whatever their order in the JSON is.
        loop {
            let others = stays.0.iter().filter(|(_, object)| object.view().is_some() == are_views);
            let waits = scratch.add(others.collect(), are_views).await?;
            let count = mine.len();
            let mut left = Vec::new();
            let mut first = None;
            for (name, sql) in mine {
                if let Some(refusal) = create(&mut scratch, finder, name, &sql).await? {
                    first.get_or_insert(refusal);
                    left.push((name, sql));
                }
            }
            match first {
                _ if left.len() < count => mine = left,
                Some(refusal) => return Err(refusal.into()),
                None => {
                    broken(waits)?;
                    break;
                }
            }
        }
    }
    broken(scratch.starved().await?)?;
    let mut state = scratch.state().await?;
    // A plain view that stands for a materialized one works without the table that it fills.
    let lost =
        stays.0.iter().find_map(|(name, o)| Some((name, o.kept.to.as_ref().filter(|to| !state.0.contains_key(*to))?)));
    broken(lost.map(|(name, to)| (name.clone(), format!("it fills `{to}`"))))?;
    for (name, sql) in tables.into_iter().chain(views) {
        if let Some(object) = state.0.get_mut(name) {
            if secrets::hides(&object.text) {
                return Err(hidden(name));
            }
            object.written = Some(sql);
        }
    }
    Ok(state)
}

fn broken(found: Option<(String, String)>) -> Result<()> {
    let Some((name, message)) = found else { return Ok(()) };
    Err(Refusal::new("breaks", format!("`{name}` is not in the schema, and would no longer work: {message}"))
        .with_fix("Change it in a migration written by hand first, or keep what it needs in the schema")
        .into())
}

/// Returns what the server says against it. It may lack an object that comes later.
async fn create(scratch: &mut Scratch<'_>, finder: &Finder<'_>, name: &str, sql: &str) -> Result<Option<Refusal>> {
    let refusal = |reason: String| Refusal::new("schema", format!("`{name}`: {reason}"));
    let step = Step::read(sql, 0).map_err(refusal)?;
    if let Err(error) = scratch.run(&step, &finder.origin).await {
        return match refused(&error) {
            Some((_, message)) => Ok(Some(refusal(scratch.plain(message)))),
            None => Err(error),
        };
    }
    match scratch.kept(name) {
        Some(Kept { foreign: Some(engine), .. }) => {
            Err(refusal(format!("keephouse cannot compare tables with the engine {engine}; write it by hand")).into())
        }
        Some(Kept { outside: true, .. }) => {
            Err(refusal("the view works with another database; write it by hand".into()).into())
        }
        _ => Ok(None),
    }
}

/// Match what is gone with what is new, by the answers and never by a guess.
fn renames(
    finder: &Finder<'_>,
    before: &State,
    goal: &State,
    answers: &Answers,
) -> Result<std::result::Result<Renames, Vec<Question>>> {
    let mut found = Renames::default();
    let mut questions = Vec::new();
    for is_kind in [|o: &Object| o.is_table(), |o: &Object| o.kept.to.is_some()] {
        let only = |state: &State, other: &State| -> Vec<String> {
            let is_gone = |(name, o): &(&String, &Object)| is_kind(o) && !other.0.contains_key(*name);
            state.0.iter().filter(is_gone).map(|(name, _)| name.clone()).collect()
        };
        found.tables.append(&mut pair(&only(before, goal), only(goal, before), "", answers, &mut questions)?);
    }

    for (name, wanted) in goal.0.iter().filter(|(_, o)| o.is_table() && o.written.is_some()) {
        let old = found.tables.iter().find(|(_, new)| *new == name).map_or(name, |(old, _)| old);
        let Some(there) = before.0.get(old) else { continue };
        let (now, goal) = (there.shape(old, finder.live)?, wanted.shape(name, finder.live)?);
        let only = |a: &shape::Shape, b: &shape::Shape| -> Vec<String> {
            a.columns
                .iter()
                .map(|c| &c.name)
                .filter(|name| !b.columns.iter().any(|c| c.name == **name))
                .cloned()
                .collect()
        };
        let (gone, new) = (only(&now, &goal), only(&goal, &now));
        let columns = pair(&gone, new, &format!("{old}."), answers, &mut questions)?;
        if !columns.is_empty() {
            found.columns.insert(name.clone(), columns);
        }
    }
    let idle = idle(finder, before, goal, answers, &found, !questions.is_empty())?;
    if !idle.is_empty() {
        return Err(Error::Refused(idle));
    }
    Ok(if questions.is_empty() { Ok(found) } else { Err(questions) })
}

fn pair(
    gone: &[String],
    mut new: Vec<String>,
    prefix: &str,
    answers: &Answers,
    questions: &mut Vec<Question>,
) -> Result<BTreeMap<String, String>> {
    let mut found = BTreeMap::new();
    for old in gone {
        let Some(name) = answers.renamed.get(&format!("{prefix}{old}")) else { continue };
        let Some(at) = new.iter().position(|n| n == name) else {
            let reason = format!("`{prefix}{old}` cannot be renamed to `{name}`: the schema has no new `{name}` there");
            return Err(Refusal::new("rename", reason).into());
        };
        found.insert(old.clone(), new.remove(at));
    }
    for old in gone.iter().filter(|old| !found.contains_key(*old)) {
        let key = format!("{prefix}{old}");
        if !new.is_empty() && !answers.dropped.contains(&key) {
            questions.push(Question { gone: key, candidates: new.clone() });
        }
    }
    Ok(found)
}

/// The answers that change nothing. Somebody meant something by them, so none is passed over in silence.
fn idle(
    finder: &Finder<'_>,
    before: &State,
    goal: &State,
    answers: &Answers,
    found: &Renames,
    is_open: bool,
) -> Result<Vec<Refusal>> {
    let columns = |state: &State, table: &str| -> Result<Option<Vec<String>>> {
        let Some(object) = state.0.get(table).filter(|object| object.is_table()) else { return Ok(None) };
        Ok(Some(object.shape(table, finder.live)?.columns.into_iter().map(|c| c.name).collect()))
    };
    let mut idle = Vec::new();
    let keys = answers.renamed.keys().map(|key| (key, true)).chain(answers.dropped.iter().map(|key| (key, false)));
    for (key, renamed) in keys {
        let word = if renamed { "renamed" } else { "dropped" };
        let mut refuse = |reason: &str, fix: &str| {
            let reason = format!("`{key}` cannot be {word}: {reason}");
            idle.push(Refusal::new(if renamed { "rename" } else { "drop" }, reason).with_fix(fix));
        };
        let still = "it is still in the schema";
        let twice = "If something else takes its name, that is for a second migration: leave the new one out, run `kh \
                     migrate make`, then put it in and run it again";
        if before.0.contains_key(key) {
            if let Some(stays) = goal.0.get(key) {
                match stays.written {
                    Some(_) => refuse(still, twice),
                    None => refuse("it belongs to the migrations of another folder", "Leave this answer out"),
                }
            } else if renamed && !found.tables.contains_key(key) && !is_open {
                refuse("only tables, their columns and materialized views have a new name", "Write it by hand");
            }
            continue;
        }
        // A name may hold a dot itself.
        let mut parts = key.match_indices('.').map(|(at, _)| (&key[..at], &key[at + 1..]));
        let table = parts.find(|(table, _)| before.0.contains_key(*table));
        let there =
            table.map(|(table, column)| Ok::<_, Error>((table, column, columns(before, table)?))).transpose()?;
        let Some((table, column, _)) =
            there.filter(|(_, column, all)| all.as_ref().is_some_and(|all| all.iter().any(|c| c == column)))
        else {
            refuse("the migrations have nothing of that name", "Check the spelling. A table is named as it was before");
            continue;
        };
        let new = found.tables.get(table).map_or(table, String::as_str);
        match columns(goal, new)? {
            Some(all)
                if all.iter().any(|c| c == column)
                    && !found.columns.get(new).is_some_and(|c| c.contains_key(column)) =>
            {
                refuse(still, twice);
            }
            None if renamed && !is_open => refuse("its table goes too", "Leave this answer out"),
            _ => {}
        }
    }
    Ok(idle)
}

/// Migrations of other scopes that created what the new objects use.
fn requires(up: &[Done], after: &State, finder: &Finder<'_>) -> BTreeSet<String> {
    let touched = up.iter().filter_map(|done| after.0.get(&done.step.action.object()?.name));
    let touched: Vec<&Object> = touched.collect();
    let others = after.0.iter().filter(|(_, o)| o.origin.scope != finder.origin.scope);
    others
        .filter(|(name, _)| touched.iter().any(|t| t.uses(name, finder.live)))
        .map(|(_, o)| o.origin.migration.clone())
        .collect()
}

fn name(up: &[Done]) -> String {
    let mut steps = up.iter().filter_map(|done| Some((&done.step.title, &done.step.action.object()?.name)));
    let Some((title, object)) = steps.next() else { return String::new() };
    let word = title.split(' ').next().unwrap_or_default();
    let verb = if ["create", "drop", "rename"].contains(&word) { word } else { "change" };
    let more = if steps.any(|(_, other)| other != object) { "_and_more" } else { "" };
    let plain = |c: char| if c.is_ascii_alphanumeric() { c.to_ascii_lowercase() } else { '_' };
    format!("{verb}_{}{more}", object.chars().map(plain).collect::<String>())
}

fn contents(requires: &BTreeSet<String>, up: &[Done], down: Result<&[Done], &String>) -> String {
    let mut text = format!("{HEADER}\n");
    if !requires.is_empty() {
        let names: Vec<&str> = requires.iter().map(String::as_str).collect();
        text.push_str(&format!("-- requires: {}\n", names.join(", ")));
    }
    write(&mut text, up);
    match down {
        Ok(steps) => {
            text.push_str("\n-- down\n");
            write(&mut text, steps);
        }
        Err(reason) => text.push_str(&format!("\n{}", comment(&format!("Nothing undoes this file: {reason}")))),
    }
    text
}

fn write(text: &mut String, steps: &[Done]) {
    for done in steps {
        text.push('\n');
        text.extend(done.notes.iter().map(|note| comment(note)));
        text.push_str(if done.rebuilds() { "-- rebuild\n" } else { "" });
        text.push_str(&format!("{};\n", done.step.sql));
    }
}

/// On one line, whatever the server said: the next line would be part of the file.
fn comment(text: &str) -> String {
    format!("-- {}\n", text.replace(['\n', '\r'], " "))
}

impl Done {
    fn rebuilds(&self) -> bool {
        matches!(self.step.action, crate::action::Action::Rebuild { .. })
    }
}

impl From<Done> for DraftStep {
    fn from(done: Done) -> Self {
        let rebuild = done.rebuilds();
        Self { title: done.step.title, sql: done.step.sql, rebuild, destroys: done.destroys, notes: done.notes }
    }
}
