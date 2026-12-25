//! Finds the statements that lead from one state to another, by doing them.
//!
//! Every statement runs in a throwaway database as it will stand in the file. So the server has the
//! say on what an ALTER can do, and a file is only written if its statements lead to the goal.

use std::collections::BTreeMap;

use keephouse_core::sql::ident;
use keephouse_core::text::brief;
use keephouse_core::{Error, Refusal, Result};

use super::change::{Change, Reshape, needs_rebuild, reshape};
use super::schema::create_view;
use super::scratch::{HERE, Object, Origin, Scratch, State, Workshop, hidden, refused};
use super::secrets::hides;
use super::shape::{Shape, View, same};
use super::text::moved;
use crate::action::Action;
use crate::files::Step;
use crate::rebuild;

/// What the user says is the same thing under a new name: old and new.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct Renames {
    /// Materialized views too.
    pub tables: BTreeMap<String, String>,
    /// By the new name of the table.
    pub columns: BTreeMap<String, BTreeMap<String, String>>,
}

/// A statement that has run in the throwaway database.
#[derive(Debug, Clone)]
pub(super) struct Done {
    pub step: Step,
    pub notes: Vec<String>,
    pub destroys: bool,
}

pub(super) struct Finder<'a> {
    pub shop: &'a Workshop<'a>,
    /// The database that the migrations work on.
    pub live: &'a str,
    pub origin: Origin,
}

/// A table that is copied, because no ALTER can do it.
struct Rebuild<'o> {
    name: &'o str,
    wanted: &'o Object,
    there: Shape,
    shape: Shape,
    why: String,
}

struct Route<'a> {
    work: Scratch<'a>,
    done: Vec<Done>,
    origin: &'a Origin,
}

impl Renames {
    pub fn back(&self) -> Self {
        let turn = |names: &BTreeMap<String, String>| names.iter().map(|(a, b)| (b.clone(), a.clone())).collect();
        let tables: BTreeMap<String, String> = turn(&self.tables);
        let columns =
            self.columns.iter().map(|(table, names)| (tables.get(table).unwrap_or(table).clone(), turn(names)));
        Self { columns: columns.collect(), tables }
    }
}

impl<'a> Route<'a> {
    async fn run(&mut self, change: Change) -> Result<()> {
        let step = read(&change)?;
        self.finish(step, change).await
    }

    async fn rebuild(&mut self, table: &str, change: Change) -> Result<()> {
        let mut step = read(&change)?;
        // Hosts and disks are for the plan on the real cluster.
        if let Some(refusal) = rebuild::engine_refusal(&step.sql) {
            return Err(cannot(table, &refusal.reason));
        }
        if let Action::Create { name, .. } = step.action {
            step.action = Action::Rebuild { table: name };
        }
        step.title = format!("rebuild table {table}");
        self.finish(step, change).await
    }

    async fn finish(&mut self, step: Step, change: Change) -> Result<()> {
        self.work.run(&step, self.origin).await?;
        let destroys = change.destroys || step.destroys;
        self.done.push(Done { step, notes: change.notes, destroys });
        Ok(())
    }
}

/// The statement as it goes to the file, without the name of the throwaway database.
fn read(change: &Change) -> Result<Step> {
    let sql = moved(&change.sql, HERE, None);
    // It may hold a key, so the message does not show it.
    let step = Step::read(&sql, 0).map_err(|e| {
        Error::Other(format!("keephouse would have written a statement that it cannot read: {e}").into())
    })?;
    if hides(&sql) {
        return Err(hidden(step.action.object().map_or("the schema", |object| &object.name)));
    }
    Ok(step)
}

/// Codes with which the server says that an ALTER cannot do this, or not on this table. A rebuild may.
const NO_ALTER: [i32; 11] = [36, 43, 44, 47, 48, 53, 70, 80, 344, 472, 524];

impl<'a> Finder<'a> {
    /// The statements, and what is there after them.
    pub async fn way(&'a self, before: &State, renames: &Renames, goal: &State) -> Result<(Vec<Done>, State)> {
        let mut rebuild = BTreeMap::new();
        loop {
            let work = self.shop.with(before).await?;
            let mut route = Route { work, done: Vec::new(), origin: &self.origin };
            let answer = self.attempt(&mut route, renames, goal, &rebuild).await;
            let answer = answer.map_err(|error| {
                if refused(&error).is_none() {
                    return error;
                }
                by_hand(format!("the server refuses what keephouse would write: {}", self.why(&route, &error)))
            });
            let Some((table, why)) = answer? else {
                let after = route.work.state().await?;
                return match self.missing(&after, goal)? {
                    None => Ok((route.done, after)),
                    Some(left) => Err(Error::Other(
                        format!("keephouse found no statements that lead to the declared schema: {left}").into(),
                    )),
                };
            };
            if rebuild.insert(table.clone(), why.clone()).is_some() {
                return Err(cannot(&table, &why));
            }
        }
    }

    /// The first thing that is not as it should be.
    pub fn missing(&self, now: &State, goal: &State) -> Result<Option<String>> {
        if let Some(name) = now.0.keys().find(|name| !goal.0.contains_key(*name)) {
            return Ok(Some(format!("`{name}` is still there")));
        }
        for (name, wanted) in &goal.0 {
            let Some(there) = now.0.get(name) else { return Ok(Some(format!("`{name}` is missing"))) };
            let differs = match (there.view(), wanted.view()) {
                (Some(a), Some(b)) => !a.is(&b),
                (None, None) if !there.is_table() || !wanted.is_table() => !same(&there.text, &wanted.text),
                (None, None) => {
                    let (a, b) = (there.shape(name, self.live)?, wanted.shape(name, self.live)?);
                    needs_rebuild(&a, &b).is_some() || !reshape(name, &a, &b).is_empty()
                }
                _ => true,
            };
            if differs {
                return Ok(Some(format!("`{name}` differs")));
            }
        }
        Ok(None)
    }

    /// Returns a table that the server will not alter, and why.
    async fn attempt(
        &self,
        route: &mut Route<'_>,
        renames: &Renames,
        goal: &State,
        rebuild: &BTreeMap<String, String>,
    ) -> Result<Option<(String, String)>> {
        let start = route.work.state().await?;
        let goes = |name: &String| !goal.0.contains_key(name) && !renames.tables.contains_key(name);
        for (name, _) in self.sorted(start.0.iter().filter(|(name, o)| o.view().is_some() && goes(name)), true) {
            route.run(Change::new(format!("DROP VIEW {}", ident(name)))).await?;
        }
        self.rename(route, &start, renames).await?;

        let now = route.work.state().await?;
        let mut same_tables = Vec::new();
        for (name, wanted) in self.sorted(goal.0.iter().filter(|(_, o)| o.view().is_none()), false) {
            match now.0.get(name) {
                Some(there) if there.is_table() && wanted.is_table() => {
                    let shapes = (there.shape(name, self.live)?, wanted.shape(name, self.live)?);
                    same_tables.push((name, wanted, shapes));
                }
                Some(_) => {}
                None => route.run(Change::new(self.create(wanted, name)?)).await?,
            }
        }
        // A table that reads others gets a new column after them, and loses one before them.
        same_tables.sort_by_key(|(_, _, (shape, _))| !shape.holds_rows());

        let mut last = Vec::new();
        let mut rebuilds = Vec::new();
        for (name, wanted, (there, shape)) in same_tables {
            let why = rebuild.get(name).cloned().or_else(|| needs_rebuild(&there, &shape));
            if let Some(why) = why {
                rebuilds.push(self.prepared(route, name, wanted, (there, shape), why, goal).await?);
                continue;
            }
            let Reshape { first, last: later } = reshape(name, &there, &shape);
            if let Some(why) = self.all(route, first).await? {
                return Ok(Some((name.clone(), why)));
            }
            last.insert(0, (name, later, there.loses_columns(&shape)));
        }

        self.views(route, &now, goal).await?;

        // Rows wait with the columns that they had. So whatever sends them on is replaced before the tables
        // behind it lose any.
        let (copied, replaced): (Vec<_>, Vec<_>) = rebuilds.into_iter().partition(|r| r.there.is_copied_to(&r.shape));
        let mut others = route.work.state().await?;
        for rebuild in replaced {
            // What waits in the new one has the new columns.
            others.0.remove(rebuild.name);
            self.rebuild(route, rebuild, Vec::new()).await?;
        }
        for (name, mut changes, loses) in last {
            if let Some(first) = changes.first_mut().filter(|_| loses) {
                first.notes.extend(self.unfit(&others, name)?);
            }
            if let Some(why) = self.all(route, changes).await? {
                return Ok(Some((name.clone(), why)));
            }
        }
        for rebuild in copied {
            let unfit = if rebuild.there.loses_columns(&rebuild.shape) {
                self.unfit(&others, rebuild.name)?
            } else {
                Vec::new()
            };
            self.rebuild(route, rebuild, unfit).await?;
        }
        for (name, object) in self.sorted(now.0.iter().filter(|(name, o)| o.view().is_none() && goes(name)), true) {
            let word = if object.kept.dictionary { "DICTIONARY" } else { "TABLE" };
            let mut change = Change::new(format!("DROP {word} {}", ident(name)));
            if object.is_table() {
                let shape = object.shape(name, self.live)?;
                if shape.holds_rows() {
                    change = change.deletes("every row of the table");
                } else if shape.sends() {
                    change = change.strands(name);
                }
            }
            route.run(change).await?;
        }
        Ok(None)
    }

    /// In an order in which they can be created: each after those that it uses. Or, to drop them, before.
    fn sorted<'o>(
        &self,
        objects: impl Iterator<Item = (&'o String, &'o Object)>,
        drop: bool,
    ) -> Vec<(&'o String, &'o Object)> {
        let mut objects: Vec<_> = objects.collect();
        let mut sorted = Vec::new();
        while !objects.is_empty() {
            let is_free = |(name, object): &(&String, &Object)| {
                !objects.iter().any(|(other, its)| {
                    other != name && if drop { its.uses(name, self.live) } else { object.uses(other, self.live) }
                })
            };
            let next = objects.iter().position(is_free).unwrap_or(0);
            sorted.push(objects.remove(next));
        }
        sorted
    }

    /// For a table that loses a name or a column: rows that wait in others for it still have the old ones.
    fn unfit(&self, now: &State, table: &str) -> Result<Vec<String>> {
        let mut notes = Vec::new();
        let others = now.0.iter().filter(|(name, o)| *name != table && o.is_table() && o.uses(table, self.live));
        for (name, object) in others {
            if object.shape(name, self.live)?.sends() {
                let name = ident(name);
                notes.push(format!(
                    "Rows that still wait in {name} do not fit any more after this. Send them first, on every host:"
                ));
                notes.push(format!("    SYSTEM FLUSH DISTRIBUTED {name};"));
            }
        }
        Ok(notes)
    }

    /// Run them all, or return why no ALTER can do one.
    async fn all(&self, route: &mut Route<'_>, changes: impl IntoIterator<Item = Change>) -> Result<Option<String>> {
        for change in changes {
            match route.run(change).await {
                Err(error) if refused(&error).is_some_and(|(code, _)| NO_ALTER.contains(&code)) => {
                    return Ok(Some(self.why(route, &error)));
                }
                other => other?,
            }
        }
        Ok(None)
    }

    /// Bring the columns of a table to where a rebuild can begin. The views are changed before the
    /// rebuild, so they can use the new ones.
    async fn prepared<'o>(
        &self,
        route: &mut Route<'_>,
        name: &'o str,
        wanted: &'o Object,
        (there, shape): (Shape, Shape),
        why: String,
        goal: &State,
    ) -> Result<Rebuild<'o>> {
        let is_read = goal.0.values().any(|object| object.view().is_some() && object.uses(name, self.live));
        if there.is_copied_to(&shape) || is_read {
            let changes = reshape(name, &there, &there.before_copy(&shape));
            if let Some(reason) = self.all(route, changes.first).await? {
                return Err(cannot(name, &format!("{why}, and before that: {reason}")));
            }
        }
        Ok(Rebuild { name, wanted, there, shape, why })
    }

    async fn rename(&self, route: &mut Route<'_>, start: &State, renames: &Renames) -> Result<()> {
        // What happens to an insert while a view still uses the old name.
        let warned = |mut change: Change, table: &str, column: bool| -> Result<Change> {
            change.notes.extend(self.unfit(start, table)?);
            for (name, view) in
                start.0.iter().filter(|(_, o)| o.uses(table, self.live)).filter_map(|(n, o)| Some((n, o.view()?)))
            {
                change.notes.push(if column || view.to.as_deref() == Some(table) {
                    format!("Inserts fail from here until {name} is changed below.")
                } else {
                    format!("New rows do not get to {name} from here until it is changed below.")
                });
            }
            Ok(change)
        };
        let old_name =
            |table: &String| renames.tables.iter().find(|(_, new)| *new == table).map_or(table, |(old, _)| old).clone();
        for (old, new) in &renames.tables {
            let change = Change::new(format!("RENAME TABLE {} TO {}", ident(old), ident(new)));
            let answer = route.run(warned(change, old, false)?).await;
            answer.map_err(|e| self.no_rename(route, old, e))?;
        }
        // The one that sends rows first: they wait until the others have the new names too.
        let mut tables = Vec::new();
        for (table, columns) in &renames.columns {
            let old = old_name(table);
            let sends = match start.0.get(&old) {
                Some(object) => object.shape(&old, self.live)?.sends(),
                None => false,
            };
            tables.push((!sends, table, columns, old));
        }
        tables.sort_by_key(|(is_last, ..)| *is_last);
        for (_, table, columns, old) in tables {
            let commands: Vec<String> =
                columns.iter().map(|(a, b)| format!("RENAME COLUMN {} TO {}", ident(a), ident(b))).collect();
            let change = Change::new(format!("ALTER TABLE {} {}", ident(table), commands.join(", ")));
            let answer = route.run(warned(change, &old, true)?).await;
            let names = columns.keys().map(|c| format!("{table}.{c}")).collect::<Vec<_>>().join(", ");
            answer.map_err(|e| self.no_rename(route, &names, e))?;
        }
        Ok(())
    }

    async fn views(&self, route: &mut Route<'_>, now: &State, goal: &State) -> Result<()> {
        let sorted = self.sorted(goal.0.iter().filter(|(_, o)| o.view().is_some()), false);
        let mut wanted: Vec<(&String, &Object, View)> =
            sorted.into_iter().filter_map(|(name, o)| Some((name, o, o.view()?))).collect();
        wanted.retain(|(name, _, view)| !now.0.get(*name).and_then(Object::view).is_some_and(|v| v.is(view)));
        for (name, object, view) in wanted {
            let there = now.0.get(name).and_then(Object::view);
            if there.as_ref().is_some_and(|there| there.to == view.to) {
                let change = format!("ALTER TABLE {} MODIFY QUERY\n{}", ident(name), view.query);
                route.run(Change::new(change)).await?;
                continue;
            }
            let create = Change::new(self.create(object, name)?);
            if there.is_none() {
                route.run(create).await?;
                continue;
            }
            if let Some(clause) = now.0.get(name).and_then(|there| there.kept.rest.first()) {
                return Err(cannot(name, &format!("it has a clause that the schema cannot hold: {clause}")));
            }
            let drop = Change::new(format!("DROP VIEW {}", ident(name)));
            let note = "Rows that arrive between these two statements do not get to the view's table.";
            route.run(drop.note(note)).await?;
            route.run(create).await?;
        }
        Ok(())
    }

    async fn rebuild(&self, route: &mut Route<'_>, rebuild: Rebuild<'_>, notes: Vec<String>) -> Result<()> {
        let Rebuild { name, wanted, there, shape, why } = rebuild;
        if !there.rest.is_empty() {
            let rest = self.shop.shown(&there.rest.join(", "));
            return Err(cannot(name, &format!("{why}, and the schema cannot hold all of the table: {rest}")));
        }
        if !there.is_copied_to(&shape) {
            if there.holds_rows() || shape.holds_rows() {
                return Err(cannot(name, &why));
            }
            let create = Change::new(self.create(wanted, name)?.replacen("CREATE", "CREATE OR REPLACE", 1));
            if there.sends() {
                return route.run(create.strands(name)).await;
            }
            return route.run(create.note("This table holds no rows of its own.")).await;
        }
        let copied = there.after_copy(&shape);
        let mut change = Change::new(String::new()).merges(&there, &shape).loses(name, &there, &copied);
        let copies = if change.destroys { "A rebuild copies the rows." } else { "A rebuild copies every row." };
        change.notes.insert(0, format!("No ALTER can do this: {why}. {copies}"));
        change.notes.extend(notes);
        if let (Some(key), None) = (&there.primary_key, &shape.primary_key) {
            let key = self.shop.shown(key);
            change = change
                .note(format!("The primary key was {key}. Without `primary_key` in the schema it is the sorting key."));
        }
        // The old table stays for a while, so the new one cannot have the same path.
        let is_fixed = |path: &String| !path.contains("{uuid}") && !path.contains("{table}");
        let same_path = shape.path.as_ref().is_some_and(is_fixed) && shape.path == there.path;
        if same_path {
            change = change.note("The old table keeps its path in Keeper. The new one gets the server's default path.");
        }
        if let Some(reason) = self.no_copy(route, name, &there, &copied).await? {
            return Err(cannot(name, &format!("{why}, and a rebuild cannot copy the rows: {reason}")));
        }
        change.sql = match &wanted.written {
            Some(written) if copied == shape && !same_path => written.clone(),
            _ => copied.create(name, !same_path),
        };
        route.rebuild(name, change).await?;
        let Reshape { first, last } = reshape(name, &copied, &shape);
        match self.all(route, first.into_iter().chain(last)).await? {
            None => Ok(()),
            Some(reason) => Err(cannot(name, &reason)),
        }
    }

    /// Why the rows of the first shape cannot become rows of the second one. The rebuild finds out when it
    /// is half done, so this asks the server for the same conversions while the table is empty.
    async fn no_copy(&self, route: &Route<'_>, name: &str, there: &Shape, copied: &Shape) -> Result<Option<String>> {
        let last = |kind: &str| ["anyLast", "last_value"].iter().any(|function| kind.contains(function));
        if let Some(column) = copied.columns.iter().find(|c| !copied.keeps_rows() && last(&c.kind)) {
            let reason =
                format!("{} keeps the value that came last, and it does not keep that order", ident(&column.name));
            return Ok(Some(reason));
        }
        for conversion in there.conversions(copied) {
            if let Some(reason) = route.work.no_value(&conversion, name).await? {
                return Ok(Some(reason));
            }
        }
        Ok(None)
    }

    /// The statement that creates it, for a file.
    fn create(&self, object: &Object, name: &str) -> Result<String> {
        if let Some(written) = &object.written {
            return Ok(written.clone());
        }
        match object.view() {
            Some(View { to: Some(to), query }) if object.kept.rest.is_empty() => Ok(create_view(name, &to, &query)),
            None if object.is_table() => {
                let shape = object.shape(name, self.live)?;
                if shape.rest.is_empty() {
                    return Ok(shape.create(name, true));
                }
                let rest = self.shop.shown(&shape.rest.join(", "));
                Err(cannot(name, &format!("the schema cannot hold {rest}")))
            }
            _ => Err(cannot(name, "the schema cannot hold objects of this kind")),
        }
    }

    fn why(&self, route: &Route<'_>, error: &Error) -> String {
        refused(error).map_or_else(|| brief(error), |(_, message)| route.work.plain(message))
    }

    fn no_rename(&self, route: &Route<'_>, what: &str, error: Error) -> Error {
        if refused(&error).is_none() {
            return error;
        }
        Refusal::new("rename", format!("the server does not rename {what}: {}", self.why(route, &error)))
            .with_fix("Keep the old name, or say that the old one is dropped and its values are lost")
            .into()
    }
}

fn cannot(name: &str, why: &str) -> Error {
    by_hand(format!("keephouse cannot write the change of `{name}`: {why}"))
}

fn by_hand(reason: String) -> Error {
    Refusal::new("by-hand", reason).with_fix("Write this migration by hand, then run `kh migrate make` again").into()
}

impl Object {
    pub fn is_table(&self) -> bool {
        self.view().is_none() && !self.kept.dictionary && self.kept.foreign.is_none()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renames_back() {
        let map = |pairs: &[(&str, &str)]| -> BTreeMap<String, String> {
            pairs.iter().map(|(a, b)| ((*a).to_owned(), (*b).to_owned())).collect()
        };
        let there = Renames {
            tables: map(&[("old", "new")]),
            columns: [("new".to_owned(), map(&[("a", "b")])), ("same".to_owned(), map(&[("c", "d")]))].into(),
        };
        let back = Renames {
            tables: map(&[("new", "old")]),
            columns: [("old".to_owned(), map(&[("b", "a")])), ("same".to_owned(), map(&[("d", "c")]))].into(),
        };
        assert_eq!(there.back(), back);
        assert_eq!(back.back(), there);
    }
}
