//! Databases that are thrown away. A server is the only one who knows how it spells a type or an
//! expression and which changes it accepts, so the files and the declared schema both go through one.
//!
//! Nothing here may touch a live table. Every statement is moved to the throwaway database first, and
//! a materialized view that would still read or fill a table elsewhere is created as a plain view,
//! because a real one would take part in every insert there.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};

use keephouse_core::sql::{Query, ident, literal};
use keephouse_core::text::brief;
use keephouse_core::{Error, Refusal, Result};
use keephouse_sql::{AlterKind, Kind, Name as Plain, Object as Class, TokenKind, Tokens, split};
use serde::Deserialize;

use super::secrets::{Secrets, hides, restored};
use super::shape::{Shape, View};
use super::text::{dictionaries, edited, moved, says, skip, tables};
use crate::action::{Action, Name, Thing};
use crate::cluster::{Cluster, OLDEST};
use crate::files::Step;

/// Stands for the throwaway database in the texts of a [`State`].
pub(super) const HERE: &str = "keephouse_make";
/// Holds a query for as long as it takes the server to read it.
const QUERY: &str = "keephouse_query";

/// Makes the databases, all on one server.
pub(super) struct Workshop<'a> {
    cluster: &'a Cluster,
    prefix: String,
    count: AtomicUsize,
    clusters: Vec<String>,
    /// Settings that let a server take back what it once accepted.
    lenient: Vec<String>,
    secrets: Secrets,
}

pub(super) struct Scratch<'a> {
    shop: &'a Workshop<'a>,
    database: String,
    objects: BTreeMap<String, (Kept, Origin)>,
    /// What was dropped: whether `migrate make` had made it, and the migration that dropped it.
    gone: BTreeMap<String, (bool, String)>,
    /// The statements are those of a draft. They have to work on a live database, so the server also looks
    /// at what depends on a table, and gets those that only fill new columns.
    strict: bool,
}

/// The objects of a database.
#[derive(Debug, Clone, Default)]
pub(super) struct State(pub BTreeMap<String, Object>);

#[derive(Debug, Clone)]
pub(super) struct Object {
    /// As the server spells it.
    pub text: String,
    pub kept: Kept,
    pub origin: Origin,
    /// The CREATE statement in the words of the declared schema.
    pub written: Option<String>,
}

/// What a file says and the throwaway object cannot have.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct Kept {
    replicated: bool,
    /// The path in Keeper and the replica's name, as written.
    path: Option<String>,
    /// Of a Distributed table.
    cluster: Option<String>,
    pub dictionary: bool,
    /// An engine that works with something outside this server, or outside keephouse's knowledge.
    pub foreign: Option<String>,
    /// The table that a materialized view fills.
    pub to: Option<String>,
    /// It is a materialized view, but a plain one stands for it here.
    stands: bool,
    /// It works with tables of another database.
    pub outside: bool,
    /// The query of a view, for when the server hides a part of it.
    query: Option<String>,
    /// What a dictionary asks this server for.
    reads: Option<String>,
    /// Clauses of a view that are left out here, such as REFRESH.
    pub rest: Vec<String>,
}

/// Where an object comes from.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct Origin {
    pub scope: Option<String>,
    /// `migrate make` wrote the file that created it.
    pub generated: bool,
    /// The last migration that changed it.
    pub migration: String,
}

impl<'a> Workshop<'a> {
    pub async fn open(cluster: &'a Cluster) -> Result<Self> {
        #[derive(Deserialize)]
        struct Hello {
            version: String,
            now: u64,
            clusters: Vec<String>,
            lenient: Vec<String>,
        }
        let hello = Query::new(
            "SELECT version() AS version, toUnixTimestamp(now()) AS now, \
             (SELECT groupUniqArray(cluster) FROM system.clusters) AS clusters, \
             (SELECT groupArray(name) FROM system.settings WHERE name LIKE 'allow_suspicious_%' \
              OR (name LIKE 'allow_experimental_%' AND name LIKE '%type%') OR name LIKE 'enable_%_type') AS lenient",
        );
        let hello: Vec<Hello> = cluster.ask(&hello).await?.decode()?;
        let Some(Hello { version, now, clusters, lenient }) = hello.into_iter().next() else {
            return Err(Error::Other("the server says nothing about itself".into()));
        };
        let number = |part: Option<&str>| part.and_then(|p| p.parse::<u32>().ok());
        let mut parts = version.split('.');
        if !matches!((number(parts.next()), number(parts.next())), (Some(a), Some(b)) if (a, b) >= OLDEST) {
            let reason = format!("the server runs ClickHouse {version}");
            let fix = format!("Connect to one with {}.{} or newer; a local one is enough", OLDEST.0, OLDEST.1);
            return Err(Refusal::new("old-server", reason).with_fix(fix).into());
        }
        let id = uuid::Uuid::new_v4().simple().to_string();
        let prefix = format!("{HERE}_{now}_{}", &id[..8]);
        let secrets = Secrets::new();
        let this = Self { cluster, prefix, count: AtomicUsize::new(0), clusters, lenient, secrets };
        this.clean_up(now).await?;
        Ok(this)
    }

    /// Remove what earlier runs left behind when they were killed.
    async fn clean_up(&self, now: u64) -> Result<()> {
        #[derive(Deserialize)]
        struct Row {
            name: String,
        }
        let found = Query::new("SELECT name FROM system.databases WHERE startsWith(name, {start:String})")
            .param("start", format!("{HERE}_"));
        for Row { name } in self.cluster.ask(&found).await?.decode()? {
            if made_at(&name).is_some_and(|made| made + 3600 < now)
                && let Err(error) = self.drop(&name).await
            {
                tracing::warn!(database = name, error = brief(&error), "cannot remove an old throwaway database");
            }
        }
        Ok(())
    }

    async fn drop(&self, database: &str) -> Result<()> {
        let sql = format!("DROP DATABASE IF EXISTS {} SYNC", ident(database));
        // The order in which it drops the tables does not matter here.
        self.cluster.tell(&Query::new(sql).setting("check_table_dependencies", 0)).await
    }

    pub async fn database(&'a self) -> Result<Scratch<'a>> {
        let database = format!("{}_{}", self.prefix, self.count.fetch_add(1, Ordering::Relaxed));
        self.cluster.tell(&Query::new(format!("CREATE DATABASE {} ENGINE = Atomic", ident(&database)))).await?;
        Ok(Scratch { shop: self, database, objects: BTreeMap::new(), gone: BTreeMap::new(), strict: false })
    }

    /// For a message: without the keys in it.
    pub fn shown(&self, text: &str) -> String {
        self.secrets.unveil(&self.secrets.veil(text), false)
    }

    /// Drop every database.
    pub async fn close(self) -> Result<()> {
        for number in 0..self.count.load(Ordering::Relaxed) {
            self.drop(&format!("{}_{number}", self.prefix)).await?;
        }
        Ok(())
    }

    /// A new database with these objects, for the statements of a draft.
    pub async fn with(&'a self, state: &State) -> Result<Scratch<'a>> {
        let mut scratch = self.database().await?;
        match scratch.add(state.0.iter().collect(), false).await? {
            None => Ok(Scratch { strict: true, ..scratch }),
            Some((name, message)) => {
                Err(Error::Other(format!("the server does not take back its own text for `{name}`: {message}").into()))
            }
        }
    }
}

/// The time in the name of a throwaway database, as [`Workshop`] writes it. Any other name is not ours.
fn made_at(database: &str) -> Option<u64> {
    let digits = |text: &str| !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit());
    let mut parts = database.strip_prefix(HERE)?.strip_prefix('_')?.split('_');
    let (time, id, number) = (parts.next()?, parts.next()?, parts.next()?);
    let is_id = id.len() == 8 && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
    let is_ours = time.len() == 10 && digits(time) && is_id && digits(number) && parts.next().is_none();
    if is_ours { time.parse().ok() } else { None }
}

/// These say how the server is, not what it thinks of a statement: it is busy, full, stopping or without
/// something it works with, or the user may not do this.
const NO_VERDICT: [i32; 48] = [
    74, 75, 76, 95, 96, 159, 160, 164, 173, 201, 202, 203, 209, 210, 225, 236, 241, 242, 243, 252, 279, 285, 291, 294,
    319, 364, 394, 411, 425, 439, 473, 497, 499, 516, 517, 571, 586, 724, 725, 735, 745, 749, 777, 778, 999, 1000,
    1001, 1002,
];

/// What the server says against a statement. `None` if the same statement may work another time.
pub(super) fn refused(error: &Error) -> Option<(i32, &str)> {
    match error {
        Error::Sql { code: Some(code), message, .. } if !NO_VERDICT.contains(code) => Some((*code, message)),
        _ => None,
    }
}

pub(super) fn hidden(name: &str) -> Error {
    let reason = format!("the server hides a part of `{name}`, such as a key, and shows `[HIDDEN]` in its place");
    Refusal::new("hidden", reason)
        .with_fix(
            "Write this change by hand. If the text `[HIDDEN]` is in the schema or in a file, put the real one there",
        )
        .into()
}

impl Object {
    /// `None` for a table or a dictionary.
    pub fn view(&self) -> Option<View> {
        let is_view = ["CREATE VIEW", "CREATE MATERIALIZED VIEW"].iter().any(|start| self.text.starts_with(start));
        let view = if is_view { View::read(&self.text) } else { None };
        view.map(|view| View { to: view.to.or_else(|| self.kept.to.clone()), ..view })
    }

    /// `live` is the database that migrations work on.
    pub fn shape(&self, name: &str, live: &str) -> Result<Shape> {
        let mut shape = Shape::read(&self.text).ok_or_else(|| {
            Error::Other(
                format!("keephouse cannot read what the server says about `{name}` in SHOW CREATE TABLE").into(),
            )
        })?;
        if self.kept.replicated {
            shape.engine.0.insert_str(0, "Replicated");
        }
        shape.path.clone_from(&self.kept.path);
        let words = Tokens::of(&shape.engine.1);
        let arguments = words.list(1..words.len().max(1) - 1);
        let mut edits = Vec::new();
        if let (Some(cluster), Some(first)) = (&self.kept.cluster, arguments.first()) {
            edits.push((words.span(first.clone()), literal(cluster)));
        }
        // The server has put in the database of this connection. The next one may use another.
        let place = match shape.engine.0.as_str() {
            "Distributed" => arguments.get(1),
            "Merge" | "Buffer" => arguments.first(),
            _ => None,
        };
        if let Some(place) = place.filter(|p| words.string(p.start).as_deref() == Some(live)) {
            edits.push((words.span(place.clone()), "currentDatabase()".into()));
        }
        let arguments = edited(&shape.engine.1, edits);
        shape.engine.1 = arguments;
        Ok(shape)
    }

    /// It reads or fills this other object. `live` is the database that migrations work on.
    pub fn uses(&self, name: &str, live: &str) -> bool {
        let whole = format!("{HERE}.{name}");
        let names = |text: &str| {
            let words = Tokens::of(text);
            let engine = words.find(0, |i| says(&words, i, "ENGINE ="));
            (0..words.len()).any(|i| {
                let string = words.string(i);
                string.as_deref() == Some(&whole)
                    // `Distributed('main', 'live', 'name')`
                    || i > engine && string.as_deref() == Some(live) && words.string(i + 2).as_deref() == Some(name)
                    || words.name(i).as_deref() == Some(HERE)
                        && words.text(i + 1) == "."
                        && words.name(i + 2).as_deref() == Some(name)
            })
        };
        self.kept.to.as_deref() == Some(name) || names(&self.text) || self.kept.reads.as_deref().is_some_and(names)
    }
}

impl Scratch<'_> {
    /// Do what a step of a file does to the schema. Rows, functions and other databases are left out. So is
    /// every SYSTEM statement.
    pub async fn run(&mut self, step: &Step, origin: &Origin) -> Result<()> {
        let live = &self.shop.cluster.database;
        let ours = |name: &Name| name.database.as_ref().is_none_or(|d| d == live);
        match &step.action {
            Action::Create { thing: Thing::Table, name, if_absent, .. } if ours(name) => {
                if *if_absent && self.objects.contains_key(&name.name) {
                    return Ok(());
                }
                self.create(&step.sql, &name.name, origin).await
            }
            Action::Replace { thing: Thing::Table, name, .. } | Action::Rebuild { table: name } if ours(name) => {
                // It is still the table of whoever made it.
                let first = self.objects.get(&name.name).map(|(_, first)| first.clone());
                let origin = Origin { migration: origin.migration.clone(), ..first.unwrap_or_else(|| origin.clone()) };
                self.drop(&name.name, true, false).await?;
                self.create(&step.sql, &name.name, &origin).await
            }
            Action::Drop { thing: Thing::Table, name, if_present } if ours(name) => {
                let made = self.objects.get(&name.name).is_some_and(|(_, first)| first.generated);
                self.drop(&name.name, *if_present, self.strict).await?;
                self.gone.insert(name.name.clone(), (made, origin.migration.clone()));
                Ok(())
            }
            Action::Rename { thing: Thing::Table, from, to } if ours(from) && !ours(to) => {
                self.drop(&from.name, false, self.strict).await
            }
            Action::Rename { thing: Thing::Table, from, to } if ours(to) => {
                self.tell(&format!("RENAME TABLE {} TO {}", self.name(&from.name), self.name(&to.name))).await?;
                if let Some((kept, first)) = self.objects.remove(&from.name) {
                    let origin = Origin { migration: origin.migration.clone(), ..first };
                    self.objects.insert(to.name.clone(), (kept, origin));
                }
                Ok(())
            }
            Action::Exchange { first, second } if ours(first) && ours(second) => {
                self.tell(&format!("EXCHANGE TABLES {} AND {}", self.name(&first.name), self.name(&second.name)))
                    .await?;
                let (a, b) = (self.objects.remove(&first.name), self.objects.remove(&second.name));
                self.objects.extend(a.map(|a| (second.name.clone(), a)));
                self.objects.extend(b.map(|b| (first.name.clone(), b)));
                Ok(())
            }
            Action::Alter { table, .. } if ours(table) => self.alter(&step.sql, &table.name, origin).await,
            Action::Rework { table, .. } if self.strict && ours(table) => {
                self.alter(&step.sql, &table.name, origin).await
            }
            _ => Ok(()),
        }
    }

    /// Why the server cannot compute this from the columns of a table. It says so without a single row.
    pub async fn no_value(&self, expression: &str, table: &str) -> Result<Option<String>> {
        let answer = self.shop.cluster.ask(&Query::new(format!("SELECT {expression} FROM {}", self.name(table)))).await;
        match answer {
            Ok(_) => Ok(None),
            Err(error) => match refused(&error) {
                Some((_, message)) => Ok(Some(self.plain(message))),
                None => Err(self.explained(error)),
            },
        }
    }

    /// Create objects from another state. Returns one that does not work, and why. `check` also looks at
    /// the queries of plain views, which the server stores as they are.
    pub async fn add(&mut self, mut waiting: Vec<(&String, &Object)>, check: bool) -> Result<Option<(String, String)>> {
        waiting.retain(|(name, _)| !self.objects.contains_key(*name));
        // Expressions of tables use dictionaries, and views use everything.
        waiting.sort_by_key(|(_, o)| (!o.kept.dictionary, o.view().is_some()));
        while !waiting.is_empty() {
            let mut failed = Vec::new();
            let mut last = None;
            for (name, object) in &waiting {
                let text = moved(&object.text, HERE, Some(&self.database));
                // The query of a view needs no twin: `state` knows it.
                let text = if object.view().is_some() { text } else { self.shop.secrets.veil(&text) };
                let mut query = Query::new(&text);
                query.settings = self.shop.lenient.iter().map(|name| (name.clone(), "1".to_owned())).collect();
                let mut answer = self.shop.cluster.tell(&query).await;
                if let (Ok(()), true, Some(view)) =
                    (&answer, check && text.starts_with("CREATE VIEW"), View::read(&text))
                {
                    query.sql = format!("DESCRIBE TABLE ({})", view.query);
                    answer = self.shop.cluster.ask(&query).await.map(|_| ());
                    if answer.is_err() {
                        self.tell(&format!("DROP TABLE {}", self.name(name))).await?;
                    }
                }
                match answer {
                    Ok(()) => {
                        self.objects.insert((*name).clone(), (object.kept.clone(), object.origin.clone()));
                    }
                    Err(error) => match refused(&error) {
                        Some(_) if hides(&object.text) => return Err(hidden(name)),
                        Some((_, message)) => {
                            last = Some(((*name).clone(), self.plain(message)));
                            failed.push((*name, *object));
                        }
                        None => return Err(self.explained(error)),
                    },
                }
            }
            // One view may read another, so those that failed get another chance.
            if failed.len() == waiting.len() {
                return Ok(last);
            }
            waiting = failed;
        }
        Ok(None)
    }

    /// Everything in the database, as the server spells it.
    pub async fn state(&self) -> Result<State> {
        #[derive(Deserialize)]
        struct Row {
            name: String,
            text: String,
        }
        // The other tables are those that hold the rows of a view without TO.
        let query = Query::new(
            "SELECT name, create_table_query AS text FROM system.tables \
             WHERE database = {database:String} AND NOT startsWith(name, '.inner')",
        )
        .param("database", &self.database);
        let rows: Vec<Row> = self.shop.cluster.ask(&query).await.map_err(|e| self.explained(e))?.decode()?;
        let mut state = State::default();
        for Row { name, text } in rows {
            let Some((kept, origin)) = self.objects.get(&name).cloned() else {
                return Err(Error::Other(format!("`{name}` turned up in {}", self.database).into()));
            };
            let text = moved(&self.shop.secrets.unveil(&text, true), &self.database, Some(HERE));
            let text = match (&kept.query, View::read(&text)) {
                (Some(query), Some(view)) if hides(&text) => {
                    format!("{}{query}", text.strip_suffix(&view.query).unwrap_or(&text))
                }
                _ => text,
            };
            state.0.insert(name, Object { text, kept, origin, written: None });
        }
        if let Some(name) = self.objects.keys().find(|name| !state.0.contains_key(*name)) {
            return Err(self.lost(&format!("`{name}` is gone")));
        }
        Ok(state)
    }

    pub fn kept(&self, name: &str) -> Option<&Kept> {
        self.objects.get(name).map(|(kept, _)| kept)
    }

    /// A dictionary that finds no longer what it asks this server for, and why.
    pub async fn starved(&self) -> Result<Option<(String, String)>> {
        for (name, (kept, _)) in &self.objects {
            if let Some(reads) = &kept.reads {
                let source = format!("DESCRIBE TABLE ({})", moved(reads, HERE, Some(&self.database)));
                match self.shop.cluster.ask(&Query::new(source)).await {
                    Ok(_) => {}
                    Err(error) => match refused(&error) {
                        Some((_, message)) => return Ok(Some((name.clone(), self.plain(message)))),
                        None => return Err(self.explained(error)),
                    },
                }
            }
        }
        Ok(None)
    }

    /// From here on nobody asks whether this dictionary finds what it reads.
    pub fn give_up(&mut self, dictionary: &str) {
        if let Some((kept, _)) = self.objects.get_mut(dictionary) {
            kept.reads = None;
        }
    }

    /// A text without the names of throwaway databases, for people. The server likes to suggest names from
    /// other databases, so it may be any of them.
    pub fn plain(&self, text: &str) -> String {
        let text = self.shop.secrets.unveil(text, false);
        let mut out = String::new();
        let mut rest = text.as_str();
        while let Some(at) = rest.find(&self.shop.prefix) {
            out.push_str(&rest[..at]);
            rest = rest[at + self.shop.prefix.len()..].trim_start_matches(|c: char| c == '_' || c.is_ascii_digit());
            match rest.strip_prefix('.') {
                Some(name) => rest = name,
                None => out.push_str(&self.shop.cluster.database),
            }
        }
        out.push_str(rest);
        out.replace(&format!("{HERE}."), "")
    }

    fn name(&self, name: &str) -> String {
        format!("{}.{}", ident(&self.database), ident(name))
    }

    async fn tell(&self, sql: &str) -> Result<()> {
        // What a file did once may have been allowed by other settings.
        let query = Query::new(sql).setting("check_table_dependencies", u8::from(self.strict));
        self.shop.cluster.tell(&query).await.map_err(|e| self.explained(e))
    }

    fn explained(&self, error: Error) -> Error {
        match refused(&error) {
            Some((81, message)) if message.contains(&self.database) => self.lost("the server does not know it"),
            _ => error,
        }
    }

    fn lost(&self, what: &str) -> Error {
        Error::Config(format!(
            "the throwaway database {} does not stay in place: {what}. Give the address of one server, not of a load \
             balancer. The next run removes what is left",
            self.database
        ))
    }

    /// With `strict` the server refuses if others depend on it.
    async fn drop(&mut self, name: &str, if_present: bool, strict: bool) -> Result<()> {
        let word = match self.objects.get(name) {
            None if if_present => return Ok(()),
            Some((kept, _)) if kept.dictionary => "DICTIONARY",
            _ => "TABLE",
        };
        let sql = format!("DROP {word} {}", self.name(name));
        let query = Query::new(sql).setting("check_table_dependencies", u8::from(strict));
        self.shop.cluster.tell(&query).await.map_err(|e| self.explained(e))?;
        self.objects.remove(name);
        Ok(())
    }

    async fn create(&mut self, sql: &str, name: &str, origin: &Origin) -> Result<()> {
        let kept = match kind(sql)? {
            Kind::Create(Class::Dictionary) => {
                let (text, kept) = self.dictionary(sql, name).await?;
                self.send(&text).await?;
                kept
            }
            Kind::Create(Class::View | Class::MaterializedView) => {
                let (text, kept) = self.view(sql, name).await?;
                self.send(&text).await?;
                kept
            }
            _ => {
                let (text, kept) = self.table(sql, name)?;
                self.send_table(&text, name).await?;
                kept
            }
        };
        let mut origin = origin.clone();
        // A migration that drops a view and creates it again changes it. It is still that of whoever made it.
        if let Some((made, migration)) = self.gone.remove(name) {
            origin.generated &= made || migration != origin.migration;
        }
        self.objects.insert(name.to_owned(), (kept, origin));
        Ok(())
    }

    /// Send a statement about a table, with a twin for each call that has a key.
    async fn send_table(&self, text: &str, name: &str) -> Result<()> {
        let veiled = self.shop.secrets.veil(text);
        match self.send(&veiled).await {
            Err(error) if veiled != text && refused(&error).is_some() => {
                // If the server takes the statement as it is, it does not like the twin.
                self.send(text).await?;
                Err(hidden(name))
            }
            answer => answer,
        }
    }

    /// Send a statement that was put together from a file, after a last look at where it goes.
    async fn send(&self, text: &str) -> Result<()> {
        let statements = split(text).map_err(|e| Error::Other(Box::new(e)))?;
        let inside = |name: &keephouse_sql::ObjectName| matches!(&name.database, Some(Plain::Plain(database)) if *database == self.database);
        let [statement] = statements.as_slice() else { return Err(self.stray()) };
        let targets = statement.describe().targets;
        if targets.is_empty() || !targets.iter().all(inside) {
            return Err(self.stray());
        }
        self.tell(text).await
    }

    fn stray(&self) -> Error {
        Error::Other(format!("a statement would have left {}, so it was not sent", self.database).into())
    }

    async fn dictionary(&self, sql: &str, name: &str) -> Result<(String, Kept)> {
        let words = Tokens::of(sql);
        let rest = after_name(&words);
        let source = words.find(rest, |i| words.at(i, "SOURCE ("));
        let inside = words.span(source + 1..words.after(source + 1));
        let start = words.span(rest..words.len()).start;
        let text = edited(
            sql,
            vec![(0..start, format!("CREATE DICTIONARY {} ", self.name(name)))]
                .into_iter()
                // It may need another server, or a password.
                .chain((source < words.len()).then(|| (inside, "(NULL())".to_owned())))
                .collect(),
        );
        let reads = self.source(&words, rest, source).await?;
        Ok((text, Kept { dictionary: true, reads, ..Kept::default() }))
    }

    /// What a dictionary asks this server for, as a query. `None` if it is another server, or if this code
    /// cannot tell.
    async fn source(&self, words: &Tokens<'_>, columns: usize, source: usize) -> Result<Option<String>> {
        if !words.at(source, "SOURCE ( CLICKHOUSE (") {
            return Ok(None);
        }
        let end = words.after(source + 3) - 1;
        let value = |key: &str| {
            let at = words.find(source + 4, |i| i >= end || words.at(i, key));
            (at < end).then(|| words.string(at + 1).or_else(|| words.name(at + 1))).flatten()
        };
        let live = &self.shop.cluster.database;
        let is_here = value("HOST").is_none_or(|host| ["localhost", "127.0.0.1"].contains(&host.as_str()))
            && value("NAME").is_none()
            && value("DB").is_none_or(|database| database == *live || database == "currentDatabase");
        if let (true, Some(query)) = (is_here, value("QUERY")) {
            return match self.qualified(&query, "").await {
                Ok(query) => Ok(Some(moved(&query, &self.database, Some(HERE)))),
                Err(error) if refused(&error).is_some() || matches!(error, Error::Refused(_)) => Ok(None),
                Err(error) => Err(error),
            };
        }
        let Some(table) = value("TABLE").filter(|_| is_here) else { return Ok(None) };
        let list = words.find(columns, |i| words.text(i) == "(");
        // A column with an EXPRESSION does not need one of the same name.
        let names = words
            .list(list + 1..words.after(list) - 1)
            .into_iter()
            .filter(|part| words.find(part.start, |i| i >= part.end || words.at(i, "EXPRESSION")) >= part.end);
        let names: Vec<String> = names.filter_map(|part| words.name(part.start)).map(|name| ident(&name)).collect();
        Ok(Some(format!("SELECT {} FROM {HERE}.{}", names.join(", "), ident(&table))))
    }

    fn table(&self, sql: &str, name: &str) -> Result<(String, Kept)> {
        let words = Tokens::of(sql);
        let rest = after_name(&words);
        let mut kept = Kept::default();
        let live = &self.shop.cluster.database;
        let mut edits = dictionaries(&words, live, &self.database);
        let start = words.span(rest..words.len()).start;
        edits.push((0..start, format!("CREATE TABLE {} ", self.name(name))));

        let engine = words.find(rest, |i| words.at(i, "ENGINE"));
        let copied = words.find(rest, |i| words.at(i, "AS"));
        if copied < words.len() {
            let from = copied + 1;
            if words.text(from + 1) == "(" {
                return Err(unknown_columns(name));
            }
            let other = self.move_name(&words, from, &mut edits);
            if engine == words.len()
                && let Some((other, _)) = other.and_then(|other| self.objects.get(&other))
            {
                kept = other.clone();
            }
        }
        if engine < words.len()
            && let Some(foreign) = self.stand_in(&words, engine, &mut edits, &mut kept)
        {
            let list = words.find(rest, |i| words.text(i) == "(");
            if list > engine {
                return Err(unknown_columns(name));
            }
            let columns = words.slice(list..words.after(list));
            let text = format!("CREATE TABLE {} {columns} ENGINE = Null", self.name(name));
            return Ok((text, Kept { foreign: Some(foreign), ..kept }));
        }
        Ok((edited(sql, edits), kept))
    }

    /// Put another engine in the place of one that needs a Keeper or a cluster. For engines that
    /// cannot be replaced, returns their name.
    fn stand_in(
        &self,
        words: &Tokens<'_>,
        engine: usize,
        edits: &mut Vec<(Range<usize>, String)>,
        kept: &mut Kept,
    ) -> Option<String> {
        let mut at = engine + 1;
        skip(words, &mut at, "=");
        let name = words.name(at).unwrap_or_default();
        let arguments =
            if words.text(at + 1) == "(" { words.list(at + 2..words.after(at + 1) - 1) } else { Vec::new() };
        let is_text = |part: &Range<usize>| part.len() == 1 && words.kind(part.start) == Some(TokenKind::String);
        if let Some(plain) = name.strip_prefix("Replicated").filter(|n| n.ends_with("MergeTree")) {
            kept.replicated = true;
            edits.push((words.span(at..at + 1), plain.to_owned()));
            if let [path, replica, ..] = arguments.as_slice()
                && is_text(path)
                && is_text(replica)
            {
                kept.path = Some(words.slice(path.start..replica.end).to_owned());
                let end = arguments.get(2).map_or(replica.end, |next| next.start);
                edits.push((words.span(path.start..end), String::new()));
            }
            return None;
        }
        if name == "Distributed" {
            let first = arguments.first()?;
            let cluster = words.string(first.start).or_else(|| words.name(first.start))?;
            if !self.shop.clusters.contains(&cluster)
                && let Some(known) = self.shop.clusters.first()
            {
                edits.push((words.span(first.clone()), literal(known)));
            }
            kept.cluster = Some(cluster);
            return None;
        }
        let simple = ["Null", "Memory", "Log", "TinyLog", "StripeLog", "Set", "Join", "Buffer", "Merge"];
        (!simple.contains(&name.as_str()) && !name.ends_with("MergeTree")).then_some(name)
    }

    async fn view(&self, sql: &str, name: &str) -> Result<(String, Kept)> {
        let words = Tokens::of(sql);
        let rest = after_name(&words);
        let starts = |i: usize| ["SELECT", "WITH", "FROM", "("].iter().any(|word| words.at(i, word));
        let query = words.find(rest, |i| words.at(i, "AS") && starts(i + 1)) + 1;
        let mut kept = Kept::default();
        let head = words.span(rest..query - 1);
        let mut edits = vec![(0..head.start, String::new()), (head.end..sql.len(), String::new())];

        // The rights that a view runs with need users that exist here.
        let mut at = rest;
        while at < query - 1 {
            let clause = at;
            let ends = |i: usize| {
                i >= query - 1
                    || words.text(i) == "("
                    || ["TO", "ENGINE", "EMPTY", "DEFINER", "SQL SECURITY", "COMMENT"].iter().any(|w| words.at(i, w))
            };
            if ["REFRESH", "SQL SECURITY", "DEFINER"].iter().any(|word| skip(&words, &mut at, word)) {
                at = words.find(at, ends);
            } else if skip(&words, &mut at, "TO") {
                kept.to = self.move_name(&words, at, &mut edits);
                at = clause + 1;
                continue;
            } else if words.at(at, "ENGINE") {
                self.stand_in(&words, at, &mut edits, &mut Kept::default());
                at += 1;
                continue;
            } else if !skip(&words, &mut at, "EMPTY") {
                at = words.after(at);
                continue;
            }
            edits.push((words.span(clause..at), String::new()));
            kept.rest.push(words.slice(clause..at).to_owned());
        }
        kept.rest.retain(|clause| !clause.eq_ignore_ascii_case("EMPTY"));

        let head = edited(sql, edits);
        let query = self.qualified(words.slice(query..words.len()), name).await?;
        kept.query = Some(moved(&query, &self.database, Some(HERE)));
        let is_real = kind(sql)? == Kind::Create(Class::MaterializedView);
        kept.outside = is_real && self.leaves(&format!("{head} AS {query}")).await?;
        // A refresh would empty its target, and may read what no other view can.
        kept.stands = kept.outside || kept.rest.iter().any(|clause| Tokens::of(clause).at(0, "REFRESH"));
        if kept.stands {
            return Ok((format!("CREATE VIEW {} AS {query}", self.name(name)), kept));
        }
        let word = if is_real { "MATERIALIZED VIEW" } else { "VIEW" };
        Ok((format!("CREATE {word} {} {head} AS {query}", self.name(name)), kept))
    }

    /// The query with the throwaway database before the name of each table.
    ///
    /// Only the server can tell a table from the name of a WITH. It adds the database of the connection
    /// when it stores a view, and does not look for the tables if the view says which columns it has.
    ///
    /// `view` is the object to name when the server hides a part that cannot be put back.
    async fn qualified(&self, query: &str, view: &str) -> Result<String> {
        let live = &self.shop.cluster.database;
        let query = edited(query, dictionaries(&Tokens::of(query), live, &self.database));
        let name = self.name(QUERY);
        self.send(&format!("CREATE VIEW {name} (x UInt8) AS {query}")).await?;
        #[derive(Deserialize)]
        struct Row {
            text: String,
        }
        let read = Query::new(
            "SELECT create_table_query AS text FROM system.tables WHERE database = {database:String} AND name = {name:String}",
        )
        .param("database", &self.database)
        .param("name", QUERY);
        let rows: Vec<Row> = self.shop.cluster.ask(&read).await.map_err(|e| self.explained(e))?.decode()?;
        self.tell(&format!("DROP TABLE {name}")).await?;
        let shown = rows.first().and_then(|row| View::read(&row.text));
        let Some(View { query: shown, .. }) = shown else { return Err(self.lost("a view in it is gone")) };
        let query = restored(&shown, &query).ok_or_else(|| hidden(view))?;
        Ok(edited(&query, tables(&query, live, &self.database)))
    }

    /// The statement names a table that exists in another database.
    async fn leaves(&self, text: &str) -> Result<bool> {
        let words = Tokens::of(text);
        let pair = |i: usize| (words.text(i + 1) == ".").then(|| Some((words.name(i)?, words.name(i + 2)?)))?;
        let pairs: BTreeSet<(String, String)> = (0..words.len()).filter_map(pair).collect();
        let list = |names: Vec<&String>| {
            format!("[{}]", names.into_iter().map(|name| literal(name)).collect::<Vec<_>>().join(", "))
        };
        let query = Query::new(
            "SELECT database, name FROM system.tables WHERE database != {here:String} \
             AND database IN {databases:Array(String)} AND name IN {names:Array(String)}",
        )
        .param("here", &self.database)
        .param("databases", list(pairs.iter().map(|(database, _)| database).collect()))
        .param("names", list(pairs.iter().map(|(_, name)| name).collect()));
        #[derive(Deserialize)]
        struct Row {
            database: String,
            name: String,
        }
        let found: Vec<Row> = self.shop.cluster.ask(&query).await?.decode()?;
        Ok(found.into_iter().any(|row| pairs.contains(&(row.database, row.name))))
    }

    /// Move the name at this place here, unless it names another database. Returns it if it moved.
    fn move_name(&self, words: &Tokens<'_>, at: usize, edits: &mut Vec<(Range<usize>, String)>) -> Option<String> {
        let first = words.name(at)?;
        let (name, end) = if words.text(at + 1) == "." {
            if first != self.shop.cluster.database {
                return None;
            }
            (words.name(at + 2)?, at + 3)
        } else {
            (first, at + 1)
        };
        edits.push((words.span(at..end), self.name(&name)));
        Some(name)
    }

    async fn alter(&mut self, sql: &str, name: &str, origin: &Origin) -> Result<()> {
        let statements = split(sql).map_err(|e| Error::Other(Box::new(e)))?;
        let commands: Vec<AlterKind> =
            statements.iter().flat_map(|s| s.describe().commands).map(|command| command.kind).collect();
        let (kept, from) = self.objects.get(name).cloned().unwrap_or_default();
        // The object here does not have what these change.
        let absent = |kind: &AlterKind| match kind {
            AlterKind::ModifyRefresh | AlterKind::ModifySqlSecurity => true,
            AlterKind::ModifySetting | AlterKind::ResetSetting => kept.foreign.is_some(),
            _ => false,
        };
        if commands.iter().any(absent) {
            return Ok(());
        }
        let words = Tokens::of(sql);
        let mut at = 0;
        skip(&words, &mut at, "ALTER TABLE");
        skip(&words, &mut at, "IF EXISTS");
        at += if words.text(at + 1) == "." { 3 } else { 1 };
        let target = self.name(name);
        if commands == [AlterKind::ModifyQuery] {
            skip(&words, &mut at, "MODIFY QUERY");
            let query = self.qualified(words.slice(at..words.len()), name).await?;
            let kept = Kept { query: Some(moved(&query, &self.database, Some(HERE))), ..kept };
            let outside = self.leaves(&query).await?;
            if kept.stands || outside {
                self.drop(name, false, false).await?;
                let from = Origin { migration: origin.migration.clone(), ..from };
                self.objects.insert(name.to_owned(), (Kept { stands: true, outside, ..kept }, from));
                return self.send(&format!("CREATE VIEW {target} AS {query}")).await;
            }
            self.send(&format!("ALTER TABLE {target} MODIFY QUERY {query}")).await?;
            if let Some((there, _)) = self.objects.get_mut(name) {
                *there = kept;
            }
        } else {
            let edits = dictionaries(&words, &self.shop.cluster.database, &self.database);
            let start = words.span(at..words.len()).start;
            let edits = edits.into_iter().chain([(0..start, format!("ALTER TABLE {target} "))]);
            self.send_table(&edited(sql, edits.collect()), name).await?;
        }
        if let Some((_, from)) = self.objects.get_mut(name) {
            from.migration.clone_from(&origin.migration);
        }
        Ok(())
    }
}

fn kind(sql: &str) -> Result<Kind> {
    let statements = split(sql).map_err(|e| Error::Other(Box::new(e)))?;
    Ok(statements.first().map_or(Kind::Other, |s| s.describe().kind))
}

/// Where a CREATE goes on after the name of the object.
fn after_name(words: &Tokens<'_>) -> usize {
    let mut at = 1;
    skip(words, &mut at, "OR REPLACE");
    let _ = skip(words, &mut at, "MATERIALIZED VIEW")
        || ["TABLE", "VIEW", "DICTIONARY"].iter().any(|word| skip(words, &mut at, word));
    skip(words, &mut at, "IF NOT EXISTS");
    at += if words.text(at + 1) == "." { 3 } else { 1 };
    // The same UUID cannot be used twice.
    if skip(words, &mut at, "UUID") { at + 1 } else { at }
}

fn unknown_columns(name: &str) -> Error {
    Refusal::new("replay", format!("only the running server knows the columns of `{name}`"))
        .with_fix("Write its columns into the CREATE TABLE")
        .into()
}
