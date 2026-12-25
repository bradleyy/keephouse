//! The migrations of a Django project in the form that the engine knows.
//!
//! One Django migration is one migration of the engine. Only one with Python code in it is several, because the
//! engine knows statements alone: `shop/0005_totals#1` are the statements before the code, `shop/0005_totals#2` is
//! the code, and so on. After them comes the plain name, so the ledger has it exactly when all of it is done.

use std::collections::BTreeSet;
use std::path::PathBuf;

use keephouse_core::{Error, Result};
use keephouse_migrate::files::{Migration, Step, run_sql};
use keephouse_migrate::{Direction, Set};
use serde::Deserialize;

/// Does nothing that anybody would notice, and needs a right that the engine needs anyway. It stands where the engine
/// wants a statement and there is none.
const NOTHING: &str = "SYSTEM FLUSH LOGS";

/// Ends the name that stands for the start of Python code.
pub(crate) const BEGUN: &str = ":begun";

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DjangoMigration {
    /// `shop/0005_totals`
    pub id: String,
    /// For messages.
    file: PathBuf,
    pub requires: Vec<String>,
    /// Migrations that this one was squashed from.
    #[serde(default)]
    pub replaces: Vec<Replaced>,
    pub parts: Vec<Part>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Replaced {
    pub id: String,
    /// What it was squashed from itself.
    #[serde(default)]
    pub replaces: Vec<Replaced>,
}

impl Replaced {
    /// Whether this one is there, or everything that it was made of.
    pub fn is_there(&self, has: &impl Fn(&str) -> bool) -> bool {
        has(&self.id) || (!self.replaces.is_empty() && self.replaces.iter().all(|one| one.is_there(has)))
    }

    fn has(&self, id: &str) -> bool {
        self.id == id || self.replaces.iter().any(|one| one.has(id))
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub(crate) enum Part {
    Sql {
        up: String,
        /// `None` if there is no way back.
        down: Option<String>,
    },
    Python {
        title: String,
        /// The code that takes it back, if there is any.
        #[serde(default)]
        back_title: Option<String>,
        /// Running it twice does no harm.
        idempotent: bool,
    },
}

impl Part {
    /// The function that runs in this direction.
    pub fn title(&self, direction: Direction) -> &str {
        match self {
            Self::Python { back_title: Some(title), .. } if direction == Direction::Down => title,
            Self::Python { title, .. } => title,
            Self::Sql { .. } => "",
        }
    }
}

#[derive(Debug)]
pub(crate) struct Chain {
    pub migrations: Vec<DjangoMigration>,
    pub set: Set,
}

impl DjangoMigration {
    /// The statements are all there is, and have the plain name.
    pub fn is_whole(&self) -> bool {
        matches!(self.parts.as_slice(), [Part::Sql { .. }])
    }

    /// Whether a name in the ledger is one that this migration replaces, or a part of one.
    pub fn replaces(&self, name: &str) -> bool {
        self.replaces.iter().any(|one| one.has(base(name)))
    }

    /// The parts with their names in the ledger.
    pub fn named(&self) -> impl DoubleEndedIterator<Item = (String, &Part)> {
        self.parts.iter().enumerate().map(|(index, part)| {
            (if self.is_whole() { self.id.clone() } else { format!("{}#{}", self.id, index + 1) }, part)
        })
    }

    /// All that the ledger has of it, in the order in which it runs up.
    pub fn names(&self) -> Vec<String> {
        let mut names = Vec::new();
        for (name, part) in self.named() {
            names.extend(matches!(part, Part::Python { .. }).then(|| begun(&name)));
            names.push(name);
        }
        if !self.is_whole() {
            names.push(self.id.clone());
        }
        names
    }
}

/// The ledger has this name as soon as the code of a part has begun, and the part's own when it has ended.
pub(crate) fn begun(part: &str) -> String {
    format!("{part}{BEGUN}")
}

/// The Django migration that a name in the ledger belongs to, also when the project does not have it.
pub(crate) fn base(name: &str) -> &str {
    name.split_once('#').map_or(name, |(base, _)| base)
}

impl Chain {
    /// # Errors
    /// [`Error::Refused`] with every statement that the engine does not run.
    pub fn read(migrations: Vec<DjangoMigration>) -> Result<Self> {
        let nothing = run_sql("", NOTHING).map_err(Error::Refused)?;
        let mut problems = Vec::new();
        let mut set = Set::default();
        for migration in &migrations {
            let mut read = |sql: &str, direction: &str| {
                let steps = run_sql(&format!("{}, {direction}", migration.file.display()), sql);
                steps.map_err(|wrong| problems.extend(wrong)).unwrap_or_default()
            };
            let mut before: Vec<String> = migration.requires.clone();
            let mut add = |id: String, up: Vec<Step>, down: Vec<Step>| {
                let requires = std::mem::replace(&mut before, vec![id.clone()]);
                // Django has the order, so all have the same number and say what they require.
                set.migrations.push(Migration { file: migration.file.clone(), requires, up, down, ..empty(&id) });
            };
            for (id, part) in migration.named() {
                match part {
                    Part::Sql { up, down } => {
                        let up = if up.is_empty() { Vec::new() } else { read(up, "forwards") };
                        let down = match down.as_deref() {
                            None => Vec::new(),
                            Some("") => nothing.clone(),
                            Some(sql) => read(sql, "backwards"),
                        };
                        add(id, up, down);
                    }
                    Part::Python { .. } => {
                        add(begun(&id), Vec::new(), nothing.clone());
                        add(id, Vec::new(), nothing.clone());
                    }
                }
            }
            if !migration.is_whole() {
                add(migration.id.clone(), Vec::new(), nothing.clone());
            }
        }
        if !problems.is_empty() {
            return Err(Error::Refused(problems));
        }
        Ok(Self { migrations, set })
    }

    /// # Errors
    /// [`Error::NotFound`]
    pub fn find(&self, id: &str) -> Result<&DjangoMigration> {
        self.migrations.iter().find(|m| m.id == id).ok_or_else(|| Error::NotFound(format!("the migration {id}")))
    }

    /// Whose name this is in the ledger.
    pub fn owner(&self, name: &str) -> Option<&DjangoMigration> {
        self.migrations.iter().find(|m| m.names().iter().any(|n| n == name))
    }

    /// Whether a name in the ledger is one of those that a squashed migration replaces.
    pub fn is_replaced(&self, name: &str) -> bool {
        self.migrations.iter().any(|m| m.replaces(name))
    }

    /// The migrations, and before and after them one that joins these names. So one goal of the engine is about all of
    /// them, also when they do not need each other. Without `left_out`, which counts as applied.
    pub fn joined(&self, names: &[String], direction: Direction, left_out: &BTreeSet<String>) -> (Set, String) {
        let join = "all of them".to_owned();
        let mut set = self.set.clone();
        set.migrations.retain(|m| !left_out.contains(&m.id));
        for migration in &mut set.migrations {
            migration.requires.retain(|id| !left_out.contains(id));
        }
        match direction {
            Direction::Up => {
                set.migrations.push(Migration { requires: names.to_vec(), ..empty(&join) });
            }
            Direction::Down => {
                for migration in set.migrations.iter_mut().filter(|m| names.contains(&m.id)) {
                    migration.requires.push(join.clone());
                }
                set.migrations.insert(0, empty(&join));
            }
        }
        (set, join)
    }

    /// The statements of a migration.
    pub fn steps(&self, migration: &DjangoMigration, direction: Direction) -> Vec<&Step> {
        let mut names = migration.names();
        if direction == Direction::Down {
            names.reverse();
        }
        let parts = names.iter().filter_map(|name| self.set.find(name));
        parts.flat_map(|part| part.steps(direction)).filter(|step| step.sql != NOTHING).collect()
    }

    /// Whether this name in the ledger stands for statements of the migration, and is not only a mark.
    pub fn has_statements(&self, name: &str, direction: Direction) -> bool {
        self.set.find(name).is_some_and(|part| part.steps(direction).iter().any(|step| step.sql != NOTHING))
    }
}

/// A migration without statements. A name that only the ledger has can be settled with it.
pub(crate) fn empty(id: &str) -> Migration {
    Migration {
        id: id.to_owned(),
        scope: None,
        number: 0,
        file: PathBuf::from(id),
        requires: Vec::new(),
        waits_for: Vec::new(),
        up: Vec::new(),
        down: Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn chain(json: &str) -> Result<Chain> {
        Chain::read(serde_json::from_str(json).unwrap())
    }

    const TOTALS: &str = r#"[
        {"id": "shop/0001_a", "file": "shop/migrations/0001_a.py", "requires": [], "parts": [
            {"sql": {"up": "CREATE TABLE a (x UInt8) ENGINE = MergeTree ORDER BY x", "down": "DROP TABLE a"}}]},
        {"id": "shop/0002_b", "file": "shop/migrations/0002_b.py", "requires": ["shop/0001_a"], "parts": [
            {"sql": {"up": "ALTER TABLE a ADD COLUMN y UInt8;\nALTER TABLE a ADD COLUMN z UInt8", "down": null}},
            {"python": {"title": "fill", "idempotent": false}},
            {"sql": {"up": "", "down": ""}}]}]"#;

    #[test]
    fn python_code_divides_a_migration() {
        let chain = chain(TOTALS).unwrap();
        let of = |m: &Migration| (m.id.clone(), m.requires.clone(), m.up.len(), m.down.len());
        let found: Vec<_> = chain.set.migrations.iter().map(of).collect();
        let expected = [
            ("shop/0001_a", vec![], 1, 1),
            ("shop/0002_b#1", vec!["shop/0001_a"], 2, 0),
            ("shop/0002_b#2:begun", vec!["shop/0002_b#1"], 0, 1),
            ("shop/0002_b#2", vec!["shop/0002_b#2:begun"], 0, 1),
            ("shop/0002_b#3", vec!["shop/0002_b#2"], 0, 1),
            ("shop/0002_b", vec!["shop/0002_b#3"], 0, 1),
        ];
        let expected: Vec<_> = expected
            .into_iter()
            .map(|(id, requires, up, down)| {
                (id.to_owned(), requires.into_iter().map(str::to_owned).collect::<Vec<_>>(), up, down)
            })
            .collect();
        assert_eq!(found, expected);
        assert_eq!(chain.owner("shop/0002_b#2:begun").unwrap().id, "shop/0002_b");
        assert_eq!(chain.steps(&chain.migrations[1], Direction::Up).len(), 2);
        assert_eq!(chain.steps(&chain.migrations[1], Direction::Down).len(), 0);
    }

    #[test]
    fn a_message_names_the_file_of_the_project() {
        let one = |up: &str| {
            let sql = serde_json::to_string(up).unwrap();
            let json = format!(
                r#"[{{"id": "s/1", "file": "s/migrations/1.py", "requires": [], "parts": [{{"sql": {{"up": {sql}, "down": null}}}}]}}]"#
            );
            chain(&json).map(|_| ()).unwrap_err().to_string()
        };
        let error = one("DROP TABLE a ON CLUSTER b");
        assert!(error.contains("s/migrations/1.py, forwards, line 1"), "{error}");
        let error = one("DROP TABLE a;\n-- down\nDROP TABLE b");
        assert!(error.contains("no meaning in RunSQL"), "{error}");
        let error = one("-- requires: 0001_x\nDROP TABLE a");
        assert!(error.contains("no meaning in RunSQL"), "{error}");
        // What the engine makes of these is about files.
        for mark in
            ["-- requires: django:s:0001_x", "-- down\n-- down", "DROP TABLE b;\n-- requires: 0001_x", "-- down with a"]
        {
            let error = one(&format!("{mark}\nDROP TABLE a"));
            assert!(error.contains("s/migrations/1.py, forwards, line "), "{error}");
            assert!(error.contains("no meaning in RunSQL [file-mark]. Use reverse_sql"), "{error}");
            assert!(!error.contains("rustango"), "{error}");
        }
    }
}
