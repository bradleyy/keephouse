//! What has to be true before a statement is sent.

use std::fmt::Display;

use keephouse_core::Refusal;

use crate::action::{Action, Name, Thing};
use crate::changes::walk;
use crate::cluster::{Host, unseen};
use crate::facts::{Facts, failing};
use crate::route::label;

/// `true` when it is so already and the statement says that this is fine.
///
/// # Errors
/// Everything that stands in the way.
pub(crate) fn preflight(
    action: &Action,
    hosts: &[Host],
    facts: &[Result<Facts, String>],
) -> Result<bool, Vec<Refusal>> {
    let mut refusals = Vec::new();
    let mut seen: Vec<(String, &Facts)> = Vec::new();
    for (host, facts) in hosts.iter().zip(facts) {
        match facts {
            Ok(facts) => seen.push((label(host), facts)),
            Err(_) if host.left_behind => {}
            Err(why) => refusals.push(unseen(&label(host), why)),
        }
    }
    if !refusals.is_empty() {
        return Err(refusals);
    }
    // Only a definition that differs shows these, and one that nobody sees never does.
    if matches!(action, Action::Alter { .. } | Action::Replace { .. })
        && let Some((host, _)) = seen.iter().find(|(_, facts)| facts.hidden)
    {
        let name = action.object().map(ToString::to_string).unwrap_or_default();
        let reason = format!("the user may not see how {name} is defined on {host}, so nobody could check the step");
        return Err(vec![
            Refusal::new("cannot-see-definition", reason).with_fix(format!("GRANT SHOW COLUMNS ON {name} to the user")),
        ]);
    }
    let check = Check { hosts, seen: &seen };
    let already = match action {
        Action::Create { thing, name, if_absent, .. } => {
            let there = check.exists(0, name)?;
            if there && !if_absent {
                let reason = format!("{} exists already", described(*thing, name));
                return Err(vec![
                    Refusal::new("already-there", reason)
                        .with_fix("Write IF NOT EXISTS if the one that is there will do, or drop it first"),
                ]);
            }
            there
        }
        Action::Drop { thing, name, if_present } => {
            let there = check.exists(0, name)?;
            if !there && !if_present {
                return Err(vec![missing(described(*thing, name), "Write IF EXISTS if that is fine")]);
            }
            !there
        }
        Action::Rename { thing, from, to } => {
            check.needs(0, *thing, from)?;
            if check.exists(1, to)? {
                return Err(vec![Refusal::new("already-there", format!("{} exists already", described(*thing, to)))]);
            }
            false
        }
        Action::Exchange { first, second } => {
            check.needs(0, Thing::Table, first)?;
            check.needs(1, Thing::Table, second)?;
            false
        }
        Action::Alter { table, changes, .. } => {
            check.needs(0, Thing::Table, table)?;
            walk(table, changes, &seen).map_err(|refusal| vec![refusal])?
        }
        Action::Mutate { table } | Action::Rework { table, .. } => {
            check.needs(0, Thing::Table, table)?;
            false
        }
        Action::Insert { table: Some(table) } => {
            check.needs(0, Thing::Table, table)?;
            check.reaches_all_rows(table)?;
            false
        }
        Action::Run { table, known, .. } => {
            if !known && hosts.len() > 1 {
                return Err(vec![
                    Refusal::new(
                        "unknown-statement",
                        "keephouse does not know this statement, so it cannot say which \
                                                       hosts need it",
                    )
                    .with_fix("Run it by hand on each host, then tell `kh migrate settle` that the step is done"),
                ]);
            }
            if let Some(table) = table {
                check.needs(0, Thing::Table, table)?;
            }
            false
        }
        Action::Replace { .. } | Action::Insert { table: None } | Action::Rebuild { .. } => false,
    };
    if !already {
        check.is_writable(action)?;
    }
    Ok(already)
}

struct Check<'a> {
    hosts: &'a [Host],
    seen: &'a [(String, &'a Facts)],
}

impl Check<'_> {
    /// Whether every host has it. Some with and some without is an error.
    fn exists(&self, place: usize, name: &Name) -> Result<bool, Vec<Refusal>> {
        let (with, without) = self.split(|facts| facts.objects[place].is_some());
        if !with.is_empty() && !without.is_empty() {
            return Err(vec![differ(name, "is", &with, &without)]);
        }
        Ok(!with.is_empty())
    }

    fn needs(&self, place: usize, thing: Thing, name: &Name) -> Result<(), Vec<Refusal>> {
        if self.exists(place, name)? {
            return Ok(());
        }
        Err(vec![missing(described(thing, name), "Create it in an earlier migration, or correct the name")])
    }

    fn split(&self, has: impl Fn(&Facts) -> bool) -> (Vec<&str>, Vec<&str>) {
        let (with, without): (Vec<_>, Vec<_>) = self.seen.iter().partition(|(_, facts)| has(facts));
        (
            with.into_iter().map(|(name, _)| name.as_str()).collect(),
            without.into_iter().map(|(name, _)| name.as_str()).collect(),
        )
    }

    /// An INSERT goes to one server. Make sure that no host or shard is left without the rows.
    fn reaches_all_rows(&self, table: &Name) -> Result<(), Vec<Refusal>> {
        let shards = self.hosts.iter().map(|h| h.shard).max().unwrap_or(1);
        let reason = if self.hosts.len() > 1 && self.seen.iter().any(|(_, facts)| facts.keeps_rows) {
            format!("{table} does not replicate, so the rows would be on one host only")
        } else if shards > 1 && self.seen.iter().any(|(_, facts)| facts.is_replicated()) {
            format!("{table} has {shards} shards, and an INSERT into it fills one of them")
        } else {
            return Ok(());
        };
        Err(vec![Refusal::new("one-host-only", reason).with_fix("Insert into a Distributed table over it")])
    }

    /// A change that waits behind a failed mutation or for a read-only replica would never finish.
    fn is_writable(&self, action: &Action) -> Result<(), Vec<Refusal>> {
        let Some(table) = action.object() else { return Ok(()) };
        for (host, facts) in self.seen {
            if facts.readonly {
                let reason = format!("{table} is read-only on {host}, which has lost its Keeper session or metadata");
                return Err(vec![Refusal::new("read-only", reason).with_fix("Repair that replica first")]);
            }
            if let Some(problem) = facts.mutations.iter().find_map(|(id, m)| failing(table, id, m)) {
                return Err(vec![problem.into()]);
            }
        }
        Ok(())
    }
}

fn described(thing: Thing, name: &Name) -> String {
    match thing {
        Thing::Table => name.to_string(),
        Thing::Database => format!("the database {name}"),
        Thing::Function => format!("the function {name}"),
    }
}

fn missing(what: impl Display, fix: &str) -> Refusal {
    Refusal::new("not-there", format!("{what} does not exist")).with_fix(fix)
}

pub(crate) fn differ(what: &Name, has: &str, with: &[&str], without: &[&str]) -> Refusal {
    let reason = format!("{what} {has} on {} and not on {}", with.join(", "), without.join(", "));
    Refusal::new("hosts-differ", reason).with_fix("Bring the hosts up to date first: `kh migrate repair`")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::action::{Change, Reach};
    use crate::facts::{Mutation, Object};

    fn table() -> Name {
        Name { database: Some("d".into()), name: "t".into() }
    }

    fn there() -> Facts {
        let object = Object { id: "1".into(), engine: "MergeTree".into(), definition: "x".into() };
        Facts { objects: [Some(object), None], ..Facts::default() }
    }

    fn rules(action: &Action, second: Facts) -> Vec<String> {
        let hosts = [Host::fake("ch1", 1, 1), Host::fake("ch2", 1, 2)];
        let refused = preflight(action, &hosts, &[Ok(there()), Ok(second)]).err().unwrap_or_default();
        refused.into_iter().map(|r| r.rule).collect()
    }

    /// One of two hosts is enough to stop a step.
    #[test]
    fn a_host_that_cannot_do_it_stops_the_step() {
        let alter = Action::Alter { table: table(), changes: vec![Change::Redefine], every_host: false };
        let update = Action::Mutate { table: table() };
        let insert = Action::Insert { table: Some(table()) };
        let part = Action::Run { table: Some(table()), reach: Reach::Parts, harmless: false, known: true };
        let failure = Some(("all_1_1_0".into(), "bad".into(), "X".into()));
        let mutation = Mutation { command: "x".into(), done: false, failure };
        for (action, second, expected) in [
            (&alter, there(), vec![]),
            (&insert, there(), vec![]),
            (&alter, Facts::default(), vec!["hosts-differ"]),
            (&update, Facts { readonly: true, ..there() }, vec!["read-only"]),
            (&part, Facts { readonly: true, ..there() }, vec!["read-only"]),
            (&alter, Facts { hidden: true, ..there() }, vec!["cannot-see-definition"]),
            // By its UUID a statement for rows can do without the definition.
            (&update, Facts { hidden: true, ..there() }, vec![]),
            (&update, Facts { mutations: [("7".into(), mutation)].into(), ..there() }, vec!["mutation-failing"]),
            (&insert, Facts { keeps_rows: true, ..there() }, vec!["one-host-only"]),
        ] {
            assert_eq!(rules(action, second.clone()), expected, "{action:?} {second:?}");
        }
    }
}
