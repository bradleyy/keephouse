//! What the commands of one ALTER add up to. A name may be freed and used again within it.

use std::collections::BTreeMap;

use keephouse_core::Refusal;

use crate::action::{Change, Name, Part};
use crate::facts::{Facts, Parts, part_name};

/// Which names an ALTER leaves in the table and which it does not.
#[derive(Debug, Default)]
pub(crate) struct Net {
    /// By part and name: whether it was there before, if the statement tells, and whether it is there
    /// afterwards.
    names: BTreeMap<(Part, String), (Option<bool>, bool)>,
}

impl Net {
    pub fn of(changes: &[Change]) -> Self {
        let mut net = Self::default();
        for change in changes {
            match change {
                Change::Add { part, name, if_needed } => net.set(*part, name, (!if_needed).then_some(false), true),
                Change::Remove { part, name, if_needed } => net.set(*part, name, (!if_needed).then_some(true), false),
                Change::Rename { from, to } => {
                    net.set(Part::Column, from, Some(true), false);
                    net.set(Part::Column, to, Some(false), true);
                }
                Change::Redefine => {}
            }
        }
        net
    }

    fn set(&mut self, part: Part, name: &str, before: Option<bool>, after: bool) {
        for ((other_part, other), (_, there)) in &mut self.names {
            // `n` stands for all of `n.a` and `n.b`.
            let inside = if after { is_inside(name, other) } else { is_inside(other, name) };
            if *other_part == part && part == Part::Column && inside {
                *there = after;
            }
        }
        self.names.entry((part, name.to_owned())).or_insert((before, after)).1 = after;
    }

    /// Whether a host has these names and lacks the others.
    pub fn holds(&self, now: &Facts) -> bool {
        self.names.iter().all(|((part, name), (_, there))| now.parts.has(*part, name) == *there)
    }

    /// Whether they show that the ALTER ran, because the statement would have failed if one of them had
    /// been so before. Preflight has made sure of that.
    pub fn proves(&self) -> bool {
        self.names.values().any(|(before, after)| before.is_some_and(|before| before != *after))
    }
}

/// Go through the commands one by one, on every host. `true` when the statement changes no name and says
/// that this is fine.
///
/// # Errors
/// When a command would fail, or the hosts differ.
pub(crate) fn walk(table: &Name, changes: &[Change], seen: &[(String, &Facts)]) -> Result<bool, Refusal> {
    let mut hosts: Vec<Parts> = seen.iter().map(|(_, facts)| facts.parts.clone()).collect();
    let mut already = true;
    for change in changes {
        let (part, name, wanted, if_needed) = match change {
            Change::Redefine => {
                already = false;
                continue;
            }
            Change::Add { part, name, if_needed } => (*part, name, false, *if_needed),
            Change::Remove { part, name, if_needed } => (*part, name, true, *if_needed),
            Change::Rename { from, .. } => (Part::Column, from, true, false),
        };
        if check(table, part, name, wanted, if_needed, &hosts, seen)? {
            already = false;
            for parts in &mut hosts {
                if wanted {
                    parts.remove(part, name);
                } else {
                    parts.add(part, name);
                }
            }
        }
        if let Change::Rename { to, .. } = change {
            check(table, part, to, false, false, &hosts, seen)?;
            hosts.iter_mut().for_each(|parts| parts.add(part, to));
        }
    }
    Ok(already)
}

/// Whether the command has something to do: `wanted` says whether it needs the name to be there.
fn check(
    table: &Name,
    part: Part,
    name: &str,
    wanted: bool,
    if_needed: bool,
    hosts: &[Parts],
    seen: &[(String, &Facts)],
) -> Result<bool, Refusal> {
    let what = part_name(part, name);
    let on = |there: bool| -> Vec<&str> {
        let such = hosts.iter().zip(seen).filter(|(parts, _)| parts.has(part, name) == there);
        such.map(|(_, (host, _))| host.as_str()).collect()
    };
    let (with, without) = (on(true), on(false));
    if !with.is_empty() && !without.is_empty() {
        return Err(crate::preflight::differ(table, &format!("has the {what}"), &with, &without));
    }
    if with.is_empty() != wanted {
        return Ok(true);
    }
    if if_needed {
        return Ok(false);
    }
    let (rule, so) = if wanted { ("not-there", "does not exist") } else { ("already-there", "exists already") };
    Err(Refusal::new(rule, format!("the {what} of {table} {so}"))
        .with_fix("Write IF EXISTS or IF NOT EXISTS if that is fine"))
}

/// Whether the column is one of a Nested column of this name.
pub(crate) fn is_inside(column: &str, nested: &str) -> bool {
    column.strip_prefix(nested).is_some_and(|rest| rest.starts_with('.'))
}

#[cfg(test)]
mod tests {
    use super::*;

    const COLUMN: Part = Part::Column;

    fn add(name: &str, if_needed: bool) -> Change {
        Change::Add { part: COLUMN, name: name.into(), if_needed }
    }

    fn remove(name: &str, if_needed: bool) -> Change {
        Change::Remove { part: COLUMN, name: name.into(), if_needed }
    }

    fn rename(from: &str, to: &str) -> Change {
        Change::Rename { from: from.into(), to: to.into() }
    }

    fn host(columns: &[&str]) -> Facts {
        let mut facts = Facts::default();
        columns.iter().for_each(|name| facts.parts.add(COLUMN, name));
        facts
    }

    /// The commands, the columns before and after, and whether the names prove that the ALTER ran.
    #[test]
    fn a_name_may_be_freed_and_used_again() {
        type Case = (Vec<Change>, &'static [&'static str], &'static [&'static str], bool);
        let cases: [Case; 9] = [
            (vec![rename("a", "c"), add("a", false)], &["a"], &["a", "c"], true),
            (vec![remove("b", false), add("b", false)], &["b"], &["b"], false),
            (vec![add("n", false)], &["a"], &["a", "n.x", "n.y"], true),
            (vec![remove("n", false)], &["a", "n.x", "n.y"], &["a"], true),
            (vec![remove("n", false), add("n.z", false)], &["n.x"], &["n.z"], true),
            (vec![add("s", true), Change::Redefine], &["s"], &["s"], false),
            (vec![add("s", true), add("t", false)], &["s"], &["s", "t"], true),
            (vec![remove("s", true), Change::Redefine], &["a"], &["a"], false),
            (vec![rename("a", "b"), rename("b", "a")], &["a"], &["a"], false),
        ];
        for (changes, before, after, proves) in cases {
            let net = Net::of(&changes);
            assert!(net.holds(&host(after)), "{changes:?}");
            assert_eq!(net.proves(), proves, "{changes:?}");
            assert!(!proves || !net.holds(&host(before)), "{changes:?}");
            let table = Name { database: None, name: "t".into() };
            let (one, two) = (host(before), host(before));
            let seen = [("ch1".to_owned(), &one), ("ch2".to_owned(), &two)];
            assert_eq!(walk(&table, &changes, &seen).map_err(|r| r.rule), Ok(false), "{changes:?}");
        }
    }

    #[test]
    fn a_command_that_would_fail_is_refused() {
        let table = Name { database: None, name: "t".into() };
        let walk = |changes: &[Change], one: &[&str], two: &[&str]| {
            let (one, two) = (host(one), host(two));
            walk(&table, changes, &[("ch1".to_owned(), &one), ("ch2".to_owned(), &two)]).map_err(|r| r.rule)
        };
        for (changes, columns, expected) in [
            (vec![add("a", false)], vec!["a"], Err("already-there")),
            (vec![add("a", true)], vec!["a"], Ok(true)),
            (vec![add("a", true), Change::Redefine], vec!["a"], Ok(false)),
            (vec![remove("a", false)], vec!["b"], Err("not-there")),
            (vec![remove("n", true)], vec!["nn.x"], Ok(true)),
            (vec![rename("a", "b")], vec!["a", "b"], Err("already-there")),
            (vec![rename("a", "b"), remove("a", false)], vec!["a"], Err("not-there")),
            (vec![add("a", false), add("a", false)], vec![], Err("already-there")),
        ] {
            assert_eq!(walk(&changes, &columns, &columns), expected.map_err(str::to_owned), "{changes:?}");
        }
        assert_eq!(walk(&[add("a", true)], &["a"], &["b"]), Err("hosts-differ".into()));
    }
}
