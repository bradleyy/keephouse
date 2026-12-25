//! How the schemas of several nodes differ.

use std::collections::BTreeSet;
use std::fmt;

use crate::definition::without_uuids;
use crate::inventory::{Inventory, Key, Kind, Object, Stored, grouped};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Drift {
    pub key: Key,
    pub difference: Difference,
}

/// Lists of nodes are in the order the nodes were given.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Difference {
    /// At least half of the nodes have it.
    Missing {
        on: Vec<String>,
        present_on: Vec<String>,
        /// Those of `on` where it is only detached.
        detached_on: Vec<String>,
    },
    /// Fewer than half of the nodes have it.
    Extra {
        on: Vec<String>,
    },
    Definition {
        variants: Vec<Variant>,
    },
    /// The definitions look the same, but a password or another hidden value in them is not.
    HiddenValue {
        groups: Vec<Vec<String>>,
    },
    /// Some keep it in Keeper and others on their own disk, where changes do not reach them.
    Storage {
        variants: Vec<Variant>,
    },
    /// The nodes are of one shard, but this table is in different places in Keeper. Each looks
    /// healthy, and none gets the rows of the others.
    SeparateReplicaSets {
        sets: Vec<ReplicaSet>,
    },
    /// Nodes of different shards replicate this table to each other, so the shards' rows are mixed.
    SharedAcrossShards {
        sets: Vec<ReplicaSet>,
    },
    /// The replicas do share rows. A Keeper path with `{uuid}` in it would come out differently.
    Uuid {
        variants: Vec<Variant>,
    },
}

/// What some of the nodes have.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Variant {
    pub nodes: Vec<String>,
    /// The normalized definition, the place it is kept in, or the UUID.
    pub value: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicaSet {
    pub keeper: String,
    pub path: String,
    pub nodes: Vec<String>,
}

type Present<'a> = Vec<(&'a Inventory, &'a Object)>;

/// Compare the schemas of two or more nodes. Put the most trusted one first.
///
/// Nodes with the same `shard` macro are expected to replicate to each other, and others not to.
#[must_use]
pub fn diff(inventories: &[Inventory]) -> Vec<Drift> {
    let keys: BTreeSet<&Key> = inventories.iter().flat_map(|i| i.objects.iter().map(|object| &object.key)).collect();
    let mut drift = Vec::new();
    for key in keys {
        let present: Present<'_> = inventories.iter().filter_map(|i| Some((i, i.get(key)?))).collect();
        let found = [
            presence(key, inventories, &present),
            contents(&present),
            storage(&present),
            replica_sets(&present),
            shared_across_shards(&present),
            uuids(&present),
        ];
        drift.extend(found.into_iter().flatten().map(|difference| Drift { key: key.clone(), difference }));
    }
    drift
}

fn nodes<'a>(inventories: impl IntoIterator<Item = &'a Inventory>) -> Vec<String> {
    inventories.into_iter().map(|i| i.node.clone()).collect()
}

fn presence(key: &Key, all: &[Inventory], present: &Present<'_>) -> Option<Difference> {
    // One line for a missing database or view is enough. What is in it is missing too.
    let expected = |inventory: &&Inventory| {
        let Some(database) = key.database.as_ref().filter(|_| key.kind >= Kind::Table) else { return true };
        let view = Key::within(Kind::MaterializedView, database, &key.name);
        inventory.get(&Key::new(Kind::Database, database)).is_some()
            && (key.kind != Kind::InnerTable || inventory.get(&view).is_some())
    };
    let missing: Vec<&Inventory> = all.iter().filter(|i| i.get(key).is_none()).filter(expected).collect();
    if missing.is_empty() {
        return None;
    }
    if present.len() * 2 < all.len() {
        return Some(Difference::Extra { on: nodes(present.iter().map(|(i, _)| *i)) });
    }
    let detached = missing.iter().filter(|i| {
        key.kind >= Kind::Table && i.detached.iter().any(|d| d.database == key.database && d.name == key.name)
    });
    Some(Difference::Missing {
        detached_on: nodes(detached.copied()),
        on: nodes(missing),
        present_on: nodes(present.iter().map(|(i, _)| *i)),
    })
}

/// Variants in the order in which the nodes that have them were given.
fn variants(present: &Present<'_>, value: impl Fn(&Object) -> Option<&str>) -> Vec<Variant> {
    let mut variants: Vec<Variant> = Vec::new();
    for (inventory, object) in present {
        let Some(value) = value(object) else { continue };
        match variants.iter_mut().find(|variant| variant.value == value) {
            Some(variant) => variant.nodes.push(inventory.node.clone()),
            None => variants.push(Variant { nodes: vec![inventory.node.clone()], value: value.to_owned() }),
        }
    }
    variants
}

fn contents(present: &Present<'_>) -> Option<Difference> {
    let variants = variants(present, |object| Some(&object.normalized));
    if variants.len() > 1 {
        return Some(Difference::Definition { variants });
    }
    let groups = hidden_values(present);
    (groups.len() > 1).then_some(Difference::HiddenValue { groups })
}

fn storage(present: &Present<'_>) -> Option<Difference> {
    let variants = variants(present, |object| match object.stored {
        Stored::Locally => Some("on its own disk"),
        Stored::InKeeper => Some("in Keeper"),
        Stored::Unknown => None,
    });
    (variants.len() > 1).then_some(Difference::Storage { variants })
}

/// Nodes with the same secrets, as far as that is known.
fn hidden_values(present: &Present<'_>) -> Vec<Vec<String>> {
    let mut groups: Vec<(&Object, Vec<String>)> = Vec::new();
    for (inventory, object) in present.iter().filter(|(_, object)| object.digest.is_some()) {
        match groups.iter_mut().find(|(other, _)| !hidden_value_differs(other, object)) {
            Some((_, nodes)) => nodes.push(inventory.node.clone()),
            None => groups.push((object, vec![inventory.node.clone()])),
        }
    }
    groups.into_iter().map(|(_, nodes)| nodes).collect()
}

/// Whether the secrets in two definitions with the same normalized text are known to differ.
pub(crate) fn hidden_value_differs(a: &Object, b: &Object) -> bool {
    // The hash is over the whole statement, so it says something only when the rest is the same.
    a.digest.is_some()
        && b.digest.is_some()
        && a.digest != b.digest
        && without_uuids(&a.definition) == without_uuids(&b.definition)
}

fn replica(object: &Object) -> Option<(&str, &str)> {
    let id = object.table.as_ref()?.replica.as_ref()?;
    Some((&id.keeper, &id.path))
}

fn sets<'a>(places: impl IntoIterator<Item = (String, (&'a str, &'a str))>) -> Vec<ReplicaSet> {
    grouped(places)
        .into_iter()
        .map(|((keeper, path), nodes)| ReplicaSet { keeper: keeper.to_owned(), path: path.to_owned(), nodes })
        .collect()
}

fn replica_sets(present: &Present<'_>) -> Option<Difference> {
    let shards: BTreeSet<_> = present.iter().map(|(i, _)| &i.shard).collect();
    let separate = shards.into_iter().flat_map(|shard| {
        let nodes = present.iter().filter(|(i, _)| &i.shard == shard);
        let sets = sets(nodes.filter_map(|(i, object)| Some((i.node.clone(), replica(object)?))));
        if sets.len() > 1 { sets } else { Vec::new() }
    });
    let sets: Vec<ReplicaSet> = separate.collect();
    (!sets.is_empty()).then_some(Difference::SeparateReplicaSets { sets })
}

fn shared_across_shards(present: &Present<'_>) -> Option<Difference> {
    let mut sets = sets(present.iter().filter_map(|(i, object)| Some((i.node.clone(), replica(object)?))));
    let shard = |node: &String| present.iter().find(|(i, _)| &i.node == node).and_then(|(i, _)| i.shard.as_ref());
    sets.retain(|set| set.nodes.iter().map(shard).collect::<BTreeSet<_>>().len() > 1);
    (!sets.is_empty()).then_some(Difference::SharedAcrossShards { sets })
}

fn uuids(present: &Present<'_>) -> Option<Difference> {
    let places: BTreeSet<_> = present.iter().map(|(_, object)| replica(object)).collect();
    if places.len() != 1 || places.contains(&None) {
        return None;
    }
    let variants = variants(present, |object| object.uuid.as_deref());
    (variants.len() > 1).then_some(Difference::Uuid { variants })
}

impl fmt::Display for Drift {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: ", self.key)?;
        match &self.difference {
            Difference::Missing { on, present_on, detached_on } => {
                write!(f, "missing on {}, exists on {}", on.join(", "), present_on.join(", "))?;
                if !detached_on.is_empty() {
                    write!(f, " (detached on {})", detached_on.join(", "))?;
                }
                Ok(())
            }
            Difference::Extra { on } => write!(f, "exists only on {}", on.join(", ")),
            Difference::Definition { variants } => {
                f.write_str("differs")?;
                let texts: Vec<&str> = variants.iter().map(|variant| variant.value.as_str()).collect();
                for (variant, text) in variants.iter().zip(where_they_differ(&texts)) {
                    write!(f, "\n    {}: {text}", variant.nodes.join(", "))?;
                }
                Ok(())
            }
            Difference::HiddenValue { groups } => {
                f.write_str("a hidden value in it, such as a password, differs")?;
                groups.iter().enumerate().try_for_each(|(i, nodes)| {
                    write!(f, "\n    {}: {} value", nodes.join(", "), if i == 0 { "one" } else { "another" })
                })
            }
            Difference::Storage { variants } => {
                f.write_str("not every node will see changes to it")?;
                variants.iter().try_for_each(|v| write!(f, "\n    {}: kept {}", v.nodes.join(", "), v.value))
            }
            Difference::SeparateReplicaSets { sets } => {
                f.write_str("the replicas do not share their rows, because they use different places in Keeper")?;
                write_sets(f, sets)
            }
            Difference::SharedAcrossShards { sets } => {
                f.write_str("nodes of different shards share one place in Keeper, so their rows are mixed")?;
                write_sets(f, sets)
            }
            Difference::Uuid { variants } => {
                f.write_str("replicates, but has different UUIDs")?;
                variants.iter().try_for_each(|v| write!(f, "\n    {}: {}", v.nodes.join(", "), v.value))
            }
        }
    }
}

fn write_sets(f: &mut fmt::Formatter<'_>, sets: &[ReplicaSet]) -> fmt::Result {
    sets.iter().try_for_each(|set| {
        let keeper = if set.keeper == "default" { String::new() } else { format!("{}:", set.keeper) };
        write!(f, "\n    {}: {keeper}{}", set.nodes.join(", "), set.path)
    })
}

/// The texts without the long stretches they have in common at both ends.
fn where_they_differ(texts: &[&str]) -> Vec<String> {
    const KEEP: usize = 40;
    let chars: Vec<Vec<char>> = texts.iter().map(|text| text.chars().collect()).collect();
    let Some(first) = chars.first() else { return Vec::new() };
    let shortest = chars.iter().map(Vec::len).min().unwrap_or(0);
    let same = |at: &dyn Fn(&Vec<char>, usize) -> char, limit: usize| {
        (0..limit).take_while(|&i| chars.iter().all(|text| at(text, i) == at(first, i))).count()
    };
    let start = same(&|text, i| text[i], shortest);
    let end = same(&|text, i| text[text.len() - 1 - i], shortest - start);
    let (start, end) = (start.saturating_sub(KEEP), end.saturating_sub(KEEP));
    chars
        .iter()
        .map(|text| {
            let middle: String = text[start..text.len() - end].iter().collect();
            format!("{}{middle}{}", if start > 0 { "…" } else { "" }, if end > 0 { "…" } else { "" })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::inventory::fixtures::{digest, node, object, table};

    const REPLICATED: &str = "(`id` UInt64) ENGINE = ReplicatedMergeTree('/t', '{replica}') ORDER BY id";

    fn replicated(name: &str, path: &str) -> Object {
        table(name, REPLICATED, Some(path))
    }

    fn grant(text: &str) -> Object {
        object(Key::new(Kind::Grant, text), text)
    }

    #[test]
    fn two_equal_nodes_do_not_differ() {
        let nodes = ["a", "b"].map(|name| node(name, vec![replicated("t", "/t"), grant("GRANT SELECT ON *.* TO u")]));
        assert_eq!(diff(&nodes), []);
    }

    #[test]
    fn everything_that_differs_is_named() {
        let wide = |change: &str| {
            let columns: String = (0..40).map(|n| format!("`column_{n}` UInt64, ")).collect();
            table("wide", &format!("({columns}`last` {change}) ENGINE = Null"), None)
        };
        let collection = |text: &str| {
            let hidden = object(Key::new(Kind::NamedCollection, "nc"), "CREATE NAMED COLLECTION nc AS a = '[HIDDEN]'");
            digest(hidden, text)
        };
        let view = |uuid: &str| Object { uuid: Some(uuid.into()), ..replicated("moved", "/moved") };
        let in_keeper = Object { stored: Stored::InKeeper, ..object(Key::new(Kind::Role, "r"), "CREATE ROLE r") };
        let mut nodes = [
            node(
                "a",
                vec![
                    replicated("t", "/t/1"),
                    replicated("gone", "/gone"),
                    view("1"),
                    wide("UInt8"),
                    collection("x"),
                    in_keeper,
                    grant("GRANT SELECT ON *.* TO u"),
                ],
            ),
            node(
                "b",
                vec![
                    replicated("t", "/t/2"),
                    view("2"),
                    wide("UInt16"),
                    collection("y"),
                    object(Key::new(Kind::Role, "r"), "CREATE ROLE r"),
                    table("local", "(`id` UInt64) ENGINE = MergeTree ORDER BY id", None),
                ],
            ),
            node(
                "c",
                vec![
                    replicated("t", "/t/1"),
                    replicated("gone", "/gone"),
                    view("1"),
                    wide("UInt8"),
                    object(Key::new(Kind::NamedCollection, "nc"), "CREATE NAMED COLLECTION nc AS a = '[HIDDEN]'"),
                    object(Key::new(Kind::Role, "r"), "CREATE ROLE r"),
                    grant("GRANT SELECT ON *.* TO u"),
                ],
            ),
        ];
        nodes[1].detached.push(Key::within(Kind::Table, "db", "gone"));
        let found = diff(&nodes).iter().map(ToString::to_string).collect::<Vec<_>>().join("\n");
        insta::assert_snapshot!(found, @r"
        named collection nc: a hidden value in it, such as a password, differs
            a: one value
            b: another value
        role r: not every node will see changes to it
            a: kept in Keeper
            b, c: kept on its own disk
        GRANT SELECT ON *.* TO u: missing on b, exists on a, c
        table db.gone: missing on b, exists on a, c (detached on b)
        table db.local: exists only on b
        table db.moved: replicates, but has different UUIDs
            a, c: 1
            b: 2
        table db.t: the replicas do not share their rows, because they use different places in Keeper
            a, c: /t/1
            b: /t/2
        table db.wide: differs
            a, c: … UInt64, `column_39` UInt64, `last` UInt8) ENGINE = Null
            b: … UInt64, `column_39` UInt64, `last` UInt16) ENGINE = Null
        ");
    }

    #[test]
    fn a_missing_database_is_one_difference() {
        let mut empty = node("b", vec![]);
        empty.objects.clear();
        let found = diff(&[node("a", vec![replicated("t", "/t")]), empty]);
        assert_eq!(found.iter().map(|d| &d.key).collect::<Vec<_>>(), [&Key::new(Kind::Database, "db")]);
    }

    #[test]
    fn shards_have_paths_of_their_own() {
        let shard = |name: &str, shard: &str, path: &str| Inventory {
            shard: Some(shard.into()),
            ..node(name, vec![replicated("t", path)])
        };
        assert_eq!(diff(&[shard("a", "01", "/01/t"), shard("b", "02", "/02/t")]), []);
        // The same path is no better: then one shard gets the rows of the other.
        let found = diff(&[shard("a", "01", "/t"), shard("b", "02", "/t")]);
        let [Drift { difference: Difference::SharedAcrossShards { .. }, .. }] = found[..] else { panic!("{found:?}") };
    }
}
