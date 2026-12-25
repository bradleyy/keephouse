//! Definitions compared between nodes: tables, views, functions, and who may do what.
//!
//! Changed passwords stay unseen: ClickHouse does not show them, and asking for them would leave them in
//! the logs of whatever carries the commands. Every user has one, so the check of users says so in its
//! description. Of tables only a few do, and those are named.

use std::collections::{BTreeMap, BTreeSet};

use keephouse_core::Phase;
use keephouse_core::check::{Finding, Severity};
use keephouse_schema::{Difference, Drift, Inventory, Key, Kind, Variant, diff};

use super::ddl;
use super::facts::Look;
use super::{Seen, finding, is_temporary};
use crate::Gaps;
use keephouse_core::text::{one_line, without_values};

pub(super) async fn schema(look: &Look<'_>) -> Seen {
    let (mut findings, inventories, gaps) = compare(look, |kind| !is_access(kind)).await;
    findings.extend(judge_hidden(&inventories));
    (findings, gaps)
}

pub(super) async fn access(look: &Look<'_>) -> Seen {
    let (findings, inventories, mut gaps) = compare(look, is_access).await;
    // Two things of one name, for example, which the comparison cannot always tell apart.
    for inventory in &inventories {
        for note in &inventory.notes {
            gaps.add(&inventory.node, note);
        }
    }
    (findings, gaps)
}

fn is_access(kind: Kind) -> bool {
    use Kind::{Grant, Quota, Role, RowPolicy, SettingsProfile, User};
    matches!(kind, User | Role | Grant | RowPolicy | Quota | SettingsProfile)
}

async fn compare(look: &Look<'_>, wanted: fn(Kind) -> bool) -> (Vec<Finding>, Vec<Inventory>, Gaps) {
    let (answers, gaps) = look.servers_say(|node| look.inventory(node)).await;
    // A node that is joining gets its schema later. If that never comes to an end, cluster/tags says so.
    let in_service = answers.into_iter().filter(|(node, _)| node.phase != Phase::Joining);
    let inventories: Vec<Inventory> = in_service.map(|(_, inventory)| (*inventory).clone()).collect();
    let shards: BTreeMap<_, _> = inventories.iter().map(|i| (i.node.clone(), i.shard.clone())).collect();
    let versions: Versions = inventories.iter().map(|i| (i.node.clone(), i.version.clone())).collect();
    let mut drift = differences(&inventories);
    drift.retain(|d| wanted(d.key.kind) && !is_temporary(&d.key.name));
    let judged = |d: &Drift| {
        let mut finding = judge(d, &shards)?;
        allow_for_versions(&mut finding, d, &drift, &versions);
        Some((d.key.name.clone(), finding))
    };
    let found = drift.iter().filter(|d| !reads_differently(d, &versions)).filter_map(judged).collect();
    (ddl::allow_for_queue(look, found).await, inventories, gaps)
}

fn differences(inventories: &[Inventory]) -> Vec<Drift> {
    let mut drift = diff(inventories).drift;
    // Without the user on a node there are no grants to them either, which need not be said twice.
    let absent: BTreeSet<_> = drift
        .iter()
        .filter(|d| {
            [Kind::User, Kind::Role].contains(&d.key.kind)
                && matches!(d.difference, Difference::Missing { .. } | Difference::Extra { .. })
        })
        .map(|d| d.key.name.clone())
        .collect();
    drift.retain(|d| d.key.kind != Kind::Grant || !absent.iter().any(|name| is_grant_to(&d.key.name, name)));
    drift
}

/// Version by node.
type Versions = BTreeMap<String, String>;

/// The nodes on each side of a difference, when no version is on more than one side. Then the version can be
/// the reason for it.
fn sides_by_version<'d>(sides: &[&'d [String]], versions: &Versions) -> bool {
    let of = |side: &&'d [String]| -> BTreeSet<&String> { side.iter().filter_map(|node| versions.get(node)).collect() };
    let each: Vec<_> = sides.iter().map(of).collect();
    each.iter().enumerate().all(|(i, one)| each[i + 1..].iter().all(|other| one.is_disjoint(other)))
}

/// Whether a view differs only in the types of its columns between versions: they are worked out from the
/// query, and `if(x, 'a', 'b')` is a `LowCardinality(String)` on 26.12 and a `String` on older versions.
fn reads_differently(drift: &Drift, versions: &Versions) -> bool {
    let Difference::Definition { variants } = &drift.difference else { return false };
    let sides: Vec<_> = variants.iter().map(|v| v.nodes.as_slice()).collect();
    if !matches!(drift.key.kind, Kind::View | Kind::MaterializedView) || !sides_by_version(&sides, versions) {
        return false;
    }
    let texts: Option<BTreeSet<_>> = variants.iter().map(|v| without_types(&v.value)).collect();
    texts.is_some_and(|texts| texts.len() == 1)
}

/// A view's definition with only the names in its column list, ``(`a` UInt8, `b` String)``. `None` when it has
/// none or it does not read like one.
fn without_types(definition: &str) -> Option<String> {
    let start = definition.find("(`")?;
    let (head, list) = definition.split_at(start);
    if head.contains(" AS SELECT ") || head.contains(" AS WITH ") {
        return None;
    }
    let mut names = String::new();
    let (mut depth, mut quote, mut in_name, mut escaped) = (0_u32, None, false, false);
    for (at, c) in list.char_indices() {
        if let Some(end) = quote {
            if in_name {
                names.push(c);
            }
            match c {
                _ if escaped => escaped = false,
                '\\' => escaped = true,
                _ if c == end => (quote, in_name) = (None, false),
                _ => {}
            }
            continue;
        }
        match c {
            '(' => depth += 1,
            ')' if depth == 1 => return Some(format!("{head}({names}){}", &list[at + 1..])),
            ')' => depth -= 1,
            '`' | '\'' | '"' => {
                quote = Some(c);
                in_name = c == '`' && depth == 1 && list[..at].trim_end().ends_with(['(', ',']);
                if in_name {
                    names.push(c);
                }
            }
            _ => {}
        }
    }
    None
}

/// A difference that runs between versions may be one of wording only. Of a grant, that is likely when the
/// other nodes have a grant to the same user on the same things: 26.12 splits some privileges in two.
fn allow_for_versions(finding: &mut Finding, drift: &Drift, all: &[Drift], versions: &Versions) {
    let reason = "the nodes on each side run different versions, which can print one definition in two ways";
    if let Difference::Definition { variants } = &drift.difference {
        if sides_by_version(&variants.iter().map(|v| v.nodes.as_slice()).collect::<Vec<_>>(), versions) {
            finding.evidence.push(reason.into());
        }
        return;
    }
    let without = |on: &[String]| versions.keys().filter(|node| !on.contains(node)).cloned().collect::<Vec<_>>();
    let has = |d: &Drift| match &d.difference {
        Difference::Missing { on, .. } => Some(without(on)),
        Difference::Extra { on } => Some(on.clone()),
        _ => None,
    };
    let by_version = has(drift).is_some_and(|on| sides_by_version(&[&on, &without(&on)], versions));
    if drift.key.kind != Kind::Grant || !by_version {
        return;
    }
    let object = |d: &Drift| d.key.name.split_once(" ON ").map(|(_, rest)| rest.to_owned());
    let (mine, on) = (object(drift), has(drift).unwrap_or_default());
    let others = all.iter().filter(|d| d.key.kind == Kind::Grant && d.key != drift.key && object(d) == mine);
    let counterparts: Vec<_> =
        others.filter(|d| has(d).is_some_and(|there| !there.iter().any(|n| on.contains(n)))).collect();
    if mine.is_none() || counterparts.is_empty() {
        return;
    }
    finding.severity = Severity::Info;
    finding.message = "reads differently in another version, or gives other rights there".into();
    finding.evidence.push(reason.into());
    finding.evidence.extend(counterparts.iter().map(|d| format!("the other nodes have: {}", one_line(&d.key.name))));
    finding.fix =
        Some("Compare the two lists of privileges. Once every node runs one version this goes away or stays".into());
}

/// Objects whose definition holds a secret that ClickHouse does not show, so nobody has compared it.
fn judge_hidden(inventories: &[Inventory]) -> Option<Finding> {
    let objects = inventories.iter().flat_map(|i| &i.objects).filter(|o| o.hides_secret && !is_access(o.key.kind));
    let names: BTreeSet<_> = objects.map(|o| one_line(&o.key)).collect();
    if names.is_empty() || inventories.len() < 2 {
        return None;
    }
    let mut evidence: Vec<_> = names.iter().take(10).cloned().collect();
    if names.len() > evidence.len() {
        evidence.push(format!("{} in all", names.len()));
    }
    Some(finding(
        Severity::Info,
        "hidden values",
        "some definitions hold a password or another secret. ClickHouse hides those, so they were not compared",
        evidence,
        "If one of these works on some nodes only, create it again ON CLUSTER with the right value",
    ))
}

/// Whether the statement ends with `TO name`, or `FROM name` for a `REVOKE`.
fn is_grant_to(statement: &str, name: &str) -> bool {
    let statement = statement.trim_end_matches(" WITH GRANT OPTION").trim_end_matches(" WITH ADMIN OPTION");
    let to = statement.rsplit_once(" TO ").or_else(|| statement.rsplit_once(" FROM "));
    to.is_some_and(|(_, to)| to.trim_matches('`') == name)
}

/// The subject of a finding, and a line about the rights when it cannot name them all. A grant may list a hundred, and to
/// whom it is given stands at the end.
fn named(key: &Key) -> (String, Option<String>) {
    const LONGEST: usize = 100;
    let text = key.to_string();
    let end = if key.kind == Kind::Grant { text.rfind(" ON ").or_else(|| text.rfind(" TO ")) } else { None };
    let (rights, to_whom) = text.split_at(end.unwrap_or(text.len()));
    match rights.char_indices().nth(LONGEST).filter(|_| end.is_some()) {
        Some((cut, _)) => (one_line(format!("{}...{to_whom}", &rights[..cut])), Some(one_line(rights))),
        None => (one_line(text), None),
    }
}

/// Each definition with its nodes, and `?` for the values in it.
fn definitions(drift: &Drift, variants: &[Variant]) -> Vec<String> {
    let variants: Vec<_> =
        variants.iter().map(|v| Variant { nodes: v.nodes.clone(), value: without_values(&v.value) }).collect();
    let texts: BTreeSet<_> = variants.iter().map(|v| v.value.clone()).collect();
    let differ_in_a_value = texts.len() < variants.len();
    let shown = Drift { key: drift.key.clone(), difference: Difference::Definition { variants } };
    let mut lines: Vec<_> = shown.to_string().lines().skip(1).map(|line| one_line(line.trim())).collect();
    lines.extend(differ_in_a_value.then(|| "they differ in a value, which is shown as `?`".into()));
    lines
}

fn judge(drift: &Drift, shards: &BTreeMap<String, Option<String>>) -> Option<Finding> {
    let (subject, rights) = named(&drift.key);
    let detail = || drift.to_string().lines().skip(1).map(|line| one_line(line.trim())).collect::<Vec<_>>();
    let repair = "Decide which one is right, then run the statement that is missing on the other nodes. ON CLUSTER runs it \
                  everywhere at once";
    match &drift.difference {
        Difference::Missing { on, present_on, detached_on } => {
            let mut evidence = vec![format!("on {}", present_on.join(", ")), format!("not on {}", on.join(", "))];
            evidence.extend(rights);
            if !detached_on.is_empty() {
                evidence.push(format!("detached on {}: ATTACH TABLE brings it back", detached_on.join(", ")));
            }
            Some(judge_presence(drift, subject, present_on, shards, evidence))
        }
        Difference::Extra { on } => {
            let evidence = [format!("only on {}", on.join(", "))].into_iter().chain(rights).collect();
            Some(judge_presence(drift, subject, on, shards, evidence))
        }
        Difference::Definition { variants } => Some(finding(
            if drift.key.kind == Kind::RowPolicy { Severity::Critical } else { Severity::Warning },
            subject,
            "is defined differently on different nodes, so the same query gives another result or fails depending on the \
             node",
            definitions(drift, variants),
            repair,
        )),
        Difference::HiddenValue { groups } => Some(finding(
            Severity::Warning,
            subject,
            "has another password or other hidden value on some nodes",
            groups.iter().map(|nodes| format!("the same on {}", nodes.join(", "))).collect(),
            repair,
        )),
        Difference::Storage { .. } => Some(finding(
            Severity::Warning,
            subject,
            "is kept in Keeper by some nodes and on their own disk by others, so a later change does not reach every node",
            detail(),
            "Drop it on the nodes that keep it on their own disk; they then use the one in Keeper",
        )),
        Difference::SharedAcrossShards { .. } => Some(finding(
            Severity::Info,
            subject,
            "replicates between shards, so every shard has all of its rows: right for a small table that each node needs, \
             and wrong for one that is split over the shards",
            detail(),
            "If the table should be split, its Keeper path lacks {shard}: create a new table with the right path, and copy \
             the rows",
        )),
        Difference::Uuid { .. } => Some(finding(
            Severity::Info,
            subject,
            "has different UUIDs on nodes that replicate it. It works, but a statement that names the UUID works on some \
             nodes only",
            detail(),
            "Nothing to do now. Create new tables ON CLUSTER, which gives them the same UUID everywhere",
        )),
        // Checks of their own look for these, with more to say about them.
        Difference::SeparateReplicaSets { .. } | Difference::NotReplicated { .. } => None,
    }
}

fn judge_presence(
    drift: &Drift,
    subject: String,
    present: &[String],
    shards: &BTreeMap<String, Option<String>>,
    evidence: Vec<String>,
) -> Finding {
    // The server deletes a dropped table minutes later, and with it what Keeper knows of a new one in its place.
    let wait = if drift.key.kind == Kind::Table {
        ". On a node that dropped it a short while ago, wait first until it is gone from system.dropped_tables there"
    } else {
        ""
    };
    // Some clusters keep a table in one shard on purpose. Then all its replicas have it.
    let has = |node: &String| present.contains(node);
    let uneven = shards.iter().any(|(node, shard)| {
        !has(node) && (shard.is_none() || shards.iter().any(|(other, theirs)| theirs == shard && has(other)))
    });
    if !uneven && !is_access(drift.key.kind) {
        return finding(
            Severity::Info,
            subject,
            "exists in some shards only, so a Distributed table over it fails on the others",
            evidence,
            format!("If that is not on purpose, create it on the shards that lack it{wait}"),
        );
    }
    finding(
        if drift.key.kind == Kind::RowPolicy { Severity::Critical } else { Severity::Warning },
        subject,
        "exists on some nodes only, so the same query works or fails depending on the node",
        evidence,
        format!(
            "Create it on the nodes that lack it, or drop it on the others. ON CLUSTER does either everywhere at once{wait}"
        ),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grants_are_matched_to_whom_they_are_given() {
        assert!(is_grant_to("GRANT SELECT ON app.* TO reader", "reader"));
        assert!(is_grant_to("GRANT SELECT ON app.* TO `odd name` WITH GRANT OPTION", "odd name"));
        assert!(is_grant_to("REVOKE SELECT ON app.x FROM reader", "reader"));
        assert!(!is_grant_to("GRANT SELECT ON app.* TO reader", "read"));
        assert!(!is_grant_to("GRANT reader TO boss", "reader"));
    }

    #[test]
    fn a_view_reads_the_same_with_other_types() {
        let view = |list: &str| format!("CREATE VIEW app.v ({list}) AS SELECT f(`x`, '(') AS a FROM t");
        let of = |list: &str| without_types(&view(list)).unwrap();
        assert_eq!(of("`a` LowCardinality(String), `b` UInt8"), of("`a` String, `b` UInt8"));
        assert_eq!(of("`a` Enum8('x), `z`' = 1)"), of("`a` String"));
        assert_ne!(of("`a` String, `c` UInt8"), of("`a` String, `b` UInt8"));
        assert_eq!(of("`a` Tuple(`x` UInt8, `y` String)"), "CREATE VIEW app.v (`a`) AS SELECT f(`x`, '(') AS a FROM t");
        assert_eq!(without_types("CREATE VIEW app.v AS SELECT (`x`)"), None);
    }

    fn versions() -> Versions {
        let node = |name: &str, version: &str| (name.to_owned(), version.to_owned());
        [node("a", "26.3"), node("b", "26.3"), node("c", "26.12"), node("d", "26.12")].into()
    }

    fn between(kind: Kind, one: (&[&str], &str), other: (&[&str], &str)) -> Drift {
        let variant = |(nodes, value): (&[&str], &str)| Variant {
            nodes: nodes.iter().map(|&n| n.into()).collect(),
            value: value.into(),
        };
        let key = Key { kind, database: Some("app".into()), name: "v".into() };
        Drift { key, difference: Difference::Definition { variants: vec![variant(one), variant(other)] } }
    }

    #[test]
    fn a_view_is_excused_only_for_types_and_only_between_versions() {
        let (old, new) = (
            "CREATE VIEW v (`a` String) AS SELECT 1 AS a",
            "CREATE VIEW v (`a` LowCardinality(String)) AS SELECT 1 AS a",
        );
        let other = "CREATE VIEW v (`a` String) AS SELECT 2 AS a";
        let excused = |d: Drift| reads_differently(&d, &versions());
        assert!(excused(between(Kind::View, (&["a", "b"], old), (&["c", "d"], new))));
        assert!(!excused(between(Kind::View, (&["a", "b"], old), (&["c", "d"], other))), "another query");
        assert!(!excused(between(Kind::View, (&["a"], old), (&["b", "c", "d"], new))), "within one version");
        assert!(!excused(between(Kind::Table, (&["a", "b"], old), (&["c", "d"], new))), "a table has its own types");
    }

    #[test]
    fn a_grant_is_excused_only_for_one_that_stands_in_its_place() {
        let grant = |name: &str, on: &[&str]| Drift {
            key: Key { kind: Kind::Grant, database: None, name: name.into() },
            difference: Difference::Extra { on: on.iter().map(|&n| n.into()).collect() },
        };
        let severity = |all: &[Drift]| {
            let mut found = judge(&all[0], &BTreeMap::new()).unwrap();
            allow_for_versions(&mut found, &all[0], all, &versions());
            found.severity
        };
        let old = grant("GRANT SHOW ON *.* TO kim", &["a", "b"]);
        let new = grant("GRANT SHOW, SHOW FILESYSTEM CACHES ON *.* TO kim", &["c", "d"]);
        let elsewhere = grant("GRANT SELECT ON app.* TO kim", &["c", "d"]);
        assert_eq!(severity(&[old.clone(), new.clone()]), Severity::Info);
        assert_eq!(severity(&[old.clone(), elsewhere]), Severity::Warning, "nothing in its place");
        assert_eq!(severity(&[grant("GRANT SHOW ON *.* TO kim", &["a"]), new]), Severity::Warning, "missing on b too");
    }

    #[test]
    fn a_table_is_not_created_where_an_old_one_is_being_deleted() {
        let fix = |kind: Kind, shard_of_s2r1: &str| {
            let key = Key { kind, database: Some("app".into()), name: "events".into() };
            let drift = Drift { key, difference: Difference::Extra { on: vec!["s1r1".into()] } };
            let shards =
                [("s1r1", "1"), ("s2r1", shard_of_s2r1)].map(|(node, shard)| (node.into(), Some(shard.into())));
            let found = judge(&drift, &shards.into()).unwrap();
            (found.severity, found.fix.unwrap().contains("wait first until it is gone from system.dropped_tables"))
        };
        assert_eq!(fix(Kind::Table, "1"), (Severity::Warning, true));
        assert_eq!(fix(Kind::Table, "2"), (Severity::Info, true), "a whole shard lacks it");
        assert_eq!(fix(Kind::View, "1"), (Severity::Warning, false));
    }

    #[test]
    fn a_role_that_some_nodes_keep_on_their_own_disk_is_found() {
        let variant = |node: &str, value: &str| Variant { nodes: vec![node.into()], value: value.into() };
        let variants = vec![variant("s1r1", "replicated"), variant("s1r2", "local_directory")];
        let key = Key { kind: Kind::Role, database: None, name: "analyst".into() };
        let found = judge(&Drift { key, difference: Difference::Storage { variants } }, &BTreeMap::new()).unwrap();
        assert_eq!((found.severity, found.subject.as_str()), (Severity::Warning, "role analyst"));
        assert!(
            found.evidence.iter().any(|line| line.contains("s1r2") && line.contains("local_directory")),
            "{found:?}"
        );
    }
}
