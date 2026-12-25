//! Tables compared between nodes.

use std::collections::BTreeMap;

use keephouse_core::Node;
use keephouse_core::check::{Finding, Severity};
use keephouse_server::system::{self, Table};

use super::facts::Look;
use super::replicas::quoted;
use super::{Seen, finding, is_temporary};

pub(super) async fn unreplicated(look: &Look<'_>) -> Seen {
    let ask = |node| async move {
        look.shows_all_tables(node).await?;
        system::tables(&*look.cx.sql, node).await
    };
    let (answers, gaps) = look.servers_say(ask).await;
    // A server without a peer has nobody to replicate to.
    let paired: Vec<_> = look.shards().await.into_values().filter(|nodes| nodes.len() > 1).flatten().collect();
    let mut copies: BTreeMap<_, Vec<_>> = BTreeMap::new();
    for (node, tables) in answers.iter().filter(|(node, _)| paired.iter().any(|n| n.id == node.id)) {
        for table in tables.iter().filter(|t| should_replicate(t)) {
            copies.entry((&table.database, &table.name)).or_default().push((*node, table));
        }
    }
    (copies.into_values().filter_map(|copies| judge_unreplicated(&copies)).collect(), gaps)
}

/// Rows for another shard that wait in a `Distributed` table or a buffer are on their way, not stored.
fn should_replicate(table: &Table) -> bool {
    let passing = ["Distributed", "Buffer"].contains(&table.engine.as_str());
    let empty_but_ready = !table.is_replicated() && table.engine.ends_with("MergeTree");
    !passing && !is_temporary(&table.name) && (table.may_hold_unreplicated_rows() || empty_but_ready)
}

fn judge_unreplicated(copies: &[(&Node, &Table)]) -> Option<Finding> {
    let (_, table) = copies.first()?;
    let evidence = copies
        .iter()
        .map(|(node, t)| {
            let count = |n: Option<u64>, unit| n.map_or_else(|| format!("unknown {unit}"), |n| format!("{n} {unit}"));
            format!("{}: {}, {}, engine {}", node.name, count(t.rows, "rows"), count(t.bytes, "bytes"), t.engine)
        })
        .collect();
    let name = quoted(&table.database, &table.name);
    let subject = format!("{}.{}", table.database, table.name);
    let fix = if table.engine.ends_with("MergeTree") {
        format!(
            "In each shard pick the server with the most complete copy. On every other server first copy the rows that exist \
             only there to another table. Then run DETACH TABLE {name}; ATTACH TABLE {name} AS REPLICATED; SYSTEM RESTORE \
             REPLICA {name} on the one you picked. On the others run DROP TABLE {name} SYNC, create the table again with the \
             same UUID, and insert the rows you saved"
        )
    } else {
        "Move the rows to a table with a Replicated engine".into()
    };
    if copies.iter().any(|(_, t)| t.may_hold_unreplicated_rows()) {
        let message = "the table does not replicate: its rows are on this machine only and are lost with it";
        return Some(finding(Severity::Critical, subject, message, evidence, fix));
    }
    let message = "the table does not replicate: it is empty now, but rows written to it would be on one machine only";
    Some(finding(Severity::Warning, subject, message, evidence, fix))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(engine: &str, rows: Option<u64>, bytes: Option<u64>) -> Table {
        Table {
            database: "app".into(),
            name: "t".into(),
            uuid: String::new(),
            engine: engine.into(),
            rows,
            bytes,
            has_own_data: true,
            storage_policy: String::new(),
        }
    }

    #[test]
    fn no_advice_drops_rows_that_only_one_server_has() {
        let sim = keephouse_testkit::SimCluster::shape(1, 2).build();
        let nodes = ["s1r1", "s1r2"].map(|name| sim.node(name));
        let (one, other) = (table("MergeTree", Some(5), Some(100)), table("MergeTree", Some(7), Some(100)));
        let fix = judge_unreplicated(&[(&nodes[0], &one), (&nodes[1], &other)]).unwrap().fix.unwrap();
        let at = |words: &str| fix.find(words).unwrap_or_else(|| panic!("no `{words}` in: {fix}"));
        assert!(at("copy the rows that exist only there") < at("DETACH TABLE"));
        assert!(at("DROP TABLE") < at("insert the rows you saved"));
    }

    #[test]
    fn only_tables_that_store_rows_have_to_replicate() {
        assert!(should_replicate(&table("MergeTree", Some(5), Some(100))));
        assert!(should_replicate(&table("ReplacingMergeTree", Some(0), Some(0))));
        assert!(should_replicate(&table("Log", Some(5), Some(100))));
        assert!(!should_replicate(&table("Log", Some(0), Some(0))));
        assert!(!should_replicate(&table("ReplicatedMergeTree", Some(5), Some(100))));
        assert!(!should_replicate(&table("Distributed", None, Some(4096))));
        let filling = Table { name: "_tmp_replace_1f_ab".into(), ..table("MergeTree", Some(5), Some(100)) };
        assert!(!should_replicate(&filling));
    }
}
