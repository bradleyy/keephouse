//! What replication does not carry from one server to the next. Users and grants are up to `access/drift`.

use std::collections::{BTreeMap, BTreeSet};

use keephouse_core::check::{CheckCx, Finding, Looked, Severity};
use keephouse_core::sql::Query;
use keephouse_core::text::statement;
use keephouse_core::{Node, Phase, Result, Role};
use serde::Deserialize;

use super::facts::finding;
use crate::ask_each;
use crate::gaps::shows_all_rows;

#[derive(Debug, Clone, Deserialize)]
struct Function {
    name: String,
    create_query: String,
}

/// `CREATE FUNCTION` writes a file on one server only, unless it is run `ON CLUSTER`.
pub(super) async fn functions(cx: &CheckCx) -> Result<Looked> {
    let ask = |node| async move {
        shows_all_rows(&*cx.sql, node, &["functions"]).await?;
        let query = "SELECT name, create_query FROM system.functions WHERE origin = 'SQLUserDefined'";
        cx.sql.query(node, &Query::new(query)).await?.decode::<Function>()
    };
    // A node that is joining gets its functions later. If that never comes to an end, cluster/tags says so.
    let in_service = cx.topology.with_role(Role::Server).filter(|node| node.phase != Phase::Joining);
    let (answers, gaps) = ask_each(in_service, ask).await;
    Ok(gaps.finish(compare(&answers)))
}

fn compare(answers: &[(&Node, Vec<Function>)]) -> Vec<Finding> {
    let mut functions: BTreeMap<&str, BTreeMap<&str, &str>> = BTreeMap::new();
    for (node, on_node) in answers {
        for function in on_node {
            functions.entry(&function.name).or_default().insert(&node.name, &function.create_query);
        }
    }
    let judge = |(name, on): (&str, BTreeMap<&str, &str>)| {
        let list = |nodes: Vec<&str>| nodes.join(", ");
        let without: Vec<_> =
            answers.iter().map(|(node, _)| &*node.name).filter(|name| !on.contains_key(name)).collect();
        let (message, evidence) = if !without.is_empty() {
            let with = list(on.keys().copied().collect());
            let evidence = vec![format!("on: {with}"), format!("not on: {}", list(without))];
            ("an SQL function is missing on some servers; queries that use it fail there", evidence)
        } else if on.values().collect::<BTreeSet<_>>().len() > 1 {
            let mut evidence: Vec<_> =
                on.iter().take(3).map(|(node, query)| format!("{node}: {}", statement(query))).collect();
            if evidence.len() > 1 {
                evidence.push("a value in a definition is shown as `?`".into());
            }
            ("an SQL function differs between servers; the same query gives different results", evidence)
        } else {
            return None;
        };
        let fix = "Run CREATE OR REPLACE FUNCTION ... ON CLUSTER with the definition you want. To share all of them in \
                   Keeper from now on, set user_defined_zookeeper_path";
        Some(finding(Severity::Warning, name, message, evidence, fix))
    };
    functions.into_iter().filter_map(judge).collect()
}
