//! The cluster in Docker.

use keephouse_core::Role;

use super::{NOT_CHECKED, Page, Tone, list};
use crate::backend::local::{Health, LocalNode};
use crate::terminal::Look;

pub fn nodes(cluster: &str, nodes: &[LocalNode], look: Look) -> String {
    let mut page = Page::new(look);
    if nodes.is_empty() {
        page.line(Tone::Plain, &format!("There is no local cluster `{cluster}`. `kh local up` starts one."));
        return page.finish();
    }
    let rows: Vec<_> = nodes.iter().map(row).collect();
    page.table(&["NODE", "SHARD", "RUNS", "STATE", "HTTP", "NATIVE"], &rows);
    let why = |node: &LocalNode| match &node.health {
        Health::Healthy => None,
        Health::Unhealthy(why) | Health::Unknown(why) => Some(format!("{}: {why}", node.node.name)),
    };
    list(&mut page, Tone::Caution, "Not known to be well:", &nodes.iter().filter_map(why).collect::<Vec<_>>());
    page.finish()
}

fn row(local: &LocalNode) -> Vec<(Tone, String)> {
    let node = &local.node;
    let runs: Vec<_> = [(Role::Server, "ClickHouse"), (Role::Keeper, "Keeper")]
        .into_iter()
        .filter_map(|(role, word)| node.has_role(role).then_some(word))
        .collect();
    let state = match &local.health {
        Health::Healthy => (Tone::Good, "well"),
        Health::Unhealthy(_) => (Tone::Danger, "not well"),
        Health::Unknown(_) => (Tone::Caution, NOT_CHECKED),
    };
    let here = |port: Option<u16>| (Tone::Plain, port.map_or_else(|| "-".into(), |port| format!("127.0.0.1:{port}")));
    vec![
        (Tone::Plain, node.name.clone()),
        (Tone::Plain, node.shard.clone().unwrap_or_else(|| "-".into())),
        (Tone::Plain, runs.join(", ")),
        (state.0, state.1.into()),
        here(local.http_port),
        here(local.native_port),
    ]
}
