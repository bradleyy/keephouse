//! What a local node runs at first boot: its place in the cluster, and the service to start.

use std::fmt::Write;

use keephouse_core::{Role, Topology};

/// The name of the local cluster inside ClickHouse, for `ON CLUSTER` and the `{cluster}` macro.
pub const CLICKHOUSE_CLUSTER: &str = "main";

/// What a local node does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LocalRole {
    Server { shard: String, replica: String },
    Keeper { id: u32 },
}

/// The other nodes, by the address they are reached at.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Peers {
    pub keepers: Vec<(u32, String)>,
    /// Shard and host.
    pub servers: Vec<(String, String)>,
}

/// User data for a node that joins the cluster in `topology`, where the others reach it as `host`. That has
/// to be its tag `keephouse:host` too. The nodes that are there already do not learn about it from this:
/// their own configuration has to change as well.
#[must_use]
pub fn user_data(topology: &Topology, role: &LocalRole, host: &str) -> String {
    let mut peers = Peers::default();
    for node in topology.live() {
        if let Some(id) = node.keeper_id.filter(|_| node.has_role(Role::Keeper)) {
            peers.keepers.push((id, node.host.clone()));
        }
        if let Some(shard) = node.shard.clone().filter(|_| node.has_role(Role::Server)) {
            peers.servers.push((shard, node.host.clone()));
        }
    }
    render(&peers, role, host)
}

/// `peers` does not have to list the node itself. A node that takes over the name of another one is that
/// one's successor.
pub(crate) fn render(peers: &Peers, role: &LocalRole, host: &str) -> String {
    match role {
        LocalRole::Server { shard, replica } => server(peers, shard, replica, host),
        LocalRole::Keeper { id } => keeper(peers, *id, host),
    }
}

fn server(peers: &Peers, shard: &str, replica: &str, host: &str) -> String {
    let others = peers.servers.iter().filter(|(_, other)| other != host).map(|(s, other)| (s.as_str(), other.as_str()));
    let mut servers: Vec<(&str, &str)> = others.chain([(shard, host)]).collect();
    // ClickHouse numbers shards by their position, and every node has to give them the same numbers, also
    // when keephouse writes this list anew.
    let number = |shard: &str| shard.parse::<u64>().ok();
    let numbers = servers.iter().all(|(shard, _)| number(shard).is_some());
    servers.sort_by_key(|(shard, host)| (number(shard).filter(|_| numbers), *shard, *host));
    let mut shards = String::new();
    for group in servers.chunk_by(|a, b| a.0 == b.0) {
        shards.push_str("    <shard><internal_replication>true</internal_replication>\n");
        for (_, host) in group {
            let _ = writeln!(shards, "      <replica><host>{}</host><port>9000</port></replica>", text(host));
        }
        shards.push_str("    </shard>\n");
    }
    let keepers: String = peers
        .keepers
        .iter()
        .map(|(_, host)| format!("    <node><host>{}</host><port>9181</port></node>\n", text(host)))
        .collect();
    let (shard, replica, host) = (text(shard), text(replica), text(host));
    let own = format!(
        "<clickhouse>
  <macros><cluster>{CLICKHOUSE_CLUSTER}</cluster><shard>{shard}</shard><replica>{replica}</replica></macros>
  <interserver_http_host>{host}</interserver_http_host>
</clickhouse>"
    );
    let lists = format!(
        "<clickhouse>
  <remote_servers replace=\"1\"><{CLICKHOUSE_CLUSTER}>
{shards}  </{CLICKHOUSE_CLUSTER}></remote_servers>
  <zookeeper replace=\"1\">
{keepers}  </zookeeper>
</clickhouse>"
    );
    let folder = "/etc/clickhouse-server/config.d";
    script(
        "clickhouse-server",
        &[(format!("{folder}/20-keephouse-node.xml"), own), (format!("{folder}/zz-keephouse-cluster.xml"), lists)],
    )
}

fn keeper(peers: &Peers, id: u32, host: &str) -> String {
    let others = peers.keepers.iter().filter(|(other, name)| *other != id && name != host);
    let mut members: Vec<(u32, &str)> = others.map(|(other, host)| (*other, host.as_str())).collect();
    members.push((id, host));
    members.sort_unstable();
    let members: String = members
        .iter()
        .map(|(id, host)| {
            format!("    <server><id>{id}</id><hostname>{}</hostname><port>9234</port></server>\n", text(host))
        })
        .collect();
    let own = format!("<clickhouse><keeper_server><server_id>{id}</server_id></keeper_server></clickhouse>");
    let lists = format!(
        "<clickhouse><keeper_server>
  <raft_configuration replace=\"1\">
{members}  </raft_configuration>
</keeper_server></clickhouse>"
    );
    let folder = "/etc/clickhouse-keeper/keeper_config.d";
    script(
        "clickhouse-keeper",
        &[(format!("{folder}/20-keephouse-node.xml"), own), (format!("{folder}/zz-keephouse-members.xml"), lists)],
    )
}

/// The files have the names that keephouse-bootstrap gives them on EC2, so that an operation which changes
/// who is in the cluster finds and replaces the lists. The lists say no more than its own do: any other
/// setting for Keeper would get lost then, and every server would open a new session at the same time.
fn script(unit: &str, files: &[(String, String)]) -> String {
    let mut script = String::from("#!/bin/sh\nset -eu\n");
    for (path, xml) in files {
        let _ = write!(script, "cat >{path} <<'XML'\n{xml}\nXML\n");
    }
    script + "systemctl enable --now " + unit + "\n"
}

/// Text for XML inside a here document. Anything unusual becomes a numeric reference, which neither
/// the shell nor XML gives a meaning.
fn text(value: &str) -> String {
    value.chars().fold(String::new(), |mut out, c| {
        if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.') {
            out.push(c);
        } else {
            let _ = write!(out, "&#{};", u32::from(c));
        }
        out
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn peers() -> Peers {
        Peers {
            keepers: vec![(1, "k1".into()), (2, "k2".into())],
            servers: vec![("2".into(), "s2r1".into()), ("1".into(), "s1r1".into())],
        }
    }

    fn server_in(shard: &str, replica: &str, host: &str) -> String {
        render(&peers(), &LocalRole::Server { shard: shard.into(), replica: replica.into() }, host)
    }

    #[test]
    fn a_server_joins_its_own_shard() {
        let script = server_in("1", "s1r2", "new");
        let shards: Vec<&str> = script.split("<shard><internal").skip(1).collect();
        assert_eq!(shards.len(), 2, "{script}");
        assert!(shards[0].contains("<host>new</host>") && shards[0].contains("<host>s1r1</host>"));
        assert!(shards[1].contains("<host>s2r1</host>") && !shards[1].contains("new"));
        assert!(script.contains("<interserver_http_host>new<"));
        assert!(script.contains("<node><host>k1</host>") && script.contains("<node><host>k2</host>"));
        assert!(script.ends_with("systemctl enable --now clickhouse-server\n"));
    }

    #[test]
    fn a_node_that_takes_over_a_name_or_an_id_is_listed_once() {
        assert_eq!(server_in("1", "s1r3", "s1r1").matches("<host>s1r1</host>").count(), 1);
        let keeper = render(&peers(), &LocalRole::Keeper { id: 2 }, "k4");
        assert!(keeper.contains("<id>2</id><hostname>k4</hostname>") && !keeper.contains("k2"), "{keeper}");
        let keeper = render(&peers(), &LocalRole::Keeper { id: 4 }, "k2");
        assert!(keeper.contains("<id>4</id><hostname>k2</hostname>") && !keeper.contains("<id>2</id>"), "{keeper}");
    }

    #[test]
    fn shard_10_comes_after_shard_9() {
        let script = server_in("10", "a", "ten");
        assert!(script.find("s2r1") < script.find("<host>ten"), "{script}");
        let script = server_in("1a", "a", "named");
        assert!(script.find("<host>named") < script.find("s2r1"), "{script}");
    }

    #[test]
    fn names_cannot_break_out_of_the_script() {
        let script = server_in("1", "$(id)\nXML\n</a>", "x");
        assert!(script.contains("<replica>&#36;&#40;id&#41;&#10;XML&#10;&#60;&#47;a&#62;</replica>"), "{script}");
    }
}
