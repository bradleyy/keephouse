//! What a local node runs at first boot: its place in the cluster, and the service to start.

use std::fmt::Write;

use keephouse_bootstrap::{Layout, NodeSpec};
use keephouse_core::{Error, Result};

/// The name of the local cluster inside ClickHouse, for `ON CLUSTER` and the `{cluster}` macro.
pub const CLICKHOUSE_CLUSTER: &str = "main";

/// User data for a new local node. It writes the files of keephouse-bootstrap that name the node and its peers. The image
/// has all other settings, so the version, the disk and the settings in `spec` do not count.
///
/// # Errors
/// When a name cannot be used, or the node is not either a server or a Keeper.
pub fn user_data(spec: &NodeSpec) -> Result<String> {
    match (&spec.server, spec.keeper_id) {
        (Some(new), None) => server(&spec.layout, &new.shard, &new.replica, &spec.host),
        (None, Some(id)) => Ok(keeper(&spec.layout, id)),
        _ => Err(Error::Config(format!("the local node {} has to be either a server or a Keeper", spec.host))),
    }
}

pub(crate) fn server(layout: &Layout, shard: &str, replica: &str, host: &str) -> Result<String> {
    let files = [layout.macros_file(shard, replica, host)?, layout.cluster_file()];
    Ok(script("clickhouse-server", &files.each_ref().map(|file| (file.path, file.contents.as_str()))))
}

pub(crate) fn keeper(layout: &Layout, id: u32) -> String {
    let own = format!("<clickhouse><keeper_server><server_id>{id}</server_id></keeper_server></clickhouse>\n");
    let members = layout.keeper_file();
    let files = [
        ("/etc/clickhouse-keeper/keeper_config.d/20-keephouse-node.xml", own.as_str()),
        (members.path, &members.contents),
    ];
    script("clickhouse-keeper", &files)
}

/// No name in the files holds a line break, so none of them ends the here document.
fn script(unit: &str, files: &[(&str, &str)]) -> String {
    let mut script = String::from("#!/bin/sh\nset -eu\n");
    for (path, xml) in files {
        let _ = write!(script, "cat >{path} <<'XML'\n{xml}XML\n");
    }
    script + "systemctl enable --now " + unit + "\n"
}

#[cfg(test)]
mod tests {
    use keephouse_core::keeper::Member;

    use super::*;

    #[test]
    fn a_node_gets_its_own_files_and_its_service() {
        let member = |id| Member { id, host: format!("k{id}"), raft_port: 9234, votes: true };
        let layout = Layout::of_hosts("main", [("1", "s1r1"), ("2", "s2r1")], &[member(1), member(2)]).unwrap();
        let script = server(&layout, "1", "s1r2", "new").unwrap();
        assert!(script.starts_with("#!/bin/sh\nset -eu\ncat >/etc/clickhouse-server/config.d/20-"), "{script}");
        assert!(script.contains("<replica>s1r2</replica>") && script.contains("<host>s2r1</host>"), "{script}");
        assert!(script.ends_with("</clickhouse>\nXML\nsystemctl enable --now clickhouse-server\n"), "{script}");
        assert!(server(&layout, "1", "a\nXML\nid", "new").is_err(), "it would leave the here document");
        let script = keeper(&layout, 2);
        assert!(script.contains("<server_id>2<") && script.contains("<id>1</id><hostname>k1<"), "{script}");
        assert!(script.ends_with("XML\nsystemctl enable --now clickhouse-keeper\n"), "{script}");
    }
}
