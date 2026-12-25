use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

use keephouse_core::keeper::Member;
use keephouse_core::{Error, Node, Result};

use crate::file::NodeFile;
use crate::quote::{plain, xml};

/// Port on which Keeper serves ClickHouse.
pub const KEEPER_PORT: u16 = 9181;

/// Which hosts serve which shard, and who is in Keeper: the part of the configuration that is the same
/// on every node and changes when a node joins or leaves.
///
/// After a change, write [`Layout::cluster_file`] to every server and [`Layout::keeper_file`] to every
/// Keeper node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Layout {
    pub(crate) clickhouse_cluster: String,
    /// Hosts by shard, in the order that gives ClickHouse its shard numbers.
    shards: Vec<Vec<String>>,
    pub(crate) keepers: Vec<Member>,
}

impl Layout {
    /// `servers` are the nodes that should get queries; leave out those that join or leave, except the
    /// first or only server of a cluster: ClickHouse does not start with a cluster that has no server.
    /// `keepers` are the members Keeper itself reports, plus or minus the one that is about to change.
    ///
    /// ClickHouse numbers shards by their position, and a `Distributed` table spreads rows by that
    /// number. Shards are therefore sorted by name, the way people count: `shard10` comes after `shard9`.
    /// The existing ones keep their numbers only if the name of a new shard sorts after theirs.
    ///
    /// # Errors
    /// When a name or a Keeper id cannot be used, a server has no shard, there is no server or no Keeper, or
    /// an id or host occurs twice.
    pub fn new<'a>(
        clickhouse_cluster: &str,
        servers: impl IntoIterator<Item = &'a Node>,
        keepers: &[Member],
    ) -> Result<Self> {
        let place = |node: &'a Node| {
            let shard = node.shard.as_deref().map(|shard| (shard, node.host.as_str()));
            shard.ok_or_else(|| Error::Config(format!("node {} has no shard, so it cannot serve queries", node.id)))
        };
        Self::of_hosts(clickhouse_cluster, servers.into_iter().map(place).collect::<Result<Vec<_>>>()?, keepers)
    }

    /// The same for servers that are not there yet, each with its shard and its host.
    ///
    /// # Errors
    /// As [`Layout::new`].
    pub fn of_hosts<'a>(
        clickhouse_cluster: &str,
        servers: impl IntoIterator<Item = (&'a str, &'a str)>,
        keepers: &[Member],
    ) -> Result<Self> {
        plain("cluster name", clickhouse_cluster, "_-")?;
        if clickhouse_cluster.starts_with(|c: char| c == '-' || c.is_ascii_digit()) {
            // The name is an XML element.
            return Err(Error::Config(format!("the cluster name `{clickhouse_cluster}` must start with a letter")));
        }
        let mut shards: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
        let mut hosts = BTreeMap::new();
        for (shard, host) in servers {
            plain("host name", host, "._-")?;
            if hosts.insert(host, shard).is_some_and(|other| other != shard) {
                return Err(Error::Config(format!("host {host} is in two shards")));
            }
            shards.entry(shard).or_default().insert(host);
        }
        if shards.is_empty() {
            return Err(Error::Config(format!(
                "the cluster `{clickhouse_cluster}` would have no server, and ClickHouse does not start with that; \
                 list the server that joins or leaves"
            )));
        }
        let mut shards: Vec<_> = shards.into_iter().collect();
        shards.sort_by_cached_key(|(name, _)| as_people_count(name));

        if keepers.is_empty() {
            return Err(Error::Config("a cluster needs at least one Keeper member".into()));
        }
        let (mut ids, mut keeper_hosts) = (BTreeSet::new(), BTreeSet::new());
        for member in keepers {
            plain("Keeper host name", &member.host, "._-")?;
            if i32::try_from(member.id).is_err() {
                let why = format!("Keeper reads its ids as numbers up to {}, so {} is too large", i32::MAX, member.id);
                return Err(Error::Config(why));
            }
            if !ids.insert(member.id) || !keeper_hosts.insert(&member.host) {
                return Err(Error::Config(format!("Keeper member {} ({}) is listed twice", member.id, member.host)));
            }
        }
        // Keeper reports its members in any order. Sorted, an unchanged ensemble gives an unchanged file.
        let mut keepers = keepers.to_vec();
        keepers.sort_by_key(|member| member.id);
        let shards = shards.into_iter().map(|(_, hosts)| hosts.into_iter().map(Into::into).collect()).collect();
        Ok(Self { clickhouse_cluster: clickhouse_cluster.into(), shards, keepers })
    }

    /// `remote_servers` and the list of Keeper nodes, for every server.
    ///
    /// A running server picks the file up within seconds, without a restart, and shows it in
    /// `system.clusters`: wait for that. It also opens ports again that `SYSTEM STOP LISTEN` closed, so do
    /// not write the file to a node that is being drained. New Keeper hosts mean a new Keeper session, and
    /// tables are read-only for a moment.
    #[must_use]
    pub fn cluster_file(&self) -> NodeFile {
        let mut text = format!(
            "<clickhouse>\n    <!-- Written by kh when a node joins or leaves. The same on every server.\n         \
             The name makes it the last file but one to be read, so it wins over other files. -->\n    \
             <remote_servers replace=\"1\">\n        <{}>\n",
            self.clickhouse_cluster
        );
        for hosts in &self.shards {
            text += "            <shard>\n                <internal_replication>true</internal_replication>\n";
            for host in hosts {
                // A write to a String cannot fail.
                let _ = writeln!(text, "                <replica><host>{host}</host><port>9000</port></replica>");
            }
            text += "            </shard>\n";
        }
        let _ = write!(
            text,
            "        </{}>\n    </remote_servers>\n    <zookeeper replace=\"1\">\n",
            self.clickhouse_cluster
        );
        for member in &self.keepers {
            let _ = writeln!(text, "        <node><host>{}</host><port>{KEEPER_PORT}</port></node>", member.host);
        }
        text += "    </zookeeper>\n</clickhouse>\n";
        NodeFile::config("/etc/clickhouse-server/config.d/zz-keephouse-cluster.xml", text)
    }

    /// The member list for every Keeper node.
    ///
    /// Running members take their list from Keeper's own log and ignore this file, because
    /// reconfiguration is on. It matters for a member that starts with an empty disk.
    #[must_use]
    pub fn keeper_file(&self) -> NodeFile {
        let mut text = String::from(
            "<clickhouse>\n    <!-- Written by kh when a member joins or leaves. The same on every member. -->\n    \
             <keeper_server>\n        <raft_configuration replace=\"1\">\n",
        );
        for Member { id, host, raft_port, votes } in &self.keepers {
            let learner = if *votes { "" } else { "<learner>true</learner>" };
            let _ = writeln!(
                text,
                "            <server><id>{id}</id><hostname>{host}</hostname><port>{raft_port}</port>{learner}</server>"
            );
        }
        text += "        </raft_configuration>\n    </keeper_server>\n</clickhouse>\n";
        NodeFile::config("/etc/clickhouse-keeper/keeper_config.d/zz-keephouse-members.xml", text)
    }

    /// `{shard}`, `{replica}` and the other values of one server.
    ///
    /// # Errors
    /// When a value cannot be used.
    pub fn macros_file(&self, shard: &str, replica: &str, host: &str) -> Result<NodeFile> {
        for (what, name) in [("shard", shard), ("replica", replica)] {
            if name.contains(['/', '{', '}']) {
                // Both become part of a path in Keeper, where a slash starts a new level, and ClickHouse looks for
                // more macros inside of them. No replicated table could be used.
                return Err(Error::Config(format!("the {what} name `{name}` must not contain `/`, `{{` or `}}`")));
            }
        }
        let text = format!(
            "<clickhouse>
    <macros>
        <cluster>{cluster}</cluster>
        <shard>{shard}</shard>
        <replica>{replica}</replica>
    </macros>
    <!-- Other replicas fetch parts from this name. It is stored in Keeper. -->
    <interserver_http_host>{host}</interserver_http_host>
</clickhouse>
",
            cluster = self.clickhouse_cluster,
            shard = xml("shard", shard)?,
            replica = xml("replica", replica)?,
            host = plain("host name", host, "._-")?,
        );
        Ok(NodeFile::config("/etc/clickhouse-server/config.d/20-keephouse-node.xml", text))
    }
}

/// Sorts names by their text, and the numbers in them by their value. The name itself decides between `1`
/// and `01`, which are different shards.
fn as_people_count(name: &str) -> (Vec<Part<'_>>, &str) {
    let mut parts = Vec::new();
    let mut rest = name;
    while let Some(first) = rest.bytes().next() {
        let digits = first.is_ascii_digit();
        let end = rest.find(|c: char| c.is_ascii_digit() != digits).unwrap_or(rest.len());
        let (part, more) = rest.split_at(end);
        let value = part.trim_start_matches('0');
        parts.push(if digits { Part::Number(value.len(), value) } else { Part::Text(part) });
        rest = more;
    }
    (parts, name)
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum Part<'a> {
    /// How many digits, and the digits: a number may be too large for any integer type.
    Number(usize, &'a str),
    Text(&'a str),
}
