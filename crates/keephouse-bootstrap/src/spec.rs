use keephouse_core::config::NewNodes;
use keephouse_core::{ClusterName, Error, Result};

use crate::config;
use crate::disk::Disk;
use crate::file::NodeFile;
use crate::layout::{self, Layout};
use crate::quote::{plain, shell, xml};
use crate::version::Version;

/// A file from `files/` without its comments, which would not fit into user data.
macro_rules! script {
    ($path:literal) => {
        without_comments(include_str!($path))
    };
}

/// A node to be made: what it is, and what it finds when it starts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeSpec {
    /// The cluster as keephouse knows it, from the machines' tags.
    pub cluster: ClusterName,
    /// Name the other nodes reach this one by.
    pub host: String,
    pub version: Version,
    /// `None` for a node that runs only Keeper.
    pub server: Option<ServerSpec>,
    /// Keeper's `server_id`, when the node runs Keeper. The layout must list this member **and at
    /// least one that exists already**. A Keeper that finds only itself in its list forms an ensemble
    /// of its own; added to the real one later, it keeps its own data and nothing reports the
    /// difference.
    pub keeper_id: Option<u32>,
    pub layout: Layout,
    /// What `kh.toml` says about new nodes. The security group has to protect the ports with metrics, because
    /// they ask for no password.
    pub settings: NewNodes,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerSpec {
    pub shard: String,
    pub replica: String,
    pub disk: Disk,
}

impl NodeSpec {
    /// Every file the node starts with. None of them is secret.
    ///
    /// Packages, the account keephouse uses, and the file with the cluster's secrets are made on the
    /// node, by `/usr/local/lib/keephouse/node-install`.
    ///
    /// # Errors
    /// When a value cannot be used, or the parts do not fit together.
    pub fn files(&self) -> Result<Vec<NodeFile>> {
        let mut files = vec![
            NodeFile::private("/etc/keephouse/node.env", self.environment()?),
            NodeFile::program("/usr/local/lib/keephouse/node-install", script!("../files/lib/node-install")),
            NodeFile::system(
                "/etc/systemd/system/keephouse-node-install.service",
                script!("../files/systemd/keephouse-node-install.service"),
            ),
            NodeFile::system("/etc/sysctl.d/60-keephouse.conf", script!("../files/sysctl.conf")),
            NodeFile::system("/etc/tmpfiles.d/keephouse.conf", script!("../files/tmpfiles.conf")),
            NodeFile::system("/etc/systemd/journald.conf.d/50-keephouse.conf", script!("../files/journald.conf")),
        ];
        if let Some(server) = &self.server {
            files.extend([
                NodeFile::program("/usr/local/lib/keephouse/data-volume", script!("../files/lib/data-volume")),
                NodeFile::program("/usr/local/lib/keephouse/secrets", script!("../files/lib/secrets")),
                NodeFile::system(
                    "/etc/systemd/system/keephouse-data-volume.service",
                    script!("../files/systemd/keephouse-data-volume.service"),
                ),
                NodeFile::system(
                    "/etc/systemd/system/clickhouse-server.service.d/10-keephouse.conf",
                    script!("../files/systemd/server.conf"),
                ),
                config::server_file(self.settings.sql_objects, self.settings.metrics),
                config::log_tables_file(),
                config::users_file(),
                layout::macros_file(&self.layout.clickhouse_cluster, &server.shard, &server.replica, &self.host)?,
                self.layout.cluster_file(),
            ]);
        }
        if let Some(id) = self.keeper_id {
            files.extend([
                NodeFile::system(
                    "/etc/systemd/system/clickhouse-keeper.service.d/10-keephouse.conf",
                    script!("../files/systemd/keeper.conf"),
                ),
                config::keeper_file(id, self.settings.metrics),
                self.layout.keeper_file(),
            ]);
        }
        Ok(files)
    }

    /// Check the parts against each other, and write down what the scripts on the node need.
    fn environment(&self) -> Result<String> {
        let host = plain("host name", &self.host, "._-")?;
        let roles = match (&self.server, self.keeper_id) {
            (Some(_), Some(_)) => "server+keeper",
            (Some(_), None) => "server",
            (None, Some(_)) => "keeper",
            (None, None) => return Err(Error::Config(format!("node {host} is neither a server nor a Keeper"))),
        };
        let mut raft_port = None;
        if let Some(id) = self.keeper_id {
            let keepers = &self.layout.keepers;
            let Some(member) = keepers.iter().find(|member| member.id == id && member.host == host) else {
                return Err(Error::Config(format!("Keeper member {id} ({host}) is missing from its own member list")));
            };
            raft_port = Some(member.raft_port);
            if keepers.len() < 2 {
                return Err(Error::Config(format!(
                    "the member list of Keeper {id} ({host}) names only itself, so it would start an ensemble of its \
                     own; list the existing members too"
                )));
            }
        }

        let mut lines = vec![
            "# Read by the scripts in /usr/local/lib/keephouse. Their source, with comments, is in keephouse's\n\
             # repository, under crates/keephouse-bootstrap/files."
                .to_owned(),
            format!("KEEPHOUSE_CLUSTER={}", shell(&one_line("cluster name", self.cluster.as_str())?)),
            format!("KEEPHOUSE_VERSION={}", self.version),
            format!("KEEPHOUSE_ROLES={roles}"),
        ];
        lines.extend(raft_port.map(|port| format!("KEEPHOUSE_RAFT_PORT={port}")));
        let mut local_disks = 0;
        if let Some(server) = &self.server {
            let (disk, id) = match &server.disk {
                Disk::New => ("new", ""),
                Disk::Existing { id } => ("existing", plain("disk id", id, "-")?),
                Disk::Local { count: 0 } => {
                    return Err(Error::Config(format!("server {host} has no local disk to keep its data on")));
                }
                Disk::Local { count } => {
                    local_disks = *count;
                    ("local", "")
                }
            };
            let secret = |name: &str| plain("SSM parameter name", name, "/._-").map(shell);
            lines.extend([
                format!("KEEPHOUSE_SHARD={}", shell(&one_line("shard", &server.shard)?)),
                format!("KEEPHOUSE_REPLICA={}", shell(&one_line("replica", &server.replica)?)),
                format!("KEEPHOUSE_CLICKHOUSE_CLUSTER={}", self.layout.clickhouse_cluster),
                format!("KEEPHOUSE_INTERSERVER_SECRET={}", secret(&self.settings.interserver_password)?),
                format!("KEEPHOUSE_CLUSTER_SECRET={}", secret(&self.settings.cluster_secret)?),
                format!("KEEPHOUSE_DISK={disk}"),
                format!("KEEPHOUSE_DISK_ID={id}"),
            ]);
        }
        lines.push(format!("KEEPHOUSE_LOCAL_DISKS={local_disks}\n"));
        Ok(lines.join("\n"))
    }
}

fn without_comments(text: &str) -> String {
    let keep = |line: &&str| line.starts_with("#!") || !line.trim_start().starts_with('#');
    text.lines().filter(keep).flat_map(|line| [line, "\n"]).collect()
}

/// The marker on the data disk holds these values line by line, and the same rules fit as for XML.
fn one_line(what: &str, value: &str) -> Result<String> {
    xml(what, value).map(|_| value.to_owned())
}
