//! Connections from an application's settings, where there is no machine provider to ask.

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use keephouse_core::sql::{Query, Rows, Sql};
use keephouse_core::{ClusterName, Error, Node, NodeId, NodeState, Phase, Result, Role};
use keephouse_server::{Credentials, DirectSql};
use url::Url;

use crate::cluster::Target;

/// Connect to servers by their addresses, such as `https://ch1.internal:8443`.
///
/// Name every host if you can. Through a single address only what the servers tell about each other
/// can be checked. `ca_pem` replaces the system's list of trusted certificates.
///
/// Migrations run in the database of the credentials, which [`Credentials::in_database`] chooses. It
/// has to exist.
///
/// # Errors
/// When an address is not usable or holds a password.
pub fn by_address(
    addresses: &[String],
    cluster: Option<String>,
    ca_pem: Option<&[u8]>,
    credentials: &Credentials,
) -> Result<Target> {
    let mut servers = BTreeMap::new();
    let mut nodes = Vec::new();
    for address in addresses {
        // The text may hold a password, so it is not repeated.
        let wrong = |what: &str| Error::Config(format!("a ClickHouse address {what}; write http://host:8123"));
        let url = Url::parse(address).map_err(|_| wrong("is not a URL"))?;
        if !url.username().is_empty() || url.password().is_some() {
            return Err(wrong("holds a user or password, which have settings of their own"));
        }
        if !matches!(url.path(), "" | "/") || url.query().is_some() {
            return Err(wrong("goes on after the port"));
        }
        let host = url.host_str().ok_or_else(|| wrong("names no host"))?.trim_matches(['[', ']']).to_owned();
        let server = match url.scheme() {
            "http" => DirectSql::plain(url.port().unwrap_or(8123), credentials.clone())?,
            "https" => DirectSql::tls(url.port().unwrap_or(8443), ca_pem, credentials.clone())?,
            _ => return Err(wrong("starts with neither http:// nor https://")),
        };
        let name = url.port().map_or_else(|| host.clone(), |port| format!("{host}:{port}"));
        let node = node(&name, host);
        servers.insert(node.id.clone(), server);
        nodes.push(node);
    }
    Ok(Target { sql: Arc::new(ByAddress(servers)), nodes, cluster })
}

pub(crate) fn node(name: &str, host: String) -> Node {
    Node {
        id: NodeId::new(name),
        cluster: ClusterName::new(""),
        name: name.to_owned(),
        roles: [Role::Server].into(),
        shard: None,
        replica: None,
        keeper_id: None,
        host,
        address: None,
        phase: Phase::Active,
        operation: None,
        data_disks: None,
        zone: None,
        machine_type: None,
        image: None,
        state: NodeState::Running,
        launched_at: None,
        tags: BTreeMap::new(),
    }
}

/// One client for each server, because each may have a port of its own.
struct ByAddress(BTreeMap<NodeId, DirectSql>);

impl ByAddress {
    fn server(&self, node: &Node) -> Result<&DirectSql> {
        self.0.get(&node.id).ok_or_else(|| Error::NotFound(format!("the address of {}", node.name)))
    }
}

#[async_trait]
impl Sql for ByAddress {
    async fn query(&self, node: &Node, query: &Query) -> Result<Rows> {
        self.server(node)?.query(node, query).await
    }

    async fn execute(&self, node: &Node, query: &Query) -> Result<()> {
        self.server(node)?.execute(node, query).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn connect(address: &str) -> Result<Target> {
        by_address(&[address.to_owned()], None, None, &Credentials::new("default", None).unwrap())
    }

    #[test]
    fn an_address_says_where_and_nothing_else() {
        let target = connect("http://ch1.internal:8124").unwrap();
        assert_eq!(
            (target.nodes[0].host.as_str(), target.nodes[0].name.as_str()),
            ("ch1.internal", "ch1.internal:8124")
        );
        assert_eq!(connect("http://[::1]").unwrap().nodes[0].host, "::1");
        for address in
            ["ch1:8123", "http://u:hunter2@ch1", "http://ch1/db", "http://ch1/?password=hunter2", "tcp://ch1"]
        {
            let error = connect(address).map(|_| ()).unwrap_err().to_string();
            assert!(error.contains("address") && !error.contains("hunter2"), "{address}: {error}");
        }
    }
}
