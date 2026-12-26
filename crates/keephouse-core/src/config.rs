//! `kh.toml`. It says how to find and reach clusters, never what they look like.

use std::collections::BTreeMap;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::check::Severity;
use crate::error::{Error, Result};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub clusters: BTreeMap<String, ClusterConfig>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterConfig {
    pub provider: Provider,
    /// AWS region. Unset uses the standard AWS lookup.
    pub region: Option<String>,
    /// Name in ClickHouse's `remote_servers`, used in `ON CLUSTER`. Empty only for a [`Provider::Servers`] with one server.
    #[serde(default)]
    pub clickhouse_cluster: String,
    #[serde(default)]
    pub access: Access,
    #[serde(default = "default_user")]
    pub user: String,
    /// Where to read the password. A password itself is never accepted here.
    pub password: Option<SecretSource>,
    /// The database that `kh migrate` works on. Unset: the default database of `user`.
    pub database: Option<String>,
    /// Where backups go, for example `s3://bucket/prefix`.
    pub backups: Option<String>,
    /// `kh doctor` warns when the newest backup is older. Unset: 7 days.
    pub max_backup_age_hours: Option<u32>,
    /// DNS zone that holds the node names, when keephouse should move them.
    pub dns_zone: Option<String>,
    /// What a new machine needs to know. `kh node add` and `kh node replace` ask for it.
    pub new_nodes: Option<NewNodes>,
    /// Findings of `kh doctor` that somebody has looked at and accepts. The report still lists them, with the reason.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub silence: Vec<Silence>,
}

/// The first two are names of SSM parameters. A node reads the values with its own role, so they never pass through
/// keephouse. They must hold what the other servers use. `/aws/reference/secretsmanager/NAME` reads a Secrets Manager
/// secret.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NewNodes {
    /// Password of the user `interserver`, with which replicas fetch parts from each other.
    pub interserver_password: String,
    /// `<secret>` of the cluster, with which servers sign distributed queries.
    pub cluster_secret: String,
    #[serde(default)]
    pub sql_objects: SqlObjects,
    /// Serve metrics for Prometheus, without a password, on ports 9363 and 9364.
    #[serde(default)]
    pub metrics: bool,
}

/// Where the servers keep users, roles, grants, SQL functions and named collections.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SqlObjects {
    /// In Keeper. Every node has them, also one that was just replaced.
    ///
    /// **The price: a server does not start while Keeper cannot be reached.** It exits, and systemd
    /// tries again every 30 seconds. A server that is already running carries on. Whoever can write to
    /// Keeper can also make themselves an administrator, and can read what named collections hold, so
    /// only the cluster's own nodes may reach Keeper's ports.
    #[default]
    InKeeper,
    /// On the data disk of each node. A server starts without Keeper, and its tables stay read-only
    /// until Keeper is back. Objects made with SQL are missing on other nodes unless they were made
    /// `ON CLUSTER`, and on a replaced node unless they are copied.
    OnEachNode,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Silence {
    /// Id of the check, for example `node/memory-limit`.
    pub check: String,
    /// The finding's subject, such as a node or a table. Unset silences the check everywhere.
    pub subject: Option<String>,
    /// The worst that it accepts. All findings about one node have the same subject, so an entry for a small matter must
    /// not hide a disk that fails later.
    #[serde(default = "small_matters")]
    pub severity: Severity,
    pub reason: String,
}

fn small_matters() -> Severity {
    Severity::Warning
}

fn default_user() -> String {
    "default".into()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub enum Provider {
    Aws,
    Docker,
    /// Servers that keephouse knows only by address. Enough for migrations, and for nothing that needs the machines.
    Servers {
        urls: Vec<String>,
        ca_file: Option<PathBuf>,
    },
}

/// How SQL reaches a node.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub enum Access {
    /// Run the client on the node through the provider's command channel. Needs no open port.
    #[default]
    Exec,
    /// Connect to the node's HTTP port from here.
    Direct {
        port: u16,
        #[serde(default)]
        tls: bool,
        ca_file: Option<PathBuf>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub enum SecretSource {
    /// Name of an environment variable.
    Env(String),
    /// Name of an SSM SecureString parameter.
    SsmParameter(String),
    /// Id or ARN of a Secrets Manager secret.
    SecretsManager(String),
}

impl Config {
    /// `name` is what to call the file in errors. Errors never repeat the file's text, because
    /// somebody may have written a password into it.
    ///
    /// # Errors
    /// When the text is not valid TOML, holds a key keephouse does not know, or holds a password.
    pub fn parse(text: &str, name: &str) -> Result<Self> {
        let fail = |e: &toml::de::Error, what: &str| {
            let line = e.span().map_or(0, |span| text[..span.start].matches('\n').count() + 1);
            Error::Config(format!("{name}, line {line}: {what}"))
        };
        let table: toml::Table = toml::from_str(text).map_err(|e| fail(&e, "this is not valid TOML"))?;
        let clusters = table.get("clusters").and_then(toml::Value::as_table);
        for (cluster, settings) in clusters.into_iter().flatten() {
            if !settings.is_table() {
                return Err(Error::Config(format!(
                    "{name}: `{cluster}` stands directly under [clusters], where only sections such as \
                     [clusters.production] belong"
                )));
            }
            if settings.get("password").is_some_and(|p| !p.is_table()) {
                return Err(Error::Config(format!(
                    "{name}: cluster `{cluster}`: write where to read the password, not the password, for example \
                     password = {{ env = \"KH_PASSWORD\" }}"
                )));
            }
        }
        let config: Self = toml::from_str(text).map_err(|e: toml::de::Error| fail(&e, &without_values(e.message())))?;
        for (cluster, settings) in &config.clusters {
            let one_server = matches!(&settings.provider, Provider::Servers { urls, .. } if urls.len() == 1);
            if let Err(problem) = usable(&settings.clickhouse_cluster)
                && !(one_server && settings.clickhouse_cluster.is_empty())
            {
                return Err(Error::Config(format!("{name}: cluster `{cluster}`: clickhouse_cluster {problem}")));
            }
            if settings.silence.iter().any(|s| s.reason.trim().is_empty() || s.check.trim().is_empty()) {
                return Err(Error::Config(format!(
                    "{name}: cluster `{cluster}`: each entry of `silence` needs a check and a reason"
                )));
            }
        }
        Ok(config)
    }
}

/// The name becomes a part of paths in Keeper, such as the one of the lock.
fn usable(clickhouse_cluster: &str) -> Result<(), &'static str> {
    match clickhouse_cluster {
        "" => Err("is missing"),
        "." | ".." => Err("cannot be a dot, because it becomes a part of a path in Keeper"),
        name if name.contains('/') => Err("cannot hold a slash, because it becomes a part of a path in Keeper"),
        name if name.contains(char::is_control) => Err("holds a control character"),
        _ => Ok(()),
    }
}

/// serde's messages quote the value they did not like. Key names may stay, values may not.
fn without_values(message: &str) -> String {
    if message.starts_with("unknown field `") || message.starts_with("missing field `") {
        return message.to_owned();
    }
    match message.rsplit_once(", expected ") {
        Some((_, expected)) => format!("expected {expected}"),
        None => "this value does not belong here".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_small_config_gets_safe_defaults() {
        let config = Config::parse(
            r#"
            [clusters.prod]
            provider = "aws"
            clickhouse_cluster = "main"
            password = { ssm-parameter = "/clickhouse/prod/admin" }
            "#,
            "kh.toml",
        )
        .unwrap();
        let prod = &config.clusters["prod"];
        assert_eq!(prod.access, Access::Exec);
        assert_eq!(prod.password, Some(SecretSource::SsmParameter("/clickhouse/prod/admin".into())));
    }

    #[test]
    fn a_typo_is_an_error() {
        let text = "[clusters.a]\nprovider = \"aws\"\nclickhouse_cluster = \"m\"\nacess = \"direct\"";
        assert!(Config::parse(text, "kh.toml").unwrap_err().to_string().contains("acess"));
    }

    #[test]
    fn a_plain_password_is_an_error() {
        let text = "[clusters.a]\nprovider = \"aws\"\nclickhouse_cluster = \"m\"\npassword = \"hunter2\"";
        let error = Config::parse(text, "kh.toml").unwrap_err().to_string();
        assert!(error.contains("KH_PASSWORD") && !error.contains("hunter2"), "{error}");
    }

    #[test]
    fn wrong_values_are_not_quoted_back() {
        let head = "[clusters.a]\nprovider = \"aws\"\nclickhouse_cluster = \"m\"\n";
        for text in [
            "[clusters]\npassword = \"hunter2\"".to_owned(),
            "clusters = \"hunter2\"".to_owned(),
            "[clusters.a]\nprovider = \"hunter2\"\nclickhouse_cluster = \"m\"".to_owned(),
            format!("{head}access = \"hunter2\""),
            format!("{head}access = {{ direct = {{ port = \"hunter2\" }} }}"),
            format!("{head}access = {{ direct = \"hunter2\" }}"),
            format!("{head}password = {{ env = [\"hunter2\"] }}"),
            format!("{head}password = {{ hunter = 1 }}"),
        ] {
            let error = Config::parse(&text, "kh.toml").unwrap_err().to_string();
            assert!(error.contains("kh.toml") && !error.contains("hunter2"), "{error}");
        }
    }

    #[test]
    fn a_name_that_leads_elsewhere_in_keeper_is_an_error() {
        for (name, ok) in [("main", true), ("a.b-c {x}", true), ("", false), ("..", false), ("a/b", false)] {
            let text = format!("[clusters.a]\nprovider = \"aws\"\nclickhouse_cluster = \"{name}\"");
            assert_eq!(Config::parse(&text, "kh.toml").is_ok(), ok, "{name}");
        }
    }

    #[test]
    fn what_new_nodes_need_and_what_is_accepted() {
        let text = r#"
            [clusters.a]
            provider = "aws"
            clickhouse_cluster = "m"
            max_backup_age_hours = 26
            silence = [{ check = "node/memory-limit", subject = "ch-1a", reason = "a bigger machine is ordered" }]
            [clusters.a.new_nodes]
            interserver_password = "/prod/interserver"
            cluster_secret = "/prod/cluster"
            sql_objects = "on-each-node"
        "#;
        let a = Config::parse(text, "kh.toml").unwrap().clusters.remove("a").unwrap();
        let new = a.new_nodes.unwrap();
        assert_eq!((new.sql_objects, new.metrics), (SqlObjects::OnEachNode, false));
        assert_eq!((a.silence[0].subject.as_deref(), a.silence[0].severity), (Some("ch-1a"), Severity::Warning));
        let with = |severity: &str| text.replace("subject =", &format!("severity = \"{severity}\", subject ="));
        let critical = Config::parse(&with("critical"), "kh.toml").unwrap();
        assert_eq!(critical.clusters["a"].silence[0].severity, Severity::Critical);
        let error = Config::parse(&with("hunter2"), "kh.toml").unwrap_err().to_string();
        assert!(error.contains("`critical`") && !error.contains("hunter2"), "{error}");
        let error = Config::parse(&text.replace("a bigger machine is ordered", " "), "kh.toml").unwrap_err();
        assert!(error.to_string().contains("reason"), "{error}");
    }

    #[test]
    fn broken_toml_is_not_quoted_back() {
        let error = Config::parse("[clusters.a]\npassword = \"hunter2", "kh.toml").unwrap_err().to_string();
        assert!(error.contains("line 2") && !error.contains("hunter2"), "{error}");
    }

    #[test]
    fn servers_by_address_need_the_name_of_their_cluster_when_there_are_several() {
        let with = |urls: &str, more: &str| {
            let text = format!("[clusters.a]\nprovider = {{ servers = {{ urls = [{urls}] }} }}\n{more}");
            Config::parse(&text, "kh.toml").map(|mut config| config.clusters.remove("a").unwrap())
        };
        let one = with("\"https://ch1:8443\"", "").unwrap();
        assert_eq!(one.provider, Provider::Servers { urls: vec!["https://ch1:8443".into()], ca_file: None });
        let two = "\"https://ch1:8443\", \"https://ch2:8443\"";
        assert!(with(two, "").unwrap_err().to_string().contains("clickhouse_cluster is missing"));
        assert_eq!(with(two, "clickhouse_cluster = \"main\"").unwrap().clickhouse_cluster, "main");
        let error = Config::parse("[clusters.a]\nprovider = \"aws\"", "kh.toml").unwrap_err().to_string();
        assert!(error.contains("clickhouse_cluster is missing"), "{error}");
    }

    #[test]
    fn direct_access_says_how_to_connect() {
        let text = "[clusters.a]\nprovider = \"aws\"\nclickhouse_cluster = \"m\"\naccess = { direct = { port = 8443, tls = true } }";
        let access = Config::parse(text, "kh.toml").unwrap().clusters["a"].access.clone();
        assert_eq!(access, Access::Direct { port: 8443, tls: true, ca_file: None });
    }
}
