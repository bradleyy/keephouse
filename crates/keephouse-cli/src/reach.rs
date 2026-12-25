//! How to get at a cluster: its machines, their shells, ClickHouse and Keeper.

use std::env::VarError;
use std::net::IpAddr;
use std::path::Path;
use std::sync::Arc;

use keephouse_aws::Aws;
use keephouse_core::check::CheckCx;
use keephouse_core::cloud::Cloud;
use keephouse_core::config::{Access, Provider, SecretSource};
use keephouse_core::exec::NodeExec;
use keephouse_core::keeper::Keeper;
use keephouse_core::lease::NoLease;
use keephouse_core::plan::OpCx;
use keephouse_core::sql::Sql;
use keephouse_core::{Error, Result, Role, Topology};
use keephouse_docker::Docker;
use keephouse_keeper::KeeperClient;
use keephouse_migrate::connect::by_address;
use keephouse_server::{Credentials, DirectSql, ExecSql};
use secrecy::SecretString;

use crate::addresses::Addresses;
use crate::backend::{Live, Target};
use crate::config::setting;

/// Everything that commands need to look at a cluster or change it.
#[derive(Clone)]
pub struct Reach {
    pub cloud: Arc<dyn Cloud>,
    pub exec: Arc<dyn NodeExec>,
    pub sql: Arc<dyn Sql>,
    pub keeper: Arc<dyn Keeper>,
}

impl Reach {
    /// Follow the configuration. This reads the password, and asks the cluster nothing.
    ///
    /// # Errors
    /// When the configuration does not lead anywhere, or the password cannot be read.
    pub async fn new(target: &Target) -> Result<Self> {
        if matches!(target.config.provider, Provider::Servers { .. }) {
            return Err(Error::Config(format!(
                "this command needs the machines, and {} has only the addresses of ClickHouse. That is enough for \
                 `kh migrate`. For the rest, write \"aws\" there and tag the machines",
                setting(target, "provider")
            )));
        }
        Self::for_migrations(target, None).await
    }

    /// The same, with connections that work in this database. `None` is the default database of the user. Of a cluster
    /// that is only known by its addresses, there is nothing but the servers and their SQL.
    ///
    /// # Errors
    /// As [`Reach::new`].
    pub async fn for_migrations(target: &Target, database: Option<&str>) -> Result<Self> {
        let config = &target.config;
        let aws = async || Aws::connect(config.region.as_deref(), config.dns_zone.as_deref()).await.map(Arc::new);
        let password = match &config.password {
            None => None,
            Some(SecretSource::Env(name)) => Some(from_environment(target, name)?),
            Some(SecretSource::SsmParameter(name)) => Some(aws().await?.parameter(name).await?),
            Some(SecretSource::SecretsManager(id)) => Some(aws().await?.secret(id).await?),
        };
        let mut credentials = Credentials::new(&config.user, password)?;
        if let Some(database) = database {
            credentials = credentials.in_database(database)?;
        }
        let (cloud, exec): (Arc<dyn Cloud>, Arc<dyn NodeExec>) = match &config.provider {
            Provider::Aws => {
                let aws = aws().await?;
                (aws.clone(), aws)
            }
            Provider::Docker => (Arc::new(Docker), Arc::new(Docker)),
            Provider::Servers { urls, ca_file } => {
                if config.access != Access::Exec {
                    let access = setting(target, "access");
                    return Err(Error::Config(format!("the addresses say how to connect, so remove {access}")));
                }
                let ca = ca_file.as_deref().map(|file| read_ca(target, file, "provider")).transpose()?;
                let servers = by_address(urls, None, ca.as_deref(), &credentials)?;
                let addresses = Arc::new(Addresses(servers.nodes));
                let keeper = Arc::new(KeeperClient::new(addresses.clone()));
                return Ok(Self { cloud: addresses.clone(), exec: addresses, sql: servers.sql, keeper });
            }
        };
        let sql: Arc<dyn Sql> = match &config.access {
            Access::Exec => Arc::new(ExecSql::new(exec.clone(), credentials)),
            Access::Direct { port, tls: false, ca_file: None } => Arc::new(DirectSql::plain(*port, credentials)?),
            Access::Direct { tls: false, ca_file: Some(_), .. } => {
                return Err(Error::Config(format!(
                    "{} has a ca_file but not tls = true, so the connection would not be encrypted",
                    setting(target, "access")
                )));
            }
            Access::Direct { port, tls: true, ca_file } => {
                let ca = ca_file.as_deref().map(|file| read_ca(target, file, "access")).transpose()?;
                Arc::new(DirectSql::tls(*port, ca.as_deref(), credentials)?)
            }
        };
        let keeper = Arc::new(KeeperClient::new(exec.clone()));
        Ok(Self { cloud, exec, sql, keeper })
    }

    /// For operations. It holds no lock.
    pub(crate) fn op_cx(&self, target: &Target, live: Live) -> OpCx {
        OpCx {
            cluster: target.cluster.clone(),
            clickhouse_cluster: target.config.clickhouse_cluster.clone(),
            cloud: self.cloud.clone(),
            exec: self.exec.clone(),
            sql: self.sql.clone(),
            keeper: self.keeper.clone(),
            lease: Arc::new(NoLease),
            events: live.events,
            stop: live.stop,
        }
    }

    /// Look up the machines, for commands that only look.
    pub(crate) async fn check_cx(&self, target: &Target) -> Result<CheckCx> {
        let topology = self.cloud.topology(&target.cluster).await?;
        warn_of_open_password(target, &topology);
        Ok(CheckCx {
            topology,
            clickhouse_cluster: target.config.clickhouse_cluster.clone(),
            sql: self.sql.clone(),
            exec: self.exec.clone(),
            keeper: self.keeper.clone(),
        })
    }
}

/// Say so when anyone on the way to a server can read the password.
pub(crate) fn warn_of_open_password(target: &Target, topology: &Topology) {
    let (is_open, fix) = match (&target.config.provider, &target.config.access) {
        (Provider::Servers { urls, .. }, _) => {
            (urls.iter().any(|url| url.starts_with("http:")), "use the https:// addresses in `provider`".to_owned())
        }
        (_, Access::Direct { tls, .. }) => {
            (!tls, format!("set tls = true and the port for HTTPS in {}", setting(target, "access")))
        }
        (_, Access::Exec) => (false, String::new()),
    };
    let stays_here = |host: &str| host == "localhost" || host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback());
    let leaves = topology.with_role(Role::Server).any(|node| !stays_here(&node.host));
    if is_open && leaves && target.config.password.is_some() {
        tracing::warn!("the ClickHouse password goes over the network unencrypted. To encrypt it, {fix}");
    }
}

fn from_environment(target: &Target, name: &str) -> Result<SecretString> {
    let problem = match std::env::var(name) {
        Ok(password) if !password.is_empty() => return Ok(password.into()),
        Ok(_) => "is empty",
        Err(VarError::NotPresent) => "is not set",
        // The error itself holds the value.
        Err(VarError::NotUnicode(_)) => "is not valid UTF-8",
    };
    let setting = setting(target, "password");
    // Someone may have put the password itself there.
    let is_name = |c: char| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_';
    let variable = if name.chars().all(is_name) { name } else { "that `env` names" };
    Err(Error::Config(format!(
        "the environment variable {variable} {problem}, and {setting} says that the password is in it"
    )))
}

/// A path that is not absolute starts at the folder of the configuration file.
fn read_ca(target: &Target, file: &Path, key: &str) -> Result<Vec<u8>> {
    let folder = target.config_file.as_deref().and_then(Path::parent);
    let path = folder.map_or_else(|| file.to_owned(), |folder| folder.join(file));
    std::fs::read(&path).map_err(|e| {
        Error::Config(format!("cannot read {}, which is the ca_file in {}: {e}", path.display(), setting(target, key)))
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use keephouse_testkit::SimCluster;

    use super::*;
    use crate::config::local;

    async fn refused(change: impl FnOnce(&mut Target)) -> String {
        let mut target = local(None);
        change(&mut target);
        match Reach::new(&target).await {
            Ok(_) => panic!("accepted"),
            Err(error) => error.to_string(),
        }
    }

    #[tokio::test]
    async fn a_password_that_is_not_there_is_named_and_never_left_out() {
        let error =
            refused(|target| target.config.password = Some(SecretSource::Env("KH_NO_SUCH_VARIABLE".into()))).await;
        assert!(error.contains("KH_NO_SUCH_VARIABLE is not set") && error.contains("`password`"), "{error}");
        // The password itself in the wrong place.
        let error = refused(|target| target.config.password = Some(SecretSource::Env("hunter2-pw".into()))).await;
        assert!(error.contains("that `env` names is not set") && !error.contains("hunter2"), "{error}");
    }

    /// What the log says when kh looks up a cluster whose servers have this address.
    fn said(host: &str, password: bool, access: Access) -> String {
        #[derive(Clone, Default)]
        struct Log(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Log {
            fn write(&mut self, text: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().write(text)
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let sim = SimCluster::shape(2, 2).build();
        let mut topology = sim.check_cx().topology;
        topology.nodes.iter_mut().for_each(|node| node.host = host.into());
        let mut target = local(None);
        target.config.access = access;
        target.config.password = password.then(|| SecretSource::Env("KH_PASSWORD".into()));
        let log = Log::default();
        let writer = log.clone();
        // As kh has it without --verbose.
        let subscriber = tracing_subscriber::fmt().with_env_filter("off,keephouse=warn").with_ansi(false);
        let subscriber = subscriber.with_writer(move || writer.clone()).finish();
        tracing::subscriber::with_default(subscriber, || warn_of_open_password(&target, &topology));
        String::from_utf8(log.0.lock().unwrap().clone()).unwrap()
    }

    #[test]
    fn a_password_that_others_can_read_is_told_once() {
        let direct = |tls| Access::Direct { port: 8123, tls, ca_file: None };
        let told = said("10.0.0.7", true, direct(false));
        assert_eq!(told.matches("password goes over the network unencrypted").count(), 1, "{told}");
        assert!(told.contains("tls = true") && told.contains("`access`"), "{told}");
        assert!(!said("ch1.internal", true, direct(false)).is_empty());
        for (host, password, access) in [
            ("127.0.0.1", true, direct(false)),
            ("::1", true, direct(false)),
            ("localhost", true, direct(false)),
            ("10.0.0.7", false, direct(false)),
            ("10.0.0.7", true, direct(true)),
            ("10.0.0.7", true, Access::Exec),
        ] {
            assert_eq!(said(host, password, access), "", "{host}");
        }
    }

    #[tokio::test]
    async fn addresses_are_enough_for_migrations_only() {
        let mut target = local(None);
        let servers = |url: &str| Provider::Servers { urls: vec![url.into()], ca_file: None };
        target.config.provider = servers("https://ch1.internal");
        let reach = Reach::for_migrations(&target, Some("shop")).await.unwrap();
        let topology = reach.cloud.topology(&target.cluster).await.unwrap();
        assert_eq!(
            topology.with_role(Role::Server).map(|node| node.host.as_str()).collect::<Vec<_>>(),
            ["ch1.internal"]
        );
        let Err(error) = Reach::new(&target).await else { panic!("accepted") };
        assert!(
            error.to_string().contains("needs the machines") && error.to_string().contains("`provider`"),
            "{error}"
        );

        // An address may hold a password, so it is never repeated.
        target.config.provider = servers("https://shop:hunter2@ch1");
        let Err(error) = Reach::for_migrations(&target, None).await else { panic!("accepted") };
        assert!(!error.to_string().contains("hunter2"), "{error}");
        target.config.provider = servers("https://ch1.internal");
        target.config.access = Access::Direct { port: 8443, tls: true, ca_file: None };
        let Err(error) = Reach::for_migrations(&target, None).await else { panic!("accepted") };
        assert!(error.to_string().contains("remove `access`"), "{error}");
    }

    #[tokio::test]
    async fn a_ca_file_is_never_ignored() {
        let direct = |tls| Access::Direct { port: 8443, tls, ca_file: Some("no-such.pem".into()) };
        let error = refused(|target| target.config.access = direct(false)).await;
        assert!(error.contains("tls = true"), "{error}");
        let error = refused(|target| {
            target.config.access = direct(true);
            target.config_file = Some("/etc/kh/kh.toml".into());
        });
        let error = error.await;
        assert!(error.contains("cannot read /etc/kh/no-such.pem"), "{error}");
    }
}
