//! A simulated cluster that answers what the simulator itself does not model.

#![allow(dead_code, clippy::unwrap_used)] // Each test file uses its own part of this.

use std::collections::BTreeMap;

use async_trait::async_trait;
use futures_util::future::BoxFuture;
use keephouse_core::check::{Check, CheckCx, Finding, Looked, Severity};
use keephouse_core::keeper::{Keeper, Member, MemberRole, MemberStatus, Versioned};
use keephouse_core::sql::{Query, Rows, Sql};
use keephouse_core::{Error, Node, Result};
use keephouse_keeper::KeeperError;
use keephouse_testkit::SimCluster;
use serde_json::{Value, json};

pub const LOADER: &str = "SELECT countIf(...) AS waiting, ... FROM system.asynchronous_loader AS l";
pub const TIME_ZONE: &str = "SELECT timeZoneOffset(now()) AS utc_offset_secs";
pub const GRANTS: &str = "CHECK GRANT ...";
pub const REPLICAS: &str = "SELECT r.database AS database, ... FROM system.replicas AS r ORDER BY database, table";
pub const QUEUE: &str = "SELECT database, table, type AS kind, ... FROM system.replication_queue AS q \
    GROUP BY database, table, kind ORDER BY database, table, kind";
pub const LOG: &str = "SELECT database, table, log_max_index, log_pointer, total_replicas FROM system.replicas";
pub const DISKS: &str = "WITH ... FROM system.disks AS d ORDER BY name";

pub fn row(columns: &[(&str, Value)]) -> Rows {
    let (columns, row) = columns.iter().map(|(name, value)| ((*name).to_owned(), value.clone())).unzip();
    Rows { columns, rows: vec![row] }
}

/// How many of the jobs that load tables have not ended, and how many failed.
pub fn loader(waiting: u64, failed: u64) -> Rows {
    row(&[("waiting", json!(waiting)), ("failed", json!(failed)), ("failures", json!([]))])
}

/// Let every server say about `app.events` what `says` returns for it, in place of what a replica in sync
/// would. `says` gets the name of the node.
pub fn replicas(sim: &SimCluster, says: impl Fn(&str) -> Vec<(&'static str, Value)> + Send + Sync + 'static) {
    sim.on_sql(REPLICAS, move |ask, _| {
        let name = ask.machine().name().to_owned();
        let replica = ask.machine().table("app.events").unwrap().replica.clone().unwrap();
        let mut columns = vec![
            ("database", json!("app")),
            ("table", json!("events")),
            ("zookeeper_name", json!("default")),
            ("zookeeper_path", json!(replica.path)),
            ("replica_name", json!(replica.name)),
            ("is_readonly", json!(false)),
            ("readonly_secs", json!(null)),
            ("is_session_expired", json!(false)),
            ("delay_secs", json!(0)),
            ("queue_size", json!(0)),
            ("inserts_in_queue", json!(0)),
            ("merges_in_queue", json!(0)),
            ("part_mutations_in_queue", json!(0)),
            ("queue_oldest_secs", json!(null)),
            ("log_entries_behind", json!(0)),
            ("total_replicas", json!(2)),
            ("active_replicas", json!(2)),
            ("replica_is_active", json!({})),
            ("lost_part_count", json!(0)),
            ("parts_to_check", json!(0)),
            ("last_queue_update_exception", json!("")),
            ("zookeeper_exception", json!("")),
        ];
        for (column, value) in says(&name) {
            columns.iter_mut().find(|(name, _)| *name == column).unwrap().1 = value;
        }
        Ok(row(&columns))
    });
}

/// Let one node have replication work of this kind, the oldest of it for `secs`.
pub fn waits(sim: &SimCluster, node: &'static str, kind: &'static str, secs: u64) {
    replicas(sim, move |name| if name == node { vec![("queue_size", json!(2))] } else { vec![] });
    sim.on_sql(QUEUE, move |ask, _| {
        let columns = [
            ("database", json!("app")),
            ("table", json!("events")),
            ("kind", json!(kind)),
            ("entries", json!(2)),
            ("executing", json!(0)),
            ("oldest_secs", json!(secs)),
            ("max_tries", json!(16)),
            ("max_postponed", json!(0)),
            ("last_exception", json!("")),
            ("last_postpone_reason", json!("")),
        ];
        Ok(if ask.machine().name() == node { row(&columns) } else { Rows::default() })
    });
}

/// Two shards of two replicas with Keeper on the first three, and one replicated table.
pub fn cluster() -> SimCluster {
    let sim = SimCluster::shape(2, 2).table("app.events", 5).build();
    answers(&sim);
    sim
}

/// Answer the queries of `kh status` that the simulator does not know.
pub fn answers(sim: &SimCluster) {
    sim.on_sql(LOADER, |_, _| Ok(loader(0, 0)));
    sim.on_sql(TIME_ZONE, |_, _| Ok(row(&[("utc_offset_secs", json!(0))])));
    sim.on_sql(GRANTS, |_, _| Ok(row(&[("result", json!(1))])));
    sim.on_sql(DISKS, |_, _| {
        Ok(row(&[
            ("name", json!("default")),
            ("path", json!("/var/lib/clickhouse/")),
            ("kind", json!("Local")),
            ("total_bytes", json!(1_000_000)),
            ("free_bytes", json!(400_000)),
            ("unreserved_bytes", json!(400_000)),
            ("keep_free_bytes", json!(0)),
            ("is_remote", json!(false)),
            ("is_read_only", json!(false)),
            ("is_broken", json!(false)),
        ]))
    });
}

/// A provider that never answers for one node and does not keep to the timeout it was given.
pub struct Deaf {
    pub sim: SimCluster,
    pub node: String,
}

#[async_trait]
impl Sql for Deaf {
    async fn query(&self, node: &Node, query: &Query) -> Result<Rows> {
        if node.name == self.node { std::future::pending().await } else { self.sim.query(node, query).await }
    }
    async fn execute(&self, _: &Node, _: &Query) -> Result<()> {
        unreachable!()
    }
}

type Say<T> = Box<dyn Fn(String) -> Reply<T> + Send + Sync>;
pub type Reply<T> = BoxFuture<'static, Result<T>>;

/// Keepers that say what the test tells them to, by the name of the node.
pub struct Told {
    pub status: Say<MemberStatus>,
    pub members: Say<Vec<Member>>,
}

impl Told {
    /// The simulated ensemble with the errors that `KeeperClient` gives for it.
    pub fn like_a_real_one(sim: &SimCluster) -> Self {
        let (a, b) = (sim.clone(), sim.clone());
        Self {
            status: Box::new(move |name| {
                let sim = a.clone();
                Box::pin(async move { sim.status(&sim.node(&name)).await.map_err(|error| real(&name, &error)) })
            }),
            members: Box::new(move |name| {
                let sim = b.clone();
                Box::pin(async move { sim.members(&sim.node(&name)).await.map_err(|error| real(&name, &error)) })
            }),
        }
    }

    /// These answers, by node name, for members and for their lists. A node that is not named does not run.
    pub fn just(roles: &[(&str, MemberRole)], lists: &[(&str, &[Member])]) -> Self {
        let roles: BTreeMap<String, MemberRole> = roles.iter().map(|(name, role)| ((*name).into(), *role)).collect();
        let lists: BTreeMap<String, Vec<Member>> =
            lists.iter().map(|(name, list)| ((*name).into(), list.to_vec())).collect();
        Self {
            status: Box::new(move |name| {
                let status = roles.get(&name).map(|role| status(*role, "26.8.74.6")).ok_or_else(|| gone(&name));
                Box::pin(async { status })
            }),
            members: Box::new(move |name| {
                let list = lists.get(&name).cloned().ok_or_else(|| gone(&name));
                Box::pin(async { list })
            }),
        }
    }
}

pub fn status(role: MemberRole, version: &str) -> MemberStatus {
    MemberStatus {
        server_id: None,
        role,
        last_committed: 7,
        version: version.into(),
        reconfiguration_enabled: Some(true),
    }
}

pub fn gone(name: &str) -> Error {
    let why = "no ClickHouse Keeper or server process is running".into();
    KeeperError::Unreachable { node: name.into(), doing: "read its status".into(), why }.into()
}

fn real(name: &str, error: &Error) -> Error {
    let (node, doing, text) = (name.to_owned(), "read it".to_owned(), error.to_string());
    let why = if text.contains("timed out") { "no answer within 5 seconds".into() } else { text };
    KeeperError::Unreachable { node, doing, why }.into()
}

#[async_trait]
impl Keeper for Told {
    async fn members(&self, via: &Node) -> Result<Vec<Member>> {
        (self.members)(via.name.clone()).await
    }
    async fn status(&self, node: &Node) -> Result<MemberStatus> {
        (self.status)(node.name.clone()).await
    }
    async fn request_add(&self, _: &Node, _: &Member, _: &Node) -> Result<()> {
        unreachable!()
    }
    async fn request_remove(&self, _: &Node, _: u32) -> Result<()> {
        unreachable!()
    }
    async fn request_leadership(&self, _: &Node) -> Result<()> {
        unreachable!()
    }
    async fn get(&self, _: &Node, _: &str) -> Result<Option<Versioned>> {
        unreachable!()
    }
    async fn create(&self, _: &Node, _: &str, _: &str) -> Result<bool> {
        unreachable!()
    }
    async fn set(&self, _: &Node, _: &str, _: &str, _: i64) -> Result<bool> {
        unreachable!()
    }
    async fn remove(&self, _: &Node, _: &str, _: i64) -> Result<bool> {
        unreachable!()
    }
}

type Looking<'a> = BoxFuture<'a, Result<Looked>>;

/// A check made of a closure.
pub struct Look<F>(pub &'static str, pub F);

#[async_trait]
impl<F> Check for Look<F>
where
    F: for<'a> Fn(&'a CheckCx) -> Looking<'a> + Send + Sync,
{
    fn id(&self) -> &'static str {
        self.0
    }

    fn about(&self) -> &'static str {
        "Something to look at"
    }

    async fn run(&self, cx: &CheckCx) -> Result<Looked> {
        self.1(cx).await
    }
}

pub fn check<F>(id: &'static str, look: F) -> Box<dyn Check>
where
    F: for<'a> Fn(&'a CheckCx) -> Looking<'a> + Send + Sync + 'static,
{
    Box::new(Look(id, look))
}

pub fn finding(check: &str, severity: Severity, subject: &str, message: &str) -> Finding {
    Finding {
        check: check.into(),
        severity,
        subject: subject.into(),
        message: message.into(),
        evidence: vec![],
        fix: None,
    }
}
