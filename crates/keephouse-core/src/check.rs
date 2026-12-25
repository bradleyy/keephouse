//! Read-only health checks.

use std::sync::Arc;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::error::Result;
use crate::exec::NodeExec;
use crate::keeper::Keeper;
use crate::node::Topology;
use crate::sql::Sql;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Severity {
    Info,
    Warning,
    /// Something is broken or data is at risk now.
    Critical,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Finding {
    /// Id of the check, for example `replication/readonly-replica`.
    pub check: String,
    pub severity: Severity,
    /// The node, table or user it is about.
    pub subject: String,
    pub message: String,
    /// The numbers behind the message.
    pub evidence: Vec<String>,
    pub fix: Option<String>,
}

/// What a check saw.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Looked {
    pub findings: Vec<Finding>,
    /// The report shows these as "could not check".
    pub gaps: Vec<Gap>,
}

/// Something that a check could not look at.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Gap {
    /// The node, or whatever else it was. Empty when it was the whole check.
    pub place: String,
    pub reason: String,
}

impl From<Vec<Finding>> for Looked {
    /// It could look everywhere.
    fn from(findings: Vec<Finding>) -> Self {
        Self { findings, gaps: Vec::new() }
    }
}

pub struct CheckCx {
    pub topology: Topology,
    /// Name in ClickHouse's `remote_servers`.
    pub clickhouse_cluster: String,
    pub sql: Arc<dyn Sql>,
    pub exec: Arc<dyn NodeExec>,
    pub keeper: Arc<dyn Keeper>,
}

#[async_trait]
pub trait Check: Send + Sync {
    fn id(&self) -> &'static str;

    /// One line for `kh doctor --list`.
    fn about(&self) -> &'static str;

    /// Look, and change nothing. No findings and no gaps mean healthy. Return an error when the check could
    /// not be made at all: the report shows it as "could not check", never as healthy.
    async fn run(&self, cx: &CheckCx) -> Result<Looked>;
}
