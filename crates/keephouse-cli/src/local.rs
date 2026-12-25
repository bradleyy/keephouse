//! `kh local`: a cluster in Docker on this computer.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use keephouse_core::event::Event;
use keephouse_core::lease::NoLease;
use keephouse_core::plan::{Danger, OpCx, Plan, Step, StepState};
use keephouse_core::{ClusterName, Result};
use keephouse_docker::{Docker, LocalCluster, LocalNode, Shape};
use keephouse_keeper::KeeperClient;
use keephouse_server::{Credentials, ExecSql};

use crate::backend::{Backend, Change, Live, Prepared, Target, not_built};

/// Carries out [`Change::LocalUp`] and [`Change::LocalDown`], and nothing else.
#[derive(Debug, Clone, Default)]
pub struct Local {
    /// Stands at the front of all names in Docker, in place of `kh-`.
    pub prefix: Option<String>,
}

impl Local {
    fn cluster(&self, name: &ClusterName) -> Result<LocalCluster> {
        let cluster = LocalCluster::new(name.as_str())?;
        match &self.prefix {
            Some(prefix) => cluster.with_prefix(prefix),
            None => Ok(cluster),
        }
    }
}

#[async_trait]
impl Backend for Local {
    async fn prepare(&self, target: &Target, change: &Change, live: Live) -> Result<Prepared> {
        let cluster = self.cluster(&target.cluster)?;
        let mut will_not = vec!["Touch anything outside Docker on this computer".to_owned()];
        let step: Box<dyn Step> = match change {
            Change::LocalUp(wanted) => {
                let (shape, version) = cluster.resolve(wanted.clone()).await?;
                will_not.push("Replace, stop or upgrade a node that runs".into());
                Box::new(Start { cluster, shape, version, done: AtomicBool::new(false) })
            }
            Change::LocalDown => {
                let nodes = cluster.status().await?.into_iter().map(|local| local.node.name).collect();
                will_not.push("Remove the images it made. Other clusters with this version use them too".into());
                Box::new(Destroy { cluster, nodes, done: AtomicBool::new(false) })
            }
            _ => return not_built(),
        };
        let exec = Arc::new(Docker);
        let credentials = Credentials::new(&target.config.user, None)?;
        Ok(Prepared {
            plan: Plan { operation: step.id().to_owned(), steps: vec![step], will_not },
            cx: OpCx {
                cluster: target.cluster.clone(),
                clickhouse_cluster: target.config.clickhouse_cluster.clone(),
                cloud: exec.clone(),
                exec: exec.clone(),
                sql: Arc::new(ExecSql::new(exec.clone(), credentials)),
                keeper: Arc::new(KeeperClient::new(exec)),
                lease: Arc::new(NoLease),
                events: live.events,
                stop: live.stop,
            },
            node: None,
            resumed: false,
            details: None,
        })
    }

    /// Without a lock: that would be in the cluster's Keeper, which does not run before or after.
    async fn begin(&self, target: &Target, change: &Change, _shown: &Prepared, live: Live) -> Result<Prepared> {
        self.prepare(target, change, live).await
    }

    async fn local_status(&self, target: &Target) -> Result<Vec<LocalNode>> {
        self.cluster(&target.cluster)?.status().await
    }
}

/// Only Docker's side knows what is missing, and it looks when it starts the cluster. So this step always runs, and has
/// nothing to do on a cluster that is well.
struct Start {
    cluster: LocalCluster,
    shape: Shape,
    version: String,
    done: AtomicBool,
}

#[async_trait]
impl Step for Start {
    fn id(&self) -> &'static str {
        "local-up"
    }

    fn title(&self) -> String {
        format!("Start or complete a cluster of {}, with ClickHouse {}", self.shape, self.version)
    }

    fn danger(&self) -> Danger {
        Danger::Reversible
    }

    /// The first time it downloads ClickHouse.
    fn timeout(&self) -> Duration {
        Duration::from_secs(1800)
    }

    async fn state(&self, _cx: &OpCx) -> Result<StepState> {
        Ok(if self.done.load(Ordering::SeqCst) { StepState::Done } else { StepState::Ready })
    }

    async fn run(&self, cx: &OpCx) -> Result<()> {
        let up = self.cluster.up(self.shape, &self.version).await?;
        for (server, why) in up.kept_out {
            let message = format!("{server} gets no clients yet: {why}. The next `kh local up` looks again");
            cx.events.emit(Event::Warning { message });
        }
        self.done.store(true, Ordering::SeqCst);
        Ok(())
    }
}

struct Destroy {
    cluster: LocalCluster,
    nodes: Vec<String>,
    done: AtomicBool,
}

#[async_trait]
impl Step for Destroy {
    fn id(&self) -> &'static str {
        "local-down"
    }

    fn title(&self) -> String {
        // A run that was cut short can leave disks and networks without a node.
        let nodes = if self.nodes.is_empty() { "no node, but maybe disks".into() } else { self.nodes.join(", ") };
        format!("Destroy what is there of it, with all its data: {nodes}")
    }

    fn danger(&self) -> Danger {
        Danger::Destructive
    }

    async fn state(&self, _cx: &OpCx) -> Result<StepState> {
        let gone = self.done.load(Ordering::SeqCst) && self.cluster.status().await?.is_empty();
        Ok(if gone { StepState::Done } else { StepState::Ready })
    }

    async fn run(&self, _cx: &OpCx) -> Result<()> {
        self.cluster.down().await?;
        self.done.store(true, Ordering::SeqCst);
        Ok(())
    }
}
