//! The hosts that take part.
//!
//! A host that takes connections and never answers would hold up every question to all hosts, also those
//! that keep the lock alive. So each host is asked once whether it is there, and one that is silent is
//! left out of everything until the repair is over.

use std::sync::Arc;
use std::time::Duration;

use futures_util::future::join_all;
use keephouse_core::sql::Query;
use keephouse_core::text::brief;
use keephouse_core::{Error, Node, Result};
use tokio::sync::Mutex;

use super::CatchUp;
use super::examine::SoFar;
use super::host::{UNKNOWN_DATABASE, tuples};
use crate::cluster::{Host, Target};
use crate::engine::{Engine, Options};

/// The question needs nothing but memory, so a host that takes longer is in no state to be repaired.
const ANSWER: Duration = Duration::from_secs(10);

pub(super) struct Crew {
    /// It counts the silent hosts as left behind.
    pub engine: Engine,
    /// The connection to each host of the cluster, or why there is none.
    pub nodes: Vec<Result<Node, String>>,
    pub so_far: Mutex<SoFar>,
}

impl CatchUp {
    /// Find out who is there.
    pub(super) async fn crew(&self) -> Result<Crew> {
        let (cluster, target) = (&self.engine.cluster, &self.target);
        let mut nodes = self.nodes().await;
        let mut silent: Vec<usize> = Vec::new();
        for (index, (host, node)) in cluster.hosts.iter().zip(&mut nodes).enumerate() {
            if host.left_behind {
                *node = Err("it was left behind on request".to_owned());
            } else if node.is_err() {
                silent.push(index);
            }
        }
        let engine = Engine {
            cluster: cluster.clone(),
            options: self.engine.options.clone(),
            listener: self.engine.listener.clone(),
        };
        // Without a connection to a host, the others may reach it.
        let answering: Vec<Node> = nodes.iter().flatten().cloned().collect();
        if silent.is_empty() || answering.is_empty() || cluster.name.is_none() {
            return Ok(Crew { engine, nodes, so_far: Mutex::default() });
        }
        let mut leave_behind = engine.options.leave_behind.clone();
        leave_behind.extend(silent.iter().map(|host| cluster.hosts[*host].name.clone()));
        let target = Target { nodes: answering, ..target.clone() };
        let options = Options { leave_behind, ..engine.options };
        let mut engine = Engine::connect(target, options, engine.listener).await?;
        // Two hosts may have one name and different ports.
        if let Some(fresh) = Arc::get_mut(&mut engine.cluster) {
            let is_same = |a: &Host, b: &Host| (&a.name, a.port) == (&b.name, b.port);
            for host in &mut fresh.hosts {
                let known = cluster.hosts.iter().position(|other| is_same(host, other));
                host.left_behind = known.is_none_or(|n| cluster.hosts[n].left_behind || silent.contains(&n));
            }
        }
        if engine.cluster.hosts.len() != nodes.len() {
            return Err(Error::Config("the cluster got other hosts just now. Run this again".into()));
        }
        Ok(Crew { engine, nodes, so_far: Mutex::default() })
    }

    /// Which connection leads to which host.
    async fn nodes(&self) -> Vec<Result<Node, String>> {
        let hosts = &self.engine.cluster.hosts;
        let nodes = &self.target.nodes;
        let Some(name) = &self.engine.cluster.name else {
            let first = nodes.first().cloned();
            return vec![first.ok_or_else(|| "there is no connection to it".to_owned())];
        };
        let query = Query::new(
            "SELECT shard_num, replica_num FROM system.clusters WHERE cluster = {cluster:String} AND is_local",
        )
        .param("cluster", name)
        .with_timeout(ANSWER);
        let answers = join_all(nodes.iter().map(|node| self.target.sql.query(node, &query))).await;
        let mut found: Vec<Result<Node, String>> =
            vec![Err("no connection leads to it. Give its address too".to_owned()); hosts.len()];
        for (node, answer) in nodes.iter().zip(answers) {
            match answer.and_then(tuples::<(u32, u32)>) {
                Ok(rows) => {
                    let place = hosts.iter().position(|h| rows.first() == Some(&(h.shard, h.replica)));
                    if let Some(place) = place {
                        found[place] = Ok(node.clone());
                    }
                }
                Err(error) => {
                    // Its name may still say which one it is.
                    if let Some(place) = hosts.iter().position(|h| h.name == node.host || h.name == node.name) {
                        found[place] = match error {
                            Error::Sql { code: Some(UNKNOWN_DATABASE), .. } => Ok(node.clone()),
                            error => Err(brief(error)),
                        };
                    }
                }
            }
        }
        found
    }
}
