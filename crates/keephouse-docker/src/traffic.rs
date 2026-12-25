//! Client traffic: a second network of the cluster, in which clients find the servers under one name. A node that leaves
//! it loses its connections at once.

use std::time::Duration;

use keephouse_core::cloud::Traffic;
use keephouse_core::exec::Script;
use keephouse_core::{Error, NodeId, Result};
use tokio::time::Instant;

use crate::command::{USUAL, failure, run};
use crate::container::{Container, exists_for, one, traffic_network};
use crate::exec::run_script;
use crate::machine::wait_up;

/// The name that clients of a local cluster connect to. It leads to the servers in traffic.
const ALIAS: &str = "clickhouse";

/// The health check of the load balancer: both ports that clients use.
const ANSWERS: &str = "
answers() {
  curl -sf -m 2 -o /dev/null http://127.0.0.1:8123/ping || { echo 'ClickHouse does not answer on port 8123' >&2; return 1; }
  (: </dev/tcp/127.0.0.1/9000) 2>/dev/null || { echo 'port 9000 is closed' >&2; return 1; }
}
";

/// What clients find.
pub(crate) async fn state(id: &NodeId) -> Result<Traffic> {
    let container = one(id).await?;
    if !container.in_traffic() {
        return Ok(if has_network(&container).await? { Traffic::Out } else { Traffic::NoLoadBalancer });
    }
    let check = Script::new("check that clients get an answer", format!("{ANSWERS}answers"));
    let why = match run_script(id, &container.config.hostname, &check).await {
        Ok(output) if output.success() => return Ok(Traffic::Serving),
        Ok(output) => output.stderr,
        Err(Error::NotSent { message, .. }) => message,
        Err(error) => return Err(error),
    };
    // It may have gone since.
    one(id).await.map(|_| Traffic::Registered(why))
}

pub(crate) async fn detach(id: &NodeId) -> Result<()> {
    let container = one(id).await?;
    if !container.in_traffic() {
        return Ok(());
    }
    let args = ["network", "disconnect", &traffic_network(container.base()), id.as_str()];
    let done = run(&args, None, USUAL).await?;
    // Someone else may have done it in the meantime, so the result counts, not the answer.
    if one(id).await?.in_traffic() {
        return Err(failure(&args, format!("{} is still in traffic: {}", container.config.hostname, done.stderr)));
    }
    Ok(())
}

pub(crate) async fn attach(id: &NodeId, timeout: Duration) -> Result<()> {
    let began = Instant::now();
    let container = one(id).await?;
    if !has_network(&container).await? {
        return Ok(());
    }
    wait_up(id, timeout).await?;
    let name = &container.config.hostname;
    let ready =
        Script::new("wait until ClickHouse answers", format!("{ANSWERS}until answers 2>/dev/null; do sleep 0.2; done"))
            .with_timeout(timeout.saturating_sub(began.elapsed()));
    let ready = run_script(id, name, &ready).await?;
    if !ready.success() {
        return Err(Error::Exec { node: name.clone(), status: ready.status.to_string(), stderr: ready.stderr });
    }
    if one(id).await?.in_traffic() {
        return Ok(());
    }
    let args = ["network", "connect", "--alias", ALIAS, &traffic_network(container.base()), id.as_str()];
    let done = run(&args, None, USUAL).await?;
    if !one(id).await?.in_traffic() {
        return Err(failure(&args, format!("{name} is not in traffic: {}", done.stderr)));
    }
    Ok(())
}

/// Somebody can remove it with `docker`.
async fn has_network(container: &Container) -> Result<bool> {
    exists_for(container.base(), "network", &traffic_network(container.base())).await
}
