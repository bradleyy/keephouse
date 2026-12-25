//! Client traffic: a second network of the cluster, in which clients find the servers under one name.
//!
//! Docker takes a container out of a network at once and cuts its connections. So a node that leaves first
//! turns new clients away. That it is on its way out is noted with its tags: whoever comes after an
//! interruption can finish it, as the load balancer on EC2 does by itself.

use std::process::Stdio;
use std::time::Duration;

use keephouse_core::cloud::Traffic;
use keephouse_core::exec::{Output, Script};
use keephouse_core::{Error, NodeId, Result};
use tokio::io::AsyncReadExt;
use tokio::process::Child;
use tokio::time::Instant;

use crate::command::{USUAL, failure, is_unstarted, run, spawn};
use crate::container::{Container, DRAINING, Tags, change_tags, exists_for, one, other, traffic_network};
use crate::disk::beside_slots;
use crate::exec::{AS_MACHINE_OWNER, run_script, run_script_with};
use crate::machine::wait_up;

/// The name that clients of a local cluster connect to. It leads to the servers in traffic.
const ALIAS: &str = "clickhouse";

/// What clients find. Finishes a detach that was cut short, once the last of them has gone.
pub(crate) async fn state(id: &NodeId) -> Result<Traffic> {
    let mut container = one(id).await?;
    if container.traffic_address().is_some() && container.look().await?.is_draining() {
        if let Some(traffic) = finish(&container).await? {
            return Ok(traffic);
        }
        container = one(id).await?;
    }
    if container.traffic_address().is_none() {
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

/// Finish a detach that was cut short. `None` when somebody else has ended it, one way or the other.
async fn finish(container: &Container) -> Result<Option<Traffic>> {
    let _lock = hold(container).await?;
    let id = NodeId::new(&container.id);
    let container = one(&id).await?;
    let Some(address) = container.traffic_address() else { return Ok(None) };
    if !container.look().await?.is_draining() {
        return Ok(None);
    }
    if !is_quiet(&container).await? {
        let look = Script::new("look for connections", format!("{}\n! busy || echo busy", turn_away(address)));
        let output = run_script_with(AS_MACHINE_OWNER, &id, &container.config.hostname, &look).await?;
        if worked(&container, output)?.starts_with("busy") {
            return Ok(Some(Traffic::Draining));
        }
    }
    leave(&container).await?;
    Ok(Some(Traffic::Out))
}

pub(crate) async fn detach(id: &NodeId, timeout: Duration) -> Result<()> {
    let container = one(id).await?;
    let Some(address) = container.traffic_address() else { return Ok(()) };
    let name = &container.config.hostname;
    note(&container, "yes").await?;
    let drain = format!("{}\nwhile busy; do sleep 0.2; done", turn_away(address));
    let drain = Script::new("wait for connections to end", drain).with_timeout(timeout);
    let mut in_time = true;
    if !is_quiet(&container).await? {
        match run_script_with(AS_MACHINE_OWNER, id, name, &drain).await {
            Err(Error::Timeout { .. }) => in_time = false,
            // After any other failure clients may be at work, so the node stays where it is. `NotSent` would say that
            // nothing has happened, but whoever asks for its state now ends the detach.
            Err(Error::NotSent { message, .. }) => {
                let why = "is on its way out of traffic, and nobody knows whether clients are left";
                return Err(failure(&["exec"], format!("{name} {why}: {message}. Detach it again")));
            }
            output => drop(worked(&container, output?)?),
        }
    }
    leave(&container).await?;
    if in_time {
        return Ok(());
    }
    let what = format!("the clients of {name} to finish. They were cut off, and it is out of traffic now");
    Err(Error::Timeout { what, after: timeout })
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
    worked(&container, run_script(id, name, &ready).await?)?;
    let is_draining = container.look().await?.is_draining();
    // Until the note is gone, whoever asks for the state of the node may take it out, also after this has put it back.
    let _lock = if is_draining { Some(hold(&container).await?) } else { None };
    // What `turn_away` left behind when a detach was interrupted.
    let admit = Script::new("let new clients in", "iptables -w -F INPUT");
    worked(&container, run_script_with(AS_MACHINE_OWNER, id, name, &admit).await?)?;
    if is_draining {
        note(&container, "").await?;
    }
    if one(id).await?.traffic_address().is_some() {
        return Ok(());
    }
    let args = ["network", "connect", "--alias", ALIAS, &traffic_network(container.base()), id.as_str()];
    let done = run(&args, None, USUAL).await?;
    if one(id).await?.traffic_address().is_none() {
        return Err(failure(&args, format!("{name} is not in traffic: {}", done.stderr)));
    }
    Ok(())
}

/// The right to end a detach in this cluster, one way or the other. Only one has it at a time. It goes with the process
/// that has it, however that ends: what holds the lock is a script that reads until nobody is there to write.
async fn hold(container: &Container) -> Result<Child> {
    let script = "exec 9>/slots/traffic-lock && flock 9 && echo held && exec timeout 600 cat";
    let args = beside_slots(container.base(), &container.image, script, &[]);
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let mut holder = spawn(&args, Stdio::piped())?;
    let mut held = [0; 5];
    let is_held = async {
        match &mut holder.stdout {
            Some(stdout) => stdout.read_exact(&mut held).await.is_ok(),
            None => false,
        }
    };
    let what = format!("the lock for the traffic of {}. Another kh may have it", container.config.hostname);
    if tokio::time::timeout(USUAL, is_held).await.map_err(|_| Error::Timeout { what, after: USUAL })? {
        return Ok(holder);
    }
    let ended = holder.wait_with_output().await.map_err(other)?;
    Err(failure(&args, String::from_utf8_lossy(&ended.stderr).trim()))
}

/// Whether the node is off, hangs or has just started. No connection to it has a future then. When nobody can
/// tell, this is an error: clients may be at work.
async fn is_quiet(container: &Container) -> Result<bool> {
    let args = ["exec", &container.id, "sh", "-c", "[ -e /run/kh-local/up ] && echo up || echo starting"];
    let seen = run(&args, None, USUAL).await?;
    match seen.stdout.trim_ascii() {
        b"up" => Ok(false),
        b"starting" => Ok(true),
        _ if is_unstarted(&seen.stderr) => Ok(true),
        _ => Err(failure(&args, format!("{}: {}", container.config.hostname, seen.stderr))),
    }
}

/// Somebody can remove it with `docker`. The next [`up`](crate::LocalCluster::up) makes it again.
async fn has_network(container: &Container) -> Result<bool> {
    exists_for(container.base(), "network", &traffic_network(container.base())).await
}

/// `yes` while the node leaves, and nothing before and after.
async fn note(container: &Container, draining: &str) -> Result<()> {
    change_tags(&container.id, &Tags::from([(DRAINING.into(), draining.into())])).await
}

async fn leave(container: &Container) -> Result<()> {
    let args = ["network", "disconnect", &traffic_network(container.base()), &container.id];
    let done = run(&args, None, USUAL).await?;
    // Someone else may have done it in the meantime, so the result counts, not the answer.
    if one(&NodeId::new(&container.id)).await?.traffic_address().is_some() {
        return Err(failure(&args, format!("{} is still in traffic: {}", container.config.hostname, done.stderr)));
    }
    Ok(())
}

/// The health check of the load balancer: both ports that clients use.
const ANSWERS: &str = "
answers() {
  curl -sf -m 2 -o /dev/null http://127.0.0.1:8123/ping || { echo 'ClickHouse does not answer on port 8123' >&2; return 1; }
  (: </dev/tcp/127.0.0.1/9000) 2>/dev/null || { echo 'port 9000 is closed' >&2; return 1; }
}
[ ! -e /run/kh-route ] || { echo 'the node is cut off from every network. Heal it first' >&2; exit 1; }
";

/// The beginning of a script. It turns new connections to `address` away and defines `busy`, which says
/// whether an old one is left.
fn turn_away(address: &str) -> String {
    // /proc/net/tcp shows an address as hex with the bytes reversed. 01 is ESTABLISHED and 03 is about to be.
    let hex: String =
        address.split('.').rev().filter_map(|n| n.parse::<u8>().ok()).map(|n| format!("{n:02X}")).collect();
    // `partition` cuts the connections off without ending them, so nobody waits for those.
    format!(
        "
[ ! -e /run/kh-route ] || exit 0
set -- INPUT -d {address} -p tcp --syn -j REJECT --reject-with tcp-reset
iptables -w -C \"$@\" >/dev/null 2>&1 || iptables -w -I \"$@\" || exit 1
busy() {{
  grep -hqsE '^ *[0-9]+: (0000000000000000FFFF0000)?{hex}:[0-9A-F]+ [0-9A-F:]+ 0[13] ' /proc/net/tcp /proc/net/tcp6
}}"
    )
}

/// A script of this crate has to succeed. Returns what it printed.
fn worked(container: &Container, output: Output) -> Result<String> {
    if output.success() {
        return Ok(output.stdout);
    }
    let node = container.config.hostname.clone();
    Err(Error::Exec { node, status: output.status.to_string(), stderr: output.stderr })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn addresses_are_looked_up_as_the_kernel_writes_them() {
        assert!(turn_away("172.18.0.2").contains("?020012AC:"));
    }
}
