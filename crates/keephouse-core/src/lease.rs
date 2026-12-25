//! One operation at a time per cluster.
//!
//! The lock is a persistent Keeper key changed only by compare-and-set. An ephemeral key would vanish
//! when the Keeper node behind it restarts, which is what a rolling restart does. A holder is
//! presumed dead when the key's version has not moved for a whole period as measured by the waiting
//! side, so the machines' clocks do not have to agree.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use crate::error::{Error, Result};
use crate::keeper::{Keeper, Versioned};
use crate::moment::Moment;
use crate::node::Node;
use crate::plan::StopFlag;

pub const LEASE_TTL: Duration = Duration::from_secs(60);

/// How long a run that has waited for the lock goes on asking when Keeper does not answer. Keeper has no leader for some
/// seconds when the one it had restarts, and the wait should not be lost because of that.
const NO_LEADER: Duration = Duration::from_secs(30);

/// What the key holds while nobody has the lock. The key is never deleted: a new one would start at
/// version 0 again, and a run that stalled while it held version 0 could then overwrite the lock of
/// whoever has it by now.
pub const FREE: &str = "free";

#[async_trait]
pub trait Lease: Send + Sync {
    /// Prove the lease is still held and record the current step.
    ///
    /// # Errors
    /// [`Error::Locked`] only when it is certainly lost. Any other error may pass.
    async fn renew(&self, step: &str) -> Result<()>;

    /// Write down that the operation reached its end. Without this, a lock that could not be given back afterwards looks
    /// like a run that died, and the next command would go on with an operation that is over.
    async fn finished(&self) -> Result<()>;

    async fn release(&self) -> Result<()>;

    fn ttl(&self) -> Duration {
        LEASE_TTL
    }

    /// When the last renewal that worked was sent. The others count from its arrival, so they never count longer.
    /// `None` when this kind of lease does not say. A lease around another one has to pass this on.
    fn renewed_at(&self) -> Option<Moment>;
}

/// For operations that change nothing, and for an operator who overrides the lock because Keeper
/// itself is down.
pub struct NoLease;

#[async_trait]
impl Lease for NoLease {
    async fn renew(&self, _step: &str) -> Result<()> {
        Ok(())
    }

    async fn finished(&self) -> Result<()> {
        Ok(())
    }

    async fn release(&self) -> Result<()> {
        Ok(())
    }

    fn renewed_at(&self) -> Option<Moment> {
        None
    }
}

/// What the key holds. Shown to whoever finds the lock taken.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Holder {
    /// Unique per run, so a run recognises its own write when the reply was lost.
    pub run: String,
    pub operation: String,
    /// Host and process, never a person's name.
    pub place: String,
    pub step: String,
    /// Counts renewals, so that every write differs from the one before.
    pub beat: u64,
    /// The operation reached its end, and only giving the lock back is left.
    #[serde(default)]
    pub finished: bool,
}

/// What the value of the key means. Everybody who reads the key asks this, so that they agree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Lock {
    Free,
    Held(Holder),
    /// Not a value that this version of keephouse writes. Whoever wrote it may be at work.
    Unreadable,
}

impl Lock {
    #[must_use]
    pub fn read(value: &str) -> Self {
        if value == FREE {
            return Self::Free;
        }
        match parse(value) {
            Some(holder) if holder.finished => Self::Free,
            Some(holder) => Self::Held(holder),
            None => Self::Unreadable,
        }
    }
}

#[derive(Debug)]
struct Held {
    holder: Holder,
    version: i64,
}

pub struct KeeperLease {
    keeper: Arc<dyn Keeper>,
    nodes: Nodes,
    path: String,
    held: Mutex<Held>,
    renewed_at: std::sync::Mutex<Moment>,
}

/// Key of the lock for node operations, by the cluster's name in ClickHouse's `remote_servers`.
///
/// A migration started from an application can reach ClickHouse but not Keeper, so it has a lock of
/// its own. Each side takes its own lock first and then looks at the other's, and gives way when that
/// one is held. Migrations read this key through `system.zookeeper`. [`Lock::read`] says what its value means.
#[must_use]
pub fn lock_path(clickhouse_cluster: &str) -> String {
    format!("/keephouse/{clickhouse_cluster}/lock")
}

impl KeeperLease {
    /// Take the lock, waiting one lease period for a holder that shows no sign of life.
    ///
    /// # Errors
    /// [`Error::Locked`] naming the holder when it is alive. [`Error::Stopped`] when `stop` is set while it waits.
    pub async fn acquire(
        keeper: Arc<dyn Keeper>,
        nodes: Vec<Node>,
        clickhouse_cluster: &str,
        holder: Holder,
        stop: &StopFlag,
    ) -> Result<Self> {
        let path = lock_path(clickhouse_cluster);
        let data = encode(&holder)?;
        let nodes = Nodes::new(nodes);
        let mut watched: Option<Versioned> = None;
        // When the last write of ours was sent.
        let mut sent = Moment::now();
        // The bound only matters when several runs keep stealing a dead lock from each other.
        for _ in 0..8 {
            let asked = tokio::time::Instant::now();
            let answer = loop {
                match nodes.ask(|n| keeper.get(n, &path)).await {
                    Err(_) if watched.is_some() && asked.elapsed() < NO_LEADER => {
                        if stop.is_stopped() {
                            return Err(Error::Stopped { next: "taking the lock".into() });
                        }
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                    answer => break answer?,
                }
            };
            let Some(found) = answer else {
                // A lost reply is settled by the read at the top of the next round.
                sent = Moment::now();
                let _ = nodes.ask(|n| keeper.create(n, &path, &data)).await;
                watched = None;
                if let Some(now) = nodes.ask(|n| keeper.get(n, &path)).await?
                    && now.data == data
                {
                    return Ok(Self::new(keeper, nodes, path, Held { holder, version: now.version }, sent));
                }
                continue;
            };
            if found.data == data {
                return Ok(Self::new(keeper, nodes, path, Held { holder, version: found.version }, sent));
            }
            if Lock::read(&found.data) == Lock::Free {
                sent = Moment::now();
                let _ = nodes.ask(|n| keeper.set(n, &path, &data, found.version)).await;
                watched = None;
                continue;
            }
            match &watched {
                Some(before) if before.version == found.version && before.data == found.data => {
                    sent = Moment::now();
                    let _ = nodes.ask(|n| keeper.set(n, &path, &data, found.version)).await;
                    watched = None;
                }
                Some(_) => return Err(taken(&found)),
                None => {
                    watched = Some(found);
                    let seen = tokio::time::Instant::now();
                    while seen.elapsed() < LEASE_TTL {
                        if stop.is_stopped() {
                            return Err(Error::Stopped { next: "taking the lock".into() });
                        }
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                }
            }
        }
        Err(Error::Locked("other runs are competing for the lock; try again shortly".into()))
    }

    fn new(keeper: Arc<dyn Keeper>, nodes: Nodes, path: String, held: Held, sent: Moment) -> Self {
        Self { keeper, nodes, path, held: Mutex::new(held), renewed_at: std::sync::Mutex::new(sent) }
    }
}

#[async_trait]
impl Lease for KeeperLease {
    async fn renew(&self, step: &str) -> Result<()> {
        self.write(|next| step.clone_into(&mut next.step)).await
    }

    async fn finished(&self) -> Result<()> {
        self.write(|next| next.finished = true).await
    }

    async fn release(&self) -> Result<()> {
        let held = self.held.lock().await;
        let mut version = held.version;
        for _ in 0..3 {
            if matches!(self.nodes.ask(|n| self.keeper.set(n, &self.path, FREE, version)).await, Ok(true)) {
                return Ok(());
            }
            match self.nodes.ask(|n| self.keeper.get(n, &self.path)).await? {
                // As in `renew`: a renewal of ours that nobody waited for.
                Some(now) if parse(&now.data).is_some_and(|holder| holder.run == held.holder.run) => {
                    version = now.version;
                }
                // Free, or somebody else's by now.
                _ => return Ok(()),
            }
        }
        Err(refused())
    }

    fn renewed_at(&self) -> Option<Moment> {
        Some(*self.renewed_at.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

impl KeeperLease {
    /// Write the next beat.
    async fn write(&self, change: impl FnOnce(&mut Holder)) -> Result<()> {
        let mut held = self.held.lock().await;
        let mut next = held.holder.clone();
        next.beat += 1;
        next.finished = false;
        change(&mut next);
        let data = encode(&next)?;
        let mut version = held.version;
        for _ in 0..3 {
            let sent = Moment::now();
            let works = || *self.renewed_at.lock().unwrap_or_else(PoisonError::into_inner) = sent;
            let wrote = self.nodes.ask(|n| self.keeper.set(n, &self.path, &data, version)).await;
            if matches!(wrote, Ok(true)) {
                works();
                *held = Held { holder: next, version: version + 1 };
                return Ok(());
            }
            match self.nodes.ask(|n| self.keeper.get(n, &self.path)).await? {
                // Our own write worked and its reply was lost.
                Some(now) if now.data == data => {
                    works();
                    *held = Held { holder: next, version: now.version };
                    return Ok(());
                }
                Some(now) if now.version == version => {
                    return Err(wrote.err().unwrap_or_else(refused));
                }
                // A renewal that was dropped because its step ended still reached Keeper. Finding our
                // name proves nothing by itself; the write at the version it left does.
                Some(now) if parse(&now.data).is_some_and(|holder| holder.run == next.run) => version = now.version,
                Some(now) => return Err(taken(&now)),
                None => return Err(Error::Locked("the lock was removed while this run held it".into())),
            }
        }
        Err(refused())
    }
}

/// The Keeper nodes, starting with the one that answered last. A hung node costs its whole timeout,
/// and paying that at every renewal would outlast the lease.
struct Nodes {
    nodes: Vec<Node>,
    first: AtomicUsize,
}

impl Nodes {
    fn new(nodes: Vec<Node>) -> Self {
        Self { nodes, first: AtomicUsize::new(0) }
    }

    /// Ask each node in turn until one answers.
    async fn ask<'a, T, F, Fut>(&'a self, call: F) -> Result<T>
    where
        F: Fn(&'a Node) -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        let first = self.first.load(Ordering::Relaxed);
        let mut last = Error::NotFound("a Keeper node to hold the lock".into());
        for (index, node) in self.nodes.iter().enumerate().cycle().skip(first).take(self.nodes.len()) {
            match call(node).await {
                Ok(answer) => {
                    self.first.store(index, Ordering::Relaxed);
                    return Ok(answer);
                }
                Err(error) => last = error,
            }
        }
        Err(last)
    }
}

fn refused() -> Error {
    Error::Timeout { what: "the lock to accept a change".into(), after: Duration::ZERO }
}

fn parse(data: &str) -> Option<Holder> {
    serde_json::from_str(data).ok()
}

fn encode(holder: &Holder) -> Result<String> {
    serde_json::to_string(holder).map_err(|e| Error::Other(Box::new(e)))
}

fn taken(found: &Versioned) -> Error {
    Error::Locked(match parse(&found.data) {
        Some(h) => format!("{} from {} is at step `{}`", h.operation, h.place, h.step),
        None if found.data == FREE => "this run lost the lock, and nobody has it now".into(),
        None => "the lock key holds something keephouse did not write".into(),
    })
}
