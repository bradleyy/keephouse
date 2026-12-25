//! Brings a host up to date that missed migrations.
//!
//! ON CLUSTER does not reach every host for certain. A statement waits in a queue for a host that is
//! away, but only for a while: after a week, or after a thousand newer statements, ClickHouse throws it
//! out, and the host comes back without the change and without an error. A new machine in the place of an
//! old one has none of the tables. And people change tables by hand.
//!
//! [`CatchUp::compare`] looks at each host, at the ledger and at the other hosts, and explains every
//! difference. [`CatchUp::repair`] gives a host what it lacks:
//!
//! - It creates what is missing, from the definition on another host.
//! - It renames, exchanges, alters or drops what is there only if the ledger says that this very host
//!   missed that step, and if the object still is what it was right before it. The ledger has a hash of
//!   each definition from that moment, and the UUID. A host that got later steps in the meantime looks like
//!   nothing in the ledger, and then the server has to show that nobody else changed the table since. What
//!   fits neither is left to a person.
//! - It never runs a step that changes rows. A replicated table gets its rows and its mutations from the
//!   other replicas. For the others the comparison says what is missing.
//! - What somebody changed by hand it reports and leaves alone, and so everything that no migration made.
//!
//! A host that still has statements in the queue is waited for, because it would run them after the
//! repair. One that cannot be reached, or does not answer in time, is left out until the repair is over. It
//! is written down in the ledger as outstanding, and the next repair takes it up. So is how far a repaired
//! host has come, because the records of the steps that it missed never change. As everywhere in keephouse,
//! the live state decides: a repair looks again after every round, and running it again after a crash
//! continues.
//!
//! Beyond the rights for migrations, the user needs `SHOW DATABASES, SHOW TABLES, SHOW DICTIONARIES, SHOW COLUMNS
//! ON *.*`, `SHOW NAMED COLLECTIONS ON *` and `SHOW ACCESS ON *.*`, because an object that it cannot see would
//! count as missing. After a machine was replaced, it needs `SYSTEM DROP REPLICA ON *.*` too.

mod book;
mod crew;
mod examine;
mod host;
mod local;
mod operation;
mod repair;
pub mod report;

use std::collections::BTreeSet;

use futures_util::future::join_all;
use keephouse_core::{Error, Refusal, Result};
use tokio::time::Instant;

use crate::cluster::Target;
use crate::engine::{Engine, Listener, Options};
use crate::files::Set;
use crate::ledger::Ledger;
use crate::route::Route;
use book::{Book, Sort, Waiting};
use crew::Crew;
use examine::{Examined, Examiner, Open};
use host::{Evidence, Hosts, View};
use report::{Comparison, Outstanding, Remedy};

pub use report::Outcome;

/// Compares the hosts of a cluster and repairs those that are behind.
///
/// It needs a connection to each host, because every host answers for itself.
pub struct CatchUp {
    engine: Engine,
    target: Target,
}

/// One look at everything.
struct Look {
    book: Book,
    views: Vec<View>,
    examined: Examined,
}

impl CatchUp {
    /// # Errors
    /// As [`Engine::connect`]. Also when there is one address for several hosts.
    pub async fn connect(target: Target, options: Options, listener: Listener) -> Result<Self> {
        let engine = Engine::connect(target.clone(), options, listener).await?;
        if target.nodes.len() == 1 && engine.cluster.hosts.len() > 1 {
            let reason = "comparing hosts needs a connection to each, and there is one address for all";
            return Err(Refusal::new("needs-every-host", reason).with_fix("Give the address of every host").into());
        }
        Ok(Self { engine, target })
    }

    /// Say how the hosts differ from what the ledger expects and from each other, and why. Changes
    /// nothing.
    ///
    /// `set` may be empty. Its files are needed for steps that found their work done already, and to
    /// alter tables that do not replicate.
    ///
    /// # Errors
    /// When no host answers, or a newer version wrote the ledger. A host that does not answer is in
    /// [`Comparison::outstanding`].
    pub async fn compare(&self, set: &Set) -> Result<Comparison> {
        Ok(self.comparison(&self.look(&self.crew().await?, set).await?))
    }

    async fn look(&self, crew: &Crew, set: &Set) -> Result<Look> {
        let cluster = &crew.engine.cluster;
        let hosts = Hosts { sql: self.target.sql.as_ref(), cluster, nodes: &crew.nodes };
        let (views, records) = hosts.look().await?;
        let mut book = Book::read(records, set, &cluster.database)?;
        // The queue may still know why a host has not run something, or that it did so later.
        let asked = join_all(book.deeds.iter().map(async |deed| {
            if deed.route == Some(Route::Queue) && (deed.unproved || !deed.unchecked.is_empty()) {
                cluster.tasks(&deed.tag, &mut None).await
            } else {
                Ok(Default::default())
            }
        }))
        .await;
        for (deed, tasks) in book.deeds.iter_mut().zip(asked) {
            deed.tasks = tasks?;
        }
        let so_far = crew.so_far.lock().await;
        let examine = |evidence: &Evidence| {
            let cluster = cluster.name.as_deref();
            Examiner { book: &book, views: &views, evidence, set, so_far: &so_far, cluster }.run()
        };
        let mut examined = examine(&Evidence::default());
        // What is known then may lead to other questions.
        let (mut suspects, mut paths) = (BTreeSet::new(), BTreeSet::new());
        for _ in 0..4 {
            let asked = suspects.len() + paths.len();
            suspects.append(&mut examined.suspects);
            paths.append(&mut examined.paths);
            if suspects.len() + paths.len() == asked {
                break;
            }
            examined = examine(&hosts.evidence(&views, &suspects, &paths).await?);
        }
        drop(so_far);
        Ok(Look { book, views, examined })
    }

    /// Look until every host that answers is done with what it does on its own, or patience ends.
    async fn settled(&self, crew: &Crew, set: &Set, scope: &Scope) -> Result<Look> {
        let start = Instant::now();
        loop {
            let look = self.look(crew, set).await?;
            let passing = |open: &&Open| {
                let view = &look.views[open.host];
                scope.has(view) && (open.busy || view.starts)
            };
            let Some(Open { host, why, .. }) = look.examined.outstanding.iter().find(passing) else { return Ok(look) };
            if start.elapsed() >= self.engine.options.patience {
                return Ok(look);
            }
            if self.engine.options.stop.is_stopped() {
                return Err(Error::Stopped { next: format!("the repair of {}", look.views[*host].label) });
            }
            tracing::debug!(host = look.views[*host].label, why, "waiting for a host to settle");
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        }
    }

    fn comparison(&self, look: &Look) -> Comparison {
        let label = |host: usize| look.views[host].label.clone();
        let away: BTreeSet<usize> = look.examined.outstanding.iter().map(|open| open.host).collect();
        let since = |host: &str| look.book.outstanding.iter().find(|w| w.host == host).map(|w| w.since);
        Comparison {
            format: crate::report::FORMAT,
            cluster: self.engine.cluster.name.clone(),
            database: self.engine.cluster.database.clone(),
            compared: (0..look.views.len()).filter(|host| !away.contains(host)).map(label).collect(),
            gaps: look.examined.gaps.clone(),
            outstanding: look
                .examined
                .outstanding
                .iter()
                .map(|open| Outstanding {
                    host: label(open.host),
                    reason: open.why.clone(),
                    since: since(&label(open.host)),
                    busy: open.busy && open.item.is_some(),
                })
                .collect(),
        }
    }
}

impl Engine {
    /// Whether the migrations should have left a table in their database, as the ledger has it.
    ///
    /// # Errors
    /// When no server can read the ledger.
    pub async fn expects_tables(&self, set: &Set) -> Result<bool> {
        let (records, _) = Ledger::new(self.cluster.clone()).entries().await?;
        let database = &self.cluster.database;
        let book = Book::read(records, set, database)?;
        Ok(book.items.iter().any(|(item, expect)| {
            let is_open = expect.deeds.last().is_some_and(|deed| book.deeds[*deed].open);
            expect.present && !is_open && item.sort == Sort::Table && item.name.database.as_ref() == Some(database)
        }))
    }
}

/// Which hosts a repair is about.
#[derive(Debug, Clone, Default)]
struct Scope {
    /// By name or `host:port`. `None` for all.
    host: Option<String>,
}

impl Scope {
    fn has(&self, view: &View) -> bool {
        self.host.as_ref().is_none_or(|host| *host == view.name || *host == view.label)
    }
}

/// The hosts that a later run has to look at, as the ledger should have them.
fn outstanding(now: &Comparison, before: &[Waiting], at: jiff::Timestamp) -> Vec<Waiting> {
    let mut all: Vec<Waiting> = Vec::new();
    let mut add = |host: &str, reason: String| {
        if all.iter().all(|w| w.host != host) {
            let since = before.iter().find(|w| w.host == host).map_or(at, |w| w.since);
            all.push(Waiting { host: host.to_owned(), reason, since });
        }
    };
    // What a host works on ends by itself, so that alone puts nobody on the list.
    let is_known = |host: &str| before.iter().any(|w| w.host == host);
    for host in now.outstanding.iter().filter(|host| !host.busy || is_known(&host.host)) {
        add(&host.host, host.reason.clone());
    }
    for gap in now.gaps.iter().filter(|gap| matches!(gap.remedy, Remedy::Repair { .. })) {
        add(&gap.host, gap.message.clone());
    }
    all
}

#[cfg(test)]
mod tests {
    use jiff::Timestamp;

    use super::report::{Cause, Gap, What};
    use super::*;

    #[test]
    fn who_is_outstanding_and_since_when() {
        let gap = |host: &str, remedy| Gap {
            host: host.into(),
            object: "d.t".into(),
            what: What::Missing,
            cause: Cause::Unknown,
            message: "d.t is missing".into(),
            remedy,
        };
        let away = |host: &str| Outstanding { host: host.into(), reason: "down".into(), since: None, busy: false };
        let busy = |host: &str| Outstanding { busy: true, ..away(host) };
        let waiting = |host: &str, since| Waiting { host: host.into(), reason: "down".into(), since };
        let (long_ago, now) = (Timestamp::UNIX_EPOCH, Timestamp::from_second(1000).unwrap());
        let comparison = Comparison {
            format: 1,
            cluster: None,
            database: "d".into(),
            compared: vec![],
            gaps: vec![
                gap("left", Remedy::Repair { statements: vec!["x".into()], destroys: false }),
                gap("ahead", Remedy::Person { advice: "x".into() }),
            ],
            outstanding: vec![busy("still"), busy("works"), away("new")],
        };
        let before = [waiting("still", long_ago), waiting("back", long_ago)];
        let all = outstanding(&comparison, &before, now);
        let all: Vec<(&str, Timestamp)> = all.iter().map(|w| (w.host.as_str(), w.since)).collect();
        assert_eq!(all, [("still", long_ago), ("new", now), ("left", now)]);
    }
}
