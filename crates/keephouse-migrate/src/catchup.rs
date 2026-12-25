//! Brings a host up to date that missed migrations.
//!
//! A statement ON CLUSTER waits for a host that is away, but after a week, or a thousand newer statements, ClickHouse
//! throws it out without an error. A new machine in the place of an old one has no tables, and people change tables by
//! hand. [`CatchUp::compare`] explains every difference between the hosts, and [`CatchUp::repair`] gives a host what it
//! lacks:
//!
//! - It creates what is missing, from the definition on another host.
//! - It renames, exchanges, alters or drops something only if the ledger says that this very host missed that step, and
//!   if the object is what it was right before it, by its UUID and a hash of its definition. A host that got later steps
//!   meanwhile looks like nothing in the ledger. Then the server has to show that nobody else changed the table since.
//! - It never runs a step that changes rows. A replicated table gets them from the other replicas, and for the others
//!   the comparison says what is missing.
//! - What somebody changed by hand, and what no migration made, it reports and leaves alone.
//!
//! It waits for a host with statements in the queue, because that would run them after the repair. One that does not
//! answer is written down in the ledger as outstanding, for the next repair. So is how far a repaired host has come,
//! because the records of the steps that it missed never change. It looks again after every round, and after a crash it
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

use crate::cluster::{self, Target};
use crate::engine::{Engine, Listener, Options};
use crate::files::Set;
use crate::history::{History, Past};
use crate::ledger::Ledger;
use crate::route::Route;
use book::{Book, Waiting};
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
    /// Why nobody should build on the ledger: somebody has deleted the database and created it again, or its tables. The
    /// ledger is in another database and still says that everything is applied, so a run would find nothing to do.
    /// `name` turns the id of a migration into the one that people know.
    ///
    /// # Errors
    /// When no server can read the ledger.
    pub async fn emptied(&self, set: &Set, name: impl Fn(&str) -> &str) -> Result<Option<Refusal>> {
        let database = &self.cluster.database;
        let look = cluster::Look::default().param("database", database).select(
            "SELECT 'tables', '', toJSONString(toUInt32(count())) FROM system.tables WHERE database = {database:String}",
        );
        // What is wrong with a host that does not answer is said elsewhere.
        let sights = self.cluster.everywhere(&look).await;
        let counts = sights.iter().flatten().filter_map(|sight| sight.json::<u32>("tables").ok()).flatten();
        if counts.map(|(_, tables)| tables).max() != Some(0) {
            return Ok(None);
        }
        let (records, (last, _)) = Ledger::new(self.cluster.clone()).entries().await?;
        let mut applied = History::fold(records.clone(), last)?.migrations;
        applied.retain(|_, past| past.open.is_empty() && past.applied.is_some());
        // Who has said that a migration is applied needs no table. Others need not leave one behind either, so what they
        // should have left decides.
        let is_by_word = |past: &Past| past.applied.as_ref().is_some_and(|applied| applied.by_word);
        if applied.values().all(is_by_word) || !Book::read(records, set, database)?.expects_tables(database) {
            return Ok(None);
        }
        // In the order in which they can go. One of an application may have several names in the ledger.
        let others = applied.keys().filter(|id| set.find(id).is_none());
        let known = set.migrations.iter().map(|m| &m.id).filter(|id| applied.contains_key(*id));
        let mut names: Vec<&str> = Vec::new();
        for id in known.chain(others).rev().map(|id| name(id)) {
            if !names.contains(&id) {
                names.push(id);
            }
        }
        let many = if names.len() == 1 { "1 migration is".into() } else { format!("{} migrations are", names.len()) };
        let place = if sights.iter().all(Result::is_ok) { "" } else { " on any host that answers" };
        let reason = format!(
            "{many} applied to the database `{database}`, and it has no table{place}: it was deleted and created again, \
             or its tables were"
        );
        let commands: Vec<String> = names.iter().map(|id| format!("`kh migrate settle {id} --not-run`")).collect();
        let fix = format!("If `{database}` is the right one, say so with {}", commands.join(", "));
        Ok(Some(Refusal::new("database-emptied", reason).with_fix(fix)))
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
    use std::sync::Arc;

    use jiff::Timestamp;

    use super::book::tests::{applied, done, id, intent};
    use super::report::{Cause, Gap, What};
    use super::*;
    use crate::action::{Action, Name, Thing};
    use crate::ledger::tests::server;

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

    #[tokio::test(start_paused = true)]
    async fn only_a_database_without_tables_is_emptied() {
        for (database, is_emptied) in [("shop", false), ("other", true)] {
            let (server, cluster) = server().await;
            let name = Name { database: Some(database.into()), name: "a".into() };
            let create = Action::Create { thing: Thing::Table, name, engine: None, if_absent: false };
            let records = [intent(id("0001", 1), create, vec![]), done(id("0001", 1), &[]), applied("0001")];
            for (seq, record) in (1..).zip(&records) {
                let detail = serde_json::to_string(record).unwrap();
                let row = serde_json::json!({ "seq": seq, "epoch": 1, "run": "r", "event": "x", "detail": detail });
                server.rows.lock().unwrap().push((seq, row));
            }
            let mut cluster = Arc::into_inner(cluster).unwrap();
            cluster.database = database.into();
            let listener = Arc::new(|_: &_| ());
            let engine = Engine { cluster: cluster.into(), options: Options::default(), listener };
            let found = engine.emptied(&Set::default(), |id| id).await.unwrap();
            assert_eq!(found.map(|refusal| refusal.rule), is_emptied.then(|| "database-emptied".into()));
        }
    }
}
