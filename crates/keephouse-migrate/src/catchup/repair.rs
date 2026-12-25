//! Carries out what the comparison found.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::time::Duration;

use jiff::Timestamp;
use keephouse_core::sql::Query;
use keephouse_core::text::brief;
use keephouse_core::{Error, Node, Refusal, Result};
use tokio::time::Instant;

use super::book::{Item, Note, Sort};
use super::crew::Crew;
use super::examine::{ASIDE, Act, Fix, Guard, ledger};
use super::host::{View, tuples};
use super::report::{Comparison, Done, Gap, Outcome, Outstanding, Remedy};
use super::{CatchUp, Look, Scope, outstanding};
use crate::action::Action;
use crate::engine::Engine;
use crate::facts::server_problem;
use crate::files::{Direction, Set};
use crate::ledger::{Ledger, Record, Session};
use crate::report::Event;

/// Creating a replicated table waits for Keeper.
const STATEMENT: Duration = Duration::from_secs(600);

const REPLICA_EXISTS: i32 = 253;

/// What somebody agreed to, by host and object: that it is repaired, and whether that may delete data.
pub(super) type Agreed = BTreeMap<(String, String), bool>;

pub(super) fn agreed(comparison: &Comparison) -> Agreed {
    let of = |gap: &Gap| {
        ((gap.host.clone(), gap.object.clone()), matches!(gap.remedy, Remedy::Repair { destroys: true, .. }))
    };
    comparison.repairs().map(of).collect()
}

/// Of what `now` needs, that which `agreed` covers. Things may have changed since.
pub(super) fn covered(agreed: &Agreed, now: &Comparison) -> BTreeSet<(String, String)> {
    let is_covered =
        |(place, deletes): &((String, String), bool)| agreed.get(place).is_some_and(|may| *may || !deletes);
    self::agreed(now).into_iter().filter(is_covered).map(|(place, _)| place).collect()
}

/// Why a repair did not work, in words.
struct Failure(String);

impl From<String> for Failure {
    fn from(why: String) -> Self {
        Self(why)
    }
}

/// The lock, without a look at that of the node operations.
async fn lock_beside_nodes(engine: &Engine) -> Result<Session> {
    let options = &engine.options;
    let waiting = |holder: &str| (engine.listener)(&Event::WaitingForLock { holder: holder.to_owned() });
    let (cluster, patience, place) = (engine.cluster.clone(), options.wait_for_lock, &options.place);
    Session::acquire(cluster, options.lease, patience, place, Some(Direction::Up), waiting).await
}

/// Without the text of the statement, which the server likes to repeat.
fn failure(error: Error) -> Failure {
    match error {
        Error::Sql { code: Some(REPLICA_EXISTS), .. } => Failure(
            "Keeper still has a replica in its place. See system.zookeeper, and wait if that one is active".into(),
        ),
        Error::Sql { code: code @ Some(_), message, .. } => Failure(server_problem(code, &message).message),
        error => Failure(brief(error)),
    }
}

impl CatchUp {
    /// Give every host what it lacks, and write down which hosts could not be reached.
    ///
    /// With `shown`, it works only on what that comparison has. What is left is in
    /// [`Outcome::now`]. That is no error: a host that is down stays outstanding.
    ///
    /// # Errors
    /// When no host answers, or somebody else has the lock. Running it again continues.
    pub async fn repair(&self, set: &Set, shown: Option<&Comparison>) -> Result<Outcome> {
        self.run(set, shown, &Scope::default(), true).await
    }

    /// The same for one host, by its name in the cluster, for an operation on the nodes that has
    /// just added or replaced it. The caller holds the lock for node operations, so this does not
    /// give way to it.
    ///
    /// # Errors
    /// As [`Self::repair`], and when the cluster has no such host.
    pub async fn repair_host(&self, set: &Set, host: &str) -> Result<Outcome> {
        let scope = Scope { host: Some(host.to_owned()) };
        self.run(set, None, &scope, false).await
    }

    async fn run(&self, set: &Set, shown: Option<&Comparison>, scope: &Scope, give_way: bool) -> Result<Outcome> {
        let crew = self.crew().await?;
        let first = self.settled(&crew, set, scope).await?;
        if !first.views.iter().any(|view| scope.has(view)) {
            let host = scope.host.clone().unwrap_or_default();
            return Err(Error::NotFound(format!("the host {host} in the cluster, as `remote_servers` has it,")));
        }
        let now = self.comparison(&first);
        let agreed = agreed(shown.unwrap_or(&now));
        let in_scope = |fix: &Fix| scope.has(&first.views[fix.host]);
        if !first.examined.fixes.iter().any(in_scope) && self.is_noted(&first, &now) {
            return Ok(Outcome { done: Vec::new(), now });
        }
        let mut done = Vec::new();
        self.make_room(&crew, &first, &agreed, &mut done).await?;
        let session = if give_way {
            crew.engine.lock(Some(Direction::Up)).await?
        } else {
            lock_beside_nodes(&crew.engine).await?
        };
        let work = self.rounds(&crew, &session, set, &agreed, scope, done);
        let result = session.while_held(work).await;
        crew.engine.unlock(&session, &result).await;
        result
    }

    /// Taking the lock gives every host the table of the ledger. A machine that took the name of an
    /// old one cannot have it while Keeper keeps the place of that one. So this comes before the lock.
    /// Doing it twice does no harm: a replica that is alive is refused by the server.
    ///
    /// # Errors
    /// Also when the session of the old machine is still open and patience is at its end.
    pub(super) async fn make_room(
        &self,
        crew: &Crew,
        look: &Look,
        agreed: &Agreed,
        done: &mut Vec<Done>,
    ) -> Result<()> {
        if let Some(open) = look.examined.outstanding.iter().find(|open| open.item == Some(ledger()) && open.busy) {
            let reason = format!("{} cannot get the table {} yet: {}", look.views[open.host].label, ledger(), open.why);
            let fix = "Make sure that the old machine is off, and run this again in a minute";
            return Err(Refusal::new("place-taken", reason).with_fix(fix).into());
        }
        for fix in look.examined.fixes.iter().filter(|fix| fix.item == ledger() && fix.act != Act::Ledger) {
            let view = &look.views[fix.host];
            if !agreed.contains_key(&(view.label.clone(), fix.item.to_string())) {
                let reason = format!("{} has to get the ledger first, and that was not in the plan", view.label);
                return Err(Refusal::new("plan-changed", reason).with_fix("Look at the new plan").into());
            }
            if let Err(Failure(why)) = self.act(crew, look, fix, "keephouse:repair:0.", done).await {
                let reason = format!("{} cannot get the table keephouse.migrations: {why}", view.label);
                return Err(Refusal::new("ledger-missing", reason).into());
            }
        }
        Ok(())
    }

    /// Repair and look again, until nothing is left or a round changes nothing.
    pub(super) async fn rounds(
        &self,
        crew: &Crew,
        session: &Session,
        set: &Set,
        agreed: &Agreed,
        scope: &Scope,
        mut done: Vec<Done>,
    ) -> Result<Outcome> {
        let tag = format!("keephouse:repair:{}.", session.epoch);
        let mut tried: HashSet<Vec<(usize, Vec<String>)>> = HashSet::new();
        let mut failures: BTreeMap<(usize, Item), String> = BTreeMap::new();
        loop {
            let look = self.settled(crew, set, scope).await?;
            let covered = covered(agreed, &self.comparison(&look));
            let is_agreed = |fix: &&Fix| {
                let view = &look.views[fix.host];
                // The ledger is made on all hosts at once, so all need its place.
                let is_place = fix.item == ledger() && matches!(fix.act, Act::Here(_));
                (scope.has(view) || is_place) && covered.contains(&(view.label.clone(), fix.item.to_string()))
            };
            let todo: Vec<&Fix> = look.examined.fixes.iter().filter(is_agreed).collect();
            let round = todo.iter().map(|fix| (fix.host, fix.act.shown(&look.book))).collect();
            if todo.is_empty() || !tried.insert(round) {
                let mut now = self.comparison(&look);
                now.outstanding.extend(failures.into_iter().map(|((host, item), why)| Outstanding {
                    host: look.views[host].label.clone(),
                    reason: format!("{item} could not be repaired: {why}"),
                    since: None,
                    busy: false,
                }));
                self.note(session, &look, &now).await?;
                return Ok(Outcome { done, now });
            }
            failures.clear();
            // Once a step has run, the definition does not show any more that others are open.
            if look.examined.caught_up.iter().any(|caught_up| !caught_up.unseen.is_empty()) {
                self.note(session, &look, &self.comparison(&look)).await?;
            }
            let mut later = BTreeSet::new();
            for fix in todo {
                let place = (fix.host, fix.item.clone());
                if failures.contains_key(&place) || later.contains(&fix.host) {
                    continue;
                }
                if self.engine.options.stop.is_stopped() {
                    let next = format!("the repair of {} on {}", fix.item, look.views[fix.host].label);
                    return Err(Error::Stopped { next });
                }
                session.prove().await?;
                if let Err(Failure(why)) = self.act(crew, &look, fix, &tag, &mut done).await {
                    failures.insert(place, why);
                }
                if matches!(fix.act, Act::Queue(_)) {
                    // Now it can say what it has.
                    later.insert(fix.host);
                }
            }
        }
    }

    async fn act(&self, crew: &Crew, look: &Look, fix: &Fix, tag: &str, done: &mut Vec<Done>) -> Result<(), Failure> {
        let cluster = &crew.engine.cluster;
        let place = (fix.host, fix.item.clone());
        let view = &look.views[fix.host];
        let node = view.node.as_ref().ok_or_else(|| "there is no connection to it".to_owned())?;
        let mut did = |statement: String| done.push(Done { host: view.label.clone(), statement });
        match &fix.act {
            Act::Here(statements) => {
                for statement in statements {
                    if statement.starts_with("DROP TABLE ") && statement.contains(ASIDE) {
                        self.has_sent_all(node, &fix.item).await?;
                    }
                    // Even if no answer comes, it may have happened.
                    if statement.starts_with("CREATE TABLE ") && look.examined.replaces(&view.label, &fix.item) {
                        crew.so_far.lock().await.made.insert(place.clone());
                    } else if statement.starts_with("ALTER TABLE ") {
                        crew.so_far.lock().await.changed.insert(place.clone());
                    }
                    self.execute(node, statement, tag).await?;
                    did(statement.clone());
                }
            }
            Act::Queue(statement) => {
                let query = Query::new(statement)
                    .setting("log_comment", tag)
                    .setting("distributed_ddl_task_timeout", 0)
                    .with_timeout(STATEMENT);
                cluster.tell(&query).await.map_err(failure)?;
                self.wait_for(view, node).await?;
                did(statement.clone());
            }
            Act::Drop { item, uuid, statement } => {
                self.is_still(node, item, uuid).await?;
                self.execute(node, statement, tag).await?;
                did(statement.clone());
            }
            Act::Step { deed, sql, guards } => {
                let deed = look.book.deeds.get(*deed).ok_or_else(|| "its step is not in the ledger".to_owned())?;
                // The step before may still be on its way through the log of the table.
                let patient = crew.so_far.lock().await.changed.contains(&place);
                self.is_as_known(node, guards, patient).await?;
                if matches!(deed.action, Action::Alter { .. }) {
                    crew.so_far.lock().await.changed.insert(place);
                }
                self.execute(node, sql, tag).await?;
                fix.act.shown(&look.book).into_iter().for_each(did);
            }
            Act::Ledger => {
                if view.seen.as_ref().is_ok_and(|live| live.no_database) {
                    return Err(Failure("the host answers nothing before it has the database".to_owned()));
                }
                Ledger::new(cluster.clone()).create().await.map_err(failure)?;
                fix.act.shown(&look.book).into_iter().for_each(did);
            }
        }
        Ok(())
    }

    /// One statement on one host, with the settings that keep a definition as it is written.
    async fn execute(&self, node: &Node, statement: &str, tag: &str) -> Result<(), Failure> {
        let mut query = Query::new(statement).with_timeout(STATEMENT);
        for (name, value) in [
            ("flatten_nested", "0"),
            ("data_type_default_nullable", "0"),
            ("allow_materialized_view_with_bad_select", "1"),
            // The next look waits, and it says for what.
            ("alter_sync", "0"),
            ("mutations_sync", "0"),
            ("log_comment", tag),
        ] {
            query = query.setting(name, value);
        }
        loop {
            let Err(error) = self.target.sql.execute(node, &query).await else { return Ok(()) };
            let Error::Sql { code: Some(_), message, .. } = &error else { return Err(failure(error)) };
            // Some features have to be allowed. The other hosts have it, so somebody did.
            let Some(gate) = self.gate(node, message).await.filter(|gate| !query.settings.contains_key(gate)) else {
                return Err(failure(error));
            };
            query = query.setting(gate, 1);
        }
    }

    /// The setting that an error asks for, if it is one that allows something and is off.
    async fn gate(&self, node: &Node, message: &str) -> Option<String> {
        let words = message.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'));
        let mut words = words.filter(|word| word.starts_with("allow_") || word.starts_with("enable_"));
        let query =
            Query::new("SELECT name FROM system.settings WHERE name = {name:String} AND type = 'Bool' AND value = '0'")
                .param("name", words.next()?);
        let rows: Vec<(String,)> = self.target.sql.query(node, &query).await.and_then(tuples).ok()?;
        rows.into_iter().next().map(|(name,)| name)
    }

    /// Between the last look and now somebody may have put another table there.
    async fn is_still(&self, node: &Node, item: &Item, uuid: &str) -> Result<(), Failure> {
        let query = match item.sort {
            Sort::Database => Query::new("SELECT toString(uuid) FROM system.databases WHERE name = {name:String}"),
            _ => Query::new(
                "SELECT toString(uuid) FROM system.tables WHERE database = {database:String} AND name = {name:String}",
            )
            .param("database", item.name.database.as_deref().unwrap_or_default()),
        };
        let query = query.param("name", &item.name.name);
        let rows: Vec<(String,)> = self.target.sql.query(node, &query).await.and_then(tuples).map_err(failure)?;
        match rows.first() {
            Some((now,)) if now == uuid => Ok(()),
            _ => Err(Failure("it is not the same object any more. Look again".to_owned())),
        }
    }

    /// A step may run only on what it was written for, so this looks right before it.
    async fn is_as_known(&self, node: &Node, guards: &[Guard], patient: bool) -> Result<(), Failure> {
        let start = Instant::now();
        for guard in guards {
            let query = Query::new(
                "SELECT toString(uuid), lower(hex(sipHash128(create_table_query))) FROM system.tables \
                 WHERE database = {database:String} AND name = {name:String}",
            )
            .param("database", guard.name.database.as_deref().unwrap_or_default())
            .param("name", &guard.name.name);
            loop {
                let rows: Vec<(String, String)> =
                    self.target.sql.query(node, &query).await.and_then(tuples).map_err(failure)?;
                let is = |known: &Option<String>, now: &String| known.as_ref().is_none_or(|known| known == now);
                let row = rows.first().filter(|(uuid, _)| is(&guard.uuid, uuid));
                if row.is_some_and(|(_, hash)| is(&guard.hash, hash)) {
                    break;
                }
                if row.is_none() || !patient || start.elapsed() >= self.engine.options.patience {
                    let why =
                        format!("{} is not as it was before this step on the other hosts. Look again", guard.name);
                    return Err(Failure(why));
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
        Ok(())
    }

    /// A Distributed table that was replaced may still have rows to send.
    async fn has_sent_all(&self, node: &Node, item: &Item) -> Result<(), Failure> {
        let aside = format!("{}{ASIDE}", item.name.name);
        let query = Query::new(
            "SELECT toUInt64(sum(data_files) + sum(broken_data_files) + sum(broken_data_compressed_bytes)) \
             FROM system.distribution_queue WHERE database = {database:String} AND table = {table:String}",
        )
        .param("database", item.name.database.as_deref().unwrap_or_default())
        .param("table", &aside);
        let rows: Vec<(u64,)> = self.target.sql.query(node, &query).await.and_then(tuples).map_err(failure)?;
        match rows.first() {
            Some((0,)) => Ok(()),
            _ => Err(Failure(format!(
                "the old table, now called {aside}, has rows that it could not send. Look at system.distribution_queue"
            ))),
        }
    }

    /// Until a host that just got the database of the connection answers.
    async fn wait_for(&self, view: &View, node: &Node) -> Result<(), Failure> {
        let start = Instant::now();
        loop {
            match self.target.sql.query(node, &Query::new("SELECT 1")).await {
                Ok(_) => return Ok(()),
                Err(error) if start.elapsed() >= self.engine.options.patience => return Err(failure(error)),
                Err(error) => tracing::debug!(host = view.label, error = brief(&error), "waiting for the database"),
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    /// The ledger names the hosts that are outstanding and those that caught up, or cannot take a note.
    pub(super) fn is_noted(&self, look: &Look, now: &Comparison) -> bool {
        let known = &look.book.outstanding;
        let names = |hosts: &[super::Waiting]| hosts.iter().map(|w| w.host.clone()).collect::<BTreeSet<_>>();
        let is_same = || names(&outstanding(now, known, Timestamp::UNIX_EPOCH)) == names(known);
        look.book.last_applied.is_none() || look.examined.caught_up.is_empty() && is_same()
    }

    pub(super) async fn note(&self, session: &Session, look: &Look, now: &Comparison) -> Result<()> {
        let Some(id) = look.book.note_id().filter(|_| !self.is_noted(look, now)) else { return Ok(()) };
        let note = Note {
            outstanding: outstanding(now, &look.book.outstanding, Timestamp::now()),
            caught_up: look.examined.caught_up.clone(),
        };
        let note = serde_json::to_value(note).map_err(|e| Error::Other(Box::new(e)))?;
        session.record(&Record::Progress { id, note }).await.map(|_| ())
    }

    /// What a person has to know of before agreeing.
    pub(super) fn left_alone(comparison: &Comparison) -> Vec<String> {
        let gaps = comparison.gaps.iter().filter_map(|gap| match &gap.remedy {
            Remedy::Person { advice } => Some(format!("{}. {advice}", gap.message)),
            Remedy::Repair { .. } => None,
        });
        let hosts = comparison.outstanding.iter().map(|host| {
            format!("{} is not known to be up to date: {}. Run this again when it is back", host.host, host.reason)
        });
        gaps.chain(hosts).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::super::report::{Cause, What};
    use super::*;

    #[test]
    fn nobody_agreed_to_more_than_was_shown() {
        let comparison = |gaps: &[(&str, bool)]| Comparison {
            format: 1,
            cluster: None,
            database: "d".into(),
            compared: vec![],
            gaps: gaps
                .iter()
                .map(|(object, destroys)| Gap {
                    host: "ch1".into(),
                    object: (*object).into(),
                    what: What::Differs,
                    cause: Cause::Unknown,
                    message: String::new(),
                    remedy: Remedy::Repair { statements: vec![], destroys: *destroys },
                })
                .collect(),
            outstanding: vec![],
        };
        let shown = agreed(&comparison(&[("same", false), ("worse", false), ("drop", true), ("better", true)]));
        let now = comparison(&[("same", false), ("worse", true), ("drop", true), ("better", false), ("new", false)]);
        let covered = covered(&shown, &now);
        let covered: Vec<&str> = covered.iter().map(|(_, object)| object.as_str()).collect();
        assert_eq!(covered, ["better", "drop", "same"]);
    }
}
