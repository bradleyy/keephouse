//! A migration of the framework that needs a ClickHouse one first.

use std::sync::Arc;
use std::time::Duration;

use keephouse_core::{Error, Refusal, Result};
use keephouse_migrate::report::{Holder, MigrationStatus};
use keephouse_migrate::{Direction, Engine, Options, Set};
use tokio::task::JoinSet;
use tokio::time::timeout;

use crate::App;
use crate::output::in_short;
use crate::settings::Settings;

/// How long a server that starts waits for ClickHouse's answer.
const PATIENCE: Duration = Duration::from_secs(30);

/// What to do about a gate that is shut.
pub struct Fix {
    /// Which ClickHouse migrations are missing, and how to apply them.
    pub missing: fn(&[String]) -> String,
    /// What to do again once nobody may take one back any more.
    pub again: &'static str,
}

/// # Errors
/// In words, when one of the ClickHouse migrations `needs` is not applied, or nobody can tell.
pub async fn pass(app: App, settings: Result<Settings>, needs: &[&str], fix: &Fix) -> Result<(), String> {
    let work = async {
        let seen = timeout(PATIENCE, look(&settings?, needs)).await;
        seen.map_err(|_| Error::Timeout { what: "ClickHouse".into(), after: PATIENCE })??.open(fix)
    };
    let result: Result<()> = work.await;
    let why = |error| format!("this needs the ClickHouse migration {} first: {}", needs.join(", "), in_short(&error));
    result.map_err(|error| app.cleaned(&why(error)))
}

/// What the ledger of ClickHouse says about a gate.
#[derive(Debug, Default, PartialEq, Eq)]
struct Seen {
    /// Those that are not applied.
    missing: Vec<String>,
    /// A run that is at work and may be about to take back what is applied.
    taker: Option<String>,
}

impl Seen {
    fn open(self, fix: &Fix) -> Result<()> {
        if !self.missing.is_empty() {
            let verb = if self.missing.len() == 1 { "is" } else { "are" };
            let reason = format!("{} {verb} not applied", self.missing.join(", "));
            return Err(Refusal::new("waits-for-clickhouse", reason).with_fix((fix.missing)(&self.missing)).into());
        }
        let Some(place) = self.taker else { return Ok(()) };
        let reason = format!("a run from {place} is at work on ClickHouse and may take it back");
        let fix = format!("{} when that has ended", fix.again);
        Err(Refusal::new("clickhouse-at-work", reason).with_fix(fix).into())
    }
}

/// Only a run that says that it goes up takes nothing back. One that says nothing may go both ways.
fn taker(holder: Option<Holder>) -> Option<String> {
    holder.filter(|holder| holder.is_alive && holder.direction != Some(Direction::Up)).map(|holder| holder.place)
}

/// Its up part has run to the end, and no down part has begun. The state does not say so: it is the same for every
/// migration without a file, and a web server need not have the files.
#[must_use]
pub fn is_applied(migration: &MigrationStatus) -> bool {
    migration.applied_at.is_some() && migration.stopped.is_none()
}

/// All hosts together know best, because one of them may lag behind. But one that takes a connection and says nothing,
/// as a frozen machine does, holds that up for longer than a server that starts should wait. Then each is asked by
/// itself, and what one of those that answer does not have is missing.
async fn look(settings: &Settings, needs: &[&str]) -> Result<Seen> {
    let needs: Vec<String> = needs.iter().map(ToString::to_string).collect();
    let together = look_at(settings.clone(), needs.clone());
    if settings.urls.len() == 1 {
        return together.await;
    }
    if let Ok(answer) = timeout(PATIENCE / 2, together).await {
        return answer;
    }
    let mut hosts = JoinSet::new();
    for url in &settings.urls {
        let host = Settings { urls: vec![url.clone()], cluster: None, ..settings.clone() };
        hosts.spawn(timeout(PATIENCE / 3, look_at(host, needs.clone())));
    }
    let answers = hosts.join_all().await.into_iter().filter_map(|answer| answer.ok()?.ok()).collect();
    union(answers).ok_or_else(|| Error::Timeout { what: "any host of ClickHouse".into(), after: PATIENCE })
}

/// `None` if nobody has answered.
fn union(answers: Vec<Seen>) -> Option<Seen> {
    answers.into_iter().reduce(|mut all, more| {
        all.missing.extend(more.missing);
        all.missing.sort();
        all.missing.dedup();
        all.taker = all.taker.or(more.taker);
        all
    })
}

async fn look_at(settings: Settings, needs: Vec<String>) -> Result<Seen> {
    let engine = Engine::connect(settings.target()?, Options::default(), Arc::new(|_| ())).await?;
    // Without the files, which a web server need not have, the ledger alone says what was done.
    let status = engine.status(&Set::default()).await?;
    let is_there = |id: &String| status.migrations.iter().any(|m| m.id == *id && is_applied(m));
    let missing = needs.into_iter().filter(|id| !is_there(id)).collect();
    Ok(Seen { missing, taker: taker(status.holder) })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn seen(ids: &[&str], taker: Option<&str>) -> Seen {
        Seen { missing: ids.iter().map(ToString::to_string).collect(), taker: taker.map(str::to_owned) }
    }

    #[test]
    fn what_one_host_lacks_is_missing() {
        assert_eq!(union(vec![]), None);
        assert_eq!(union(vec![seen(&[], None), seen(&[], None)]), Some(seen(&[], None)));
        let three = vec![seen(&["1_a"], None), seen(&[], Some("kh")), seen(&["1_a", "2_b"], None)];
        assert_eq!(union(three), Some(seen(&["1_a", "2_b"], Some("kh"))));
    }

    #[test]
    fn only_a_run_that_surely_takes_nothing_back_lets_the_gate_open() {
        let holder = |direction, is_alive| Some(Holder { place: "kh on a".into(), direction, is_alive });
        assert_eq!(taker(None), None);
        assert_eq!(taker(holder(Some(Direction::Up), true)), None);
        for direction in [Some(Direction::Down), None] {
            assert_eq!(taker(holder(direction, true)).as_deref(), Some("kh on a"), "{direction:?}");
            assert_eq!(taker(holder(direction, false)), None, "it was cut off");
        }
    }

    #[test]
    fn a_gate_that_is_shut_says_what_to_do() {
        let fix = Fix { missing: |ids| format!("Apply {}", ids.join(" and ")), again: "Start again" };
        let text = |seen: Seen| seen.open(&fix).unwrap_err().to_string();
        assert!(seen(&[], None).open(&fix).is_ok());
        assert_eq!(
            text(seen(&["1_a", "2_b"], Some("kh"))),
            "refused: 1_a, 2_b are not applied [waits-for-clickhouse]. Apply 1_a and 2_b"
        );
        let at_work = text(seen(&[], Some("kh")));
        assert!(at_work.contains("[clickhouse-at-work]. Start again when that has ended"), "{at_work}");
    }
}
