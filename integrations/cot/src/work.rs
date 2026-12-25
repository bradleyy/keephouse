//! `apply` and `down`: what somebody has agreed to, for one database or for both, under one lock.
//!
//! Cot has no lock for its migrations, so they run under the one of the engine. It is held from the first migration to
//! the last. What the plan was made of may have changed by then, so both ledgers are read again.

use std::cell::{Cell, RefCell};
use std::pin::pin;

use keephouse_app::consent::stop;
use keephouse_app::output::problem;
use keephouse_app::verbs::release;
use keephouse_core::{Error, Refusal, Result};
use keephouse_migrate::report::{Event, Plan};
use keephouse_migrate::{Direction, Engine, Goal, Held, Request};

use crate::cot_migrations::{Leg, Sql, applied};
use crate::verbs::{Both, applied_in, no_url, waits_for_cot};
use crate::{APP, gate};

/// How far a run has come.
struct Progress<'a> {
    all: Vec<&'a String>,
    done: RefCell<Vec<String>>,
    /// A migration of Cot is running.
    in_cot: Cell<bool>,
}

impl Both {
    /// Run the `legs` of a plan. `sql` is there if Cot's migrations matter for them.
    ///
    /// # Errors
    /// The first thing that went wrong. Nothing later has run, and running it again continues.
    pub async fn work(&self, engine: Engine, plan: &Plan, sql: Option<&Sql>, legs: &[Leg]) -> Result<()> {
        let all = legs.iter().flat_map(Leg::migrations).collect();
        let progress = Progress { all, done: RefCell::default(), in_cot: Cell::new(false) };
        if !legs.is_empty() {
            let held = engine.hold(Some(plan.direction)).await?;
            let result = self.under(&held, self.legs(&held, plan, sql, legs, &progress), &progress).await;
            release(&held, &result).await;
            result?;
        }
        self.run.out.event(&Event::Finished { migrations: progress.done.into_inner() });
        Ok(())
    }

    /// Keep the lock alive during `work`. If it is lost, the work is dropped, because another run may have begun.
    /// Only a migration of Cot goes on to its end: Cot has no transaction, and what is cut off has to be put right by
    /// hand.
    async fn under(&self, held: &Held, work: impl Future<Output = Result<()>>, progress: &Progress<'_>) -> Result<()> {
        let mut work = pin!(work);
        let lost = match held.during(async { Ok(work.as_mut().await) }).await {
            Ok(result) => return result,
            Err(lost) => lost,
        };
        if progress.in_cot.get() {
            stop().stop();
            match work.await {
                // It was the last thing to do.
                Ok(()) => return Ok(()),
                Err(Error::Stopped { .. }) => (),
                Err(error) => return Err(error),
            }
            // The engine has named the last step of its own, which ended before the migration of Cot began.
            if let Error::Halted { refusals, .. } = lost {
                return Err(Error::Halted { next: progress.next(), refusals });
            }
        }
        Err(progress.part_way(lost))
    }

    async fn legs(
        &self,
        held: &Held,
        plan: &Plan,
        sql: Option<&Sql>,
        legs: &[Leg],
        progress: &Progress<'_>,
    ) -> Result<()> {
        for leg in legs {
            progress.go_on()?;
            match (leg, sql) {
                (Leg::ClickHouse { .. }, _) if plan.direction == Direction::Down => {
                    self.back(held, plan, sql, progress).await.map_err(|error| progress.part_way(error))?;
                }
                (Leg::ClickHouse { goal, migrations }, _) => {
                    self.clickhouse(held, plan, sql, goal, migrations, progress).await?;
                }
                (Leg::Cot(tokens), Some(sql)) => self.sql(held, plan, sql, tokens, progress).await?,
                (Leg::Cot(_), None) => return Err(no_url()),
            }
        }
        Ok(())
    }

    /// `migrations` are those that are still missing for the `goal`.
    async fn clickhouse(
        &self,
        held: &Held,
        plan: &Plan,
        sql: Option<&Sql>,
        goal: &Goal,
        migrations: &[String],
        progress: &Progress<'_>,
    ) -> Result<()> {
        let work = async {
            let request = Request { goal: goal.clone(), satisfied: applied_in(sql).await?.unwrap_or_default() };
            let waits = APP.waits(&self.run.set, migrations, &request.satisfied);
            if !waits.is_empty() {
                return Err(Error::Refused(waits.iter().map(waits_for_cot).collect()));
            }
            held.apply(&self.run.set, &request, Some(plan)).await
        };
        let done = work.await.map_err(|error| progress.part_way(error))?;
        progress.done.borrow_mut().extend(done);
        Ok(())
    }

    /// One after the other, and Cot is asked before each. Its ledger has a migration only once that has ended, so a
    /// server whose gate was open before this run got the lock may still be at one that needs what comes next.
    async fn back(&self, held: &Held, plan: &Plan, sql: Option<&Sql>, progress: &Progress<'_>) -> Result<()> {
        for migration in &plan.migrations {
            progress.go_on()?;
            let needed = self.needed_by_cot(plan, sql, applied_in(sql).await?.as_ref());
            if !needed.is_empty() {
                return Err(Error::Refused(needed));
            }
            let request = Request { goal: Goal::Revert(migration.id.clone()), ..Request::default() };
            let done = held.apply(&self.run.set, &request, Some(plan)).await?;
            progress.done.borrow_mut().extend(done);
        }
        Ok(())
    }

    async fn sql(&self, held: &Held, plan: &Plan, sql: &Sql, tokens: &[String], progress: &Progress<'_>) -> Result<()> {
        // Somebody else may have been faster.
        let there = applied(sql).await.map_err(|error| progress.part_way(error))?.unwrap_or_default();
        // Or has taken one back that was there when the plan was made. Nothing may run without what it depends on.
        if let Some(gone) =
            self.cot.tokens().iter().find(|token| !there.contains(*token) && !progress.all.contains(token))
        {
            let reason = format!("{gone} was not in the plan that was agreed to");
            let refusal = Refusal::new("plan-changed", reason).with_fix("Look at the new plan, and agree to that one");
            return Err(progress.part_way(refusal.into()));
        }
        for token in tokens.iter().filter(|token| !there.contains(*token)) {
            progress.go_on()?;
            for id in self.gates.get(token).into_iter().flatten() {
                // It has run by now, so this only makes sure that nobody has taken it back since.
                self.clickhouse(held, plan, Some(sql), &Goal::Through(id.clone()), &[], progress).await?;
                gate::vouch_for(id);
            }
            self.run.out.event(&Event::MigrationStarted { migration: token.clone(), resumes: false });
            progress.in_cot.set(true);
            let result = self.cot.run(token, &sql.database).await;
            progress.in_cot.set(false);
            result?;
            self.run.out.event(&Event::MigrationFinished { migration: token.clone() });
            progress.done.borrow_mut().push(token.clone());
        }
        Ok(())
    }
}

impl Progress<'_> {
    fn next(&self) -> String {
        let done = self.done.borrow();
        self.all.iter().find(|id| !done.contains(id)).map_or_else(String::new, ToString::to_string)
    }

    fn go_on(&self) -> Result<()> {
        if stop().is_stopped() { Err(Error::Stopped { next: self.next() }) } else { Ok(()) }
    }

    /// Once something has changed, a run that was refused or lost its connection can be continued with the same command,
    /// and its exit code has to say so. The engine does that for its own steps. It does not know of the migrations before
    /// them, nor of Cot. A migration of Cot that failed is another matter: a person has to look.
    fn part_way(&self, error: Error) -> Error {
        if self.done.borrow().is_empty() {
            return error;
        }
        let refusals = match error {
            Error::Halted { .. } | Error::Stopped { .. } | Error::Locked(_) => return error,
            Error::Refused(refusals) => refusals,
            other => {
                let refusal = Refusal::from(problem(&other));
                vec![refusal.with_fix("Run the same command again when that is over")]
            }
        };
        Error::Halted { next: self.next(), refusals }
    }
}

#[cfg(test)]
mod tests {
    use keephouse_core::ExitCode;

    use super::*;

    #[test]
    fn what_can_be_continued_says_so_once_something_has_changed() {
        let all = ["1_a".to_owned(), "2_b".to_owned()];
        let code = |done: &[&str], error: Error| {
            let done = RefCell::new(done.iter().map(ToString::to_string).collect());
            let progress = Progress { all: all.iter().collect(), done, in_cot: Cell::new(false) };
            let error = progress.part_way(error);
            if let Error::Halted { next, .. } = &error {
                assert_eq!(next, "2_b");
            }
            ExitCode::from(&error)
        };
        let gone = || Error::NotFound("a server".into());
        let refused = || Error::from(Refusal::new("already-there", "x"));
        assert_eq!((code(&[], gone()), code(&["1_a"], gone())), (ExitCode::Failure, ExitCode::Resumable));
        assert_eq!((code(&[], refused()), code(&["1_a"], refused())), (ExitCode::Refused, ExitCode::Resumable));
        assert_eq!(code(&["1_a"], Error::Locked("x".into())), ExitCode::Locked);
    }
}
