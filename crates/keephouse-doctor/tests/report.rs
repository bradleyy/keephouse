//! The report around the checks: limits, gaps, grouping and the exit code.

#![allow(clippy::unwrap_used)]

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use common::{Deaf, Told, check, cluster, finding};
use futures_util::FutureExt;
use keephouse_core::check::Severity::{Critical, Info, Warning};
use keephouse_core::check::{Check, CheckCx, Finding, Looked};
use keephouse_core::config::Silence;
use keephouse_core::exec::Script;
use keephouse_core::keeper::MemberRole;
use keephouse_core::sql::Query;
use keephouse_core::{Error, ExitCode, Result, Role};
use keephouse_doctor::report::{Limits, Outcome, Report, Silenced, known, list, run, select};
use keephouse_doctor::{Gaps, ask_each, look_at_each};
use keephouse_keeper::KeeperError;
use keephouse_testkit::{Fault, Kind, On, SimCluster};
use tokio::time::Instant;

async fn report(sim: &SimCluster, checks: &[Box<dyn Check>]) -> Report {
    run(&sim.check_cx(), checks, &Limits::default(), &[]).await
}

fn outcomes(report: &Report) -> BTreeMap<&str, Outcome> {
    report.checks.iter().map(|c| (c.id.as_str(), c.outcome)).collect()
}

/// Asks every server and finds nothing wrong.
fn asks_everyone(id: &'static str) -> Box<dyn Check> {
    check(id, |cx| {
        Box::pin(
            look_at_each(cx.topology.with_role(Role::Server), async |node| {
                cx.sql.query(node, &Query::new("SELECT hostName()")).await.map(|_| Looked::default())
            })
            .map(Ok),
        )
    })
}

/// The same, but throws errors away.
fn hides_errors(id: &'static str) -> Box<dyn Check> {
    check(id, |cx| {
        Box::pin(async {
            for node in cx.topology.with_role(Role::Server) {
                let _ = cx.sql.query(node, &Query::new("SELECT hostName()")).await;
            }
            Ok(Looked::default())
        })
    })
}

#[tokio::test(start_paused = true)]
async fn a_healthy_cluster_passes() {
    let sim = cluster();
    let report = report(&sim, &[asks_everyone("a/one"), hides_errors("a/two")]).await;
    assert_eq!(outcomes(&report), [("a/one", Outcome::Passed), ("a/two", Outcome::Passed)].into());
    assert_eq!((report.counts.passed, report.counts.unchecked), (2, 0));
    assert!(report.unchecked.is_empty() && report.problems.is_empty() && report.notes.is_empty());
    assert_eq!(report.exit_code(Info), ExitCode::Ok);
}

#[tokio::test(start_paused = true)]
async fn a_dead_node_is_one_entry_and_nobody_passes() {
    let sim = cluster();
    sim.with(|state| state.machine_mut("s2r2").reachable = false);
    let checks = [asks_everyone("a/one"), hides_errors("a/two"), asks_everyone("b/three"), hides_errors("b/four")];
    let report = report(&sim, &checks).await;
    assert!(outcomes(&report).values().all(|o| *o == Outcome::Unknown), "{report:#?}");
    let [unchecked] = report.unchecked.as_slice() else { panic!("{:#?}", report.unchecked) };
    assert_eq!(unchecked.places, ["s2r2"]);
    assert_eq!(unchecked.checks, ["a/one", "a/two", "b/four", "b/three"]);
    assert!(unchecked.reason.contains("s2r2"), "{}", unchecked.reason);
    assert_eq!((report.counts.passed, report.counts.unchecked), (0, 4));
    assert_eq!(report.exit_code(Critical), ExitCode::Failure);
    assert_eq!(sim.journal().count("s2r2 query"), 2, "once and to make sure, not for each check:\n{}", sim.journal());
}

/// A mistyped name gives a cluster without machines, and so without faults.
#[tokio::test(start_paused = true)]
async fn a_cluster_without_machines_does_not_pass() {
    let mut cx = cluster().check_cx();
    cx.topology.nodes.clear();
    let checks = select(keephouse_doctor::checks(None), &["node".into()]).unwrap();
    let report = run(&cx, &checks, &Limits::default(), &[]).await;
    let [unchecked] = report.unchecked.as_slice() else { panic!("{:#?}", report.unchecked) };
    assert_eq!(unchecked.reason, "no machine is tagged as part of cluster `sim`; check the name");
    assert_eq!(
        (unchecked.checks.len(), report.counts.passed, report.counts.unchecked),
        (checks.len(), 0, checks.len())
    );
    assert_eq!(report.exit_code(Critical), ExitCode::Failure);
}

/// The machines are there, but the tag that says what they are is not.
#[tokio::test(start_paused = true)]
async fn a_check_without_a_node_to_look_at_does_not_pass() {
    let mut cx = cluster().check_cx();
    for node in &mut cx.topology.nodes {
        node.roles.remove(&Role::Server);
    }
    let compares = check("a/compares", |cx| {
        Box::pin(async {
            let ask = async |node| cx.sql.query(node, &Query::new("SELECT hostName()")).await;
            Ok(ask_each(cx.topology.with_role(Role::Server), ask).await.1.finish(vec![]))
        })
    });
    let report = run(&cx, &[asks_everyone("a/one"), compares], &Limits::default(), &[]).await;
    assert!(outcomes(&report).values().all(|o| *o == Outcome::Unknown), "{report:#?}");
    assert_eq!(report.unchecked[0].reason, "there is no node to look at");
}

#[tokio::test(start_paused = true)]
async fn a_lost_first_reply_does_not_write_a_node_off() {
    let sim = cluster();
    sim.inject(On::next(Kind::Query).matching("s1r1"), Fault::ReplyLost);
    sim.inject(On::next(Kind::Run).matching("s1r2"), Fault::Exits(137, "killed".into()));
    let report = report(&sim, &[asks_everyone("a/one"), asks_everyone("a/two"), runs_everywhere("os/one")]).await;
    sim.assert_faults_used();
    assert!(outcomes(&report).values().all(|o| *o == Outcome::Passed), "{report:#?}");
}

/// Runs a script on every machine and throws errors away.
fn runs_everywhere(id: &'static str) -> Box<dyn Check> {
    check(id, |cx| {
        Box::pin(
            look_at_each(cx.topology.live(), async |node| {
                let _ = cx.exec.run(node, &Script::new("look", "true")).await;
                Ok(Looked::default())
            })
            .map(Ok),
        )
    })
}

#[tokio::test(start_paused = true)]
async fn a_machine_that_runs_no_commands_is_noticed() {
    // It refuses, it runs them without success, or it does so only for the check's own script.
    let refuses = (On::next(Kind::Run).always(), Fault::Fails("no agent".into()));
    let fails = (On::next(Kind::Run).always(), Fault::Exits(1, "no shell".into()));
    let later = (On::next(Kind::Run).after(1).always(), Fault::Fails("no agent".into()));
    for (on, fault) in [refuses, fails, later] {
        let sim = cluster();
        sim.inject(on.matching("s1r1"), fault);
        let report = report(&sim, &[runs_everywhere("os/one")]).await;
        assert_eq!(outcomes(&report), [("os/one", Outcome::Unknown)].into());
        assert_eq!(report.unchecked[0].places, ["s1r1"]);
    }
}

/// Asks every Keeper three times, one after the other, and throws errors away.
fn asks_keepers(id: &'static str) -> Box<dyn Check> {
    check(id, |cx| {
        Box::pin(
            look_at_each(cx.topology.with_role(Role::Keeper), async |node| {
                for _ in 0..3 {
                    let _ = cx.keeper.status(node).await;
                    let _ = cx.keeper.members(node).await;
                }
                Ok(Looked::default())
            })
            .map(Ok),
        )
    })
}

#[tokio::test(start_paused = true)]
async fn a_keeper_node_that_cannot_be_asked_is_noticed() {
    let sim = cluster();
    sim.with(|state| state.machine_mut("s1r2").reachable = false);
    for keeper in [None, Some(Told::like_a_real_one(&sim))] {
        let mut cx = sim.check_cx();
        if let Some(keeper) = keeper {
            cx.keeper = Arc::new(keeper);
        }
        let real = select(keephouse_doctor::checks(None), &["keeper/leader".into()]).unwrap().remove(0);
        for check in [asks_keepers("keeper/hides"), real] {
            let report = run(&cx, &[check], &Limits::default(), &[]).await;
            assert_eq!(report.checks[0].outcome, Outcome::Unknown, "{report:#?}");
            assert_eq!(report.unchecked[0].places, ["s1r2"]);
        }
    }
}

/// What Keeper says about the ensemble is for the check to read. Not so a missing status or no clear answer.
#[tokio::test(start_paused = true)]
async fn an_error_from_keeper_is_an_answer_unless_it_hides_the_node() {
    let node = || "s1r1".to_owned();
    let refused = || KeeperError::Refused { node: node(), doing: "read".into(), why: "no".into() };
    let unclear = || KeeperError::Unknown { node: node(), doing: "read".into(), why: "?".into() };
    let sim = cluster();
    let asks = |members: bool| {
        check("keeper/asks", move |cx| {
            Box::pin(async move {
                let node = cx.topology.find("s1r1").unwrap();
                let failed = if members {
                    cx.keeper.members(node).await.is_err()
                } else {
                    cx.keeper.status(node).await.is_err()
                };
                assert!(failed);
                Ok(Looked::default())
            })
        })
    };
    let outcome = async |error: KeeperError, members| {
        let mut cx = sim.check_cx();
        let (a, b) = (error.clone(), error);
        cx.keeper = Arc::new(Told {
            status: Box::new(move |_| Box::pin(std::future::ready(Err(a.clone().into())))),
            members: Box::new(move |_| Box::pin(std::future::ready(Err(b.clone().into())))),
        });
        run(&cx, &[asks(members)], &Limits::default(), &[]).await.checks[0].outcome
    };
    assert_eq!(outcome(refused(), true).await, Outcome::Passed);
    assert_eq!(outcome(unclear(), true).await, Outcome::Unknown);
    for error in [refused(), unclear()] {
        assert_eq!(outcome(error, false).await, Outcome::Unknown);
    }
}

#[tokio::test(start_paused = true)]
async fn a_frozen_keeper_costs_one_wait() {
    let sim = cluster();
    for kind in [Kind::KeeperStatus, Kind::KeeperMembers] {
        sim.inject(On::next(kind).matching("s1r1").always(), Fault::Hangs);
    }
    let started = Instant::now();
    let mut cx = sim.check_cx();
    cx.keeper = Arc::new(Told::like_a_real_one(&sim));
    let checks = ["keeper/a", "keeper/b", "keeper/c", "keeper/d"].map(asks_keepers);
    let report = run(&cx, &checks, &Limits::default(), &[]).await;
    assert!(started.elapsed() <= Duration::from_secs(15), "{:?}", started.elapsed());
    assert_eq!(sim.journal().count("s1r1 keeper"), 1, "{}", sim.journal());
    assert!(outcomes(&report).values().all(|o| *o == Outcome::Unknown), "{report:#?}");
    assert_eq!(report.unchecked.len(), 1, "{:#?}", report.unchecked);
}

/// A Keeper check looks twice before it raises an alarm. A Keeper that was only restarting must be able to
/// show that at the second look.
#[tokio::test(start_paused = true)]
async fn a_keeper_that_fails_at_once_is_asked_again() {
    let sim = cluster();
    let started = Instant::now();
    let mut keeper = Told::like_a_real_one(&sim);
    keeper.status = Box::new(move |name| {
        let up = started.elapsed() > Duration::from_secs(3);
        Box::pin(async move {
            if up { Ok(common::status(MemberRole::Follower, "26.8.74.6")) } else { Err(common::gone(&name)) }
        })
    });
    let mut cx = sim.check_cx();
    cx.keeper = Arc::new(keeper);
    let looks_twice = check("keeper/twice", |cx| {
        Box::pin(async {
            let node = cx.topology.find("s1r1").unwrap();
            assert!(cx.keeper.status(node).await.is_err());
            tokio::time::sleep(Duration::from_secs(5)).await;
            assert!(cx.keeper.status(node).await.is_ok());
            Ok(Looked::default())
        })
    });
    run(&cx, &[looks_twice], &Limits::default(), &[]).await;
}

#[tokio::test(start_paused = true)]
async fn a_frozen_node_costs_one_wait_and_no_other_node() {
    let sim = cluster();
    sim.inject(On::next(Kind::Query).matching("s1r2").always(), Fault::Hangs);
    let started = Instant::now();
    let mut checks: Vec<_> = (0..30).map(|_| asks_everyone("a/one")).collect();
    checks.push(check("a/found", |cx| {
        Box::pin(
            look_at_each(cx.topology.with_role(Role::Server), async |node| {
                cx.sql.query(node, &Query::new("SELECT hostName()")).await?;
                Ok(vec![finding("a/found", Warning, &node.name, "is odd")].into())
            })
            .map(Ok),
        )
    }));
    let report = report(&sim, &checks).await;
    assert!(started.elapsed() <= Limits::default().call + Duration::from_secs(5), "{:?}", started.elapsed());
    assert_eq!(report.unchecked.len(), 1, "{:#?}", report.unchecked);
    assert_eq!(report.unchecked[0].places, ["s1r2"]);
    let subjects: Vec<_> = report.problems[0].findings.iter().map(|f| f.subject.as_str()).collect();
    assert_eq!(subjects, ["s1r1", "s2r1", "s2r2"], "what the others showed is kept");
    assert_eq!(report.exit_code(Warning), ExitCode::Findings);
    assert_eq!(report.exit_code(Critical), ExitCode::Failure);
}

#[tokio::test(start_paused = true)]
async fn a_provider_that_forgets_its_timeout_is_cut_off() {
    let mut cx = cluster().check_cx();
    cx.sql = Arc::new(Deaf { sim: cluster(), node: "s1r1".into() });
    let started = Instant::now();
    let report = run(&cx, &[asks_everyone("a/one")], &Limits::default(), &[]).await;
    assert_eq!(started.elapsed(), Limits::default().call + Duration::from_secs(5));
    assert_eq!(report.unchecked[0].places, ["s1r1"]);
}

#[tokio::test(start_paused = true)]
async fn a_stopped_machine_is_not_even_asked() {
    let sim = cluster();
    sim.with(|state| state.stop_machine("s2r1"));
    let report = report(&sim, &[asks_everyone("a/one")]).await;
    assert_eq!(report.unchecked[0].reason, "the machine s2r1 is stopped");
    assert_eq!(sim.journal().count("s2r1 query"), 0);
}

#[tokio::test(start_paused = true)]
async fn a_query_that_hangs_does_not_condemn_the_node() {
    let sim = cluster();
    sim.on_sql("SELECT count() FROM system.zookeeper", |ask, _| {
        ask.takes = Duration::MAX;
        Ok(keephouse_core::sql::Rows::default())
    });
    // Drops the error, and must not get away with it.
    let hangs = check("keeper/hangs", |cx| {
        Box::pin(async {
            let node = cx.topology.find("s1r1").unwrap();
            let _ = cx.sql.query(node, &Query::new("SELECT count() FROM system.zookeeper")).await;
            Ok(Looked::default())
        })
    });
    let report = report(&sim, &[hangs, asks_everyone("a/one")]).await;
    assert_eq!(outcomes(&report), [("a/one", Outcome::Passed), ("keeper/hangs", Outcome::Unknown)].into());
}

#[tokio::test(start_paused = true)]
async fn an_error_from_the_server_is_an_answer() {
    let sim = cluster();
    let reads_code = check("a/code", |cx| {
        Box::pin(async {
            let node = cx.topology.find("s1r1").unwrap();
            match cx.sql.query(node, &Query::new("SELECT * FROM nowhere.at_all")).await {
                Err(Error::Sql { code: Some(81), .. }) => Ok(Looked::default()),
                other => panic!("{other:?}"),
            }
        })
    });
    assert_eq!(outcomes(&report(&sim, &[reads_code]).await), [("a/code", Outcome::Passed)].into());
}

/// A password that one node alone refuses can mean that this node lost its data directory.
#[tokio::test(start_paused = true)]
async fn the_code_of_an_error_reaches_every_check() {
    let sim = cluster();
    sim.on_sql("SELECT version()", |ask, _| Err(ask.sql_error(516, "Authentication failed")));
    let reads_code = |id| {
        check(id, |cx| {
            Box::pin(
                look_at_each(cx.topology.with_role(Role::Server), async |node| {
                    match cx.sql.query(node, &Query::new("SELECT hostName()")).await {
                        Err(Error::Sql { code: Some(516), .. }) => {
                            Ok(vec![finding("a/code", Warning, &node.name, "refuses us")].into())
                        }
                        other => panic!("{other:?}"),
                    }
                })
                .map(Ok),
            )
        })
    };
    let report = report(&sim, &[reads_code("a/one"), reads_code("a/two")]).await;
    assert_eq!(report.problems[0].findings.len(), 4);
    assert_eq!(sim.journal().count("s1r1 query"), 1, "asking again would not help");
}

#[tokio::test(start_paused = true)]
async fn a_server_that_answers_one_node_with_an_error_is_a_gap() {
    let sim = cluster();
    sim.on_sql("SELECT hostName()", |ask, _| match ask.machine().name() {
        "s1r1" => Err(ask.sql_error(497, "Not enough privileges")),
        name => Ok(common::row(&[("name", name.into())])),
    });
    let compares = check("a/compares", |cx| {
        Box::pin(async {
            let ask = async |node| cx.sql.query(node, &Query::new("SELECT hostName()")).await;
            let (answers, gaps) = ask_each(cx.topology.with_role(Role::Server), ask).await;
            assert_eq!(answers.len(), 3);
            Ok(gaps.finish(vec![]))
        })
    });
    let report = report(&sim, &[compares]).await;
    assert_eq!(outcomes(&report), [("a/compares", Outcome::Unknown)].into());
    assert_eq!(report.unchecked[0].places, ["s1r1"]);
    assert!(report.unchecked[0].reason.contains("Not enough privileges"));
}

#[tokio::test(start_paused = true)]
async fn no_call_lasts_longer_than_allowed_and_a_shorter_timeout_stays() {
    let limits = Limits { call: Duration::from_secs(4), ..Limits::default() };
    let took = async |of_the_call: u64, script: bool| {
        let sim = cluster();
        sim.inject(On::next(Kind::Query).matching("count()"), Fault::Hangs);
        sim.inject(On::next(Kind::Run).matching("look"), Fault::Hangs);
        let asks = check("a/asks", move |cx| {
            Box::pin(async move {
                let (node, timeout) = (cx.topology.find("s1r1").unwrap(), Duration::from_secs(of_the_call));
                let failed = if script {
                    cx.exec.run(node, &Script::new("look", "true").with_timeout(timeout)).await.is_err()
                } else {
                    let query = Query::new("SELECT count() FROM system.tables").with_timeout(timeout);
                    cx.sql.query(node, &query).await.is_err()
                };
                assert!(failed);
                Ok(Looked::default())
            })
        });
        let started = Instant::now();
        run(&sim.check_cx(), &[asks], &limits, &[]).await;
        started.elapsed().as_secs()
    };
    for script in [false, true] {
        assert_eq!((took(30, script).await, took(2, script).await), (4, 2), "a script: {script}");
    }
}

/// Each call through a provider starts a process on the machine.
#[tokio::test(start_paused = true)]
async fn a_node_gets_eight_calls_at_a_time() {
    let sim = cluster();
    sim.on_sql("SELECT hostName()", |ask, _| {
        ask.takes = Duration::from_secs(1);
        Ok(common::row(&[("name", "x".into())]))
    });
    for (calls, rounds) in [(16, 2), (17, 3)] {
        let checks: Vec<_> = (0..calls).map(|_| asks_everyone("a/one")).collect();
        let started = Instant::now();
        let report = report(&sim, &checks).await;
        assert_eq!((started.elapsed(), report.counts.passed), (Duration::from_secs(rounds), calls));
    }
}

/// The rest of what a check saw is worth more than the node it was still waiting for.
#[tokio::test(start_paused = true)]
async fn a_check_that_runs_out_of_time_keeps_what_it_found() {
    let sim = cluster();
    sim.on_sql("SELECT hostName()", |ask, _| {
        ask.takes = if ask.machine().name() == "s1r2" { Duration::from_secs(9) } else { Duration::ZERO };
        Ok(common::row(&[("name", "x".into())]))
    });
    let waits_long = check("a/long", |cx| {
        Box::pin(
            look_at_each(cx.topology.with_role(Role::Server), async |node| {
                for _ in 0..10 {
                    cx.sql.query(node, &Query::new("SELECT hostName()")).await?;
                }
                Ok(vec![finding("a/long", Critical, &node.name, "is odd")].into())
            })
            .map(Ok),
        )
    });
    let started = Instant::now();
    let report = report(&sim, &[waits_long]).await;
    assert_eq!(started.elapsed(), Duration::from_secs(57), "calls end before the check has to");
    assert_eq!(outcomes(&report), [("a/long", Outcome::Found)].into());
    assert_eq!(report.problems[0].findings.len(), 3);
    assert_eq!(report.unchecked[0].places, ["s1r2"]);
    assert_eq!(report.unchecked[0].reason, "the check ran out of time before s1r2 answered");
    // Past that point nothing is sent any more.
    assert_eq!(sim.journal().count("s1r2 query SELECT hostName()"), 7, "{}", sim.journal());
}

#[tokio::test(start_paused = true)]
async fn a_check_that_drops_its_errors_does_not_pass_when_time_runs_out() {
    let sim = cluster();
    sim.on_sql("SELECT hostName()", |ask, _| {
        ask.takes = if ask.machine().name() == "s1r2" { Duration::from_secs(9) } else { Duration::ZERO };
        Ok(common::row(&[("name", "x".into())]))
    });
    let patient = check("a/patient", |cx| {
        Box::pin(async {
            let node = cx.topology.find("s1r2").unwrap();
            for _ in 0..10 {
                let _ = cx.sql.query(node, &Query::new("SELECT hostName()")).await;
            }
            Ok(Looked::default())
        })
    });
    let report = report(&sim, &[patient]).await;
    assert_eq!(outcomes(&report), [("a/patient", Outcome::Unknown)].into());
    assert_eq!(report.unchecked[0].places, ["s1r2"]);
    assert_eq!(report.unchecked[0].reason, "the check ran out of time before s1r2 answered");
}

/// Hands over what it saw, waits, and looks again.
fn looks_twice(id: &'static str, pause: u64) -> Box<dyn Check> {
    check(id, move |cx| {
        Box::pin(async move {
            let node = cx.topology.find("s1r1").unwrap();
            let look = async |found: Finding| match cx.sql.query(node, &Query::new("SELECT hostName()")).await {
                Ok(_) => (vec![found], Gaps::default()),
                Err(error) => {
                    let mut gaps = Gaps::default();
                    gaps.add(&node.name, error);
                    (vec![], gaps)
                }
            };
            let (first, mut gaps) = look(finding("", Critical, "s1r1", "is odd")).await;
            gaps.add("app.events", "is locked");
            gaps.so_far(&first);
            tokio::time::sleep(Duration::from_secs(pause)).await;
            let (second, gaps) = look(finding(id, Critical, "s1r1", "is odd")).await;
            Ok(gaps.finish(second))
        })
    })
}

#[tokio::test(start_paused = true)]
async fn what_was_seen_once_is_not_lost_with_the_second_look() {
    let once = "seen once: there was no time left to look again";
    // Cut off while it waits, and too late to ask again.
    for (pause, gaps) in [(70, 2), (58, 1)] {
        let report = report(&cluster(), &[looks_twice("a/twice", pause)]).await;
        assert_eq!(report.unchecked.len(), gaps, "{:#?}", report.unchecked);
        let [seen] = report.problems[0].findings.as_slice() else { panic!("{report:#?}") };
        assert_eq!((seen.check.as_str(), seen.evidence.as_slice()), ("a/twice", [once.to_owned()].as_slice()));
        assert_eq!((report.counts.critical, report.exit_code(Critical)), (1, ExitCode::Findings));
    }
    // In time, the second look decides alone.
    let report = report(&cluster(), &[looks_twice("a/twice", 5)]).await;
    assert_eq!((&report.unchecked[..], report.problems[0].findings.len()), (&[][..], 1));
    assert!(report.problems[0].findings[0].evidence.is_empty());

    let passes_over = check("a/moment", |_| {
        Box::pin(async {
            Gaps::default().so_far(&[finding("a/moment", Critical, "s1r1", "is odd")]);
            Ok(Looked::default())
        })
    });
    let report = self::report(&cluster(), &[passes_over]).await;
    assert_eq!((report.problems.len(), report.counts.passed), (0, 1), "it was gone at the second look");
}

/// Host names and tables may have no digit in them.
#[tokio::test(start_paused = true)]
async fn what_differs_only_in_the_name_is_one_entry() {
    let looks = check("a/names", |_| {
        Box::pin(async {
            let mut gaps = Gaps::default();
            gaps.add("north", "north: out of memory");
            gaps.add("south", "south: out of memory");
            let odd = |table: &str| finding("a/names", Critical, table, &format!("{table} is read-only"));
            Ok(gaps.finish(vec![odd("app.users"), odd("app.orders")]))
        })
    });
    let report = report(&cluster(), &[looks]).await;
    let [gap] = report.unchecked.as_slice() else { panic!("{:#?}", report.unchecked) };
    assert_eq!(
        (gap.places.as_slice(), gap.reason.as_str()),
        (["north".into(), "south".into()].as_slice(), "<name>: out of memory")
    );
    assert!(gap.more_reasons.is_empty());
    assert_eq!((report.problems.len(), report.counts.critical), (1, 1));
}

#[tokio::test(start_paused = true)]
async fn every_check_has_a_deadline_and_so_has_the_run() {
    let sim = cluster();
    let slow = || check("a/slow", |_| Box::pin(std::future::pending::<Result<Looked>>()));
    let started = Instant::now();
    let checks = [slow(), asks_everyone("a/one")];
    let report = run(&sim.check_cx(), &checks, &Limits::default(), &[]).await;
    assert_eq!(started.elapsed(), Duration::from_secs(60));
    assert_eq!(outcomes(&report), [("a/one", Outcome::Passed), ("a/slow", Outcome::Unknown)].into());
    assert_eq!(report.unchecked[0].reason, "the check was not finished after 60 s");
    assert!(report.unchecked[0].places.is_empty());

    let started = Instant::now();
    let limits = Limits { whole: Duration::from_secs(7), ..Limits::default() };
    let report = run(&sim.check_cx(), &[slow()], &limits, &[]).await;
    assert_eq!(started.elapsed(), Duration::from_secs(7));
    assert!(report.unchecked[0].reason.contains("whole run, 7 s"), "{}", report.unchecked[0].reason);
}

#[tokio::test(start_paused = true)]
async fn a_check_cannot_change_anything() {
    let sim = cluster();
    let writes = check("a/writes", |cx| {
        Box::pin(async {
            let node = cx.topology.find("s1r1").unwrap();
            assert!(cx.sql.execute(node, &Query::new("DROP TABLE app.events")).await.is_err());
            assert!(cx.exec.put_file(node, "/etc/x", b"", 0o600, "root:root").await.is_err());
            assert!(cx.keeper.request_remove(node, 1).await.is_err());
            assert!(cx.keeper.request_leadership(node).await.is_err());
            assert!(cx.keeper.create(node, "/x", "").await.is_err());
            assert!(cx.keeper.set(node, "/x", "", 0).await.is_err());
            assert!(cx.keeper.remove(node, "/x", 0).await.is_err());
            Ok(Looked::default())
        })
    });
    report(&sim, &[writes]).await;
    assert_eq!(sim.journal().0, [], "nothing may reach the cluster");
}

#[tokio::test(start_paused = true)]
async fn a_node_without_a_shell_is_a_gap_for_the_checks_that_need_one() {
    let sim = cluster();
    sim.inject(On::next(Kind::Run).matching("s1r1").always(), Fault::Fails("no agent".into()));
    let shell = check("os/swap", |cx| {
        Box::pin(
            look_at_each(cx.topology.live(), async |node| {
                cx.exec.run(node, &Script::new("look", "true")).await.map(|_| Looked::default())
            })
            .map(Ok),
        )
    });
    let report = report(&sim, &[shell, asks_everyone("a/one")]).await;
    assert_eq!(outcomes(&report), [("a/one", Outcome::Passed), ("os/swap", Outcome::Unknown)].into());
    assert_eq!(report.unchecked[0].places, ["s1r1"]);
}

#[tokio::test(start_paused = true)]
async fn gaps_and_findings_both_reach_the_report() {
    let sim = cluster();
    let compares = check("a/compare", |cx| {
        Box::pin(async {
            let ask = async |node| cx.sql.query(node, &Query::new("SELECT hostName()")).await;
            let (answers, mut gaps) = ask_each(cx.topology.with_role(Role::Server), ask).await;
            assert_eq!(answers.len(), 4);
            gaps.add("app.events", "its size is not known");
            Ok(gaps.finish(vec![finding("a/compare", Info, "cluster", "looks fine")]))
        })
    });
    let report = report(&sim, &[compares]).await;
    assert_eq!(outcomes(&report), [("a/compare", Outcome::Found)].into());
    assert_eq!((report.counts.info, report.counts.unchecked), (1, 1));
    assert_eq!(report.unchecked[0].places, ["app.events"]);
    assert_eq!(report.exit_code(Critical), ExitCode::Failure);
}

#[tokio::test(start_paused = true)]
async fn an_old_server_gets_a_note() {
    let sim = SimCluster::shape(1, 2).version("25.8.33.6").build();
    let report = report(&sim, &[asks_everyone("a/one")]).await;
    let [note] = report.notes.as_slice() else { panic!("{:?}", report.notes) };
    assert!(note.contains("26.3 and newer") && note.contains("s1r1 (25.8.33.6), s1r2 (25.8.33.6)"), "{note}");
    assert_eq!(report.exit_code(Info), ExitCode::Ok);

    for (version, notes) in [("26.2.99.1", 1), ("26.3.0.1", 0), ("27.1.1.1", 0)] {
        let sim = SimCluster::shape(1, 2).version(version).build();
        assert_eq!(self::report(&sim, &[asks_everyone("a/one")]).await.notes.len(), notes, "{version}");
    }
}

/// Keeper can be a package and a machine of its own.
#[tokio::test(start_paused = true)]
async fn an_old_keeper_gets_a_note() {
    let sim = cluster();
    let mut cx = sim.check_cx();
    let mut keeper = Told::like_a_real_one(&sim);
    keeper.status = Box::new(|name| {
        let version = if name == "s1r2" { "24.3.1.1" } else { "26.8.74.6" };
        Box::pin(async move { Ok(common::status(MemberRole::Follower, version)) })
    });
    cx.keeper = Arc::new(keeper);
    let report = run(&cx, &[asks_keepers("keeper/one"), asks_everyone("a/one")], &Limits::default(), &[]).await;
    let [note] = report.notes.as_slice() else { panic!("{:?}", report.notes) };
    assert!(note.ends_with(": s1r2 (24.3.1.1)"), "{note}");
}

fn readonly(cx: &CheckCx) -> Vec<Finding> {
    let mut findings = Vec::new();
    for node in cx.topology.with_role(Role::Server) {
        for table in ["app.events", "app.users"] {
            findings.push(Finding {
                check: "replication/readonly".into(),
                severity: Critical,
                subject: format!("{table} on {}", node.name),
                message: "the table is read-only".into(),
                evidence: vec!["for 75 s".into()],
                fix: Some("Look at Keeper first".into()),
            });
        }
    }
    findings
}

#[tokio::test(start_paused = true)]
async fn the_json_is_stable() {
    let sim = cluster();
    sim.with(|state| state.stop_machine("s2r2"));
    let checks = [
        check("replication/readonly", |cx| {
            Box::pin(async { Ok(readonly(cx).into_iter().take(3).collect::<Vec<_>>().into()) })
        }),
        check("replication/lag", |_| {
            Box::pin(async {
                Ok(vec![
                    finding("replication/lag", Warning, "app.users on s1r2", "the replica is 75 s behind"),
                    finding("replication/lag", Warning, "app.events on s1r1", "the replica is 9 s behind"),
                    finding("replication/lag", Info, "app.events on s1r1", "the log is long"),
                ]
                .into())
            })
        }),
        asks_everyone("schema/drift"),
        check("node/swap", |_| Box::pin(async { Ok(Looked::default()) })),
    ];
    let mut report = report(&sim, &checks).await;
    report.checked_at = "2026-12-23T20:00:00Z".parse().unwrap();
    // Another crate of the workspace can make serde_json keep the order in which keys were added.
    insta::with_settings!({ sort_maps => true }, { insta::assert_json_snapshot!(report) });
    let text = serde_json::to_string(&report).unwrap();
    assert_eq!(serde_json::from_str::<Report>(&text).unwrap(), report, "it reads back as it was written");
}

#[tokio::test(start_paused = true)]
async fn one_cause_is_one_problem() {
    let sim = cluster();
    let many = check("replication/readonly", |cx| Box::pin(async { Ok(readonly(cx).into()) }));
    let report = report(&sim, &[many]).await;
    assert_eq!(report.counts.critical, 1);
    assert_eq!(report.problems[0].findings.len(), 8);
}

#[tokio::test(start_paused = true)]
async fn one_reason_on_many_nodes_is_one_entry() {
    let sim = cluster();
    let refused = |id| {
        check(id, |cx| {
            Box::pin(
                look_at_each(cx.topology.with_role(Role::Server), async |node| {
                    Err(Error::Sql {
                        node: node.name.clone(),
                        code: Some(516),
                        message: "wrong password [query 1f]".into(),
                    })
                })
                .map(Ok),
            )
        })
    };
    let plain = check("a/plain", |_| Box::pin(async { Err(Error::NotFound("the thing".into())) }));
    let report = report(&sim, &[refused("a/one"), refused("a/two"), plain]).await;
    assert_eq!(report.unchecked.len(), 2, "{:#?}", report.unchecked);
    assert_eq!(report.unchecked[0].checks, ["a/plain"]);
    assert_eq!(report.unchecked[1].places, ["s1r1", "s1r2", "s2r1", "s2r2"]);
    assert_eq!(report.unchecked[1].checks, ["a/one", "a/two"]);
    assert_eq!(report.unchecked[1].reason, "ClickHouse on <name>: wrong password [query 1f]");
    assert!(report.unchecked[1].more_reasons.is_empty());
}

/// Most names hold a digit, so what differs in digits only is not the same.
#[tokio::test(start_paused = true)]
async fn no_reason_is_lost_when_they_are_put_together() {
    let id = |n: u32| format!("no answer to query 653298ce-f98b-4917-9b0f-f08d0e61386{n}");
    let looks = check("a/tables", move |_| {
        Box::pin(async move {
            let mut gaps = Gaps::default();
            gaps.add("s1r1", "table app.events_2024 cannot be read");
            gaps.add("s1r1", "table app.events_2025 cannot be read");
            gaps.add("s1r2", id(1));
            gaps.add("s1r2", id(2));
            gaps.add("s2r1", "Code: 241. s2r1: out of memory");
            gaps.add("s2r2", "Code: 243. s2r2: out of memory");
            Ok(gaps.finish(vec![]))
        })
    });
    let report = report(&cluster(), &[looks]).await;
    let [tables, query, memory] = report.unchecked.as_slice() else { panic!("{:#?}", report.unchecked) };
    assert_eq!(tables.reason, "table app.events_2024 cannot be read");
    assert_eq!(tables.more_reasons, ["table app.events_2025 cannot be read"]);
    assert_eq!(
        (query.reason.as_str(), query.more_reasons.len()),
        (id(1).as_str(), 0),
        "an id tells the reader nothing"
    );
    assert_eq!(memory.places, ["s2r1", "s2r2"]);
    assert_eq!(memory.reason, "Code: 241. <name>: out of memory", "it is not about one of them only");
    assert_eq!(memory.more_reasons, ["Code: 243. <name>: out of memory"]);
}

#[tokio::test(start_paused = true)]
async fn a_reason_is_one_short_line() {
    const SAID: &str = "DNS error: no address of host ch2. (DNS_ERROR), Stack trace (when copying this message, always \
                include the lines below):\n\n0. DB::Exception::Exception() @ 0x14\n1. main @ 0x15";
    let traced = check("a/traced", |_| {
        Box::pin(async {
            let mut gaps = Gaps::default();
            gaps.add("s1r1", SAID);
            gaps.add("s1r2", "a long\nstory ".repeat(100));
            Ok(gaps.finish(vec![]))
        })
    });
    let report = report(&cluster(), &[traced]).await;
    assert_eq!(report.unchecked[0].reason, "DNS error: no address of host ch2. (DNS_ERROR)");
    let long = &report.unchecked[1].reason;
    assert!(long.starts_with("a long story a long") && long.ends_with("...") && long.len() == 303, "{long}");
}

#[test]
fn checks_are_chosen_by_id_or_group() {
    let all = || vec![asks_everyone("replication/lag"), asks_everyone("replication/queue"), asks_everyone("node/swap")];
    let ids = |wanted: &[&str]| -> Result<Vec<String>> {
        let wanted: Vec<_> = wanted.iter().map(ToString::to_string).collect();
        Ok(list(&select(all(), &wanted)?).into_iter().map(|c| c.id).collect())
    };
    assert_eq!(ids(&[]).unwrap(), ["node/swap", "replication/lag", "replication/queue"]);
    assert_eq!(ids(&["replication"]).unwrap(), ["replication/lag", "replication/queue"]);
    assert_eq!(ids(&["node", "replication/lag"]).unwrap(), ["node/swap", "replication/lag"]);
    assert_eq!(ids(&["replication/queue"]).unwrap(), ["replication/queue"]);
    for typo in ["replicatio", "replication/", "lag", ""] {
        let error = ids(&["node", typo]).unwrap_err().to_string();
        assert!(error.contains(&format!("`{typo}`")) && error.contains("--list"), "{error}");
    }
}

#[tokio::test(start_paused = true)]
async fn no_checks_is_no_success() {
    assert_eq!(report(&cluster(), &[]).await.exit_code(Critical), ExitCode::Failure);
}

/// The rules that every check in this crate follows, so that lists, groups and `--check` work.
#[test]
fn the_real_checks_are_well_named() {
    let all = list(&keephouse_doctor::checks(None));
    let word =
        |text: &str| !text.is_empty() && text.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-');
    for pair in all.windows(2) {
        assert_ne!(pair[0].id, pair[1].id, "two checks have the same id");
    }
    for check in &all {
        let named = check.id.split_once('/').is_some_and(|(group, name)| word(group) && word(name));
        assert!(named, "`{}` is not group/name", check.id);
        let fits = !check.about.is_empty() && check.about.len() <= 100 && !check.about.contains('\n');
        assert!(fits, "`{}` needs one short line about it: {:?}", check.id, check.about);
    }
}

fn accepts(check: &str, subject: Option<&str>) -> Silence {
    Silence { check: check.into(), subject: subject.map(Into::into), severity: Critical, reason: "we know".into() }
}

/// Finds something on two nodes, and cannot look at the third when `blind`.
fn finds(blind: bool) -> Box<dyn Check> {
    check("a/finds", move |_| {
        Box::pin(async move {
            let mut gaps = Gaps::default();
            if blind {
                gaps.add("s2r1", "no answer");
            }
            let odd = |node: &str| finding("a/finds", Critical, node, &format!("{node} is odd"));
            Ok(gaps.finish(vec![odd("s1r1"), odd("s1r2")]))
        })
    })
}

#[tokio::test(start_paused = true)]
async fn an_accepted_finding_is_listed_apart_and_does_not_count() {
    let cx = cluster().check_cx();
    let look = async |silence: &[Silence]| run(&cx, &[finds(false)], &Limits::default(), silence).await;

    let one = look(&[accepts("a/finds", Some("s1r2"))]).await;
    let silenced = Silenced { finding: finding("a/finds", Critical, "s1r2", "s1r2 is odd"), reason: "we know".into() };
    assert_eq!(one.silenced, [silenced]);
    let left: Vec<_> = one.problems.iter().flat_map(|p| &p.findings).map(|f| f.subject.as_str()).collect();
    assert_eq!((left, one.counts.critical), (vec!["s1r1"], 1));
    assert_eq!((one.exit_code(Warning), one.notes.len()), (ExitCode::Findings, 0));

    let all = look(&[accepts("a/finds", None)]).await;
    assert_eq!((all.silenced.len(), all.problems.len(), all.counts.critical), (2, 0, 0));
    assert_eq!((outcomes(&all), all.exit_code(Info)), ([("a/finds", Outcome::Passed)].into(), ExitCode::Ok));
}

/// An entry for a node goes on when something worse happens there. The names of nodes are often parts of each other.
#[tokio::test(start_paused = true)]
async fn an_entry_hides_nothing_that_is_worse_or_elsewhere() {
    let cx = cluster().check_cx();
    let finds = check("a/finds", |_| {
        let found =
            [(Info, "s1r1"), (Warning, "s1r1"), (Critical, "s1r1"), (Warning, "s1r10"), (Warning, "app on s1r1")];
        let found = found.map(|(severity, subject)| finding("a/finds", severity, subject, &format!("{severity:?}")));
        Box::pin(async move { Ok(found.to_vec().into()) })
    });
    let checks = [finds];
    for (severity, silenced, words) in [
        (Info, 1, "`silence` in kh.toml accepts this only as information"),
        (Warning, 2, "`silence` in kh.toml accepts this only up to a warning"),
        (Critical, 3, "nothing says this"),
    ] {
        let entry = Silence { severity, ..accepts("a/finds", Some("s1r1")) };
        let report = run(&cx, &checks, &Limits::default(), &[entry]).await;
        assert_eq!((report.silenced.len(), report.notes.len()), (silenced, 0), "{severity:?}: {report:#?}");
        assert!(report.silenced.iter().all(|s| s.finding.severity <= severity && s.finding.subject == "s1r1"));
        let counted: Vec<_> = report.problems.iter().flat_map(|problem| &problem.findings).collect();
        assert_eq!(counted.len(), 5 - silenced);
        for finding in counted {
            let expected: &[&str] = if finding.subject == "s1r1" { &[words] } else { &[] };
            assert_eq!(finding.evidence, expected, "{severity:?}: {finding:?}");
        }
    }
    // The worse of two entries counts, whichever comes first.
    for entries in [[Info, Critical], [Critical, Info]] {
        let entries = entries.map(|severity| Silence { severity, ..accepts("a/finds", Some("s1r1")) });
        assert_eq!(run(&cx, &checks, &Limits::default(), &entries).await.silenced.len(), 3);
    }
}

#[tokio::test(start_paused = true)]
async fn what_could_not_be_checked_is_never_accepted() {
    let cx = cluster().check_cx();
    let silence = [accepts("a/finds", None), accepts("a/finds", Some("s2r1"))];
    let report = run(&cx, &[finds(true)], &Limits::default(), &silence).await;
    assert_eq!((report.silenced.len(), report.unchecked.len()), (2, 1));
    assert_eq!(
        (outcomes(&report), report.exit_code(Critical)),
        ([("a/finds", Outcome::Unknown)].into(), ExitCode::Failure)
    );
    assert!(report.notes.is_empty(), "s2r1 may still be odd: {:?}", report.notes);
}

#[tokio::test(start_paused = true)]
async fn an_entry_that_accepts_nothing_is_noticed() {
    let cx = cluster().check_cx();
    let silence = [accepts("a/finds", Some("s2r2")), accepts("a/not-chosen", None)];
    let report = run(&cx, &[finds(false)], &Limits::default(), &silence).await;
    let [note] = report.notes.as_slice() else { panic!("{:?}", report.notes) };
    assert!(note.contains("a/finds about s2r2") && note.contains("remove"), "{note}");
    assert_eq!((report.silenced.len(), report.counts.critical), (0, 1));

    let all = [finds(false)];
    assert!(known(&all, &silence[..1]).is_ok());
    let error = known(&all, &silence).unwrap_err().to_string();
    assert!(error.contains("`a/not-chosen`") && error.contains("--list"), "{error}");
}
