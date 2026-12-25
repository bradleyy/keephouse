//! Several runs at once, and runs that end early.

use std::process::Child;
use std::time::{Duration, Instant};

use serde_json::json;
use test_docker::{Relay, SLOW, ask_to_stop, end, wait_until_it_says};

use crate::project::{BOTH, Project, Sql, VIEW};

const AFTER: (&str, &str) =
    ("0001_a", "-- requires: cot:slow:m_0002_next\nCREATE TABLE a (a UInt8) ENGINE = MergeTree ORDER BY a;");
const ALL: [&str; 3] = ["cot:slow:m_0001_initial", "cot:slow:m_0002_next", "0001_a"];

fn slow(sql: Sql, seconds: u32) -> Project {
    let mut project = Project::new(sql, "slow", &[AFTER]);
    project.env.push(("SLOW", seconds.to_string()));
    project
}

/// Its slow migration ends when the test says so.
fn waiting(sql: Sql) -> Project {
    let mut project = Project::new(sql, "slow", &[AFTER]);
    project.wait_for_us();
    project
}

#[test]
#[ignore = "needs Docker"]
fn deployments_at_the_same_time_run_everything_once() {
    for sql in BOTH {
        let project = slow(sql, 2);
        let run = || project.command("clickhouse apply --with-cot --yes --json").spawn().unwrap();
        let runs: Vec<Child> = (0..4).map(|_| run()).collect();
        let done: Vec<_> = runs.into_iter().map(end).collect();
        assert!(done.iter().all(|run| run.code == 0), "{done:#?}");
        let mut ran: Vec<String> = done.iter().flat_map(|run| run.ran()).collect();
        ran.sort();
        let mut all = ALL.map(str::to_owned).to_vec();
        all.sort();
        assert_eq!(ran, all, "each of them once: {done:#?}");
        assert_eq!(project.ledger(), &ALL[..2]);
        assert!(done.iter().any(|run| run.out.contains("waiting-for-lock")), "{done:#?}");
    }
}

#[test]
#[ignore = "needs Docker"]
fn a_run_that_is_asked_to_stop_ends_the_migration_and_goes_on_next_time() {
    for sql in BOTH {
        let project = waiting(sql);
        let mut run = project.in_the_middle();
        ask_to_stop(&run);
        wait_until_it_says(run.stderr.as_mut().unwrap(), "Stopping after this step");
        project.go_on();
        let run = end(run);
        assert_eq!((run.code, run.ran()), (75, vec![ALL[0].to_owned()]), "{run:?}");
        let events = run.events();
        let last = &events[events.len() - 1];
        assert_eq!((&last["rule"], &last["exit_code"]), (&json!("stopped"), &json!(75)));
        assert_eq!(project.ledger(), &ALL[..1]);

        let run = project.run("clickhouse apply --with-cot --yes --json --wait 0");
        assert_eq!((run.code, run.ran()), (0, vec![ALL[1].to_owned(), ALL[2].to_owned()]), "{run:?}");
    }
}

#[test]
#[ignore = "needs Docker"]
fn a_run_that_is_asked_twice_leaves_at_once() {
    let project = slow(Sql::Sqlite, 300);
    let mut run = project.in_the_middle();
    ask_to_stop(&run);
    wait_until_it_says(run.stderr.as_mut().unwrap(), "Once more to leave at once");
    let start = Instant::now();
    ask_to_stop(&run);
    let run = end(run);
    assert_eq!(run.code, 75, "{run:?}");
    assert!(start.elapsed() < Duration::from_secs(200), "{:?}", start.elapsed());
    assert_eq!(project.ledger(), Vec::<String>::new());
}

/// Cot has no transaction, so its migration must not be cut off. Nothing may start after it.
#[test]
#[ignore = "needs Docker"]
fn a_run_that_loses_the_lock_ends_the_migration_of_cot_and_nothing_else() {
    for sql in BOTH {
        let project = slow(sql, 25);
        let run = project.in_the_middle();
        let started = Instant::now();
        project.clickhouse.record(&project.database, "beat", &json!({"event": "beat"}));
        let run = end(run);
        assert!(started.elapsed() > Duration::from_secs(20), "it was cut off: {run:?}");
        assert_eq!((run.code, run.ran()), (69, vec![ALL[0].to_owned()]), "{run:?}");
        let events = run.events();
        assert_eq!(events[events.len() - 1]["rule"], "locked", "{run:?}");
        assert_eq!(project.ledger(), &ALL[..1]);
        assert_eq!(project.tables(), "");
    }
}

/// Everything has run then, whoever has the lock.
#[test]
#[ignore = "needs Docker"]
fn a_run_that_loses_the_lock_in_the_last_migration_has_done_its_work() {
    let mut project = Project::new(Sql::Sqlite, "late", &[VIEW]);
    project.env.push(("SLOW", "25".into()));
    let run = project.in_the_middle();
    project.clickhouse.record(&project.database, "beat", &json!({"event": "beat"}));
    let run = end(run);
    assert_eq!((run.code, run.ran()), (0, vec!["0001_view".to_owned(), "cot:late:m_0001_initial".into()]), "{run:?}");
    assert_eq!(run.last()["event"], "finished", "{run:?}");
}

/// Nobody has taken the lock, but nobody can keep it either. The engine only knows of its own steps: without one it says
/// that nothing has changed, and otherwise it names one that has ended.
#[test]
#[ignore = "needs Docker"]
fn a_connection_that_is_away_for_longer_than_the_lock_lasts_can_be_continued() {
    let runs = [("slow", ALL[0], ALL[1]), ("late slow", "cot:late:m_0001_initial", ALL[0])];
    let started = runs.map(|(apps, ran, next)| {
        let mut project = Project::new(Sql::Sqlite, apps, &[VIEW]);
        project.env.push(("SLOW", "120".into()));
        let relay = Relay::new(project.clickhouse.url(), Duration::ZERO);
        project.configure(&format!("urls = [\"{}\"]", relay.url));
        let mut run = project.command("clickhouse apply --with-cot --yes").spawn().unwrap();
        wait_until_it_says(run.stderr.as_mut().unwrap(), "slow begins");
        relay.cut();
        (project, relay, run, ran, next)
    });
    for (mut project, relay, run, ran, next) in started {
        let run = end(run);
        assert_eq!((run.code, project.ledger()), (75, vec![ran.to_owned()]), "{run:?}");
        assert!(run.err.contains(&format!("stopped before `{next}`: a server to renew the lock with")), "{run:?}");

        relay.mend();
        project.env = vec![("SLOW", "0".into())];
        project.run("clickhouse apply --with-cot --yes").ok();
    }
}

/// Exit code 1 would say that somebody has to look.
#[test]
#[ignore = "needs Docker"]
fn a_connection_that_breaks_after_the_first_part_can_be_continued() {
    for sql in BOTH {
        let project = waiting(sql);
        let relay = Relay::new(project.clickhouse.url(), Duration::ZERO);
        project.configure(&format!("urls = [\"{}\"]", relay.url));
        let run = project.in_the_middle();
        relay.cut();
        project.go_on();
        let run = end(run);
        assert_eq!((run.code, run.ran()), (75, vec![ALL[0].to_owned(), ALL[1].to_owned()]), "{run:?}");
        let events = run.events();
        let last = &events[events.len() - 1];
        assert_eq!((&last["rule"], &last["exit_code"]), (&json!("no-connection"), &json!(75)), "{run:?}");
        assert!(last["message"].as_str().unwrap().contains("a server that can read"), "the reason is kept: {last}");

        relay.mend();
        let run = project.run("clickhouse apply --with-cot --yes --json");
        assert_eq!((run.code, run.ran()), (0, vec![ALL[2].to_owned()]), "{run:?}");
    }
}

/// The engine alone says so here. Nothing was done yet of which we would know.
#[test]
#[ignore = "needs Docker"]
fn a_connection_that_breaks_in_the_first_migration_can_be_continued() {
    let project = Project::new(Sql::Sqlite, "", &[("0001_slow", SLOW)]);
    let relay = Relay::new(project.clickhouse.url(), Duration::ZERO);
    project.configure(&format!("urls = [\"{}\"]", relay.url));
    let mut run = project.command("clickhouse apply --yes --json").spawn().unwrap();
    relay.cut_in_the_slow_step(project.clickhouse, &project.database, &mut run);
    let run = end(run);
    let last = run.last();
    assert_eq!((run.code, &last["event"], &last["exit_code"]), (75, &json!("failed"), &json!(75)), "{run:?}");

    relay.mend();
    project.run("clickhouse apply --yes").ok();
    assert_eq!(project.ask("SELECT count() FROM slow"), "8");
}

/// Exit code 65 would say that nothing has changed.
#[test]
#[ignore = "needs Docker"]
fn a_refusal_after_the_first_part_says_that_something_has_changed() {
    let project = waiting(Sql::Sqlite);
    let run = project.in_the_middle();
    project.ask("CREATE TABLE a (b String) ENGINE = MergeTree ORDER BY b");
    project.go_on();
    let run = end(run);
    assert_eq!((run.code, run.ran()), (75, vec![ALL[0].to_owned(), ALL[1].to_owned()]), "{run:?}");
    let events = run.events();
    let last = &events[events.len() - 1];
    assert_eq!((&last["event"], &last["exit_code"]), (&json!("failed"), &json!(75)), "{run:?}");
    assert_eq!(last["rule"], "already-there", "{run:?}");
}

/// One migration of Cot can take longer than the minute after which a silent run counts as dead.
#[test]
#[ignore = "needs Docker"]
fn a_run_that_is_alive_is_left_alone() {
    let project = waiting(Sql::Sqlite);
    let run = project.in_the_middle();
    // This one would not wait for us if it got the lock.
    let refused =
        end(project.command("clickhouse apply --with-cot --yes --wait 80").env_remove("UNTIL").spawn().unwrap());
    project.go_on();
    assert_eq!(refused.code, 69, "{refused:?}");
    assert!(refused.err.contains("is at work"), "{refused:?}");
    let run = end(run);
    assert_eq!((run.code, run.ran()), (0, ALL.map(str::to_owned).to_vec()), "{run:?}");
}

#[test]
#[ignore = "needs Docker"]
fn a_run_that_was_killed_is_taken_over() {
    let mut project = slow(Sql::Postgres, 300);
    let mut run = project.in_the_middle();
    run.kill().unwrap();
    run.wait().unwrap();
    assert_eq!(project.ledger(), Vec::<String>::new());
    project.env = vec![("SLOW", "0".into())];
    let start = Instant::now();
    let run = project.run("clickhouse apply --with-cot --yes --json");
    assert_eq!((run.code, run.ran()), (0, ALL.map(str::to_owned).to_vec()), "{run:?}");
    assert!(start.elapsed() < Duration::from_secs(240), "{:?}", start.elapsed());
}

/// "The run was cut off" would send somebody to settle a step that is at work.
#[test]
#[ignore = "needs Docker"]
fn status_knows_who_is_at_work_and_who_is_dead() {
    let slow = "CREATE TABLE a (a UInt8) ENGINE = MergeTree ORDER BY a;\nINSERT INTO a SELECT sleepEachRow(1) \
                FROM numbers(300) SETTINGS max_block_size = 1, max_threads = 1, function_sleep_max_microseconds_per_block = 0;";
    let project = Project::new(Sql::Sqlite, "", &[("0001_a", slow)]);
    let mut run = project.command("clickhouse apply --yes --json").spawn().unwrap();
    wait_until_it_says(run.stdout.as_mut().unwrap(), "step-started");
    let mut status = String::new();
    while !status.contains("partly        0001_a\n              at work on step 2\n") {
        assert!(run.try_wait().unwrap().is_none(), "it has ended before anybody has seen it at work: {status}");
        status = project.run("clickhouse status").ok();
        assert!(!status.contains("cut off"), "{status}");
    }
    assert!(status.contains("At work: cot apply, process "), "{status}");
    run.kill().unwrap();
    run.wait().unwrap();
    // Its lock is there for ever. Only its silence says that it is dead.
    let start = Instant::now();
    status = project.run("clickhouse status").ok();
    while status.contains("At work: ") {
        assert!(start.elapsed() < Duration::from_secs(150), "{status}");
        std::thread::sleep(Duration::from_secs(1));
        status = project.run("clickhouse status").ok();
    }
    assert!(status.contains("stopped at step 2: the run was cut off"), "{status}");
    let holder = || project.run("clickhouse status --json").json()["holder"].clone();
    let dead = holder();
    assert_eq!((&dead["is_alive"], &dead["direction"]), (&json!(false), &json!("up")), "{dead}");
    project.lock_as("cot down, process 1", Some("down"));
    assert_eq!(holder(), json!({"place": "cot down, process 1", "direction": "down", "is_alive": true}));
}
