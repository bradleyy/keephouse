//! Several runs at once, and runs that end early.

use std::process::Child;
use std::time::{Duration, Instant};

use serde_json::json;
use test_docker::{Relay, ask_to_stop, end, wait_until_it_says};

use crate::project::{Project, Sql};

const ALL: [&str; 3] = ["0001_a", "0002_slow", "0003_b"];

/// The second migration takes about as many seconds as this says.
fn slow(seconds: u32) -> Project {
    let fill = format!(
        "INSERT INTO a SELECT sleepEachRow(1) FROM numbers({seconds}) SETTINGS max_block_size = 1, max_threads = 1;"
    );
    let files = [
        (ALL[0], "CREATE TABLE a (a UInt8) ENGINE = MergeTree ORDER BY a;"),
        (ALL[1], &fill),
        (ALL[2], "CREATE TABLE b (a UInt8) ENGINE = MergeTree ORDER BY a;"),
    ];
    Project::new(Sql::Postgres, &["plain"], &files.map(|(name, text)| (name, text)))
}

/// Start a run, and come back when it is in its slow migration.
fn in_the_middle(project: &Project) -> Child {
    let mut run = project.start("clickhouse apply --yes --json");
    let out = run.stdout.as_mut().unwrap();
    wait_until_it_says(out, "\"migration\":\"0002_slow\"");
    wait_until_it_says(out, "step-started");
    wait_until_it_says(out, "\n");
    run
}

fn names(names: &[&str]) -> Vec<String> {
    names.iter().map(ToString::to_string).collect()
}

#[test]
#[ignore = "needs Docker"]
fn deployments_at_the_same_time_run_everything_once() {
    let project = slow(2);
    let runs: Vec<Child> = (0..4).map(|_| project.start("clickhouse apply --yes --json")).collect();
    let done: Vec<_> = runs.into_iter().map(end).collect();
    let mut ran: Vec<String> = done.iter().flat_map(|run| run.ran()).collect();
    ran.sort();
    assert_eq!(ran, names(&ALL), "each of them once: {done:#?}");
    // Whoever waited finds that its plan is done already.
    assert!(done.iter().all(|run| run.code == 0), "{done:#?}");
    assert!(done.iter().any(|run| run.out.contains("waiting-for-lock")), "{done:#?}");
}

#[test]
#[ignore = "needs Docker"]
fn a_run_that_is_asked_to_stop_ends_its_step_and_goes_on_next_time() {
    let project = slow(6);
    let mut run = in_the_middle(&project);
    ask_to_stop(&run);
    wait_until_it_says(run.stderr.as_mut().unwrap(), "Stopping after this step");
    let run = end(run);
    assert_eq!(run.code, 75, "{run:?}");
    let last = run.last();
    assert_eq!((&last["rule"], &last["exit_code"]), (&json!("stopped"), &json!(75)), "{run:?}");
    assert_eq!(project.tables(), "a", "nothing begins after that");

    let run = project.run("clickhouse apply --yes --json --wait 0");
    assert_eq!(run.code, 0, "{run:?}");
    assert_eq!((project.applied(), project.ask("SELECT count() FROM a").as_str()), (names(&ALL), "6"));
}

#[test]
#[ignore = "needs Docker"]
fn a_run_that_is_asked_twice_leaves_at_once() {
    let project = slow(40);
    let mut run = in_the_middle(&project);
    ask_to_stop(&run);
    wait_until_it_says(run.stderr.as_mut().unwrap(), "Once more to leave at once");
    let start = Instant::now();
    ask_to_stop(&run);
    let run = end(run);
    assert_eq!(run.code, 75, "{run:?}");
    assert!(start.elapsed() < Duration::from_secs(20), "{:?}", start.elapsed());
}

#[test]
#[ignore = "needs Docker"]
fn a_run_that_loses_the_lock_starts_nothing_more() {
    let project = slow(25);
    let run = in_the_middle(&project);
    project.clickhouse.record(&project.database, "beat", &json!({"event": "beat"}));
    let run = end(run);
    assert_eq!(run.code, 69, "{run:?}");
    assert_eq!(run.last()["rule"], "locked", "{run:?}");
    assert_eq!(project.tables(), "a");
}

/// Exit code 1 would say that somebody has to look.
#[test]
#[ignore = "needs Docker"]
fn a_connection_that_breaks_after_the_first_part_can_be_continued() {
    let project = slow(5);
    let relay = Relay::new(project.clickhouse.url(), Duration::ZERO);
    project.configure(&format!("urls = [\"{}\"]", relay.url));
    let run = in_the_middle(&project);
    relay.cut();
    let start = Instant::now();
    let run = end(run);
    let last = run.last();
    assert_eq!((run.code, &last["event"], &last["exit_code"]), (75, &json!("failed"), &json!(75)), "{run:?}");
    assert!(start.elapsed() < Duration::from_secs(110), "{:?}: {run:?}", start.elapsed());

    relay.mend();
    let run = project.run("clickhouse apply --yes --json");
    assert_eq!(run.code, 0, "{run:?}");
    assert_eq!((project.applied(), project.ask("SELECT count() FROM a").as_str()), (names(&ALL), "5"));
}

/// Exit code 65 would say that nothing has changed.
#[test]
#[ignore = "needs Docker"]
fn a_refusal_after_the_first_part_says_that_something_has_changed() {
    let project = slow(5);
    let run = in_the_middle(&project);
    project.ask("CREATE TABLE b (b String) ENGINE = MergeTree ORDER BY b");
    let run = end(run);
    let last = run.last();
    assert_eq!((run.code, &last["event"], &last["exit_code"]), (75, &json!("failed"), &json!(75)), "{run:?}");
    assert_eq!(last["rule"], "already-there", "{run:?}");
    assert_eq!(project.applied(), names(&ALL[..2]));
}

#[test]
#[ignore = "needs Docker"]
fn whoever_waits_too_long_leaves_and_has_changed_nothing() {
    let project = slow(40);
    let run = in_the_middle(&project);
    let late = project.run("clickhouse apply --yes --wait 1");
    assert_eq!(late.code, 69, "{late:?}");
    assert!(late.out.contains("Waiting for rustango apply, process "), "{late:?}");
    let status = project.run("clickhouse status").ok();
    assert!(status.contains("partly        0002_slow\n              at work on step 1\n"), "{status}");
    assert!(status.contains("At work: rustango apply, process "), "{status}");
    let run = end(run);
    assert_eq!((run.code, run.ran()), (0, names(&ALL[1..])), "{run:?}");
}

#[test]
#[ignore = "needs Docker"]
fn a_run_that_was_killed_is_taken_over() {
    let project = slow(15);
    let mut run = in_the_middle(&project);
    while !project.run("clickhouse status").ok().contains("at work on step 1") {
        assert!(run.try_wait().unwrap().is_none(), "it has ended before anybody has seen it at work");
    }
    run.kill().unwrap();
    run.wait().unwrap();
    // Its lock is there for ever. Only its silence says that it is dead.
    let start = Instant::now();
    let mut status = project.run("clickhouse status").ok();
    while status.contains("At work: ") {
        assert!(start.elapsed() < Duration::from_secs(100), "{status}");
        std::thread::sleep(Duration::from_secs(1));
        status = project.run("clickhouse status").ok();
    }
    assert!(status.contains("stopped at step 1: the run was cut off"), "{status}");
    let holder = project.run("clickhouse status --json").json()["holder"].clone();
    assert_eq!((&holder["is_alive"], &holder["direction"]), (&json!(false), &json!("up")), "{holder}");
    let start = Instant::now();
    let run = project.run("clickhouse apply --yes --json");
    assert!(run.out.contains("waiting-for-lock"), "{run:?}");
    assert!(start.elapsed() < Duration::from_secs(200), "{:?}", start.elapsed());
    assert_eq!(run.code, 0, "{run:?}");
    assert_eq!((project.applied(), project.ask("SELECT count() FROM a").as_str()), (names(&ALL), "15"));
}
