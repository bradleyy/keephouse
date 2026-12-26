//! The migrations of both databases in one order.

use std::process::Stdio;

use serde_json::{Value, json};
use test_docker::{Done, end, wait_until_it_says};

use crate::project::{BOTH, ORDER_ID, Project, Sql, VIEW, commands};

const ALL: [&str; 4] = ["cot:shop:m_0001_initial", "0001_view", "cot:shop:m_0002_report", "0002_order_id"];

#[test]
#[ignore = "needs Docker"]
fn new_databases_get_everything_in_the_right_order() {
    for sql in BOTH {
        let project = Project::new(sql, "shop", &[VIEW, ORDER_ID]);
        let plan = project.run("clickhouse plan --with-cot --json").json();
        assert_eq!(plan["order"], json!(ALL), "{plan}");
        assert_eq!(plan["refusals"], json!([]));
        let warnings = plan["warnings"].as_array().unwrap();
        assert!(warnings.len() == 1 && warnings[0].as_str().unwrap().contains("the migrations of Cot"), "{plan}");
        let text = project.run("clickhouse plan --with-cot").ok();
        assert!(text.contains("cot:shop:m_0001_initial\n0001_view\n  1. create table view"), "{text}");
        assert_eq!((project.ledger(), project.tables()), (vec![], String::new()), "a plan changes nothing");

        let run = project.run("clickhouse apply --with-cot --yes --json");
        assert_eq!((run.code, run.ran()), (0, ALL.map(str::to_owned).to_vec()), "{run:?}");
        let events = run.events();
        assert_eq!(events[0], json!({"event": "started", "format": 1, "direction": "up", "migrations": 4}));
        assert_eq!(events[events.len() - 1], json!({"event": "finished", "migrations": ALL}));
        let ends = events.iter().filter(|e| ["started", "finished", "failed"].iter().any(|name| e["event"] == *name));
        assert_eq!(ends.count(), 2, "one start and one end: {run:?}");
        assert_eq!(project.ledger(), ["cot:shop:m_0001_initial", "cot:shop:m_0002_report"]);
        assert_eq!(project.applied(), ["0001_view", "0002_order_id"]);

        let again = project.run("clickhouse apply --with-cot --yes").ok();
        assert_eq!(again, "Nothing to do.\n");
        assert!(project.serve().is_ok());
        assert_eq!(project.ledger().len(), 2);
    }
}

/// Deployments run this command only, so nobody else would say it.
#[test]
#[ignore = "needs Docker"]
fn a_run_says_what_the_plan_warns_about_and_says_it_once() {
    const MISSING: &str = "0002_order_id is in the ledger, but there is no such file";
    let mut project = Project::new(Sql::Sqlite, "shop", &[VIEW, ORDER_ID]);
    project.run("clickhouse apply --with-cot --yes").ok();
    std::fs::remove_file(project.folder.path().join("clickhouse/0002_order_id.sql")).unwrap();
    let events = |project: &Project, flags: &str| {
        let run = project.run(&format!("clickhouse apply {flags} --yes --json"));
        assert_eq!(run.code, 0, "{run:?}");
        let messages: Vec<Value> = run.events().iter().filter(|e| e["event"] == "warning").cloned().collect();
        messages.iter().filter(|e| e["message"] == MISSING).count()
    };
    let text = |project: &Project, flags: &str| {
        let run = project.run(&format!("clickhouse apply {flags} --yes"));
        assert_eq!(run.code, 0, "{run:?}");
        format!("{}{}", run.out, run.err).matches(MISSING).count()
    };
    for flags in ["", "--with-cot"] {
        // Nothing to do.
        assert_eq!((events(&project, flags), text(&project, flags)), (1, 1), "{flags}");
    }
    project.file("0003_c", "CREATE TABLE c (a UInt8) ENGINE = MergeTree ORDER BY a;");
    assert_eq!(text(&project, "--with-cot"), 1);
    project.file("0004_d", "CREATE TABLE d (a UInt8) ENGINE = MergeTree ORDER BY a;");
    assert_eq!(events(&project, ""), 1);
    // Only Cot has something to do.
    project.apps = "shop slow";
    assert_eq!(events(&project, "--with-cot"), 1);
    assert_eq!(project.tables(), "c d view");
}

/// Cot puts `audit` before `shop`, and it waits for a file that waits for `shop`.
#[test]
#[ignore = "needs Docker"]
fn an_app_waits_for_what_cot_alone_would_run_later() {
    for sql in BOTH {
        let project = Project::new(sql, "shop audit", &[VIEW, ORDER_ID]);
        let run = project.run("clickhouse apply --with-cot --yes --json");
        let order = [&ALL[..1], &["0001_view", "0002_order_id"], &["cot:audit:m_0001_initial", ALL[2]]].concat();
        assert_eq!((run.code, run.ran()), (0, order.iter().map(ToString::to_string).collect()), "{run:?}");
    }
}

#[test]
#[ignore = "needs Docker"]
fn two_that_wait_for_each_other_change_nothing() {
    let file =
        ("0001_needs_circle", "-- requires: cot:circle:m_0001_initial\nCREATE TABLE t (a UInt8) ENGINE = Memory;");
    let project = Project::new(Sql::Postgres, "shop circle", &[file]);
    // `shop` has a gate too, and its file is missing here.
    let run = project.run("clickhouse plan --with-cot");
    assert_eq!(run.code, 65);
    assert!(run.err.contains("tests/project/src/main.rs, line ") && run.err.contains("0001_view"), "{run:?}");

    let project = Project::new(Sql::Postgres, "circle", &[file]);
    for command in ["plan --with-cot", "apply --with-cot --yes"] {
        let run = project.run(&format!("clickhouse {command}"));
        assert_eq!(run.code, 65, "{run:?}");
        assert!(run.err.contains("cot:circle:m_0001_initial waits for the ClickHouse migration 0001_needs_circle"));
        assert_eq!((project.ledger(), project.tables()), (vec![], String::new()));
    }
}

#[test]
#[ignore = "needs Docker"]
fn clickhouse_alone_waits_for_cot() {
    for sql in BOTH {
        let project = Project::new(sql, "shop", &[VIEW, ORDER_ID]);
        for command in ["plan", "apply --yes"] {
            let run = project.run(&format!("clickhouse {command}"));
            assert_eq!(run.code, 65, "{run:?}");
            assert!(
                run.err.contains("0002_order_id requires cot:shop:m_0001_initial, which is not applied"),
                "{run:?}"
            );
            assert!(run.err.contains("clickhouse apply --with-cot"), "{run:?}");
        }
        let plan = project.run("clickhouse plan --json");
        assert_eq!((plan.code, plan.json()["refusals"][0]["rule"].as_str()), (65, Some("waits-for-outside")));
        assert_eq!(project.tables(), "");

        // What does not wait can go first.
        project.run("clickhouse apply 0001_view --yes").ok();
        assert_eq!(project.applied(), ["0001_view"]);
        // The gate is open now, so a server can start and do Cot's part.
        assert!(project.serve().is_ok());
        assert_eq!(project.ledger().len(), 2);
        project.run("clickhouse apply --yes").ok();
        assert_eq!(project.applied(), ["0001_view", "0002_order_id"]);
    }
}

fn rules(plan: &Value) -> Vec<&str> {
    assert_eq!(plan["format"], 1, "{plan}");
    plan["refusals"].as_array().unwrap().iter().map(|refusal| refusal["rule"].as_str().unwrap()).collect()
}

/// Whoever reads `plan --json` finds each refusal in the same place.
#[test]
#[ignore = "needs Docker"]
fn a_plan_has_all_its_refusals_inside() {
    const TABLE: &str = "CREATE TABLE t (a UInt8) ENGINE = Memory;";
    let refused = |apps: &'static str, name: &str, requires: &str, flags: &str| {
        let project = Project::new(Sql::Sqlite, apps, &[(name, &format!("-- requires: {requires}\n{TABLE}"))]);
        let run = project.run(&format!("clickhouse plan {flags} --json"));
        assert_eq!(run.code, 65, "{run:?}");
        let plan = run.json();
        assert_eq!(plan["migrations"][0]["id"], name, "{plan}");
        rules(&plan).join(" ")
    };
    for flags in ["", "--with-cot"] {
        assert_eq!(refused("", "0001_a", "0009_nothing", flags), "missing-requirement");
        assert_eq!(refused("slow", "0001_a", "cot:slow:m_0009", flags), "missing-requirement");
    }
    assert_eq!(refused("circle", "0001_needs_circle", "cot:circle:m_0001_initial", "--with-cot"), "circle");
    assert_eq!(refused("circle", "0001_needs_circle", "cot:circle:m_0001_initial", ""), "waits-for-outside circle");
}

#[test]
#[ignore = "needs Docker"]
fn a_name_that_nobody_has_is_refused_by_every_verb() {
    let file = ("0001_a", "-- requires: cot:shop:m_0009\nCREATE TABLE t (a UInt8) ENGINE = Memory;");
    let project = Project::new(Sql::Sqlite, "shop", &[file]);
    for verb in ["plan", "apply --with-cot --yes", "status", "check", "make"] {
        let run = project.run(&format!("clickhouse {verb}"));
        assert_eq!(run.code, 65, "{verb}: {run:?}");
        assert!(run.err.contains("this project has no migration cot:shop:m_0009"), "{run:?}");
        assert!(run.err.contains("There are cot:shop:m_0001_initial, cot:shop:m_0002_report"), "{run:?}");
    }
    let project = Project::new(Sql::Sqlite, "lost", &[VIEW]);
    let run = project.run("clickhouse apply --yes");
    assert_eq!(run.code, 65);
    assert!(run.err.contains("main.rs, line ") && run.err.contains("no ClickHouse migration 0009_no_such_file"));
    let plan = project.run("clickhouse plan --with-cot --json").json();
    assert_eq!(rules(&plan), ["missing-requirement"], "{plan}");
    // Its app is not part of this one, so it does not matter.
    Project::new(Sql::Sqlite, "", &[VIEW]).run("clickhouse apply --yes").ok();
}

#[test]
#[ignore = "needs Docker"]
fn what_comes_after_a_failure_does_not_run() {
    for sql in BOTH {
        let after = ("0001_a", "-- requires: cot:broken:m_0001_initial\nCREATE TABLE t (a UInt8) ENGINE = Memory;");
        let project = Project::new(sql, "broken", &[after]);
        let run = project.run("clickhouse apply --with-cot --yes --json");
        assert_eq!(run.code, 1, "{run:?}");
        let events = run.events();
        let last = &events[events.len() - 1];
        assert_eq!((&last["event"], &last["exit_code"]), (&json!("failed"), &json!(1)), "{run:?}");
        let message = last["message"].as_str().unwrap();
        assert!(message.contains("cot:broken:m_0001_initial failed: ") && message.contains("this always fails"));
        assert!(message.contains("without a transaction"), "{message}");
        assert_eq!((project.ledger(), project.tables()), (vec![], String::new()));
        // The lock is free again, so this does not wait.
        let run = project.run("clickhouse apply --with-cot --yes --wait 0");
        assert_eq!(run.code, 1, "{run:?}");

        // The gate is no operation that leaves something behind.
        let project = Project::new(sql, "shop", &[VIEW]);
        project.change_sql(&["CREATE TABLE shop__report (x INTEGER)"]);
        let run = project.run("clickhouse apply --with-cot --yes");
        assert_eq!((run.code, project.ledger().len()), (1, 1), "{run:?}");
        assert!(run.err.contains("cot:shop:m_0002_report failed: "), "{run:?}");
        assert!(!run.err.contains("without a transaction"), "{run:?}");
    }
}

/// To take it for empty would run every migration of Cot again.
#[test]
#[ignore = "needs Docker"]
fn a_ledger_that_cannot_be_read_is_an_error() {
    for sql in BOTH {
        let project = Project::new(sql, "shop", &[VIEW, ORDER_ID]);
        project.change_sql(&["CREATE TABLE cot__migrations (x INTEGER)"]);
        for command in ["plan", "plan --with-cot", "apply --with-cot --yes"] {
            let run = project.run(&format!("clickhouse {command}"));
            assert_eq!(run.code, 1, "{run:?}");
            assert!(run.err.contains("cannot read Cot's table cot__migrations"), "{run:?}");
        }
        assert_eq!(project.tables(), "");
    }
}

fn relay(sql: Sql) -> Project {
    let after = |name: &str| {
        format!(
            "-- requires: cot:relay:{name}\nCREATE TABLE {name} (a UInt8) ENGINE = MergeTree ORDER BY a;\n\
             -- down\nDROP TABLE {name};"
        )
    };
    let files = [VIEW, ("0002_after_moved", &after("m_0002_moved")), ("0003_after_done", &after("m_0003_done"))];
    Project::new(sql, "relay", &files)
}

/// Do this, and then what the messages say, and then this again.
fn follow(project: &Project, first: &str) {
    let mut next = vec![first.to_owned()];
    let mut ran = Vec::new();
    while !next.is_empty() {
        let command = next.remove(0);
        ran.push(command.clone());
        let done = match command.as_str() {
            "" => match project.serve() {
                Ok(_) => continue,
                Err(done) => done,
            },
            // What people answer when they are asked.
            command if command.starts_with("clickhouse ") => {
                project.run(&format!("{command} --yes --confirm {}", project.database))
            }
            command => project.run(command),
        };
        assert!(ran.len() < 12, "it goes in circles: {ran:#?}\n{done:?}");
        if done.code != 0 {
            next = commands(&done);
            assert!(!next.is_empty(), "nobody says how to go on: {done:?}");
            next.push(command);
        }
    }
}

/// Each side waits for the other more than once. Whoever only does what the messages say gets to the end, and back.
#[test]
#[ignore = "needs Docker"]
fn a_release_that_goes_back_and_forth_ends_if_one_does_what_the_messages_say() {
    for sql in BOTH {
        // A server is what starts first if nobody has read anything.
        for first in ["", "clickhouse apply"] {
            let project = relay(sql);
            follow(&project, first);
            assert_eq!((project.ledger().len(), project.applied().len()), (3, 3), "{first}");
            assert!(project.serve().is_ok());
            assert_eq!(project.run("clickhouse check").ok(), "No problems found.\n");
            follow(&project, "clickhouse down 0001_view");
            assert_eq!((project.applied().len(), project.tables().as_str()), (0, ""));
        }
    }
}

/// The plan was fine, and Cot has gone back until the lock was free.
#[test]
#[ignore = "needs Docker"]
fn a_refusal_after_the_wait_for_the_lock_says_as_much_as_one_before_it() {
    let project = Project::new(Sql::Postgres, "shop", &[VIEW, ORDER_ID]);
    project.run("clickhouse apply 0001_view --yes").ok();
    assert!(project.serve().is_ok());
    project.lock_as("another", None);
    let mut run = project.command("clickhouse apply --yes").spawn().unwrap();
    wait_until_it_says(run.stdout.as_mut().unwrap(), "Waiting for another");
    assert_eq!(project.run("migration rollback zero --app shop").code, 0);
    project.unlock();
    end(run).refused(&[
        "0002_order_id requires cot:shop:m_0001_initial, which is not applied [waits-for-outside]",
        "`clickhouse apply --with-cot`",
    ]);
    assert_eq!(project.applied(), ["0001_view"]);
}

/// The command that the README has for every release, with the test project as `your-program`.
fn deploy(project: &Project) -> Done {
    let readme = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/../../README.md")).unwrap();
    let line = readme.split_once("### Deploy").unwrap().1.split_once("```sh\n").unwrap().1.split_once("```").unwrap().0;
    let program = project.command("");
    let mut shell = std::process::Command::new("sh");
    let name = program.get_program().display().to_string();
    assert!(line.contains("your-program "), "{line}");
    shell.arg("-c").arg(line.replace("your-program ", &format!("'{name}' ")));
    shell.current_dir(program.get_current_dir().unwrap());
    for (name, value) in program.get_envs() {
        match value {
            Some(value) => shell.env(name, value),
            None => shell.env_remove(name),
        };
    }
    end(shell.stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap())
}

#[test]
#[ignore = "needs Docker"]
fn one_line_is_enough_for_every_release_and_stops_where_a_gate_would_stand_open() {
    for sql in BOTH {
        let project = relay(sql);
        for time in ["the first one", "one more", "with nothing new"] {
            deploy(&project).ok();
            assert_eq!((project.applied().len(), project.ledger().len()), (3, 3), "{time}");
        }
        // One of its files was forgotten, or its name is misspelt.
        let lost = Project::new(sql, "lost slow", &[VIEW]);
        deploy(&lost).refused(&["no ClickHouse migration 0009_no_such_file", "main.rs, line "]);
        assert_eq!((lost.ledger(), lost.tables()), (Vec::new(), String::new()), "neither side has changed");
    }
}

/// A build without servers of its own should notice it, before a deployment does.
#[test]
#[ignore = "needs Docker"]
fn make_check_finds_what_would_stop_a_release() {
    let lost = Project::new(Sql::Sqlite, "lost", &[VIEW]);
    // The declared table has no file either, and both are said.
    lost.run("clickhouse make --check").refused(&["no ClickHouse migration 0009_no_such_file", "[missing-files]"]);
    // A gate may be written before its file.
    lost.run("clickhouse make").ok();
    let circle = "-- requires: cot:circle:m_0001_initial\nCREATE TABLE t (a UInt8) ENGINE = Memory;";
    let circle = Project::new(Sql::Sqlite, "circle", &[("0001_needs_circle", circle)]);
    circle
        .run("clickhouse make --check")
        .refused(&["cot:circle:m_0001_initial waits for the ClickHouse migration 0001_needs_circle, which waits for \
         cot:circle:m_0001_initial [circle]"]);
}

/// The ledger is in another database, so it would say that nothing is left to do.
#[test]
#[ignore = "needs Docker"]
fn a_database_that_was_made_anew_is_noticed() {
    let project = Project::new(Sql::Sqlite, "shop", &[VIEW, ORDER_ID]);
    project.run("clickhouse apply --with-cot --yes").ok();
    let database = &project.database;
    project.clickhouse.sql("default", &format!("DROP DATABASE {database} SYNC"));
    project.clickhouse.sql("default", &format!("CREATE DATABASE {database}"));
    let status = project.run("clickhouse status");
    assert!(
        status.code == 0 && status.err.contains("Warning: ") && status.err.contains("[database-emptied]"),
        "{status:?}"
    );
    let check = project.run("clickhouse check --json");
    let found =
        check.json()["findings"].as_array().unwrap().iter().any(|f| f["check"] == "migrations/database-emptied");
    assert!(check.code != 0 && found, "{check:?}");
    let mut settle = Vec::new();
    for flags in ["", "--with-cot"] {
        let run = project.run(&format!("clickhouse apply {flags} --yes"));
        settle = commands(&run);
        run.refused(&["2 migrations are applied to the database", "[database-emptied]"]);
        let plan = project.run(&format!("clickhouse plan {flags} --json"));
        assert_eq!((plan.code, rules(&plan.json())), (65, vec!["database-emptied"]), "{plan:?}");
    }
    assert_eq!(settle, ["clickhouse settle 0002_order_id --not-run", "clickhouse settle 0001_view --not-run"]);
    for command in &settle {
        project.run(command).ok();
    }
    project.run("clickhouse apply --with-cot --yes").ok();
    assert_eq!(project.tables(), "view");

    // An empty database is right if nothing should be there.
    project.file("0003_gone", "DROP TABLE view;");
    project.run(&format!("clickhouse apply --yes --confirm {}", project.database)).ok();
    assert_eq!(project.tables(), "");
    assert_eq!(project.run("clickhouse apply --with-cot --yes").ok(), "Nothing to do.\n");
    let status = project.run("clickhouse status");
    assert!(status.code == 0 && status.err.is_empty(), "{status:?}");
}
