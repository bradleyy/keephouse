//! Each side waits for what it needs from the other.

use std::process::{Command, Stdio};

use serde_json::{Value, json};
use test_docker::{Done, end, wait_until_it_says};

use crate::project::{BOTH, ORDER_ID, Project, Sql, VIEW, commands};

#[test]
#[ignore = "needs Docker"]
fn a_release_goes_from_one_side_to_the_other() {
    for sql in BOTH {
        let project = Project::new(sql, &["shop"], &[VIEW, ORDER_ID]);
        project.run("dbmigrate apply 0001_initial").ok();

        // Twice, because the second one finds what the first one has left behind.
        for _ in 0..2 {
            let run = project.run("dbmigrate apply");
            assert_eq!(run.code, 1, "{run:?}");
            assert!(run.err.contains("this needs the ClickHouse migration 0001_view first"), "{run:?}");
            assert_eq!(commands(&run), ["clickhouse apply 0001_view", "dbmigrate apply"], "{run:?}");
            assert_eq!(project.ledger(), ["shop:0001_initial", "shop:0002_report failed"]);
        }
        let run = project.run("clickhouse apply --yes --json");
        assert_eq!((run.code, run.ran()), (0, vec![VIEW.0.to_owned(), ORDER_ID.0.to_owned()]), "{run:?}");
        let events = run.events();
        assert_eq!(events[0], json!({"event": "started", "format": 1, "direction": "up", "migrations": 2}));
        assert_eq!(run.last(), json!({"event": "finished", "migrations": [VIEW.0, ORDER_ID.0]}));
        let ends = events.iter().filter(|e| ["started", "finished", "failed"].iter().any(|name| e["event"] == *name));
        assert_eq!(ends.count(), 2, "one start and one end: {run:?}");
        project.run("dbmigrate apply").ok();
        assert_eq!(project.ledger(), ["shop:0001_initial", "shop:0002_report"]);

        assert_eq!(project.run("clickhouse apply --yes").ok(), "Nothing to do.\n");
        assert_eq!(project.run("clickhouse check").ok(), "No problems found.\n");
        assert_eq!(project.run("dbmigrate check").ok(), "No issues found.\n");
    }
}

#[test]
#[ignore = "needs Docker"]
fn clickhouse_waits_for_rustango() {
    for sql in BOTH {
        let project = Project::new(sql, &["shop"], &[VIEW, ORDER_ID]);
        for command in ["plan", "apply --yes"] {
            let run = project.run(&format!("clickhouse {command}"));
            run.refused(&[
                "0002_order_id requires rustango:shop:0001_initial, which is not applied [waits-for-outside]",
            ]);
        }
        let plan = project.run("clickhouse plan --json");
        assert_eq!((plan.code, plan.json()["refusals"][0]["rule"].as_str()), (65, Some("waits-for-outside")));
        assert_eq!(project.tables(), "", "a plan changes nothing");

        // What does not wait can go first.
        project.run("clickhouse apply 0001_view --yes").ok();
        assert_eq!(project.applied(), ["0001_view"]);
        // The very command that the refusal names.
        let commands = commands(&project.run("clickhouse plan"));
        assert_eq!(commands, ["dbmigrate apply shop:0001_initial"]);
        project.run(&commands[0]).ok();
        assert_eq!(project.ledger(), ["shop:0001_initial"]);
        project.run("clickhouse apply --yes").ok();
        assert_eq!(project.applied(), ["0001_view", "0002_order_id"]);
    }
}

/// Each side waits for the other more than once. Whoever only does what the messages say gets to the end.
#[test]
#[ignore = "needs Docker"]
fn a_release_that_goes_back_and_forth_ends_if_one_does_what_the_messages_say() {
    let after = |name: &str| {
        format!("-- requires: rustango:relay:{name}\nCREATE TABLE t{name} (a UInt8) ENGINE = MergeTree ORDER BY a;")
    };
    for (sql, first) in [(Sql::Sqlite, "dbmigrate apply"), (Sql::Postgres, "clickhouse apply")] {
        let files = [VIEW, ("0002_after_moved", &after("0002_moved")), ("0003_after_done", &after("0003_done"))];
        let project = Project::new(sql, &["relay"], &files);
        project.run("dbmigrate apply 0001_initial").ok();
        let run = |command: &str| {
            let flags = if command.starts_with("clickhouse apply") { " --yes" } else { "" };
            project.run(&format!("{command}{flags}"))
        };
        let (mut next, mut ran) = (vec![first.to_owned()], Vec::new());
        while !next.is_empty() {
            let command = next.remove(0);
            let done = run(&command);
            ran.push(command);
            assert!(ran.len() < 12, "it goes in circles: {ran:#?}\n{done:?}");
            if done.code != 0 {
                next = commands(&done);
                assert!(!next.is_empty(), "nobody says how to go on: {done:?}");
            }
        }
        for command in ["dbmigrate apply", "clickhouse apply"] {
            run(command).ok();
        }
        assert_eq!(project.ledger(), ["relay:0001_initial", "relay:0002_moved", "relay:0003_done"], "{ran:?}");
        assert_eq!(project.applied().len(), 3, "{ran:?}");
        assert_eq!(project.run("clickhouse check").ok(), "No problems found.\n");
    }
}

/// The plan was fine, and rustango has gone back until the lock was free.
#[test]
#[ignore = "needs Docker"]
fn a_refusal_after_the_wait_for_the_lock_says_as_much_as_one_before_it() {
    let project = Project::new(Sql::Postgres, &["shop"], &[VIEW, ORDER_ID]);
    project.run("dbmigrate apply 0001_initial").ok();
    project.run("clickhouse apply 0001_view --yes").ok();
    project.lock_as("another", None);
    let mut run = project.start("clickhouse apply --yes");
    wait_until_it_says(run.stdout.as_mut().unwrap(), "Waiting for another");
    project.run("dbmigrate down 1 --accept-data-loss").ok();
    project.unlock();
    let run = end(run);
    assert_eq!(commands(&run), ["dbmigrate apply shop:0001_initial"], "{run:?}");
    run.refused(&["0002_order_id requires rustango:shop:0001_initial, which is not applied [waits-for-outside]"]);
    assert_eq!(project.applied(), ["0001_view"]);
}

/// So a test database needs no ClickHouse, and neither does the first deployment.
#[test]
#[ignore = "needs Docker"]
fn a_new_database_goes_past_the_gate() {
    for sql in BOTH {
        let project = Project::new(sql, &["shop"], &[VIEW, ORDER_ID]);
        project.configure("urls = [\"http://127.0.0.1:1\"]");
        project.run("dbmigrate apply").ok();
        assert_eq!(project.ledger(), ["shop:0001_initial", "shop:0002_report"]);
        project.configure(&format!("urls = [\"{}\"]", project.clickhouse.url()));
        project.run("clickhouse apply 0001_view --yes").ok();
        assert_eq!(project.run("clickhouse check --json").json()["unchecked"], json!([]));
        project.run("clickhouse apply --yes").ok();
        assert_eq!(project.run("clickhouse check").ok(), "No problems found.\n");
        // The ledger does not hold the gate then, and the migration needs the file all the same.
        project.run(&project.down("0001_view")).refused(&["shop:0002_report is applied and needs 0001_view"]);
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
    let refused = |apps: &[&str], name: &str, requires: &str| {
        let project = Project::new(Sql::Sqlite, apps, &[(name, &format!("-- requires: {requires}\n{TABLE}"))]);
        let run = project.run("clickhouse plan --json");
        assert_eq!(run.code, 65, "{run:?}");
        assert!(run.err.contains("Error: refused: "), "{run:?}");
        let plan = run.json();
        assert_eq!(plan["migrations"][0]["id"], name, "{plan}");
        assert_eq!(project.run("clickhouse apply --yes").code, 65);
        assert_eq!(project.tables(), "");
        rules(&plan).join(" ")
    };
    assert_eq!(refused(&["plain"], "0001_a", "0009_nothing"), "missing-requirement");
    assert_eq!(refused(&["plain"], "0001_a", "rustango:plain:0001_initial"), "waits-for-outside");
    assert_eq!(refused(&["circle"], "0002_after_circle", "rustango:circle:0009"), "missing-requirement");
    let circle = refused(&["circle"], "0002_after_circle", "rustango:circle:0001_initial");
    assert_eq!(circle, "waits-for-outside circle");
}

#[test]
#[ignore = "needs Docker"]
fn a_name_that_nobody_has_is_refused_by_every_verb() {
    let file = ("0001_view", "-- requires: rustango:shop:0009_x\nCREATE TABLE t (a UInt8) ENGINE = Memory;");
    let project = Project::new(Sql::Sqlite, &["shop"], &[file]);
    for verb in ["plan", "apply --yes", "status", "check", "make", "repair", "settle 0001_view --done"] {
        project.run(&format!("clickhouse {verb}")).refused(&[
            "this project has no migration rustango:shop:0009_x",
            "There are rustango:shop:0001_initial, rustango:shop:0002_report",
        ]);
    }
    let project = Project::new(Sql::Sqlite, &["lost"], &[VIEW]);
    // `make --check` is what a build runs, and a gate can only be right once its file is there.
    for verb in ["apply --yes", "down 0001_view --yes", "status", "check", "make --check"] {
        let run = project.run(&format!("clickhouse {verb}"));
        run.refused(&["tests/project/src/main.rs, line ", "there is no ClickHouse migration 0009_no_such_file"]);
    }
    assert_eq!(rules(&project.run("clickhouse plan --json").json()), ["missing-requirement"]);
    // It may be that `make` writes the file.
    project.run("clickhouse make").ok();
}

/// Without its operation the gate would stand open, and nobody would know.
#[test]
#[ignore = "needs Docker"]
fn a_gate_that_is_not_in_the_file_is_refused_with_what_to_paste() {
    let project = Project::new(Sql::Sqlite, &["shop", "unpasted"], &[VIEW]);
    project.run("dbmigrate apply shop:0001_initial").ok();
    // A build finds it too, and the first command of a deployment.
    for verb in ["make --check", "status"] {
        project.run(&format!("clickhouse {verb}")).refused(&["[gate-not-in-file]"]);
    }
    let error = project.run("clickhouse apply --yes").refused(&["[gate-not-in-file]", "0001_initial.json: {"]);
    let operation: Value = serde_json::from_str(error.split("0001_initial.json: ").nth(1).unwrap().trim()).unwrap();
    let file = "unpasted/migrations/0001_initial.json";
    // What stands above it would run before rustango asks.
    project.edit(file, |file| file["operations"].as_array_mut().unwrap().push(operation));
    for verb in ["make --check", "plan"] {
        let says = "Move that operation to the top of the operations of ";
        project.run(&format!("clickhouse {verb}")).refused(&["[gate-not-in-file]", says]);
    }
    project.edit(file, |file| file["operations"].as_array_mut().unwrap().rotate_right(1));
    // It works now, and rustango takes it.
    let run = project.run("dbmigrate apply unpasted:0001_initial");
    assert!(run.code == 1 && run.err.contains("this needs the ClickHouse migration 0001_view first"), "{run:?}");
    project.run("clickhouse apply --yes").ok();
    project.run("dbmigrate apply unpasted:0001_initial").ok();
}

/// The command that the README has for every release, with the test project as `manage`.
fn deploy(project: &Project) -> Done {
    let readme = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/../../README.md")).unwrap();
    let line = readme.lines().find(|line| line.contains("&& manage dbmigrate apply")).unwrap();
    let program = project.command("");
    let mut shell = Command::new("sh");
    shell.arg("-c").arg(format!("manage() {{ '{}' \"$@\"; }}\n{line}", program.get_program().display()));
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
        let project = Project::new(sql, &["shop"], &[VIEW, ORDER_ID]);
        deploy(&project).ok();
        assert_eq!((project.applied().len(), project.ledger().len()), (2, 2), "the first one");
        deploy(&project).ok();

        let project = Project::new(sql, &["shop"], &[VIEW, ORDER_ID]);
        project.run("dbmigrate apply 0001_initial").ok();
        deploy(&project).ok();
        assert_eq!((project.applied().len(), project.ledger().len()), (2, 2), "one with a gate");
        assert_eq!(project.run("clickhouse check").ok(), "No problems found.\n");

        let project = Project::new(sql, &["unpasted"], &[VIEW]);
        deploy(&project).refused(&["[gate-not-in-file]"]);
        assert_eq!((project.ledger(), project.tables()), (Vec::new(), String::new()));
    }
}

/// The program can keep the migrations of rustango anywhere, and rustango does not tell a command where.
#[test]
#[ignore = "needs Docker"]
fn migrations_in_another_folder_are_found_if_the_settings_say_where() {
    let mut project = Project::new(Sql::Sqlite, &["unpasted"], &[VIEW]);
    project.rename("unpasted", "db/unpasted");
    std::fs::create_dir(project.folder.path().join("db/migrations")).unwrap();
    project.env.push(("MIGRATIONS", "db/migrations".into()));
    let run = project.run("clickhouse plan");
    assert!(run.out.contains("Warning: there are no migrations of rustango in `migrations`"), "{run:?}");
    assert!(run.out.contains("`rustango_migrations` in config/clickhouse.toml"), "{run:?}");
    assert!(!run.err.contains("[gate-not-in-file]"), "nobody has seen the file: {run:?}");

    let url = project.clickhouse.url();
    project.configure(&format!("urls = [\"{url}\"]\nrustango_migrations = \"db/migrations\""));
    let error = project.run("clickhouse plan").refused(&["[gate-not-in-file]", "db/unpasted/migrations/0001_initial"]);
    assert!(!error.contains("there are no migrations of rustango"), "{error}");
}

/// ClickHouse waits for a migration of rustango that has no gate, but comes after one that has.
#[test]
#[ignore = "needs Docker"]
fn a_circle_through_the_order_of_rustango_is_refused() {
    let file = ("0001_view", "-- requires: rustango:fork:0003_merge\nCREATE TABLE view (a UInt8) ENGINE = Memory;");
    let project = Project::new(Sql::Sqlite, &["fork"], &[file]);
    let run = project.run("clickhouse plan --json");
    assert_eq!(rules(&run.json()), ["waits-for-outside", "circle"], "{run:?}");
    run.refused(&["rustango:fork:0002_right waits for the ClickHouse migration 0001_view, which waits for \
                   rustango:fork:0003_merge, which runs after rustango:fork:0002_right [circle]"]);
}

/// To take it for empty would let `down` drop what an applied migration needs.
#[test]
#[ignore = "needs Docker"]
fn a_ledger_that_cannot_be_read_is_an_error() {
    for sql in BOTH {
        let project = Project::new(sql, &["shop"], &[VIEW]);
        project.run("clickhouse apply --yes").ok();
        project.file(ORDER_ID.0, ORDER_ID.1);
        project.change_sql(&["CREATE TABLE __rustango_migrations_v2 (x INTEGER)"]);
        for command in ["clickhouse plan", "clickhouse apply --yes", &project.down("0001_view")] {
            let run = project.run(command);
            assert_eq!(run.code, 1, "{run:?}");
            assert!(run.err.contains("cannot read rustango's table __rustango_migrations_v2"), "{run:?}");
        }
        let run = project.run("clickhouse check");
        assert_eq!(run.code, 1, "{run:?}");
        assert!(run.out.contains("not checked: what the two databases need of each other"), "{run:?}");
        assert_eq!(project.tables(), "view");
    }
}

/// Deployments run this command only, so nobody else would say it.
#[test]
#[ignore = "needs Docker"]
fn a_run_says_what_the_plan_warns_about_and_says_it_once() {
    const MISSING: &str = "0002_order_id is in the ledger, but there is no such file";
    const UNUSED: &str = "this project has no migrations of an app circle";
    let project = Project::new(Sql::Sqlite, &["shop"], &[VIEW, ORDER_ID]);
    project.run("dbmigrate apply").ok();
    project.run("clickhouse apply --yes").ok();
    std::fs::remove_file(project.folder.path().join("clickhouse/0002_order_id.sql")).unwrap();
    let count = || {
        let events = project.run("clickhouse apply --yes --json").events();
        let warnings: Vec<&str> =
            events.iter().filter(|e| e["event"] == "warning").map(|e| e["message"].as_str().unwrap()).collect();
        [MISSING, UNUSED].map(|text| warnings.iter().filter(|warning| warning.contains(text)).count())
    };
    let count_text = || {
        let run = project.run("clickhouse apply --yes");
        [MISSING, UNUSED].map(|text| format!("{}{}", run.out, run.err).matches(text).count())
    };
    // Nothing to do.
    assert_eq!((count(), count_text()), ([1, 1], [1, 1]));
    project.file("0003_c", "CREATE TABLE c (a UInt8) ENGINE = MergeTree ORDER BY a;");
    assert_eq!(count(), [1, 1]);
    project.file("0004_d", "CREATE TABLE d (a UInt8) ENGINE = MergeTree ORDER BY a;");
    assert_eq!(count_text(), [1, 1]);
    assert_eq!(project.tables(), "c d view");
}
