//! rustango waits for ClickHouse, and the way back.

use std::net::TcpListener;
use std::time::{Duration, Instant};

use test_docker::{Done, Relay, end, wait_until_it_says};

use crate::project::{BOTH, ORDER_ID, Project, Sql, VIEW, commands};

/// A project that is older than its second migration, so that the gate counts.
fn older(sql: Sql, files: &[(&str, &str)]) -> Project {
    let project = Project::new(sql, &["shop"], files);
    project.run("dbmigrate apply 0001_initial").ok();
    project
}

#[track_caller]
fn shut(project: &Project) -> Done {
    let run = project.run("dbmigrate apply");
    assert_eq!(run.code, 1, "{run:?}");
    assert!(run.err.contains("data step in `shop:0002_report`: this needs the ClickHouse migration 0001_view first"));
    assert_eq!(project.ledger(), ["shop:0001_initial", "shop:0002_report failed"]);
    run
}

#[test]
#[ignore = "needs Docker"]
fn the_gate_needs_the_ledger_and_not_the_files() {
    let project = older(Sql::Sqlite, &[VIEW]);
    project.run("clickhouse apply --yes").ok();
    std::fs::remove_dir_all(project.folder.path().join("clickhouse")).unwrap();
    project.run("dbmigrate apply").ok();
    assert_eq!(project.ledger(), ["shop:0001_initial", "shop:0002_report"]);
}

#[test]
#[ignore = "needs Docker"]
fn a_migration_that_stopped_half_way_does_not_open_the_gate() {
    let start =
        "CREATE TABLE view (id UInt64) ENGINE = MergeTree ORDER BY id;\nCREATE TABLE more (a UInt8) ENGINE = MergeTree";
    let project = older(Sql::Sqlite, &[("0001_view", &format!("{start} ORDER BY nothing;"))]);
    let run = project.run("clickhouse apply --yes");
    assert_eq!((run.code, project.tables().as_str()), (75, "view"), "{run:?}");
    assert!(shut(&project).err.contains("0001_view is not applied"));
    project.file("0001_view", &format!("{start} ORDER BY a;"));
    project.run("clickhouse apply --yes").ok();
    project.run("dbmigrate apply").ok();
}

#[test]
#[ignore = "needs Docker"]
fn a_gate_that_cannot_ask_stays_shut_and_does_not_hang() {
    let project = older(Sql::Sqlite, &[VIEW]);
    project.configure("urls = [\"http://127.0.0.1:1\"]");
    let run = shut(&project);
    assert!(run.err.contains("cannot connect") && !run.err.contains("timed out"), "{run:?}");

    // It takes the connection and never answers.
    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    project.configure(&format!("urls = [\"http://{}\"]", silent.local_addr().unwrap()));
    let start = Instant::now();
    shut(&project);
    assert!(start.elapsed() < Duration::from_secs(90), "{:?}", start.elapsed());

    project.configure("urls = []");
    assert!(shut(&project).err.contains("config/clickhouse.toml has no urls"));
    std::fs::remove_file(project.folder.path().join("config/clickhouse.toml")).unwrap();
    assert!(shut(&project).err.contains("config/clickhouse.toml is missing"));
}

/// Each single question is answered in time, and there are many.
#[test]
#[ignore = "needs Docker"]
fn the_time_limit_is_for_all_questions_together() {
    let project = older(Sql::Sqlite, &[VIEW]);
    project.run("clickhouse apply --yes").ok();
    let relay = |seconds| Relay::new(project.clickhouse.url(), Duration::from_secs(seconds)).url;
    project.configure(&format!("urls = [\"{}\"]", relay(12)));
    let run = shut(&project);
    assert!(run.err.contains("timed out after 30s waiting for ClickHouse"), "{run:?}");
    project.configure(&format!("urls = [\"{}\"]", relay(0)));
    project.run("dbmigrate apply").ok();
}

#[test]
#[ignore = "needs Docker"]
fn the_way_back_goes_through_both_and_check_finds_what_is_missing() {
    for sql in BOTH {
        let project = older(sql, &[VIEW, ORDER_ID]);
        project.run("clickhouse apply --yes").ok();
        project.run("dbmigrate apply").ok();

        let error = project
            .run(&project.down("0001_view"))
            .refused(&["rustango:shop:0002_report is applied and needs 0001_view [needed-by-rustango]"]);
        assert_eq!(project.applied().len(), 2);
        // Nothing of rustango needs this one.
        project.run(&project.down("0002_order_id")).ok();

        // rustango goes back without ClickHouse, with the very command that the refusal names.
        let command = error.split('`').nth(1).unwrap().trim_start_matches("manage ");
        assert_eq!(command, "dbmigrate down --to shop:0001_initial");
        project.configure("urls = [\"http://127.0.0.1:1\"]");
        project.run(&format!("{command} --accept-data-loss")).ok();
        assert_eq!(project.ledger(), ["shop:0001_initial"]);
        project.configure(&format!("urls = [\"{}\"]", project.clickhouse.url()));
        project.run(&project.down("0001_view")).ok();
        assert_eq!(project.tables(), "");

        project.run("clickhouse apply --yes").ok();
        project.run("dbmigrate apply").ok();
        // Behind the back of `clickhouse down`.
        project.run("clickhouse settle 0001_view --not-run").ok();
        let run = project.run("clickhouse check");
        assert_eq!(run.code, 65, "as rustango's own check does it: {run:?}");
        let says = "critical: rustango:shop:0002_report: rustango:shop:0002_report is applied, and 0001_view, which it \
                    needs, is not";
        assert!(run.out.contains(says) && run.err.contains("found"), "{run:?}");
        project.run("clickhouse settle 0001_view --done").ok();
        // And behind that of ours.
        project.run("dbmigrate down 2 --accept-data-loss").ok();
        let run = project.run("clickhouse check");
        assert_eq!(run.code, 65, "{run:?}");
        assert!(run.out.contains("0002_order_id is applied, and rustango:shop:0001_initial, which it needs, is not"));
    }
}

/// One whose gate was shut has done nothing, although rustango's ledger has it.
#[test]
#[ignore = "needs Docker"]
fn a_migration_that_did_not_pass_its_gate_keeps_nothing() {
    for sql in BOTH {
        let project = older(sql, &[VIEW]);
        shut(&project);
        project.run("clickhouse apply --yes").ok();
        assert_eq!(project.ledger(), ["shop:0001_initial", "shop:0002_report failed"]);
        project.run(&project.down("0001_view")).ok();
        assert_eq!(project.tables(), "");
    }
}

/// What rustango has done between the plan and the lock counts.
#[test]
#[ignore = "needs Docker"]
fn down_looks_at_rustango_again_once_it_has_the_lock() {
    for sql in BOTH {
        let project = older(sql, &[VIEW]);
        project.run("clickhouse apply --yes").ok();
        // A gate can only open beside a run that says that it takes nothing back.
        project.lock_as("rustango apply, process 1", Some("up"));
        let mut down = project.start(&project.down("0001_view"));
        wait_until_it_says(down.stdout.as_mut().unwrap(), "Waiting for rustango apply");
        project.run("dbmigrate apply").ok();
        project.unlock();
        let run = end(down);
        run.refused(&["rustango:shop:0002_report is applied and needs 0001_view"]);
        assert_eq!(project.tables(), "view");
        assert_eq!(project.run("clickhouse check").ok(), "No problems found.\n");
    }
}

/// The other way round: `down` has looked already, and has not come to the file yet that the gate is about.
#[test]
#[ignore = "needs Docker"]
fn a_gate_does_not_open_while_its_file_may_be_taken_back() {
    let slow = "CREATE TABLE more (a UInt8) ENGINE = MergeTree ORDER BY a;\n-- down\n\
                INSERT INTO more SELECT sleepEachRow(1) FROM numbers(12) SETTINGS max_block_size = 1, max_threads = 1;\n\
                DROP TABLE more;";
    for sql in BOTH {
        let project = older(sql, &[VIEW, ("0002_more", slow)]);
        project.run("clickhouse apply --yes").ok();
        let mut down = project.start(&format!("{} --json", project.down("0001_view")));
        wait_until_it_says(down.stdout.as_mut().unwrap(), "step-started");
        let run = shut(&project);
        assert!(
            run.err.contains("a run from rustango down, process ") && run.err.contains("may take it back"),
            "{run:?}"
        );
        assert_eq!(commands(&run), ["dbmigrate apply"], "{run:?}");
        assert_eq!(project.tables(), "more view", "it has not come to the view yet");
        assert_eq!(end(down).code, 0);
        assert_eq!(project.tables(), "");
        assert_eq!(project.ledger(), ["shop:0001_initial", "shop:0002_report failed"]);
        assert!(shut(&project).err.contains("0001_view is not applied"));
        project.run("clickhouse apply --yes").ok();
        project.run("dbmigrate apply").ok();
    }
}

/// Deployments at the same time are no reason to stop, and one that was killed holds nobody up for ever. What counts is
/// what the run says, not how the program that does it is called.
#[test]
#[ignore = "needs Docker"]
fn the_gate_opens_beside_a_run_that_only_applies_and_after_one_that_is_dead() {
    let beside = |place: &str, direction, seconds| {
        let project = older(Sql::Sqlite, &[VIEW]);
        project.run("clickhouse apply --yes").ok();
        project.clickhouse.lock_as(&project.database, place, direction, seconds);
        project
    };
    // One that has nothing left of its time is dead.
    for (direction, seconds) in [(Some("up"), 120), (Some("down"), 0), (None, 0)] {
        beside("kh on a host", direction, seconds).run("dbmigrate apply").ok();
    }
    // An older version, or `settle`, says nothing.
    for direction in [Some("down"), None] {
        let run = shut(&beside("rustango apply, process 1", direction, 120));
        assert!(run.err.contains("a run from rustango apply, process 1 is at work"), "{direction:?} {run:?}");
        assert!(run.err.contains("Run `manage dbmigrate apply` again when that has ended"), "{run:?}");
    }
}

/// Whoever builds an image may forget the folder of an app. The ledger of rustango knows it all the same.
#[test]
#[ignore = "needs Docker"]
fn a_gate_counts_without_the_files_of_its_app() {
    for sql in BOTH {
        let project = older(sql, &[VIEW]);
        project.run("clickhouse apply --yes").ok();
        project.run("dbmigrate apply").ok();
        project.rename("shop", "elsewhere/shop");
        // Another app is still there, so it does not look as if there were no migrations at all.
        project.rename("elsewhere/shop/migrations/0001_initial.json", "crm/migrations/0001_initial.json");
        project.edit("crm/migrations/0001_initial.json", |file| file["app"] = "crm".into());
        let run = project.run(&project.down("0001_view"));
        assert!(run.out.contains("no migrations of an app shop"), "{run:?}");
        assert!(run.out.contains("`rustango_migrations` in config/clickhouse.toml"), "{run:?}");
        run.refused(&["rustango:shop:0002_report is applied and needs 0001_view [needed-by-rustango]"]);
        assert_eq!(project.tables(), "view");
        project.run("clickhouse settle 0001_view --not-run").ok();
        let run = project.run("clickhouse check");
        assert!(run.code == 65 && run.out.contains("critical: rustango:shop:0002_report"), "{run:?}");
    }
}

/// `down --to` takes back what descends from the migration that it names.
#[test]
#[ignore = "needs Docker"]
fn the_way_back_is_right_where_migrations_branch() {
    for sql in BOTH {
        let project = Project::new(sql, &["fork"], &[VIEW]);
        project.run("dbmigrate apply 0001_initial").ok();
        project.run("clickhouse apply --yes").ok();
        project.run("dbmigrate apply").ok();
        let run = project.run(&project.down("0001_view"));
        assert_eq!(commands(&run), ["dbmigrate down --to fork:0001_initial"], "{run:?}");
        project.run(&format!("{} --accept-data-loss", commands(&run)[0])).ok();
        project.run(&project.down("0001_view")).ok();
        assert_eq!(project.tables(), "");
    }
}

/// `dbmigrate squash` puts one file into the place of many. A database that is older only notes it, and a new one runs it.
#[test]
#[ignore = "needs Docker"]
fn after_a_squash_the_old_names_and_the_gate_still_count() {
    for (sql, prunes) in [(Sql::Sqlite, false), (Sql::Postgres, true)] {
        let mut project = older(sql, &[VIEW, ORDER_ID]);
        project.run("clickhouse apply --yes").ok();
        project.run("dbmigrate apply").ok();
        project.run("dbmigrate squash shop 0001_initial..0002_report").ok();
        project.run("dbmigrate apply").ok();
        assert_eq!(project.ledger(), ["shop:0001_initial", "shop:0002_report", "shop:0002_squash"]);
        if prunes {
            project.run("dbmigrate squash --prune 0002_squash --app shop").ok();
        }
        assert!(project.run("clickhouse apply --yes").ok().ends_with("Nothing to do.\n"));
        assert_eq!(project.run("clickhouse check").ok(), "No problems found.\n");
        let run = project.run(&project.down("0001_view"));
        assert_eq!(commands(&run), ["dbmigrate down --to shop:0001_initial"], "{run:?}");
        if !prunes {
            project.run(&format!("{} --accept-data-loss", commands(&run)[0])).ok();
            project.run(&project.down("0001_view")).ok();
            project.run("clickhouse apply --yes").ok();
        }

        // A new database runs the squash, and its ledger has no other row.
        project.sql = crate::project::sqlite(project.folder.path(), "new");
        project.run("dbmigrate apply").ok();
        assert_eq!(project.ledger(), ["shop:0002_squash"]);
        project.run(&project.down("0001_view")).refused(&[
            "rustango:shop:0002_report is applied, as a part of 0002_squash, and needs 0001_view",
            "Undo this one with a new ClickHouse migration",
        ]);
        assert_eq!(project.run("clickhouse check").ok(), "No problems found.\n");
    }
}

/// PostgreSQL says "does not exist" of a table that this user only cannot see.
#[test]
#[ignore = "needs Docker"]
fn a_ledger_that_this_user_does_not_see_is_no_empty_ledger() {
    let mut project = older(Sql::Postgres, &[VIEW, ORDER_ID]);
    project.run("clickhouse apply --yes").ok();
    project.run("dbmigrate apply").ok();
    let (role, own) = (format!("blind_{}", project.database), project.sql.clone());
    project.change_sql(&[&format!("CREATE ROLE {role} LOGIN"), "REVOKE USAGE ON SCHEMA public FROM PUBLIC"]);
    let check = |project: &Project, says: &str| {
        for command in ["clickhouse plan", "clickhouse apply --yes", &project.down("0001_view")] {
            let run = project.run(command);
            assert_eq!(run.code, 1, "{run:?}");
            assert!(run.err.contains("cannot read rustango's table") && run.err.contains(says), "{run:?}");
        }
        let run = project.run("clickhouse check");
        assert_eq!(run.code, 1, "{run:?}");
        assert!(run.out.contains("not checked: what the two databases need of each other"), "{run:?}");
        assert_eq!(project.tables(), "view");
    };
    project.sql = own.replace("postgres@", &format!("{role}@"));
    check(&project, "it is in the schema `public`, and this user may not use that. Give it USAGE on that schema");

    // The user has a schema now, and it is not the one with the ledger.
    let blind = std::mem::replace(&mut project.sql, own);
    project.change_sql(&[&format!("CREATE SCHEMA {role} AUTHORIZATION {role}")]);
    project.sql = blind;
    check(&project, "which only works with USAGE on it");
}

/// A database that was never used and one with a misspelt name look alike.
#[test]
#[ignore = "needs Docker"]
fn without_a_ledger_of_rustango_nothing_that_it_may_need_is_taken_back() {
    let mut project = older(Sql::Sqlite, &[VIEW, ORDER_ID]);
    project.run("clickhouse apply --yes").ok();
    project.run("dbmigrate apply").ok();
    project.sql = project.sql.replace("db.sqlite3", "wrong.sqlite3");
    let run = project.run("clickhouse check --json");
    let report = run.json();
    assert_eq!((run.code, report["findings"].as_array().unwrap().len()), (1, 0), "{report}");
    assert!(report["unchecked"][0]["reason"].as_str().unwrap().contains("no table __rustango_migrations_v2"));
    project.run(&project.down("0001_view")).refused(&["[no-rustango-ledger]", "--without-rustango"]);
    assert_eq!(project.tables(), "view");
    // No gate names this one.
    project.run(&project.down("0002_order_id")).ok();

    // Where rustango has really never run, somebody can say so. It does not help against what the ledger says.
    project.run(&format!("{} --without-rustango", project.down("0001_view"))).ok();
    assert_eq!(project.tables(), "");
    project.run("dbmigrate apply").ok();
    project.run("clickhouse apply --yes").ok();
    let run = project.run(&format!("{} --without-rustango", project.down("0001_view")));
    run.refused(&["[needed-by-rustango]"]);
    assert_eq!(project.tables(), "view");
}

/// Whoever deploys rustango has fewer rights on ClickHouse than whoever migrates it.
#[test]
#[ignore = "needs Docker"]
fn the_gate_needs_the_right_to_read_the_ledger_and_little_more() {
    let mut project = older(Sql::Sqlite, &[VIEW]);
    project.run("clickhouse apply --yes").ok();
    let user = format!("web_{}", project.database);
    project.ask(&format!("CREATE USER {user}"));
    project.env.push(("CLICKHOUSE_USER", user.clone()));
    assert!(shut(&project).err.contains("SELECT"), "it says what is missing");
    project.ask(&format!("GRANT SELECT ON keephouse.migrations TO {user}"));
    project.ask(&format!("GRANT SELECT ON system.* TO {user}"));
    project.run("dbmigrate apply").ok();
}

/// `runserver` migrates first, unless it is told to wait for somebody else who does.
#[test]
#[ignore = "needs Docker"]
fn a_server_does_not_start_before_its_gate_is_open_unless_it_waits() {
    let mut project = older(Sql::Sqlite, &[VIEW]);
    std::fs::create_dir(project.folder.path().join("migrations")).unwrap();
    project.env.push(("RUSTANGO_BIND", "127.0.0.1:0".into()));
    let mut server = project.start("runserver");
    // One that starts all the same would never end.
    for _ in 0..300 {
        if server.try_wait().unwrap().is_some() {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    let _ = server.kill();
    let run = end(server);
    assert!(run.code != 0 && run.err.contains("this needs the ClickHouse migration 0001_view first"), "{run:?}");

    project.env.push(("RUSTANGO__MIGRATE__BOOT", "wait".into()));
    let mut server = project.start("runserver");
    std::thread::sleep(Duration::from_secs(5));
    assert!(server.try_wait().unwrap().is_none(), "{:?}", end(server));
    server.kill().unwrap();
    server.wait().unwrap();
}
