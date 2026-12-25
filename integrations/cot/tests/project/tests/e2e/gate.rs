//! A server that starts before ClickHouse is ready, and the way back.

use std::net::TcpListener;
use std::time::Duration;

use serde_json::json;
use test_docker::{Done, Relay, end, wait_until_it_says};

use crate::project::{BOTH, ORDER_ID, Project, Sql, VIEW, commands};

#[track_caller]
fn refused(project: &Project) -> Done {
    match project.serve() {
        Ok(_) => panic!("it started"),
        Err(done) => {
            assert_eq!(done.code, 101, "{done:?}");
            done
        }
    }
}

#[test]
#[ignore = "needs Docker"]
fn a_server_does_not_start_before_clickhouse_is_ready() {
    for sql in BOTH {
        let project = Project::new(sql, "shop", &[VIEW, ORDER_ID]);
        // Twice, because the second start finds what the first one has left behind.
        for _ in 0..2 {
            let run = refused(&project);
            assert!(run.err.contains("this needs the ClickHouse migration 0001_view first"), "{run:?}");
            assert!(run.err.contains("clickhouse apply --with-cot"), "{run:?}");
            assert_eq!(project.ledger(), ["cot:shop:m_0001_initial"]);
        }
        // The files are not in its image, and it does not need them.
        std::fs::rename(project.folder.path().join("clickhouse"), project.folder.path().join("away")).unwrap();
        refused(&project);
        std::fs::rename(project.folder.path().join("away"), project.folder.path().join("clickhouse")).unwrap();
        project.run("clickhouse apply 0001_view --yes").ok();
        std::fs::remove_dir_all(project.folder.path().join("clickhouse")).unwrap();
        assert!(project.serve().is_ok());
        assert_eq!(project.ledger(), ["cot:shop:m_0001_initial", "cot:shop:m_0002_report"]);
    }
}

#[test]
#[ignore = "needs Docker"]
fn a_migration_that_stopped_half_way_does_not_open_the_gate() {
    let start =
        "CREATE TABLE view (id UInt64) ENGINE = MergeTree ORDER BY id;\nCREATE TABLE more (a UInt8) ENGINE = MergeTree";
    let project = Project::new(Sql::Sqlite, "shop", &[("0001_view", &format!("{start} ORDER BY nothing;"))]);
    let run = project.run("clickhouse apply --yes");
    assert_eq!((run.code, project.tables().as_str()), (75, "view"), "{run:?}");
    let run = refused(&project);
    assert!(run.err.contains("0001_view is not applied"), "{run:?}");
    project.file("0001_view", &format!("{start} ORDER BY a;"));
    project.run("clickhouse apply --yes").ok();
    assert!(project.serve().is_ok());
}

#[test]
#[ignore = "needs Docker"]
fn a_server_that_cannot_ask_does_not_start_and_does_not_hang() {
    let project = Project::new(Sql::Sqlite, "shop", &[VIEW, ORDER_ID]);
    project.configure("urls = [\"http://127.0.0.1:1\"]");
    let run = refused(&project);
    assert!(run.err.contains("this needs the ClickHouse migration 0001_view first"), "{run:?}");
    assert!(run.err.contains("cannot connect") && !run.err.contains("timed out"), "{run:?}");

    // It takes the connection and never answers.
    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    project.configure(&format!("urls = [\"http://{}\"]", silent.local_addr().unwrap()));
    let run = refused(&project);
    assert!(run.err.contains("this needs the ClickHouse migration 0001_view first"), "{run:?}");

    project.configure("urls = []");
    let run = refused(&project);
    assert!(run.err.contains("[clickhouse] has no urls"), "{run:?}");
}

/// Each single question is answered in time, and there are many.
#[test]
#[ignore = "needs Docker"]
fn the_time_limit_is_for_all_questions_together() {
    let project = Project::new(Sql::Sqlite, "shop", &[VIEW]);
    project.run("clickhouse apply --yes").ok();
    let relay = |seconds| Relay::new(project.clickhouse.url(), Duration::from_secs(seconds)).url;
    project.configure(&format!("urls = [\"{}\"]", relay(12)));
    let run = refused(&project);
    assert!(run.err.contains("timed out after 30s waiting for ClickHouse"), "{run:?}");
    project.configure(&format!("urls = [\"{}\"]", relay(0)));
    assert!(project.serve().is_ok(), "the relay itself works");
}

#[test]
#[ignore = "needs Docker"]
fn a_project_without_the_middleware_is_told_so() {
    let mut project = Project::new(Sql::Sqlite, "shop", &[VIEW]);
    project.env.push(("NO_MIDDLEWARE", "1".into()));
    let run = refused(&project);
    assert!(run.err.contains("Add ClickHouseMiddleware to the project's middlewares"), "{run:?}");
}

#[test]
#[ignore = "needs Docker"]
fn the_sql_database_is_untouched_when_clickhouse_is_away() {
    let project = Project::new(Sql::Postgres, "shop", &[VIEW, ORDER_ID]);
    project.configure("urls = [\"http://127.0.0.1:1\"]");
    let run = project.run("clickhouse apply --with-cot --yes");
    assert_eq!(run.code, 1, "{run:?}");
    assert_eq!(project.ledger(), Vec::<String>::new());
}

/// Cot says it on its pages in debug mode only, and nothing at all to whoever looks at the server's output.
#[test]
#[ignore = "needs Docker"]
fn a_server_with_an_unusable_section_says_so_when_it_starts() {
    let project = Project::new(Sql::Sqlite, "", &[]);
    for (section, says) in [
        ("urls = []", "[clickhouse] has no urls"),
        ("urls = [\"127.0.0.1:8123\"]", "address"),
        ("urls = [\"http://127.0.0.1:8123/?user=u&password=hunter2\"]", "address that holds a user or password"),
        ("urls = [\"http://127.0.0.1:8123/?user=u\"]", "address goes on after the port"),
    ] {
        project.configure(section);
        let server = project.serve().unwrap_or_else(|done| panic!("{done:?}"));
        assert!(server.get().contains(" 500 "), "{}", server.get());
        let run = server.stop();
        assert!(run.err.contains("error: ") && run.err.contains(says) && !run.err.contains("hunter2"), "{run:?}");
    }
}

#[test]
#[ignore = "needs Docker"]
fn the_way_back_goes_through_both_and_check_finds_what_is_missing() {
    for sql in BOTH {
        let project = Project::new(sql, "shop", &[VIEW, ORDER_ID]);
        project.run("clickhouse apply --with-cot --yes").ok();
        assert_eq!(project.run("clickhouse check").ok(), "No problems found.\n");

        let run = project.run(&project.down("0001_view"));
        assert_eq!(run.code, 65, "{run:?}");
        assert!(run.err.contains("cot:shop:m_0002_report is applied and needs 0001_view [needed-by-cot]"), "{run:?}");
        assert_eq!(project.applied().len(), 2);
        // Nothing of Cot needs this one.
        project.run(&project.down("0002_order_id")).ok();

        // Cot goes back without ClickHouse, with the very command that the refusal names.
        let command = run.err.split('`').nth(1).unwrap();
        assert!(command.starts_with("migration rollback "), "{run:?}");
        project.configure("urls = [\"http://127.0.0.1:1\"]");
        let run = project.run(command);
        assert_eq!(run.code, 0, "{run:?}");
        assert_eq!(project.ledger(), ["cot:shop:m_0001_initial"]);
        project.configure(&format!("urls = [\"{}\"]", project.clickhouse.url()));
        project.run(&project.down("0001_view")).ok();
        assert_eq!(project.tables(), "");

        project.run("clickhouse apply --with-cot --yes").ok();
        // Behind the back of `clickhouse down`, and of Cot.
        project.run("clickhouse settle 0001_view --not-run").ok();
        let run = project.run("migration rollback zero --app shop");
        assert_eq!((run.code, project.ledger()), (0, vec![]), "{run:?}");
        let run = project.run("clickhouse check");
        assert_eq!(run.code, 2, "{run:?}");
        assert!(run.out.contains("0002_order_id is applied, and cot:shop:m_0001_initial, which it needs, is not"));
    }
}

/// What Cot has done between the plan and the lock counts.
#[test]
#[ignore = "needs Docker"]
fn down_looks_at_cot_again_once_it_has_the_lock() {
    for sql in BOTH {
        let mut project = Project::new(sql, "late", &[VIEW]);
        project.wait_for_us();
        let deployment = project.in_the_middle();
        let mut down = project.command(&project.down("0001_view")).spawn().unwrap();
        wait_until_it_says(down.stdout.as_mut().unwrap(), "Waiting for cot");
        assert_eq!(project.ledger(), Vec::<String>::new());
        project.go_on();
        let run = end(down);
        assert_eq!(run.code, 65, "{run:?}");
        assert!(run.err.contains("cot:late:m_0001_initial is applied and needs 0001_view"), "{run:?}");
        assert_eq!(project.tables(), "view");
        assert_eq!(end(deployment).code, 0);
        assert_eq!(project.run("clickhouse check").ok(), "No problems found.\n");
    }
}

const DOWN_SLOWLY: &str = "CREATE TABLE more (a UInt8) ENGINE = MergeTree ORDER BY a;\n-- down\n\
                           INSERT INTO more SELECT sleepEachRow(1) FROM numbers(15) \
                           SETTINGS max_block_size = 1, max_threads = 1;\nDROP TABLE more;";

/// The other way round: `down` has looked already, and has not come to the file yet that the gate is about.
#[test]
#[ignore = "needs Docker"]
fn a_gate_does_not_open_while_its_file_may_be_taken_back() {
    for sql in BOTH {
        let project = Project::new(sql, "shop", &[VIEW, ("0002_more", DOWN_SLOWLY)]);
        // So Cot has a ledger, and nothing in it that needs the view.
        refused(&project);
        project.run("clickhouse apply --yes").ok();
        let mut down = project.command(&format!("{} --json", project.down("0001_view"))).spawn().unwrap();
        wait_until_it_says(down.stdout.as_mut().unwrap(), "step-started");
        let run = refused(&project);
        assert!(run.err.contains("a run from cot down, process ") && run.err.contains("may take it back"), "{run:?}");
        assert_eq!(project.tables(), "more view", "it has not come to the view yet");
        assert_eq!(end(down).code, 0);
        assert_eq!((project.ledger(), project.tables()), (vec!["cot:shop:m_0001_initial".into()], String::new()));
        assert!(refused(&project).err.contains("0001_view is not applied"));
        project.run("clickhouse apply --with-cot --yes").ok();
        assert!(project.serve().is_ok());
    }
}

/// Deployments at the same time are no reason to stop, and one that was killed holds nobody up for ever. What counts is
/// what the run says, not how the program that does it is called.
#[test]
#[ignore = "needs Docker"]
fn the_gate_opens_beside_a_run_that_only_applies_and_after_one_that_is_dead() {
    let beside = |place: &str, direction, seconds| {
        let project = Project::new(Sql::Sqlite, "shop", &[VIEW]);
        project.run("clickhouse apply --yes").ok();
        project.clickhouse.lock_as(&project.database, place, direction, seconds);
        project
    };
    // One that has nothing left of its time is dead.
    for (direction, seconds) in [(Some("up"), 120), (Some("down"), 0), (None, 0)] {
        if let Err(run) = beside("kh on a host", direction, seconds).serve() {
            panic!("{direction:?} {seconds}: {run:?}");
        }
    }
    // An older version, or `settle`, says nothing.
    for direction in [Some("down"), None] {
        let run = refused(&beside("cot apply, process 1", direction, 120));
        assert!(run.err.contains("a run from cot apply, process 1 is at work on ClickHouse"), "{direction:?} {run:?}");
        assert!(run.err.contains("Start the server again when that has ended"), "{run:?}");
    }
}

/// Its gate was open before `down` had the lock, and Cot's ledger says nothing of it until its migration has ended.
#[test]
#[ignore = "needs Docker"]
fn down_stops_at_what_a_server_has_needed_since() {
    for sql in BOTH {
        let mut project = Project::new(sql, "late", &[VIEW, ("0002_more", DOWN_SLOWLY)]);
        project.wait_for_us();
        project.run("clickhouse apply --yes").ok();
        let mut server = project.command("-l 127.0.0.1:0").spawn().unwrap();
        wait_until_it_says(server.stderr.as_mut().unwrap(), "slow begins");
        let mut down = project.command(&format!("{} --json", project.down("0001_view"))).spawn().unwrap();
        wait_until_it_says(down.stdout.as_mut().unwrap(), "step-started");
        assert_eq!(project.ledger(), Vec::<String>::new());
        project.go_on();
        let run = end(down);
        server.kill().unwrap();
        server.wait().unwrap();
        assert_eq!((run.code, project.tables().as_str()), (75, "view"), "{run:?}");
        let last = run.last();
        assert_eq!((&last["rule"], &last["event"]), (&json!("needed-by-cot"), &json!("failed")), "{run:?}");
        assert_eq!(project.ledger(), ["cot:late:m_0001_initial"]);
        assert_eq!(project.applied(), ["0001_view"]);
        project.run("clickhouse apply --with-cot --yes").ok();
        assert_eq!(project.run("clickhouse check").ok(), "No problems found.\n");
    }
}

/// One program for the web and one for the rest, or an app that somebody has taken out. The ledger still has it.
#[test]
#[ignore = "needs Docker"]
fn a_gate_counts_without_its_app() {
    for sql in BOTH {
        let mut project = Project::new(sql, "shop", &[VIEW]);
        project.run("clickhouse apply --with-cot --yes").ok();
        project.apps = "slow";
        let run = project.run(&project.down("0001_view"));
        run.refused(&[
            "cot:shop:m_0002_report is applied and needs 0001_view",
            "No app of this program has that migration",
        ]);
        assert_eq!(project.tables(), "view");
        project.run("clickhouse settle 0001_view --not-run").ok();
        let run = project.run("clickhouse check");
        assert!(run.code == 2 && run.out.contains("critical: cot:shop:m_0002_report"), "{run:?}");
    }
}

/// Cot takes back what comes later in its own order, and not what depends on the one that it was told.
#[test]
#[ignore = "needs Docker"]
fn the_way_back_is_right_where_migrations_branch() {
    for sql in BOTH {
        let project = Project::new(sql, "fork", &[VIEW]);
        project.run("clickhouse apply --with-cot --yes").ok();
        assert_eq!(project.ledger().len(), 3);
        let run = project.run(&project.down("0001_view"));
        let commands = commands(&run);
        assert_eq!(commands, ["migration rollback m_0002_a --app fork"], "{run:?}");
        assert_eq!(project.run(&commands[0]).code, 0);
        assert_eq!(project.ledger(), ["cot:fork:m_0001_initial", "cot:fork:m_0002_a"]);
        project.run(&project.down("0001_view")).ok();
    }
}

/// The plan has only Cot's migration, because the other one was applied when it was made.
#[test]
#[ignore = "needs Docker"]
fn a_gate_is_looked_at_again_once_the_lock_is_there() {
    let project = Project::new(Sql::Sqlite, "late", &[VIEW]);
    project.run("clickhouse apply --yes").ok();
    project.lock_as("another", None);
    let mut run = project.command("clickhouse apply --with-cot --yes --json").spawn().unwrap();
    wait_until_it_says(run.stdout.as_mut().unwrap(), "waiting-for-lock");
    project.ask("DROP TABLE view SYNC");
    let reverted = json!({"event": "reverted", "migration": "0001_view"});
    project.clickhouse.record(&project.database, "reverted", &reverted);
    project.unlock();
    let run = end(run);
    assert_eq!(run.code, 65, "{run:?}");
    assert!(run.out.contains("0001_view was not in the plan that was agreed to"), "{run:?}");
    assert_eq!(project.ledger(), Vec::<String>::new());
}

/// Cot looks at each of its migrations by itself, so it would run one without what that depends on.
#[test]
#[ignore = "needs Docker"]
fn what_cot_has_taken_back_since_the_plan_is_missed() {
    for sql in BOTH {
        let project = Project::new(sql, "shop", &[VIEW]);
        refused(&project);
        project.run("clickhouse apply --yes").ok();
        assert_eq!(project.ledger(), ["cot:shop:m_0001_initial"]);
        project.lock_as("another", None);
        let mut run = project.command("clickhouse apply --with-cot --yes").spawn().unwrap();
        wait_until_it_says(run.stdout.as_mut().unwrap(), "Waiting for another");
        assert_eq!(project.run("migration rollback zero --app shop").code, 0);
        project.unlock();
        end(run).refused(&["cot:shop:m_0001_initial was not in the plan that was agreed to [plan-changed]"]);
        assert_eq!(project.ledger(), Vec::<String>::new());
        project.run("clickhouse apply --with-cot --yes").ok();
    }
}

/// PostgreSQL finds a table in any schema of the search_path, and Cot makes a new one in the first.
#[test]
#[ignore = "needs Docker"]
fn a_ledger_behind_another_schema_is_not_taken_for_this_one() {
    let mut project = Project::new(Sql::Postgres, "shop", &[VIEW, ORDER_ID]);
    project.run("clickhouse apply --with-cot --yes").ok();
    // Its name is that of the user, and those come first.
    project.change_sql(&["CREATE SCHEMA postgres"]);
    project.apps = "shop slow";
    for command in ["plan --with-cot", "apply --with-cot --yes", &project.down("0001_view")[11..]] {
        let run = project.run(&format!("clickhouse {command}"));
        assert_eq!(run.code, 1, "{run:?}");
        assert!(run.err.contains("in the schema `public`, and this user looks in `postgres`"), "{run:?}");
    }
    assert_eq!(project.tables(), "view");
    project.change_sql(&["ALTER ROLE postgres IN DATABASE CURRENT_DB SET search_path = public"
        .replace("CURRENT_DB", project.sql.rsplit('/').next().unwrap())
        .as_str()]);
    project.run("clickhouse apply --with-cot --yes").ok();
    assert_eq!(project.ledger().len(), 4);
}

/// PostgreSQL says "does not exist" of a table that this user only cannot see.
#[test]
#[ignore = "needs Docker"]
fn a_ledger_that_this_user_does_not_see_is_no_empty_ledger() {
    let mut project = Project::new(Sql::Postgres, "shop", &[VIEW, ORDER_ID]);
    project.run("clickhouse apply --with-cot --yes").ok();
    let (role, own) = (format!("blind_{}", project.database), project.sql.clone());
    project.change_sql(&[&format!("CREATE ROLE {role} LOGIN"), "REVOKE USAGE ON SCHEMA public FROM PUBLIC"]);
    let check = |project: &Project, says: &str| {
        for command in ["plan --with-cot", "apply --with-cot --yes", &project.down("0001_view")[11..]] {
            let run = project.run(&format!("clickhouse {command}"));
            assert_eq!(run.code, 1, "{run:?}");
            assert!(run.err.contains("cannot read Cot's table cot__migrations") && run.err.contains(says), "{run:?}");
        }
        let run = project.run("clickhouse check");
        assert_eq!(run.code, 1, "{run:?}");
        assert!(run.out.contains("not checked: what the two databases need of each other"), "{run:?}");
        assert_eq!(project.tables(), "view");
    };
    project.sql = own.replace("postgres@", &format!("{role}@"));
    project.configure(&format!("urls = [\"{}\"]", project.clickhouse.url()));
    check(&project, "it is in the schema `public`, and this user may not use that. Give it USAGE on that schema");

    // The user has a schema now, and it is not the one with the ledger.
    let blind = std::mem::replace(&mut project.sql, own.clone());
    project.change_sql(&[&format!("CREATE SCHEMA {role} AUTHORIZATION {role}")]);
    project.sql = blind.clone();
    check(&project, "which only works with USAGE on it");

    // There is none at all, and the user could not see one either.
    project.sql.clone_from(&own);
    project.change_sql(&[&format!("DROP SCHEMA {role}"), "DROP TABLE cot__migrations"]);
    project.sql = blind;
    check(&project, "may not use any schema");
}

/// A database that was never used and one with a misspelt name look alike.
#[test]
#[ignore = "needs Docker"]
fn without_a_ledger_of_cot_nothing_that_it_may_need_is_taken_back() {
    const LINKED: &str = "-- requires: cot:shop:m_0001_initial\n\
                          CREATE TABLE linked (a UInt8) ENGINE = MergeTree ORDER BY a;\n-- down\nDROP TABLE linked;";
    let mut project = Project::new(Sql::Sqlite, "shop", &[VIEW, ORDER_ID, ("0003_linked", LINKED)]);
    project.run("clickhouse apply --with-cot --yes").ok();
    project.sql = project.sql.replace("db.sqlite3", "db.sqlite");
    project.configure(&format!("urls = [\"{}\"]", project.clickhouse.url()));
    let run = project.run("clickhouse check --json");
    let report = run.json();
    assert_eq!(report["unchecked"][0]["subject"], "what the two databases need of each other", "{report}");
    assert_eq!(report["findings"], json!([]), "nobody knows that something is wrong: {report}");
    assert!(report["unchecked"][0]["reason"].as_str().unwrap().contains("no table cot__migrations"), "{report}");
    let run = project.run(&project.down("0001_view"));
    // There are several gates and one reason.
    assert_eq!(run.err.matches("no-cot-ledger").count(), 1, "{run:?}");
    run.refused(&["cot:shop:m_0002_report needs 0001_view, ", "no table cot__migrations", "--without-cot"]);
    assert_eq!(project.tables(), "linked view");
    // No gate names this one. It needs something of Cot itself, and that is a link too.
    for ruling in ["--not-run", "--done"] {
        for id in ["0001_view", "0002_order_id"] {
            project.run(&format!("clickhouse settle {id} {ruling}")).ok();
        }
        let run = project.run("clickhouse check");
        assert!(run.out.contains("not checked: what the two databases need of each other"), "{run:?}");
    }
    project.run(&project.down("0003_linked")).ok();
    assert_eq!(project.run("clickhouse check").code, 1);

    // Where Cot has really never run, somebody can say so. It does not help against what the ledger says.
    project.run(&format!("{} --without-cot", project.down("0001_view"))).ok();
    assert_eq!(project.tables(), "");
    project.run("clickhouse apply --with-cot --yes").ok();
    let run = project.run(&format!("{} --without-cot", project.down("0001_view")));
    assert_eq!(run.code, 65, "{run:?}");
    assert_eq!(project.tables(), "linked view");
}

#[test]
#[ignore = "needs Docker"]
fn check_says_what_it_could_not_ask() {
    let project = Project::new(Sql::Postgres, "shop", &[VIEW, ORDER_ID]);
    project.run("clickhouse apply --with-cot --yes").ok();
    project.run("clickhouse settle 0001_view --not-run").ok();
    let run = project.run("clickhouse check --json");
    assert_eq!(run.code, 2, "{run:?}");
    let report = run.json();
    let critical = report["findings"].as_array().unwrap().iter().find(|f| f["severity"] == "critical").unwrap();
    assert_eq!(critical["subject"], "cot:shop:m_0002_report", "{report}");
    project.run("clickhouse settle 0001_view --done").ok();

    let config = project.folder.path().join("config/dev.toml");
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(&config, text.replace(&project.sql, "postgresql://postgres@127.0.0.1:1/x")).unwrap();
    let run = project.run("clickhouse check");
    assert_eq!(run.code, 1, "{run:?}");
    assert!(run.out.contains("not checked: what the two databases need of each other"), "{run:?}");
}

/// The user of the web servers has fewer rights than the one that migrates.
#[test]
#[ignore = "needs Docker"]
fn a_server_needs_the_right_to_read_the_ledger_and_little_more() {
    let mut project = Project::new(Sql::Sqlite, "shop", &[VIEW]);
    project.run("clickhouse apply --yes").ok();
    let user = format!("web_{}", project.database);
    project.ask(&format!("CREATE USER {user}"));
    project.env.push(("CLICKHOUSE_USER", user.clone()));
    let run = refused(&project);
    assert!(run.err.contains("SELECT"), "it says what is missing: {run:?}");
    project.ask(&format!("GRANT SELECT ON keephouse.migrations TO {user}"));
    project.ask(&format!("GRANT SELECT ON system.* TO {user}"));
    if let Err(run) = project.serve() {
        panic!("{run:?}");
    }
    assert_eq!(project.ledger().len(), 2);
}
