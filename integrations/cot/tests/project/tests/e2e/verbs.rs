//! Each verb by itself, its flags, its JSON and its exit codes.

use std::time::Duration;

use serde_json::json;
use test_docker::{Relay, SLOW};

use crate::project::{ORDER_ID, Project, Sql, VIEW};

fn project(files: &[(&str, &str)]) -> Project {
    Project::new(Sql::Sqlite, "", files)
}

#[test]
#[ignore = "needs Docker"]
fn from_a_declared_table_to_the_migration_and_back() {
    let project = project(&[]);
    let schema = project.run("clickhouse make --schema").json();
    assert_eq!(schema["tables"][0]["name"], "hit", "{schema}");
    let run = project.run("clickhouse make --check");
    assert_eq!(run.code, 65, "{run:?}");
    assert!(run.err.contains("[missing-files]") && run.err.contains("Run `clickhouse make`"), "{run:?}");

    let run = project.run("clickhouse make add_hits");
    assert!(run.ok().contains("Wrote clickhouse/0001_add_hits.sql"));
    project.run("clickhouse make --check").ok();
    let again = project.run("clickhouse make --json").json();
    assert_eq!((&again["file"], &again["steps"]), (&json!(null), &json!([])), "{again}");

    let status = project.run("clickhouse status");
    assert!(status.ok().starts_with("pending       0001_add_hits"));
    let plan = project.run("clickhouse plan --json").json();
    assert_eq!(plan["migrations"][0]["id"], "0001_add_hits");
    assert_eq!(plan.get("order"), None, "only for both databases: {plan}");
    let run = project.run("clickhouse apply --yes --json");
    assert_eq!((run.code, run.ran()), (0, vec!["0001_add_hits".to_owned()]), "{run:?}");
    assert_eq!(project.tables(), "hit");
    assert!(project.run("clickhouse status").ok().starts_with("applied       0001_add_hits  20"));
    assert_eq!(project.run("clickhouse check").ok(), "No problems found.\n");
    let server = project.serve().unwrap_or_else(|done| panic!("{done:?}"));
    assert!(server.get().ends_with("0 hits"), "{}", server.get());

    let run = project.run(&project.down("0001_add_hits"));
    assert!(run.ok().contains("Done: 1 migration."));
    assert_eq!(project.tables(), "");
}

#[test]
#[ignore = "needs Docker"]
fn a_new_file_can_be_filled_in_and_is_not_empty_by_accident() {
    let project = project(&[]);
    std::fs::remove_dir(project.folder.path().join("clickhouse")).unwrap();
    let run = project.run("clickhouse plan");
    assert_eq!(run.code, 1, "the folder was forgotten: {run:?}");
    let file = project.run("clickhouse new add_events --json").json();
    assert_eq!(file["file"], "clickhouse/0001_add_events.sql");
    let run = project.run("clickhouse plan");
    assert_eq!(run.code, 65, "nobody has filled it in: {run:?}");
    let path = project.folder.path().join("clickhouse/0001_add_events.sql");
    let text = std::fs::read_to_string(&path).unwrap();
    std::fs::write(&path, format!("{text}\nCREATE TABLE events (a UInt8) ENGINE = MergeTree ORDER BY a;\n")).unwrap();
    project.run("clickhouse apply --yes").ok();
    assert_eq!(project.tables(), "events");

    std::fs::remove_file(&path).unwrap();
    for verb in ["plan", "apply --yes", "status", "check"] {
        let run = project.run(&format!("clickhouse {verb}"));
        assert_eq!(run.code, 65, "{verb}: {run:?}");
        assert!(run.err.contains("[no-files]"), "{run:?}");
    }
}

#[test]
#[ignore = "needs Docker"]
fn a_renamed_column_is_asked_about() {
    let before =
        "-- Written by kh migrate make.\nCREATE TABLE hit (id UInt64, url String) ENGINE = MergeTree ORDER BY id;";
    let project = project(&[("0001_hit", before)]);
    let run = project.run("clickhouse make");
    assert_eq!(run.code, 65, "{run:?}");
    assert!(run.err.contains("hit.url=path") && run.err.contains("--renamed or --dropped"), "{run:?}");
    let draft = project.run("clickhouse make --renamed hit.url=path --json").json();
    let text = std::fs::read_to_string(project.folder.path().join(draft["file"].as_str().unwrap())).unwrap();
    assert!(text.contains("RENAME COLUMN"), "{text}");
}

#[test]
#[ignore = "needs Docker"]
fn nothing_runs_without_consent() {
    let project = project(&[VIEW]);
    // So Cot has a ledger. Without one `down` would refuse because of that.
    assert!(project.serve().is_ok());
    for (flags, says) in
        [("", "pass --yes"), ("--json", "pass --yes"), ("--yes --confirm other", "--confirm says `other`")]
    {
        let run = project.run(&format!("clickhouse apply {flags}"));
        assert_eq!(run.code, 65, "{run:?}");
        assert!(format!("{}{}", run.out, run.err).contains(says), "{run:?}");
    }
    project.run("clickhouse apply --yes --plan").ok();
    assert_eq!(project.tables(), "");
    project.run("clickhouse apply --yes").ok();

    // Data goes, so `--yes` is not enough.
    let refused = |command: &str| {
        let run = project.run(command);
        assert_eq!(run.code, 65, "{run:?}");
        assert!(run.err.contains(&format!("--yes --confirm {}", project.database)), "{run:?}");
        assert_eq!(project.tables(), "view");
    };
    refused("clickhouse down 0001_view --yes");
    project.file("0002_gone", "DROP TABLE view;");
    refused("clickhouse apply --yes");
    refused("clickhouse apply --with-cot --yes");
    project.run(&format!("clickhouse apply --with-cot --yes --confirm {}", project.database)).ok();
    assert_eq!(project.tables(), "");
}

#[test]
#[ignore = "needs Docker"]
fn a_step_that_failed_is_shown_and_can_be_settled() {
    let project = project(&[
        ("0001_a", "CREATE TABLE a (a String) ENGINE = MergeTree ORDER BY tuple();\nINSERT INTO a SELECT throwIf(1);"),
        ("0002_b", "CREATE TABLE b (a UInt8) ENGINE = MergeTree ORDER BY a;"),
    ]);
    let run = project.run("clickhouse apply --yes --json");
    let events = run.events();
    assert_eq!(events.iter().filter(|event| event["event"] == "failed").count(), 1, "{run:?}");
    let last = &events[events.len() - 1];
    assert_eq!((run.code, &last["event"], &last["step"]), (75, &json!("failed"), &json!(2)), "{run:?}");
    let status = project.run("clickhouse status").ok();
    assert!(status.starts_with("partly        0001_a\n              stopped at step 2: "), "{status}");
    let settled = project.run("clickhouse settle 0001_a --step 2 --done --json").json();
    assert_eq!(settled, json!({"format": 1, "migration": "0001_a", "step": 2, "ruling": "done"}));
    project.run("clickhouse apply --yes").ok();
    assert_eq!(project.tables(), "a b");
    let run = project.run("clickhouse settle 0009_x --done");
    assert_eq!(run.code, 1, "{run:?}");
    assert_eq!(project.run("clickhouse settle 0001_a").code, 2, "clap's own code for a wrong command line");
}

#[test]
#[ignore = "needs Docker"]
fn a_password_works_and_is_never_shown() {
    let mut project = project(&[VIEW]);
    let (user, password) = (format!("u_{}", project.database), "it's \\ a \"secret\"");
    let quoted = password.replace('\\', "\\\\").replace('\'', "\\'");
    project.ask(&format!("CREATE USER {user} IDENTIFIED WITH sha256_password BY '{quoted}'"));
    project.ask(&format!("GRANT CURRENT GRANTS ON *.* TO {user}"));
    project.configure(&format!("urls = [\"{}\"]\nuser = \"{user}\"", project.clickhouse.url()));
    project.env.push(("CLICKHOUSE_PASSWORD", password.into()));
    let run = project.run("clickhouse apply --yes");
    assert!(run.code == 0 && !run.out.contains("secret") && !run.err.contains("secret"), "{run:?}");
    project.ask("CREATE TABLE hit (id UInt64) ENGINE = MergeTree ORDER BY id");
    let server = project.serve().unwrap_or_else(|done| panic!("{done:?}"));
    assert!(server.get().ends_with("0 hits"), "{}", server.get());

    project.env.push(("CLICKHOUSE_PASSWORD", "wrong secret".into()));
    let run = project.run("clickhouse status");
    assert_eq!(run.code, 1, "{run:?}");
    assert!(run.err.contains("Authentication failed") && !run.err.contains("secret"), "{run:?}");
}

#[test]
fn the_readme_names_the_rights_that_the_engine_needs() {
    test_docker::documented_rights(include_str!("../../../../README.md"));
}

/// The README lists the rights. Nobody sees that something is missing there who tests as a user that may do everything.
#[test]
#[ignore = "needs Docker"]
fn the_rights_in_the_readme_are_enough() {
    let mut project = Project::new(Sql::Sqlite, "shop", &[VIEW, ORDER_ID]);
    let user = format!("m_{}", project.database);
    project.ask(&format!("CREATE USER {user}"));
    let grant = |project: &Project, title: &str| {
        for statement in project.rights(title, &user) {
            project.ask(&statement);
        }
    };
    grant(&project, "### Rights");
    project.env.push(("CLICKHOUSE_USER", user.clone()));
    for verb in ["plan --with-cot", "apply --with-cot --yes", "status"] {
        project.run(&format!("clickhouse {verb}")).ok();
    }
    // It compares what this user can see, and says that this is not everything.
    let check = project.run("clickhouse check");
    assert!(check.code == 1 && check.out.starts_with("not checked: what somebody changed by hand: "), "{check:?}");
    assert_eq!(check.out.lines().count(), 1, "{check:?}");
    // If an answer is lost, the log of the server has it.
    project.file("0003_slow", SLOW);
    let relay = Relay::new(project.clickhouse.url(), Duration::ZERO);
    project.configure(&format!("urls = [\"{}\"]", relay.url));
    let run = project.command("clickhouse apply --yes --json").spawn().unwrap();
    relay.lose_the_answer(project.clickhouse, &project.database, run);
    project.configure(&format!("urls = [\"{}\"]", project.clickhouse.url()));

    assert_eq!(project.run("clickhouse make first").code, 1);
    project.run("clickhouse repair").refused(&["may not see everything", "[partial-view]", "GRANT SHOW"]);

    grant(&project, "`make` needs");
    grant(&project, "`repair` needs");
    for verb in ["make first", "make --check", "apply --yes", "repair --yes", "check"] {
        project.run(&format!("clickhouse {verb}")).ok();
    }
    project.run(&project.down("0002_order_id")).ok();
    project.run("clickhouse settle 0002_order_id --not-run").ok();
}
