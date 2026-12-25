//! Projects with tenants: a database of ClickHouse for each of them, or one for all.

use std::path::Path;

use test_docker::{ask_to_stop, end, wait_until_it_says};

use crate::project::{ORDER_ID, Project, Sql, VIEW, commands, sqlite};

/// A registry without tenants, which has its own migrations.
fn registry(sql: Sql, app: &str, files: &[(&str, &str)]) -> Project {
    with_tenants(Project::new(sql, &[app], files))
}

fn with_tenants(mut project: Project) -> Project {
    std::fs::create_dir(project.folder.path().join("migrations")).unwrap();
    project.env.push(("TENANTS", "1".into()));
    project.env.push(("RUSTANGO_APEX_DOMAIN", "localhost".into()));
    project.run("dbmigrate apply").ok();
    project
}

impl Project {
    /// A new tenant in a schema of the registry, or for SQLite in a file.
    fn tenant(&self, slug: &str) {
        self.tenant_with(slug, "");
    }

    fn tenant_with(&self, slug: &str, flags: &str) {
        let place = if self.sql.starts_with("sqlite") {
            format!("--mode database --database-url {}", sqlite(self.folder.path(), slug))
        } else {
            "--mode schema".to_owned()
        };
        self.run(&format!("create-tenant {slug} {place} {flags}")).ok();
    }

    /// A database on ClickHouse for each of them.
    fn one_each(&self, slugs: &[&str]) {
        self.configure_as(&format!("{}_{{tenant}}", self.database));
        for slug in slugs {
            self.ask(&format!("CREATE DATABASE {}", self.of(slug)));
        }
    }

    fn configure_as(&self, database: &str) {
        let text = format!("urls = [\"{}\"]\ndatabase = \"{database}\"\n", self.clickhouse.url());
        std::fs::write(self.folder.path().join("config/clickhouse.toml"), text).unwrap();
    }

    fn of(&self, slug: &str) -> String {
        format!("{}_{}", self.database, slug.replace('-', "_"))
    }
}

const SQLS: [Sql; 2] = [Sql::Sqlite, Sql::Postgres];
/// Needs a migration that each tenant has by itself.
const AFTER_PLAIN: (&str, &str) = (
    "0002_plain",
    "-- requires: rustango:plain:0001_initial\nCREATE TABLE plain (a UInt8) ENGINE = Memory;\n-- down\nDROP TABLE plain;",
);

#[test]
#[ignore = "needs Docker"]
fn each_tenant_has_a_database_of_its_own() {
    for sql in SQLS {
        let project = registry(sql, "plain", &[VIEW, AFTER_PLAIN]);
        for slug in ["acme", "big-co"] {
            project.tenant(slug);
        }
        project.one_each(&["acme", "big-co"]);
        project.run("clickhouse apply --yes").refused(&["[which-tenant]", "--all-tenants"]);

        let run = project.run("clickhouse apply --tenant acme --yes --json");
        assert_eq!((run.code, run.ran()), (0, vec![VIEW.0.to_owned(), AFTER_PLAIN.0.to_owned()]), "{run:?}");
        assert!(run.events().iter().all(|event| event["tenant"] == "acme"), "{run:?}");
        assert_eq!(project.clickhouse.tables(&project.of("big-co")), "");
        let run = project.run("clickhouse apply --all-tenants --yes").ok();
        assert!(run.contains("acme: Nothing to do.\n") && run.contains("big-co: Done: 2 migrations."), "{run}");
        assert_eq!(project.clickhouse.tables(&project.of("big-co")), "plain view");
        assert_eq!(project.run("clickhouse check --all-tenants").code, 0);

        // One name for all of them, because one command is.
        let down = "clickhouse down 0001_view --all-tenants --yes";
        let run = project.run(down);
        assert_eq!(run.code, 1, "rustango has one code for all tenants: {run:?}");
        assert!(run.err.contains(&format!("--confirm {}", project.of("acme"))), "{run:?}");
        project.run(&format!("{down} --confirm {}_{{tenant}}", project.database)).ok();
        assert_eq!(["acme", "big-co"].map(|slug| project.clickhouse.tables(&project.of(slug))), ["", ""]);

        // rustango refuses a tenant in maintenance to a command for all, so that one counts as failed. By name it works.
        project.run("dbmigrate down 1 --tenant acme --accept-data-loss").ok();
        let run = project.run("clickhouse status --all-tenants");
        assert!(run.code == 1 && run.err.contains("failed for 1 of 2 tenant(s)"), "{run:?}");
        assert!(run.err.contains("tenant `acme` is in maintenance"), "{run:?}");
        project.run("clickhouse status --tenant acme").ok();
    }
}

#[test]
#[ignore = "needs Docker"]
fn one_that_fails_does_not_stop_the_others() {
    let project = registry(Sql::Sqlite, "plain", &[VIEW]);
    for slug in ["acme", "big-co", "zed"] {
        project.tenant(slug);
    }
    project.one_each(&["acme", "zed"]);
    let run = project.run("clickhouse apply --all-tenants --yes");
    assert_eq!(run.code, 1, "{run:?}");
    assert!(run.err.contains("clickhouse failed for 1 of 3 tenant(s):\n  big-co: "), "{run:?}");
    assert_eq!(["acme", "zed"].map(|slug| project.clickhouse.tables(&project.of(slug))), ["view", "view"]);
}

/// Whoever asks to stop means all of them.
#[test]
#[ignore = "needs Docker"]
fn a_run_for_all_that_is_asked_to_stop_does_not_go_on_to_the_next() {
    let slow = "CREATE TABLE a (a UInt8) ENGINE = MergeTree ORDER BY a;\n\
                INSERT INTO a SELECT sleepEachRow(1) FROM numbers(6) SETTINGS max_block_size = 1, max_threads = 1;";
    let project = registry(Sql::Sqlite, "plain", &[("0001_slow", slow)]);
    for slug in ["acme", "big-co"] {
        project.tenant(slug);
    }
    project.one_each(&["acme", "big-co"]);
    let mut run = project.start("clickhouse apply --all-tenants --yes");
    wait_until_it_says(run.stdout.as_mut().unwrap(), "acme:   2. insert into a\n");
    wait_until_it_says(run.stdout.as_mut().unwrap(), "acme:   2. insert into a\n");
    ask_to_stop(&run);
    let run = end(run);
    assert_eq!(run.code, 1, "{run:?}");
    assert!(run.err.contains("stopped before `big-co`"), "{run:?}");
    assert_eq!(project.clickhouse.tables(&project.of("big-co")), "");
}

#[test]
#[ignore = "needs Docker"]
fn files_and_gates_are_not_for_one_tenant() {
    let project = registry(Sql::Sqlite, "shop", &[VIEW]);
    project.tenant("acme");
    for verb in ["new x", "make"] {
        project.run(&format!("clickhouse {verb} --tenant acme")).refused(&["the files are the same for every tenant"]);
    }
    project.run("clickhouse status --tenant acme").refused(&["[shared-by-tenants]"]);
    project.one_each(&["acme"]);
    // It needs no tenant, and no database of one.
    project.run("clickhouse make --check").refused(&[
        "[missing-files]",
        "the model Signup: belongs to the registry, and the setting `database` has one database for each tenant",
        "[gate-per-tenant]",
    ]);
    project.run("clickhouse make").refused(&["the model Signup: belongs to the registry"]);
    project.run("clickhouse plan --tenant acme").refused(&["[gate-per-tenant]", "after_clickhouse!"]);
}

#[test]
#[ignore = "needs Docker"]
fn a_database_for_all_waits_for_every_tenant_and_for_the_gate_of_each() {
    for sql in SQLS {
        let project = registry(sql, "shop", &[VIEW, ORDER_ID]);
        // Nobody has it yet, so it is applied nowhere.
        project.run("clickhouse plan").refused(&["requires rustango:shop:0001_initial, which is not applied [waits"]);
        project.tenant("acme");
        project.tenant("big-co");
        project.run("clickhouse apply --yes").ok();
        assert_eq!(project.run("clickhouse check").ok(), "No problems found.\n");

        project.run(&project.down("0001_view")).refused(&[
            "rustango:shop:0002_report is applied for the tenant acme and needs 0001_view",
            "rustango:shop:0002_report is applied for the tenant big-co and needs 0001_view",
            "`manage dbmigrate down --to shop:0001_initial --tenant big-co`",
        ]);
        // The commands that the refusal names, in one.
        project.run("dbmigrate down --to shop:0001_initial --all-tenants --accept-data-loss").ok();
        project.run("dbmigrate apply").ok();

        // One of them goes back further than what is applied here.
        project.run("dbmigrate down 2 --tenant big-co --accept-data-loss").ok();
        let run = project.run("clickhouse check");
        assert_eq!(run.code, 65, "{run:?}");
        assert!(run.out.contains("and rustango:shop:0001_initial for big-co, which it needs, is not"), "{run:?}");
        project.run("clickhouse down 0002_order_id --yes --confirm wrong").refused(&["not-confirmed"]);
        project.run(&project.down("0002_order_id")).ok();
        project
            .run("clickhouse apply --yes")
            .refused(&["requires rustango:shop:0001_initial, which is not applied for big-co"]);

        // One that is not active gets no migrations, so nobody waits for it. But it still needs what it has.
        project.run("dbmigrate apply").ok();
        project.run("clickhouse apply --yes").ok();
        project.run("dbmigrate down --to shop:0001_initial --tenant acme --accept-data-loss").ok();
        project.run("edit-tenant big-co --deactivate").ok();
        project.run(&project.down("0001_view")).refused(&["is applied for the tenant big-co and needs 0001_view"]);
    }
}

/// rustango puts a tenant into maintenance when it stops at a gate, and only `clickhouse apply` opens that.
#[test]
#[ignore = "needs Docker"]
fn a_release_goes_from_one_side_to_the_other_with_tenants_too() {
    for sql in SQLS {
        let project = Project::new(sql, &[], &[VIEW, ORDER_ID]);
        let project = with_tenants(project);
        let app = Path::new(env!("CARGO_MANIFEST_DIR")).join("apps/shop");
        let add = |file: &str| {
            let to = project.folder.path().join("shop/migrations");
            std::fs::create_dir_all(&to).unwrap();
            std::fs::copy(app.join(file), to.join(file)).unwrap();
        };
        add("0001_initial.json");
        for slug in ["acme", "big-co"] {
            project.tenant(slug);
        }
        add("0002_report.json");
        let run = project.run("dbmigrate apply");
        assert!(run.code != 0 && run.err.contains("0001_view is not applied"), "{run:?}");
        let run = project.run("clickhouse apply --yes --json");
        assert_eq!((run.code, run.ran()), (0, vec![VIEW.0.to_owned(), ORDER_ID.0.to_owned()]), "{run:?}");
        project.run("dbmigrate apply").ok();
        assert_eq!(project.run("clickhouse check").ok(), "No problems found.\n");
    }
}

#[test]
#[ignore = "needs Docker"]
fn a_tenant_whose_ledger_nobody_can_read_holds_down_up_until_somebody_vouches_for_it() {
    let project = registry(Sql::Sqlite, "shop", &[VIEW]);
    project.tenant("acme");
    project.run("clickhouse apply --yes").ok();
    project.run("dbmigrate down --to shop:0001_initial --tenant acme --accept-data-loss").ok();
    // Its database is no database any more.
    std::fs::write(project.folder.path().join("acme.sqlite3"), "this is no database, and it is long enough").unwrap();
    let run = project.run(&project.down("0001_view"));
    assert_eq!(run.code, 1, "{run:?}");
    assert!(run.err.contains("cannot read rustango's table __rustango_migrations_v2 for the tenant acme"), "{run:?}");
    assert_eq!(project.run("clickhouse check").code, 1);

    project.change_sql(&["UPDATE rustango_orgs SET active = 0"]);
    assert_eq!(project.run("clickhouse check").code, 0);
    // A plan is shown all the same, with the reason in it.
    let run = project.run(&format!("{} --plan --json", project.down("0001_view"))).json();
    let warnings = run["warnings"].as_array().unwrap();
    let says = "nobody knows what rustango has applied for the tenant acme, which is not active";
    assert!(warnings.iter().any(|w| w.as_str().unwrap().contains(says)), "{run}");
    assert_eq!(run["refusals"][0]["rule"], "no-rustango-ledger", "{run}");
    project.run(&project.down("0001_view")).refused(&["for the tenant acme, whose database cannot be read"]);
    assert_eq!(project.tables(), "view");
    project.run(&format!("{} --without-rustango", project.down("0001_view"))).ok();
    assert_eq!(project.tables(), "");
}

/// The search path of PostgreSQL begins with the schema that is called like the user. As soon as there is one, rustango
/// still finds its ledger in the next one, and we would have looked into the new one only.
#[test]
#[ignore = "needs Docker"]
fn a_ledger_in_another_schema_is_no_missing_ledger() {
    let project = registry(Sql::Postgres, "shop", &[VIEW]);
    let own = test_docker::postgres();
    project.run(&format!("create-tenant solo --mode database --database-url {own}")).ok();
    project.run("clickhouse apply --yes").ok();
    let refused = |place: &str| {
        for command in [&project.down("0001_view"), "clickhouse check"] {
            let run = project.run(command);
            assert_eq!(run.code, 1, "{run:?}");
            let said = format!("{}{}", run.out, run.err);
            assert!(
                said.contains(&format!("cannot read rustango's table __rustango_migrations_v2 {place}")),
                "{run:?}"
            );
            assert!(said.contains("it is in the schema `public`, and this user looks in `postgres`"), "{run:?}");
        }
        assert_eq!(project.tables(), "view");
    };
    // The database of a tenant.
    let registry = Project { sql: own, ..Project::new(Sql::Sqlite, &[], &[]) };
    registry.change_sql(&["CREATE SCHEMA postgres"]);
    refused("for the tenant solo");
    registry.change_sql(&["DROP SCHEMA postgres"]);
    project.run(&project.down("0001_view")).refused(&["is applied for the tenant solo and needs 0001_view"]);
    // And the registry, beside a tenant with a ledger in a schema of its own.
    project.tenant("acme");
    project.change_sql(&["CREATE SCHEMA postgres"]);
    refused("in the registry");
}

/// The registry says which schema is that of a tenant, and it need not be called like the tenant.
#[test]
#[ignore = "needs Docker"]
fn a_tenant_can_have_a_schema_with_another_name() {
    let project = registry(Sql::Postgres, "shop", &[VIEW, ORDER_ID]);
    project.tenant_with("big-co", "--schema-name bigco");
    project.run("clickhouse apply --yes").ok();
    project.run(&project.down("0001_view")).refused(&["is applied for the tenant big-co and needs 0001_view"]);
    assert_eq!(project.run("clickhouse check").ok(), "No problems found.\n");
}

/// The ledger is in another database, so it outlives the tables.
#[test]
#[ignore = "needs Docker"]
fn a_tenant_that_was_removed_and_comes_back_is_not_taken_for_up_to_date() {
    let project = registry(Sql::Sqlite, "plain", &[VIEW, AFTER_PLAIN]);
    project.tenant("acme");
    project.one_each(&["acme"]);
    project.run("clickhouse apply --tenant acme --yes").ok();
    let database = project.of("acme");
    project.ask(&format!("DROP DATABASE {database} SYNC"));
    project.ask(&format!("CREATE DATABASE {database}"));
    let status = project.run("clickhouse status --tenant acme");
    assert!(status.code == 0 && status.err.contains("Warning: 2 migrations are applied to the database"), "{status:?}");
    let run = project.run("clickhouse apply --tenant acme --yes");
    let commands = commands(&run);
    assert_eq!(
        commands,
        ["clickhouse settle 0002_plain --not-run --tenant acme", "clickhouse settle 0001_view --not-run --tenant acme"]
    );
    run.refused(&["[database-emptied]", &format!("If `{database}` is the right one")]);
    for command in &commands {
        project.run(command).ok();
    }
    project.run("clickhouse apply --tenant acme --yes").ok();
    assert_eq!(project.clickhouse.tables(&database), "plain view");
    // An empty database is right if nothing should be there.
    project.run(&format!("clickhouse down 0001_view --tenant acme --yes --confirm {database}")).ok();
    let status = project.run("clickhouse status --tenant acme");
    assert!(!status.err.contains("deleted and created again"), "{status:?}");
}

/// Its address holds a password, and what cannot be opened is a warning that people copy.
#[test]
#[ignore = "needs Docker"]
fn the_password_of_a_tenant_is_never_shown() {
    let project = registry(Sql::Postgres, "shop", &[VIEW]);
    project.tenant("acme");
    project.run("clickhouse apply --yes").ok();
    let gone = "postgresql://shop:hunter2@127.0.0.1:1/gone";
    project.change_sql(&[&format!("UPDATE rustango_orgs SET storage_mode = 'database', database_url = '{gone}'")]);
    let run = project.run("clickhouse check");
    assert!(run.code == 1 && run.out.contains("for the tenant acme"), "{run:?}");
    assert!(!format!("{run:?}").contains("hunter2"), "{run:?}");
    project.change_sql(&["UPDATE rustango_orgs SET active = false"]);
    let run = project.run(&format!("{} --plan", project.down("0001_view")));
    let says = "Warning: nobody knows what rustango has applied for the tenant acme";
    assert!(run.code == 65 && run.out.contains(says), "{run:?}");
    assert!(!format!("{run:?}").contains("hunter2"), "{run:?}");
}

/// The search path of a tenant ends in the schema of the registry, whose ledger would answer instead of its own.
#[test]
#[ignore = "needs Docker"]
fn a_tenant_without_a_ledger_does_not_borrow_that_of_the_registry() {
    let mut project = registry(Sql::Postgres, "shop", &[VIEW]);
    project.tenant("acme");
    project.run("clickhouse apply --yes").ok();
    project.run(&project.down("0001_view")).refused(&["is applied for the tenant acme and needs 0001_view"]);
    project.change_sql(&[
        "INSERT INTO __rustango_migrations_v2 SELECT * FROM acme.__rustango_migrations_v2",
        "DROP TABLE acme.__rustango_migrations_v2",
    ]);
    let says = project.run(&project.down("0001_view")).refused(&["is applied in the registry and needs 0001_view"]);
    assert!(!says.contains("acme"), "{says}");
    // Where all tenants share a login, PostgreSQL passes over a schema that it may not use, and says nothing.
    project.env.push(("TENANTS", "one login".into()));
    let role = format!("blind_{}", project.database);
    project.change_sql(&[
        &format!("CREATE ROLE {role} LOGIN"),
        &format!("GRANT USAGE ON SCHEMA public TO {role}"),
        &format!("GRANT ALL ON ALL TABLES IN SCHEMA public TO {role}"),
    ]);
    let blind = project.sql.replace("postgres@", &format!("{role}@"));
    let own = std::mem::replace(&mut project.sql, blind);
    let run = project.run(&project.down("0001_view"));
    assert!(
        run.code == 1 && run.err.contains("cannot read rustango's table __rustango_migrations_v2 for the tenant acme"),
        "{run:?}"
    );
    project.sql = own;
    // Without its schema nobody can tell what it has.
    project.change_sql(&["DROP SCHEMA acme CASCADE"]);
    let run = project.run(&project.down("0001_view"));
    assert!(run.code == 1 && run.err.contains("for the tenant acme"), "{run:?}");
}
